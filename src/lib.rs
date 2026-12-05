// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A minimal S3-compatible object store for tests and benchmarks.
//!
//! It serves one bucket from a local directory over path-style requests
//! (`/<bucket>/<key>`), and reports per-request-type and per-key statistics on
//! `/__stats`, so a caller can count the round trips an engine really makes. Reads,
//! writes with `If-None-Match`/`If-Match` preconditions, multipart uploads and both
//! read-side and write-side faults are supported.
//!
//! Latency and bandwidth can be injected, and a response can be cut short, so a
//! client's retry and length checks are exercised rather than assumed.
//!
//! # One instance per data directory
//!
//! The directory is the database: an object is a file, and a rename publishes it.
//! Nothing coordinates two processes writing the same directory, and the startup
//! cleanup of what an interrupted request left behind assumes it is alone. Run one
//! instance per directory; for more concurrency use more connections, not more
//! servers.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use http_body_util::BodyExt;
use http_body_util::Full;
use hyper::Method;
use hyper::Request;
use hyper::Response;
use hyper::StatusCode;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

mod stats;

/// A response body: complete, or one that fails after a prefix.
type ResBody = http_body_util::combinators::UnsyncBoxBody<Bytes, std::io::Error>;

fn full(bytes: Bytes) -> ResBody {
    Full::new(bytes)
        .map_err(|never| match never {})
        .boxed_unsync()
}

/// Statistics for a streamed response: the numbers are only known when the body ends,
/// errors, or is dropped because the client went away, so they are recorded then.
struct BodyAccounting {
    stats: Arc<Stats>,
    kind: &'static str,
    path: String,
    content_length: u64,
    started: fastant::Instant,
    injected_us: std::sync::atomic::AtomicU64,
    body_bytes: std::sync::atomic::AtomicU64,
    recorded: std::sync::atomic::AtomicBool,
}

impl BodyAccounting {
    fn new(
        stats: Arc<Stats>,
        kind: &'static str,
        path: &str,
        content_length: u64,
        started: fastant::Instant,
        injected: std::time::Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            stats,
            kind,
            path: path.to_owned(),
            content_length,
            started,
            injected_us: std::sync::atomic::AtomicU64::new(injected.as_micros() as u64),
            body_bytes: std::sync::atomic::AtomicU64::new(0),
            recorded: std::sync::atomic::AtomicBool::new(false),
        })
    }

    fn add_injected(&self, waited: std::time::Duration) {
        self.injected_us.fetch_add(
            waited.as_micros() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    fn add_bytes(&self, bytes: usize) {
        self.body_bytes
            .fetch_add(bytes as u64, std::sync::atomic::Ordering::Relaxed);
    }

    /// Records once, whichever of completion, error or drop happens first.
    fn finish(&self) {
        use std::sync::atomic::Ordering;
        if self.recorded.swap(true, Ordering::AcqRel) {
            return;
        }
        let total = self.started.elapsed();
        let injected = std::time::Duration::from_micros(self.injected_us.load(Ordering::Relaxed));
        self.stats.record(
            self.kind,
            &self.path,
            self.body_bytes.load(Ordering::Relaxed),
            self.content_length,
            total.saturating_sub(injected),
            injected,
        );
    }
}

impl Drop for BodyAccounting {
    fn drop(&mut self) {
        self.finish();
    }
}

/// What a handler produced, plus the numbers the statistics need.
struct Handled {
    response: Response<ResBody>,
    /// Bytes actually written as the response body.
    body_bytes: u64,
    /// The object size advertised in `Content-Length`, even when there is no body.
    content_length: u64,
    /// Time spent in deliberately injected latency or rate limiting, timed apart from
    /// the real processing time.
    injected: std::time::Duration,
    /// Set when the body streams and records its own statistics.
    accounted: Option<Arc<BodyAccounting>>,
    /// The bucket key these numbers belong to: the decoded key a client asked for, or
    /// the prefix a listing covered. Empty for a request that never reached one.
    stats_key: String,
    /// Set when the handler knows a more precise request type than the method implies.
    kind_override: Option<&'static str>,
    /// How many objects a batch request removed, which is not the number of requests.
    deleted_objects: u64,
}

impl Handled {
    fn plain(response: Response<ResBody>, body_bytes: u64, content_length: u64) -> Self {
        Self {
            response,
            body_bytes,
            content_length,
            injected: std::time::Duration::ZERO,
            accounted: None,
            stats_key: String::new(),
            kind_override: None,
            deleted_objects: 0,
        }
    }
}

pub use stats::Stats;

/// How a read is deliberately disturbed, so a client's retry and length validation
/// can be exercised.
#[derive(Clone, Debug, Default)]
pub struct ReadFaults {
    /// Milliseconds to sleep before answering a read.
    pub delay_ms: u64,
    /// Bytes per second cap for reads; 0 means unlimited.
    pub bytes_per_second: u64,
    /// Bytes per second cap for writes; 0 means unlimited. A store that limits one side
    /// and not the other flatters whichever design moves more bytes that way, so the
    /// binary defaults this to the read rate.
    pub write_bytes_per_second: u64,
    /// Serve at most this many bytes of an object body, then stop, so a client's length
    /// check can be exercised. 0 serves the whole object.
    pub short_read_bytes: u64,
    /// Fail an upload after this many bytes, leaving no object behind, so a client's
    /// cleanup and retry can be exercised. 0 accepts the whole body.
    pub put_fail_after_bytes: u64,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub bucket: String,
    pub root: PathBuf,
    pub faults: ReadFaults,
    /// Every part but the last must be at least this large, as S3 requires. Tests set a
    /// small value so they need not move megabytes to exercise the rule.
    pub min_part_size: u64,
}

/// The smallest part a real store accepts, unless a test asks for something smaller.
pub const DEFAULT_MIN_PART_SIZE: u64 = 5 * 1024 * 1024;

/// Parts are numbered from 1 to this, as in S3.
pub const MAX_PART_NUMBER: u32 = 10_000;

struct Server {
    config: Config,
    stats: Arc<Stats>,
    /// The tag each object was written with, so a read reports the same value the write
    /// did. The first read of an object placed from outside the server records one too.
    etags: std::sync::Mutex<BTreeMap<String, String>>,
    /// One lock per key, held while a write decides whether it may replace the object.
    /// A conditional write compares the current state and renames inside this lock, so
    /// two requests racing for one key cannot both succeed.
    key_locks: std::sync::Mutex<BTreeMap<String, Arc<std::sync::Mutex<()>>>>,
}

pub async fn serve(
    config: Config,
    listener: TcpListener,
    stats: Arc<Stats>,
) -> std::io::Result<()> {
    // A completion that was interrupted (process killed mid-assembly) leaves its staging
    // directory claimed and its temporary file behind; neither can be finished now, so
    // they are cleared before serving.
    clear_abandoned(&config.root);

    let server = Arc::new(Server {
        config,
        stats,
        etags: std::sync::Mutex::default(),
        key_locks: std::sync::Mutex::default(),
    });
    loop {
        let (stream, _peer) = listener.accept().await?;
        if let Err(error) = stream.set_nodelay(true) {
            eprintln!("s1: warning: could not enable TCP_NODELAY: {error}");
        }
        let budget = server.config.faults.short_read_bytes;
        let server = Arc::clone(&server);
        tokio::spawn(async move {
            let service = service_fn(move |request| {
                let server = Arc::clone(&server);
                async move { server.handle(request).await }
            });
            let builder = hyper::server::conn::http1::Builder::new();
            if budget > 0 {
                // Truncation has to happen at the socket: a body that stops short inside
                // hyper is converted into a connection abort before any byte is sent.
                let _ = builder
                    .serve_connection(TruncatingIo::new(stream, budget), service)
                    .await;
            } else {
                let _ = builder
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            }
        });
    }
}

/// Passes traffic through, but stops writing a response body after a fixed number of
/// bytes and reports an I/O error, so a client sees fewer bytes than the response
/// advertised. Only installed when a truncated read is asked for.
struct TruncatingIo {
    inner: tokio::net::TcpStream,
    budget: u64,
    written_body: u64,
    /// The last three bytes written, so a header boundary split across writes is found.
    tail: Vec<u8>,
    header_done: bool,
    exhausted: bool,
}

impl TruncatingIo {
    fn new(inner: tokio::net::TcpStream, budget: u64) -> Self {
        Self {
            inner,
            budget,
            written_body: 0,
            tail: Vec::new(),
            header_done: false,
            exhausted: false,
        }
    }

    /// How many bytes of `buf` belong to the body, and where the header ends.
    fn split_body(&mut self, buf: &[u8]) -> usize {
        if self.header_done {
            return 0;
        }
        let mut window = self.tail.clone();
        window.extend_from_slice(buf);
        match find_header_end(&window) {
            Some(end) => {
                self.header_done = true;
                // `end` counts from the start of the window, which began with the bytes
                // already written before this buffer.
                end.saturating_sub(self.tail.len())
            }
            None => {
                // Keep only enough to recognise a boundary split across two writes.
                let keep = window.len().saturating_sub(3);
                self.tail = window[keep..].to_vec();
                buf.len()
            }
        }
    }
}

/// The index just past a `\r\n\r\n` sequence, if the buffer holds one.
fn find_header_end(window: &[u8]) -> Option<usize> {
    window
        .windows(4)
        .position(|bytes| bytes == b"\r\n\r\n")
        .map(|index| index + 4)
}

impl hyper::rt::Read for TruncatingIo {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        mut cursor: hyper::rt::ReadBufCursor<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        use tokio::io::AsyncRead as _;

        let this = self.get_mut();
        // The read side is untouched: build the buffer hyper offered and hand it over.
        // SAFETY: the buffer is only exposed as uninitialised memory, and the number of
        // bytes actually filled is reported back through `advance`.
        let mut buffer = tokio::io::ReadBuf::uninit(unsafe { cursor.as_mut() });
        let before = buffer.filled().len();
        let result = std::pin::Pin::new(&mut this.inner).poll_read(context, &mut buffer);
        if result.is_ready() {
            let filled = buffer.filled().len() - before;
            unsafe { cursor.advance(filled) };
        }
        result
    }
}

impl hyper::rt::Write for TruncatingIo {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        use tokio::io::AsyncWrite as _;

        let this = self.get_mut();
        if this.exhausted {
            // The client has been served its allowed share; drop the connection.
            return std::task::Poll::Ready(Err(std::io::Error::other("injected truncation")));
        }
        let body_start = this.split_body(buf);
        let header_bytes = &buf[..body_start];
        let body_bytes = &buf[body_start..];
        let remaining = this.budget.saturating_sub(this.written_body) as usize;
        if body_bytes.len() > remaining {
            // Write the part that is still allowed, then stop on the next call.
            let allowed = remaining;
            let mut written = 0;
            if !header_bytes.is_empty() {
                match std::pin::Pin::new(&mut this.inner).poll_write(context, header_bytes) {
                    std::task::Poll::Ready(Ok(count)) => written += count,
                    other => return other,
                }
            }
            if allowed > 0 {
                match std::pin::Pin::new(&mut this.inner)
                    .poll_write(context, &body_bytes[..allowed])
                {
                    std::task::Poll::Ready(Ok(count)) => written += count,
                    other => return other,
                }
            }
            this.written_body += allowed as u64;
            this.exhausted = true;
            return std::task::Poll::Ready(Ok(written));
        }
        this.written_body += body_bytes.len() as u64;
        std::pin::Pin::new(&mut this.inner).poll_write(context, buf)
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        use tokio::io::AsyncWrite as _;
        std::pin::Pin::new(&mut self.get_mut().inner).poll_flush(context)
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        use tokio::io::AsyncWrite as _;
        std::pin::Pin::new(&mut self.get_mut().inner).poll_shutdown(context)
    }
}

impl Server {
    async fn handle(
        &self,
        request: Request<Incoming>,
    ) -> Result<Response<ResBody>, std::convert::Infallible> {
        let method = request.method().clone();
        let path = request.uri().path().to_owned();
        let query = request.uri().query().unwrap_or("").to_owned();
        let range = request
            .headers()
            .get(hyper::header::RANGE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);

        if path == "/__stats" {
            // Statistics lookups are not object traffic: they are answered directly and
            // never counted, so a client cannot pollute its own numbers.
            return Ok(self.stats_response(&query).response);
        }
        let started = fastant::Instant::now();
        // A ranged read is its own request type: it transfers a different amount.
        let request_kind = stats::request_kind(&method, &query, range.is_some());
        let handled = if false {
            unreachable!()
        } else if method == Method::GET && query.contains("list-type=2") {
            self.list_objects(&path, &query).await
        } else if method == Method::GET && query.contains("uploadId=") {
            // Listing the parts of an upload, which is a read of the upload rather than
            // of the object: it has to be decided before a plain read is looked at.
            self.list_parts(&path, &query).await
        } else if method == Method::HEAD {
            self.head_object(&path).await
        } else if method == Method::GET {
            self.get_object(&path, range.as_deref(), started, request_kind)
                .await
        } else if method == Method::PUT && query.contains("uploadId=") {
            let (_, body) = request.into_parts();
            self.upload_part(&path, &query, body).await
        } else if method == Method::PUT {
            let (parts, body) = request.into_parts();
            self.put_object(&path, &parts.headers, body).await
        } else if method == Method::POST && query == "delete" {
            // A batch delete names its keys in the body, so the path carries only the
            // bucket: it has to be answered before an object key is looked for.
            let (_, body) = request.into_parts();
            self.delete_objects(&path, body).await
        } else if method == Method::POST && query == "uploads" {
            self.initiate_multipart(&path).await
        } else if method == Method::POST && query.contains("uploadId=") {
            let (_, body) = request.into_parts();
            self.complete_multipart(&path, &query, body).await
        } else if method == Method::DELETE && query.contains("uploadId=") {
            self.abort_multipart(&path, &query).await
        } else if method == Method::DELETE {
            self.delete_object(&path).await
        } else {
            error_handled(
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                "phase 1 serves reads only",
            )
        };
        // A streamed body already recorded itself when it finished; anything else is
        // accounted here, where the whole response is complete.
        if handled.accounted.is_none() {
            let elapsed = started.elapsed();
            let processing = elapsed.saturating_sub(handled.injected);
            self.stats.record_deleted(handled.deleted_objects);
            self.stats.record(
                handled.kind_override.unwrap_or(request_kind),
                &handled.stats_key,
                handled.body_bytes,
                handled.content_length,
                processing,
                handled.injected,
            );
        }
        Ok(handled.response)
    }

    /// Creates or replaces an object. The body streams to a temporary file next to the
    /// target; the decision to publish it, and the rename, happen under the key's lock,
    /// so a conditional write that loses the race never becomes visible.
    async fn put_object(
        &self,
        request_path: &str,
        headers: &hyper::HeaderMap,
        body: Incoming,
    ) -> Handled {
        let (path, key) = match self.object_path(request_path) {
            Ok(found) => found,
            Err(handled) => return *handled,
        };
        let injected = self.inject_latency().await;
        let if_none_match = headers
            .get(hyper::header::IF_NONE_MATCH)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let if_match = headers
            .get(hyper::header::IF_MATCH)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        // Only `*` is understood here; silently treating another value as `*` would
        // create an object a caller expected to be refused.
        if if_none_match
            .as_deref()
            .is_some_and(|value| value.trim() != "*")
        {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "If-None-Match supports only *",
            );
        }
        let conditional = if_none_match.is_some() || if_match.is_some();

        // The temporary file lives in the target directory so the rename stays on one
        // file system and is atomic.
        let Some(parent) = path.parent() else {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "key has no parent directory",
            );
        };
        if let Err(error) = tokio::fs::create_dir_all(parent).await {
            return io_error_handled(&error);
        }
        let temporary = parent.join(format!(".tmp-{}", next_temporary_name()));
        let (written, tag, write_injected) = match write_body_to(
            body,
            &temporary,
            self.config.faults.put_fail_after_bytes,
            self.config.faults.write_bytes_per_second,
        )
        .await
        {
            Ok(result) => result,
            Err((handled, received, waited)) => {
                // A write that is refused or fails still moved bytes into the store, and
                // whoever measures a race needs those bytes counted.
                let mut handled = *handled;
                handled.stats_key = key;
                handled.injected = injected + waited;
                handled.body_bytes = received;
                handled.content_length = received;
                return handled;
            }
        };

        // Publish, or answer 412 without touching the object that is already there.
        let lock = self.key_lock(&key);
        let outcome = {
            let _guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            // Compare against what a read would report for the object in place; an empty
            // tag means there is no object there.
            let existing = match std::fs::metadata(&path) {
                Ok(_) => Some(self.etag_for(&key, &path)),
                Err(_) => None,
            };
            let allowed = match (&if_none_match, &if_match) {
                // `If-None-Match: *` means "only if nothing is there".
                (Some(_), _) => existing.is_none(),
                (None, Some(expected)) => existing.as_deref() == Some(expected.as_str()),
                (None, None) => true,
            };
            if allowed {
                match std::fs::rename(&temporary, &path) {
                    Ok(()) => {
                        // Recorded inside the lock, so the tag cannot belong to a version
                        // other than the one that is visible.
                        self.set_etag(&key, &tag);
                        Some(tag.clone())
                    }
                    Err(error) => {
                        let _ = std::fs::remove_file(&temporary);
                        return io_error_handled(&error);
                    }
                }
            } else {
                let _ = std::fs::remove_file(&temporary);
                None
            }
        };

        let Some(etag) = outcome else {
            let response = Response::builder()
                .status(StatusCode::PRECONDITION_FAILED)
                .header(hyper::header::CONTENT_LENGTH, 0)
                .body(full(Bytes::new()))
                .expect("valid response");
            // The loser uploaded its whole body before it could be refused, so those
            // bytes are reported: they are traffic the store really served.
            let mut handled = Handled::plain(response, written, written);
            // A lost race is its own request type, so the number of conflicts is visible
            // without reading through the successes.
            handled.stats_key = key;
            handled.injected = injected + write_injected;
            handled.kind_override = Some("put_rejected");
            return handled;
        };

        let response = Response::builder()
            .status(StatusCode::OK)
            .header(hyper::header::ETAG, &etag)
            .header(hyper::header::CONTENT_LENGTH, 0)
            .body(full(Bytes::new()))
            .expect("valid response");
        let mut handled = Handled::plain(response, written, written);
        handled.stats_key = key;
        handled.injected = injected + write_injected;
        if conditional {
            handled.kind_override = Some("put_conditional");
        }
        handled
    }

    /// Starts a multipart upload and returns the identifier its parts are sent under.
    async fn initiate_multipart(&self, request_path: &str) -> Handled {
        let (path, key) = match self.object_path(request_path) {
            Ok(found) => found,
            Err(handled) => return *handled,
        };
        let injected = self.inject_latency().await;
        // The identifier in the reply is the bare id; the directory is derived from it.
        let upload_id = next_upload_id();
        let staging = staging_root(&path, &upload_id);
        if let Err(error) = tokio::fs::create_dir_all(staging.join("parts")).await {
            return io_error_handled(&error);
        }
        let body = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>{}</Bucket><Key>{}</Key><UploadId>{}</UploadId></InitiateMultipartUploadResult>"#,
            escape(&self.config.bucket),
            escape(&key),
            escape(&upload_id)
        );
        let length = body.len() as u64;
        let response = Response::builder()
            .status(StatusCode::OK)
            .header(hyper::header::CONTENT_TYPE, "application/xml")
            .header(hyper::header::CONTENT_LENGTH, length)
            .body(full(Bytes::from(body)))
            .expect("valid response");
        let mut handled = Handled::plain(response, length, length);
        handled.stats_key = key;
        handled.injected = injected;
        handled.kind_override = Some("multipart_init");
        handled
    }

    /// Receives one part. Each part is its own request type in the statistics, so the
    /// cost of a part can be told from the cost of the completion.
    async fn upload_part(&self, request_path: &str, query: &str, body: Incoming) -> Handled {
        let (path, key) = match self.object_path(request_path) {
            Ok(found) => found,
            Err(handled) => return *handled,
        };
        let injected = self.inject_latency().await;
        let params = parse_query(query);
        let Some(upload_id) = params.get("uploadId") else {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "missing uploadId",
            );
        };
        let Some(number) = params
            .get("partNumber")
            .and_then(|value| value.parse::<u32>().ok())
        else {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "missing partNumber",
            );
        };
        if !(1..=MAX_PART_NUMBER).contains(&number) {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "part numbers run from 1 to 10000",
            );
        }
        let staging = self.staging_for(&path, upload_id);
        if tokio::fs::metadata(&staging).await.is_err() {
            return error_handled(StatusCode::NOT_FOUND, "NoSuchUpload", "no such upload");
        }
        let part = staging.join("parts").join(format!("{number:05}"));
        let (written, tag, waited) = match write_body_to(
            body,
            &part,
            self.config.faults.put_fail_after_bytes,
            self.config.faults.write_bytes_per_second,
        )
        .await
        {
            Ok(result) => result,
            Err((handled, received, waited)) => {
                let mut handled = *handled;
                handled.stats_key = key;
                handled.injected = injected + waited;
                handled.body_bytes = received;
                handled.content_length = received;
                handled.kind_override = Some("upload_part");
                return handled;
            }
        };
        // The tag is recorded beside the part, so a completion can check the caller's
        // list against what was really received even after a restart.
        if let Err(error) = tokio::fs::write(part.with_extension("etag"), &tag).await {
            return io_error_handled(&error);
        }
        let response = Response::builder()
            .status(StatusCode::OK)
            .header(hyper::header::ETAG, &tag)
            .header(hyper::header::CONTENT_LENGTH, 0)
            .body(full(Bytes::new()))
            .expect("valid response");
        let mut handled = Handled::plain(response, written, written);
        handled.stats_key = key;
        handled.injected = injected + waited;
        handled.kind_override = Some("upload_part");
        handled
    }

    /// Finishes a multipart upload. The parts are copied into one file and published with
    /// a rename; the staging directory is claimed inside the key's lock, so of two
    /// completions racing for the same upload only one can succeed.
    async fn complete_multipart(&self, request_path: &str, query: &str, body: Incoming) -> Handled {
        let (path, key) = match self.object_path(request_path) {
            Ok(found) => found,
            Err(handled) => return *handled,
        };
        let injected = self.inject_latency().await;
        let params = parse_query(query);
        let Some(upload_id) = params.get("uploadId") else {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "missing uploadId",
            );
        };
        let staging = self.staging_for(&path, upload_id);
        if tokio::fs::metadata(&staging).await.is_err() {
            // The upload is unknown, finished or aborted; a completion for it cannot
            // create an object from nothing.
            return error_handled(StatusCode::NOT_FOUND, "NoSuchUpload", "no such upload");
        }
        let request_body = match collect_body(body).await {
            Ok(body) => body,
            Err(handled) => return *handled,
        };
        let Some(listed) = parse_completion(&request_body) else {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "MalformedXML",
                "the completion must list its parts",
            );
        };
        if listed.is_empty() {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "MalformedXML",
                "the completion listed no parts",
            );
        }
        // Parts must be listed in strictly increasing order, as S3 requires.
        if listed.windows(2).any(|pair| pair[0].0 >= pair[1].0) {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidPartOrder",
                "parts must be listed in increasing order",
            );
        }
        let numbers: Vec<u32> = listed.iter().map(|(number, _)| *number).collect();

        // Every listed tag must be the tag its part was received with: a part re-uploaded
        // after the caller read the list must not be assembled silently.
        for (number, expected) in &listed {
            let tag_path = staging.join("parts").join(format!("{number:05}.etag"));
            let recorded = tokio::fs::read_to_string(&tag_path)
                .await
                .unwrap_or_default();
            if recorded.trim().is_empty() || recorded.trim() != expected.trim() {
                return error_handled(
                    StatusCode::BAD_REQUEST,
                    "InvalidPart",
                    "a part tag does not match what was received",
                );
            }
        }

        // Every part but the last must be large enough; otherwise a caller only finds
        // out when it talks to a real store.
        for number in &numbers[..numbers.len() - 1] {
            let part = staging.join("parts").join(format!("{number:05}"));
            let size = tokio::fs::metadata(&part)
                .await
                .map(|metadata| metadata.len())
                .unwrap_or(0);
            if size < self.config.min_part_size {
                return error_handled(
                    StatusCode::BAD_REQUEST,
                    "EntityTooSmall",
                    "a part other than the last is smaller than the minimum",
                );
            }
        }

        let Some(parent) = path.parent() else {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "key has no parent",
            );
        };
        let temporary = parent.join(format!(".tmp-{}", next_temporary_name()));
        let assembled = match assemble_parts(&staging, &numbers, &temporary).await {
            Ok(assembled) => assembled,
            Err(handled) => return *handled,
        };

        let lock = self.key_lock(&key);
        let mut tag = None;
        {
            let _guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            // Claim the upload: the first completion to rename the staging directory wins,
            // and a second one finds nothing to claim and is refused.
            let claimed = staging.with_extension("claimed");
            match std::fs::rename(&staging, &claimed) {
                Ok(()) => {
                    if let Err(error) = std::fs::rename(&temporary, &path) {
                        let _ = std::fs::remove_file(&temporary);
                        return io_error_handled(&error);
                    }
                    self.set_etag(&key, &assembled.1);
                    tag = Some(assembled.1.clone());
                    let _ = std::fs::remove_dir_all(&claimed);
                }
                Err(_) => {
                    let _ = std::fs::remove_file(&temporary);
                }
            }
        }
        let Some(tag) = tag else {
            return error_handled(
                StatusCode::NOT_FOUND,
                "NoSuchUpload",
                "the upload is finished",
            );
        };

        let body = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Key>{}</Key><ETag>{}</ETag></CompleteMultipartUploadResult>"#,
            escape(&key),
            escape(&tag)
        );
        let length = body.len() as u64;
        let response = Response::builder()
            .status(StatusCode::OK)
            .header(hyper::header::CONTENT_TYPE, "application/xml")
            .header(hyper::header::CONTENT_LENGTH, length)
            .body(full(Bytes::from(body)))
            .expect("valid response");
        let mut handled = Handled::plain(response, length, length);
        handled.stats_key = key;
        handled.injected = injected;
        handled.kind_override = Some("multipart_complete");
        handled
    }

    /// Drops an upload and everything already received for it.
    async fn abort_multipart(&self, request_path: &str, query: &str) -> Handled {
        let (path, key) = match self.object_path(request_path) {
            Ok(found) => found,
            Err(handled) => return *handled,
        };
        let injected = self.inject_latency().await;
        let params = parse_query(query);
        let Some(upload_id) = params.get("uploadId") else {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "missing uploadId",
            );
        };
        let staging = self.staging_for(&path, upload_id);
        let _ = tokio::fs::remove_dir_all(&staging).await;
        let response = Response::builder()
            .status(StatusCode::NO_CONTENT)
            .header(hyper::header::CONTENT_LENGTH, 0)
            .body(full(Bytes::new()))
            .expect("valid response");
        let mut handled = Handled::plain(response, 0, 0);
        handled.stats_key = key;
        handled.injected = injected;
        handled.kind_override = Some("multipart_abort");
        handled
    }

    /// Reports the parts received so far for an upload.
    async fn list_parts(&self, request_path: &str, query: &str) -> Handled {
        let (path, key) = match self.object_path(request_path) {
            Ok(found) => found,
            Err(handled) => return *handled,
        };
        let injected = self.inject_latency().await;
        let params = parse_query(query);
        let Some(upload_id) = params.get("uploadId") else {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "missing uploadId",
            );
        };
        let staging = self.staging_for(&path, upload_id);
        let mut parts = Vec::new();
        if let Ok(mut entries) = tokio::fs::read_dir(staging.join("parts")).await {
            while let Ok(Some(entry)) = entries.next_entry().await {
                let name = entry.file_name().to_string_lossy().into_owned();
                let Ok(number) = name.parse::<u32>() else {
                    continue;
                };
                let size = entry.metadata().await.map(|meta| meta.len()).unwrap_or(0);
                parts.push((number, size));
            }
        }
        parts.sort();
        let mut body = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><ListPartsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>{}</Bucket><Key>{}</Key><UploadId>{}</UploadId>"#,
            escape(&self.config.bucket),
            escape(&key),
            escape(upload_id)
        );
        for (number, size) in &parts {
            body.push_str(&format!(
                "<Part><PartNumber>{number}</PartNumber><Size>{size}</Size></Part>"
            ));
        }
        body.push_str("</ListPartsResult>");
        let length = body.len() as u64;
        let response = Response::builder()
            .status(StatusCode::OK)
            .header(hyper::header::CONTENT_TYPE, "application/xml")
            .header(hyper::header::CONTENT_LENGTH, length)
            .body(full(Bytes::from(body)))
            .expect("valid response");
        let mut handled = Handled::plain(response, length, length);
        handled.stats_key = key;
        handled.injected = injected;
        handled.kind_override = Some("multipart_list");
        handled
    }

    fn staging_for(&self, path: &std::path::Path, upload_id: &str) -> PathBuf {
        staging_root(path, upload_id)
    }

    /// Removes several objects in one request, which is how a client tidies up a run:
    /// every key named is deleted, and a key that is already gone is not an error.
    async fn delete_objects(&self, request_path: &str, body: Incoming) -> Handled {
        let bucket = request_path.trim_matches('/');
        if bucket != self.config.bucket {
            return error_handled(StatusCode::NOT_FOUND, "NoSuchBucket", "unknown bucket");
        }
        let injected = self.inject_latency().await;
        let request_body = match collect_body(body).await {
            Ok(body) => body,
            Err(handled) => return *handled,
        };
        let keys = keys_in_delete(&request_body);
        if keys.is_empty() {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "MalformedXML",
                "the request named no keys",
            );
        }
        let quiet = String::from_utf8_lossy(&request_body).contains("<Quiet>true</Quiet>");

        let mut removed = 0_u64;
        let mut deleted = String::new();
        for key in &keys {
            // The same key lock a write uses, so a delete cannot interleave with a
            // conditional write to that key.
            let lock = self.key_lock(key);
            {
                let _guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                let path =
                    self.config
                        .root
                        .join(key.split('/').fold(PathBuf::new(), |mut acc, part| {
                            acc.push(part);
                            acc
                        }));
                match std::fs::remove_file(&path) {
                    Ok(()) => {
                        removed += 1;
                        self.set_etag(key, "");
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        self.set_etag(key, "");
                    }
                    Err(error) => return io_error_handled(&error),
                }
            }
            if !quiet {
                deleted.push_str(&format!("<Deleted><Key>{}</Key></Deleted>", escape(key)));
            }
        }

        let body = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{deleted}</DeleteResult>"#
        );
        let length = body.len() as u64;
        let response = Response::builder()
            .status(StatusCode::OK)
            .header(hyper::header::CONTENT_TYPE, "application/xml")
            .header(hyper::header::CONTENT_LENGTH, length)
            .body(full(Bytes::from(body)))
            .expect("valid response");
        let mut handled = Handled::plain(response, length, length);
        handled.stats_key = String::new();
        handled.injected = injected;
        handled.kind_override = Some("delete_batch");
        handled.deleted_objects = removed;
        handled
    }

    /// Removes an object. Deleting something that is not there succeeds, as in S3, so a
    /// caller retrying a delete does not fail on its own success.
    async fn delete_object(&self, request_path: &str) -> Handled {
        let (path, key) = match self.object_path(request_path) {
            Ok(found) => found,
            Err(handled) => return *handled,
        };
        let injected = self.inject_latency().await;
        let lock = self.key_lock(&key);
        {
            let _guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            match std::fs::remove_file(&path) {
                Ok(()) => {
                    self.set_etag(&key, "");
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return io_error_handled(&error),
            }
        }
        let response = Response::builder()
            .status(StatusCode::NO_CONTENT)
            .header(hyper::header::CONTENT_LENGTH, 0)
            .body(full(Bytes::new()))
            .expect("valid response");
        let mut handled = Handled::plain(response, 0, 0);
        handled.stats_key = key;
        handled.injected = injected;
        handled
    }

    /// The tag for `key`, reading the object once if it was placed from outside the
    /// server, so a caller sees a stable value for the object it is looking at.
    fn etag_for(&self, key: &str, path: &std::path::Path) -> String {
        if let Some(tag) = self.etag_of_key(key) {
            return tag;
        }
        let Ok(metadata) = std::fs::metadata(path) else {
            return String::new();
        };
        let tag = tag_of_path(path, &metadata);
        self.set_etag(key, &tag);
        tag
    }

    fn etag_of_key(&self, key: &str) -> Option<String> {
        self.etags
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(key)
            .filter(|tag| !tag.is_empty())
            .cloned()
    }

    fn set_etag(&self, key: &str, tag: &str) {
        let mut etags = self
            .etags
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if tag.is_empty() {
            etags.remove(key);
        } else {
            etags.insert(key.to_owned(), tag.to_owned());
        }
    }

    /// The lock for one key, created on first use. A poisoned lock is recovered: the
    /// critical section only renames, so nothing is left half written.
    fn key_lock(&self, key: &str) -> Arc<std::sync::Mutex<()>> {
        let mut locks = self
            .key_locks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Arc::clone(locks.entry(key.to_owned()).or_default())
    }

    fn stats_response(&self, query: &str) -> Handled {
        let prefix = parse_query(query).get("prefix").cloned();
        let body =
            serde_json::to_vec_pretty(&self.stats.snapshot(prefix.as_deref())).unwrap_or_default();
        let length = body.len() as u64;
        let response = Response::builder()
            .status(StatusCode::OK)
            .header(hyper::header::CONTENT_TYPE, "application/json")
            .header(hyper::header::CONTENT_LENGTH, length)
            .body(full(Bytes::from(body)))
            .expect("valid response");
        Handled::plain(response, length, length)
    }

    /// Maps `/bucket/key` onto the data root, refusing anything that escapes it.
    fn object_path(&self, request_path: &str) -> Result<(PathBuf, String), Box<Handled>> {
        let trimmed = request_path.trim_start_matches('/');
        let Some((bucket, key)) = trimmed.split_once('/') else {
            return Err(Box::new(error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "expected /<bucket>/<key>",
            )));
        };
        if bucket != self.config.bucket {
            return Err(Box::new(error_handled(
                StatusCode::NOT_FOUND,
                "NoSuchBucket",
                "unknown bucket",
            )));
        }
        let decoded = percent_decode(key);
        // A key must be relative: an empty segment, a `..` segment or a leading slash
        // would let `root.join` escape the data directory (an absolute path replaces
        // the root outright).
        if decoded.is_empty()
            || decoded.starts_with('/')
            || decoded
                .split('/')
                .any(|part| part.is_empty() || part == "." || part == "..")
        {
            return Err(Box::new(error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "key escapes the data root",
            )));
        }
        Ok((self.config.root.join(decoded.clone()), decoded))
    }

    async fn head_object(&self, request_path: &str) -> Handled {
        let (path, key) = match self.object_path(request_path) {
            Ok(found) => found,
            Err(handled) => return *handled,
        };
        let injected = self.inject_latency().await;
        match tokio::fs::metadata(&path).await {
            Ok(metadata) if metadata.is_file() => {
                // A HEAD transfers no body: the object size is only advertised.
                let response = Response::builder()
                    .status(StatusCode::OK)
                    .header(hyper::header::CONTENT_LENGTH, metadata.len())
                    .header(hyper::header::ETAG, self.etag_for(&key, &path))
                    .body(full(Bytes::new()))
                    .expect("valid response");
                Handled {
                    response,
                    body_bytes: 0,
                    content_length: metadata.len(),
                    injected,
                    accounted: None,
                    stats_key: key,
                    kind_override: None,
                    deleted_objects: 0,
                }
            }
            _ => {
                let mut handled = error_handled(StatusCode::NOT_FOUND, "NoSuchKey", "no such key");
                handled.injected = injected;
                handled
            }
        }
    }

    /// The latency every object request pays, as a real store's round trip does. The
    /// wait is returned so the statistics can report it apart from processing time.
    async fn inject_latency(&self) -> std::time::Duration {
        if self.config.faults.delay_ms == 0 {
            return std::time::Duration::ZERO;
        }
        let started = fastant::Instant::now();
        tokio::time::sleep(std::time::Duration::from_millis(
            self.config.faults.delay_ms,
        ))
        .await;
        started.elapsed()
    }

    async fn list_objects(&self, request_path: &str, query: &str) -> Handled {
        let Some(bucket) = request_path.trim_start_matches('/').split('/').next() else {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "expected /<bucket>",
            );
        };
        if bucket != self.config.bucket {
            return error_handled(StatusCode::NOT_FOUND, "NoSuchBucket", "unknown bucket");
        }
        let injected = self.inject_latency().await;
        let params = parse_query(query);
        let prefix = params.get("prefix").cloned().unwrap_or_default();
        let mut entries: Vec<Listed> = Vec::new();
        collect(&self.config.root, &self.config.root, &prefix, &mut entries).await;
        entries.sort_by(|left, right| left.key.cmp(&right.key));

        // A listing is paged, as S3's is: a caller that asks for more than one page
        // gets a continuation token and asks again, so a run with many objects is not
        // answered with one enormous response.
        let max_keys = params
            .get("max-keys")
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(DEFAULT_MAX_KEYS)
            .clamp(1, DEFAULT_MAX_KEYS);
        let after = params
            .get("continuation-token")
            .cloned()
            .unwrap_or_default();
        if !after.is_empty() {
            entries.retain(|entry| entry.key.as_str() > after.as_str());
        }
        let truncated = entries.len() > max_keys;
        entries.truncate(max_keys);
        let next_token = entries.last().map(|entry| entry.key.clone());
        let mut body = String::from(
            r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">"#,
        );
        body.push_str(&format!(
            "<Name>{}</Name><Prefix>{}</Prefix><KeyCount>{}</KeyCount><MaxKeys>{max_keys}</MaxKeys>\
             <IsTruncated>{truncated}</IsTruncated>",
            self.config.bucket,
            escape(&prefix),
            entries.len()
        ));
        if truncated {
            if let Some(token) = &next_token {
                body.push_str(&format!(
                    "<NextContinuationToken>{}</NextContinuationToken>",
                    escape(token)
                ));
            }
        }
        for entry in entries {
            // A real listing carries the modification time and a tag; a client that
            // deserialises the response insists on them, so they are always sent.
            body.push_str(&format!(
                "<Contents><Key>{}</Key><Size>{}</Size><LastModified>{}</LastModified>\
                 <ETag>&quot;{}-{}&quot;</ETag><StorageClass>STANDARD</StorageClass></Contents>",
                escape(&entry.key),
                entry.size,
                iso8601(entry.modified),
                entry.size,
                entry.modified.as_nanos(),
            ));
        }
        body.push_str("</ListBucketResult>");
        let length = body.len() as u64;
        let response = Response::builder()
            .status(StatusCode::OK)
            .header(hyper::header::CONTENT_TYPE, "application/xml")
            .header(hyper::header::CONTENT_LENGTH, length)
            .body(full(Bytes::from(body)))
            .expect("valid response");
        Handled {
            response,
            body_bytes: length,
            content_length: length,
            injected,
            accounted: None,
            stats_key: prefix.clone(),
            kind_override: None,
            deleted_objects: 0,
        }
    }

    async fn get_object(
        &self,
        request_path: &str,
        range: Option<&str>,
        started_at: fastant::Instant,
        kind: &'static str,
    ) -> Handled {
        use tokio::io::AsyncSeekExt;

        let (path, key) = match self.object_path(request_path) {
            Ok(found) => found,
            Err(handled) => return *handled,
        };
        let mut file = match tokio::fs::File::open(&path).await {
            Ok(file) => file,
            Err(_) => return error_handled(StatusCode::NOT_FOUND, "NoSuchKey", "no such key"),
        };
        let metadata = match file.metadata().await {
            Ok(metadata) => metadata,
            Err(_) => {
                return error_handled(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalError",
                    "metadata",
                );
            }
        };
        let length = metadata.len();
        let injected_started = fastant::Instant::now();
        if self.config.faults.delay_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(
                self.config.faults.delay_ms,
            ))
            .await;
        }
        let delay_injected = injected_started.elapsed();

        let (start_byte, end_byte, status) = match range {
            None => (0, length, StatusCode::OK),
            Some(value) => match parse_range(value, length) {
                RangeOutcome::Satisfiable(start, end) => (start, end, StatusCode::PARTIAL_CONTENT),
                RangeOutcome::Unsatisfiable => {
                    let mut handled = error_handled(
                        StatusCode::RANGE_NOT_SATISFIABLE,
                        "InvalidRange",
                        "the requested range cannot be satisfied",
                    );
                    handled.response.headers_mut().insert(
                        hyper::header::CONTENT_RANGE,
                        format!("bytes */{length}").parse().expect("valid header"),
                    );
                    handled.injected = delay_injected;
                    return handled;
                }
                // A malformed range is ignored, as a real store does.
                RangeOutcome::Ignore => (0, length, StatusCode::OK),
            },
        };
        if file
            .seek(std::io::SeekFrom::Start(start_byte))
            .await
            .is_err()
        {
            return error_handled(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", "seek");
        }

        let body_len = (end_byte - start_byte) as usize;
        let mut builder = Response::builder()
            .status(status)
            .header(hyper::header::CONTENT_LENGTH, body_len)
            .header(hyper::header::ACCEPT_RANGES, "bytes")
            .header(hyper::header::ETAG, self.etag_for(&key, &path));
        if status == StatusCode::PARTIAL_CONTENT {
            builder = builder.header(
                hyper::header::CONTENT_RANGE,
                format!(
                    "bytes {}-{}/{length}",
                    start_byte,
                    end_byte.saturating_sub(1)
                ),
            );
        }
        // Stream the body instead of buffering it: a whole-object GET of a large file
        // must not be allocated in memory. The rate limit paces the chunks as they go,
        // so the first byte is not delayed by the whole transfer.
        // The body streams, so its real read, sleep and send time are only known when
        // it ends: the accounting closes there (or when the client disconnects).
        let accounting = BodyAccounting::new(
            Arc::clone(&self.stats),
            kind,
            &key,
            body_len as u64,
            started_at,
            delay_injected,
        );
        // A truncated read is produced at the socket (see `TruncatingIo`): the body
        // streams whole here, because hyper converts a body that stops short into an
        // aborted connection before a single byte of it is written.
        let body = stream_file(
            file,
            body_len,
            self.config.faults.bytes_per_second,
            Arc::clone(&accounting),
        );
        let response = builder.body(body).expect("valid response");
        Handled {
            response,
            body_bytes: body_len as u64,
            content_length: body_len as u64,
            injected: delay_injected,
            accounted: Some(accounting),
            stats_key: key,
            kind_override: None,
            deleted_objects: 0,
        }
    }
}

/// Streams a request body into `temporary`, returning the number of bytes written.
async fn write_body_to(
    mut body: Incoming,
    temporary: &std::path::Path,
    fail_after_bytes: u64,
    bytes_per_second: u64,
) -> Result<(u64, String, std::time::Duration), (Box<Handled>, u64, std::time::Duration)> {
    use http_body_util::BodyExt as _;

    let mut injected = std::time::Duration::ZERO;
    let mut file = match tokio::fs::File::create(temporary).await {
        Ok(file) => file,
        Err(error) => return Err((Box::new(io_error_handled(&error)), 0, injected)),
    };
    let mut written = 0_u64;
    // The tag is a hash of the bytes as they arrive, so two writes of the same length
    // still differ: a length and a modification time do not.
    let mut tag = ContentTag::new();
    while let Some(frame) = body.frame().await {
        let frame = match frame {
            Ok(frame) => frame,
            Err(_) => {
                // The client went away mid-upload: keep nothing of a partial object.
                let _ = tokio::fs::remove_file(temporary).await;
                return Err((
                    Box::new(error_handled(
                        StatusCode::BAD_REQUEST,
                        "IncompleteBody",
                        "the request body ended early",
                    )),
                    written,
                    injected,
                ));
            }
        };
        let Some(chunk) = frame.data_ref() else {
            continue;
        };
        if let Err(error) = tokio::io::AsyncWriteExt::write_all(&mut file, chunk).await {
            let _ = tokio::fs::remove_file(temporary).await;
            return Err((Box::new(io_error_handled(&error)), written, injected));
        }
        written += chunk.len() as u64;
        tag.update(chunk);
        // A rate limit on the write side, paced per chunk so the wait is spread over the
        // upload rather than applied once at the end.
        if bytes_per_second > 0 {
            let wait =
                std::time::Duration::from_secs_f64(chunk.len() as f64 / bytes_per_second as f64);
            tokio::time::sleep(wait).await;
            injected += wait;
        }
        if fail_after_bytes > 0 && written >= fail_after_bytes {
            // A storage failure part-way through: nothing of the object may remain, so
            // the client's retry starts from a known state.
            let _ = tokio::fs::remove_file(temporary).await;
            return Err((
                Box::new(error_handled(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InjectedWriteFailure",
                    "the upload was failed on purpose",
                )),
                written,
                injected,
            ));
        }
    }
    if let Err(error) = file.sync_all().await {
        let _ = tokio::fs::remove_file(temporary).await;
        return Err((Box::new(io_error_handled(&error)), written, injected));
    }
    Ok((written, tag.finish(), injected))
}

/// A 128-bit content tag, accumulated as bytes stream past. FNV-1a is enough here: the
/// tag only has to tell one version of an object from another, and it costs one pass
/// over bytes already in hand.
struct ContentTag(u128);

impl ContentTag {
    const OFFSET: u128 = 0x6c62272e07bb014262b821756295c58d;
    const PRIME: u128 = 0x0000000001000000000000000000013b;

    fn new() -> Self {
        Self(Self::OFFSET)
    }

    fn update(&mut self, bytes: &[u8]) {
        let mut hash = self.0;
        for byte in bytes {
            hash ^= u128::from(*byte);
            hash = hash.wrapping_mul(Self::PRIME);
        }
        self.0 = hash;
    }

    fn finish(&self) -> String {
        format!("\"{:032x}\"", self.0)
    }
}

/// How many keys one page of a listing holds, as S3's default is.
pub const DEFAULT_MAX_KEYS: usize = 1000;

/// One object as a listing reports it.
struct Listed {
    key: String,
    size: u64,
    modified: std::time::Duration,
}

/// `2006-01-02T15:04:05.000Z`, the form a listing uses for `LastModified`.
fn iso8601(since_epoch: std::time::Duration) -> String {
    let total = since_epoch.as_secs();
    let days = total / 86_400;
    let seconds_of_day = total % 86_400;
    let (year, month, day) = civil_from_days(days as i64);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        seconds_of_day / 3_600,
        (seconds_of_day % 3_600) / 60,
        seconds_of_day % 60,
        since_epoch.subsec_millis()
    )
}

/// Year, month and day for a count of days since 1970-01-01 (Howard Hinnant's algorithm).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let day_of_era = (z - era * 146_097) as u64;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era as i64 + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = (day_of_year - (153 * month_prime + 2) / 5 + 1) as u32;
    let month = if month_prime < 10 {
        month_prime + 3
    } else {
        month_prime - 9
    } as u32;
    (if month <= 2 { year + 1 } else { year }, month, day)
}

/// Removes what an interrupted request left behind: claimed staging directories and
/// temporary files. Open uploads are left alone, since an abort is still possible.
fn clear_abandoned(root: &std::path::Path) {
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if path.is_dir() {
            if name.ends_with(".claimed") || name.ends_with(".claimed.parts") {
                let _ = std::fs::remove_dir_all(&path);
            } else if !name.starts_with(".multipart-") {
                clear_abandoned(&path);
            }
            continue;
        }
        if name.starts_with(".tmp-") {
            let _ = std::fs::remove_file(&path);
        }
    }
}

/// Where the parts of an upload live: beside the object, hidden from listings.
fn staging_root(path: &std::path::Path, upload_id: &str) -> PathBuf {
    let parent = path.parent().unwrap_or_else(|| std::path::Path::new(""));
    parent.join(format!(".multipart-{upload_id}"))
}

/// An identifier no other upload will pick.
fn next_upload_id() -> String {
    use std::sync::atomic::AtomicU64;
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let ticket = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = fastant::Instant::now().elapsed().as_nanos();
    format!("{}-{nanos:x}-{ticket}", std::process::id())
}

/// Reads a whole request body, which for a completion is a short list of parts.
async fn collect_body(mut body: Incoming) -> Result<Vec<u8>, Box<Handled>> {
    use http_body_util::BodyExt as _;

    let mut collected = Vec::new();
    while let Some(frame) = body.frame().await {
        let Ok(frame) = frame else {
            return Err(Box::new(error_handled(
                StatusCode::BAD_REQUEST,
                "IncompleteBody",
                "the request body ended early",
            )));
        };
        if let Some(chunk) = frame.data_ref() {
            collected.extend_from_slice(chunk);
        }
    }
    Ok(collected)
}

/// The keys a batch delete names, in the order it names them.
fn keys_in_delete(body: &[u8]) -> Vec<String> {
    let text = String::from_utf8_lossy(body);
    let mut keys = Vec::new();
    let mut rest = text.as_ref();
    while let Some(start) = rest.find("<Key>") {
        rest = &rest[start + "<Key>".len()..];
        let Some(end) = rest.find("</Key>") else {
            break;
        };
        let key = percent_decode(rest[..end].trim());
        if !key.is_empty() {
            keys.push(key);
        }
        rest = &rest[end..];
    }
    keys
}

/// The parts a completion lists, in order, with the tag the caller believes each has.
/// `None` when the body is not a completion request at all.
fn parse_completion(body: &[u8]) -> Option<Vec<(u32, String)>> {
    let text = String::from_utf8_lossy(body);
    if !text.contains("</CompleteMultipartUpload>") {
        return None;
    }
    let mut parts = Vec::new();
    let mut rest = text.as_ref();
    while let Some(start) = rest.find("<Part>") {
        rest = &rest[start + "<Part>".len()..];
        let Some(end) = rest.find("</Part>") else {
            break;
        };
        let part = &rest[..end];
        let number = text_between(part, "<PartNumber>", "</PartNumber>")
            .and_then(|value| value.trim().parse::<u32>().ok());
        let tag = text_between(part, "<ETag>", "</ETag>").unwrap_or_default();
        if let Some(number) = number {
            parts.push((number, tag.trim().to_owned()));
        }
        rest = &rest[end..];
    }
    Some(parts)
}

/// The text between two markers, if both are there.
fn text_between(haystack: &str, opening: &str, closing: &str) -> Option<String> {
    let start = haystack.find(opening)? + opening.len();
    let end = haystack[start..].find(closing)? + start;
    Some(haystack[start..end].to_owned())
}

/// Copies the listed parts, in order, into `temporary`, returning the length and the
/// content tag of the assembled object.
async fn assemble_parts(
    staging: &std::path::Path,
    numbers: &[u32],
    temporary: &std::path::Path,
) -> Result<(u64, String), Box<Handled>> {
    use tokio::io::AsyncWriteExt as _;

    let mut output = match tokio::fs::File::create(temporary).await {
        Ok(file) => file,
        Err(error) => return Err(Box::new(io_error_handled(&error))),
    };
    let mut tag = ContentTag::new();
    let mut total = 0_u64;
    for number in numbers {
        let part = staging.join("parts").join(format!("{number:05}"));
        let mut input = match tokio::fs::File::open(&part).await {
            Ok(file) => file,
            Err(_) => {
                let _ = tokio::fs::remove_file(temporary).await;
                // A part that is gone because the upload was finished or aborted by
                // another request is not a bad part: the upload itself is gone.
                return Err(Box::new(if std::fs::metadata(staging).is_err() {
                    error_handled(
                        StatusCode::NOT_FOUND,
                        "NoSuchUpload",
                        "the upload is finished",
                    )
                } else {
                    error_handled(
                        StatusCode::BAD_REQUEST,
                        "InvalidPart",
                        "a listed part was never uploaded",
                    )
                }));
            }
        };
        let mut buffer = vec![0_u8; 1024 * 1024];
        loop {
            let count = match tokio::io::AsyncReadExt::read(&mut input, &mut buffer).await {
                Ok(0) => break,
                Ok(count) => count,
                Err(error) => {
                    let _ = tokio::fs::remove_file(temporary).await;
                    return Err(Box::new(io_error_handled(&error)));
                }
            };
            if let Err(error) = output.write_all(&buffer[..count]).await {
                let _ = tokio::fs::remove_file(temporary).await;
                return Err(Box::new(io_error_handled(&error)));
            }
            tag.update(&buffer[..count]);
            total += count as u64;
        }
    }
    if let Err(error) = output.sync_all().await {
        let _ = tokio::fs::remove_file(temporary).await;
        return Err(Box::new(io_error_handled(&error)));
    }
    Ok((total, tag.finish()))
}

/// A name no other in-flight upload will pick.
fn next_temporary_name() -> String {
    use std::sync::atomic::AtomicU64;
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let ticket = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    // Monotonic since process start, which with the counter is enough to separate
    // two uploads that begin in the same tick.
    let nanos = fastant::Instant::now().elapsed().as_nanos();
    format!("{}-{nanos}-{ticket}", std::process::id())
}

/// A tag for an object the server did not write, derived from a sample of its contents
/// and its metadata rather than from the whole file.
///
/// Hashing a fixture in full costs a full read before the first request can be
/// answered: a suffix range of sixty-four kilobytes on a sixteen-gigabyte file once took
/// fifty-one seconds and the client gave up. Two small reads and the file's own length
/// and modification time tell one version of a fixture from another, which is all a
/// caller deciding whether to re-read needs. Objects written through the server always
/// carry an exact content tag.
fn tag_of_path(path: &std::path::Path, metadata: &std::fs::Metadata) -> String {
    use std::io::Read as _;
    use std::io::Seek as _;

    const SAMPLE: u64 = 64 * 1024;
    let mut tag = ContentTag::new();
    tag.update(&metadata.len().to_le_bytes());
    if let Some(modified) = metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
    {
        tag.update(&modified.as_nanos().to_le_bytes());
    }
    let Ok(mut file) = std::fs::File::open(path) else {
        return String::new();
    };
    let mut buffer = vec![0_u8; SAMPLE as usize];
    if let Ok(count) = file.read(&mut buffer) {
        tag.update(&buffer[..count]);
    }
    // The tail catches an edit that leaves the beginning and the length alone.
    let len = metadata.len();
    if len > 2 * SAMPLE {
        if file.seek(std::io::SeekFrom::End(-(SAMPLE as i64))).is_ok() {
            if let Ok(count) = file.read(&mut buffer) {
                tag.update(&buffer[..count]);
            }
        }
    }
    tag.finish()
}

/// Streams `len` bytes of `file` as a response body, reading one chunk at a time so a
/// whole-object read of a large file is never buffered, and pacing the chunks when a
/// rate limit is set so the first byte is not delayed by the whole transfer.
///
/// The rate is **per request**: two concurrent transfers each get the full rate, which
/// a caller comparing engines records as `bandwidth-scope=request`.
fn stream_file(
    file: tokio::fs::File,
    len: usize,
    bytes_per_second: u64,
    accounting: Arc<BodyAccounting>,
) -> ResBody {
    FileBody {
        file: Some(file),
        remaining: len,
        bytes_per_second,
        pending: None,
        accounting,
    }
    .boxed_unsync()
}

type ChunkFuture = std::pin::Pin<
    Box<
        dyn std::future::Future<Output = (tokio::fs::File, Result<Bytes, std::io::Error>)>
            + Send
            + 'static,
    >,
>;

/// A body that reads the next chunk of a file each time it is polled.
struct FileBody {
    file: Option<tokio::fs::File>,
    remaining: usize,
    bytes_per_second: u64,
    pending: Option<ChunkFuture>,
    accounting: Arc<BodyAccounting>,
}

impl hyper::body::Body for FileBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Bytes>, std::io::Error>>> {
        use tokio::io::AsyncReadExt;

        // Each chunk costs one blocking-pool hop, so the chunk is large enough to keep the
        // read overhead in the noise: see the throughput note in the README.
        const CHUNK: usize = 4 * 1024 * 1024;
        loop {
            if let Some(pending) = self.pending.take() {
                let mut pending = pending;
                match pending.as_mut().poll(cx) {
                    std::task::Poll::Ready((file, result)) => {
                        self.file = Some(file);
                        match result {
                            Ok(bytes) => {
                                self.remaining = self.remaining.saturating_sub(bytes.len());
                                return std::task::Poll::Ready(Some(Ok(hyper::body::Frame::data(
                                    bytes,
                                ))));
                            }
                            Err(error) => {
                                self.accounting.finish();
                                return std::task::Poll::Ready(Some(Err(error)));
                            }
                        }
                    }
                    std::task::Poll::Pending => {
                        self.pending = Some(pending);
                        return std::task::Poll::Pending;
                    }
                }
            }
            if self.remaining == 0 {
                self.accounting.finish();
                return std::task::Poll::Ready(None);
            }
            let mut file = self.file.take().expect("file is present between chunks");
            let take = self.remaining.min(CHUNK);
            let rate = self.bytes_per_second;
            let pacing = Arc::clone(&self.accounting);
            self.pending = Some(Box::pin(async move {
                let mut buffer = vec![0_u8; take];
                match file.read_exact(&mut buffer).await {
                    Ok(_) => {
                        if rate > 0 {
                            // The real sleep, not an estimate, is what the caller sees
                            // as injected delay.
                            let wait =
                                std::time::Duration::from_secs_f64(take as f64 / rate as f64);
                            tokio::time::sleep(wait).await;
                            pacing.add_injected(wait);
                        }
                        pacing.add_bytes(take);
                        (file, Ok(Bytes::from(buffer)))
                    }
                    Err(error) => (file, Err(error)),
                }
            }));
        }
    }
}

fn collect<'a>(
    root: &'a std::path::Path,
    dir: &'a std::path::Path,
    prefix: &'a str,
    out: &'a mut Vec<Listed>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        let Ok(mut entries) = tokio::fs::read_dir(dir).await else {
            return;
        };
        while let Ok(Some(entry)) = entries.next_entry().await {
            let path = entry.path();
            if path.is_dir() {
                collect(root, &path, prefix, out).await;
                continue;
            }
            let Ok(relative) = path.strip_prefix(root) else {
                continue;
            };
            let key = relative.to_string_lossy().replace('\\', "/");
            // An upload in progress is a `.tmp-` file beside its target; it is not an
            // object yet and must not appear in a listing.
            if key
                .split('/')
                .any(|part| part.starts_with(".tmp-") || part.starts_with(".multipart-"))
            {
                continue;
            }
            if !key.starts_with(prefix) {
                continue;
            }
            let metadata = entry.metadata().await.ok();
            let size = metadata.as_ref().map(|meta| meta.len()).unwrap_or(0);
            let modified = metadata
                .as_ref()
                .and_then(|meta| meta.modified().ok())
                .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
                .unwrap_or_default();
            out.push(Listed {
                key,
                size,
                modified,
            });
        }
    })
}

fn parse_query(query: &str) -> BTreeMap<String, String> {
    let mut params = BTreeMap::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        params.insert(percent_decode(key), percent_decode(value));
    }
    params
}

/// The outcome of a `Range` header: RFC 7233 ignores a syntactically invalid one but
/// answers 416 when a valid one cannot be satisfied.
#[derive(Debug, PartialEq, Eq)]
enum RangeOutcome {
    Ignore,
    Satisfiable(u64, u64),
    Unsatisfiable,
}

/// `bytes=start-end`, `bytes=start-` and suffix `bytes=-n`, clamped to the object.
fn parse_range(value: &str, length: u64) -> RangeOutcome {
    let Some(spec) = value.strip_prefix("bytes=") else {
        return RangeOutcome::Ignore;
    };
    let Some((start, end)) = spec.split_once('-') else {
        return RangeOutcome::Ignore;
    };
    if start.is_empty() {
        let Ok(suffix) = end.parse::<u64>() else {
            return RangeOutcome::Ignore;
        };
        if suffix == 0 {
            return RangeOutcome::Unsatisfiable;
        }
        return RangeOutcome::Satisfiable(length.saturating_sub(suffix), length);
    }
    let Ok(start) = start.parse::<u64>() else {
        return RangeOutcome::Ignore;
    };
    if start >= length {
        return RangeOutcome::Unsatisfiable;
    }
    let end = if end.is_empty() {
        length
    } else {
        match end.parse::<u64>() {
            Ok(end) => (end + 1).min(length),
            Err(_) => return RangeOutcome::Ignore,
        }
    };
    RangeOutcome::Satisfiable(start, end.max(start))
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).ok();
            if let Some(byte) = hex.and_then(|hex| u8::from_str_radix(hex, 16).ok()) {
                out.push(byte);
                index += 3;
                continue;
            }
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn error_handled(status: StatusCode, code: &str, message: &str) -> Handled {
    let response = error_response(status, code, message);
    // An error body is still transferred bytes; nothing is advertised beyond it.
    let length = response
        .headers()
        .get(hyper::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    Handled::plain(response, length, length)
}

/// Reports a file-system failure the way a storage service would.
fn io_error_handled(error: &std::io::Error) -> Handled {
    let status = match error.kind() {
        std::io::ErrorKind::NotFound => StatusCode::NOT_FOUND,
        std::io::ErrorKind::PermissionDenied => StatusCode::FORBIDDEN,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    let message = error.to_string();
    error_handled(status, "IoError", &message)
}

fn error_response(status: StatusCode, code: &str, message: &str) -> Response<ResBody> {
    let body = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code><Message>{message}</Message></Error>"
    );
    Response::builder()
        .status(status)
        .header(hyper::header::CONTENT_TYPE, "application/xml")
        .header(hyper::header::CONTENT_LENGTH, body.len())
        .body(full(Bytes::from(body)))
        .expect("valid response")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_cover_prefix_suffix_and_whole_object() {
        use RangeOutcome::Ignore;
        use RangeOutcome::Satisfiable;
        use RangeOutcome::Unsatisfiable;
        assert_eq!(parse_range("bytes=0-9", 100), Satisfiable(0, 10));
        assert_eq!(parse_range("bytes=90-", 100), Satisfiable(90, 100));
        assert_eq!(parse_range("bytes=-10", 100), Satisfiable(90, 100));
        assert_eq!(parse_range("bytes=0-1000", 100), Satisfiable(0, 100));
        // A valid range beyond the object is unsatisfiable, which answers 416.
        assert_eq!(parse_range("bytes=200-300", 100), Unsatisfiable);
        assert_eq!(parse_range("bytes=-0", 100), Unsatisfiable);
        // A malformed or absent range is ignored, as a real store does.
        assert_eq!(parse_range("items=0-9", 100), Ignore);
        assert_eq!(parse_range("bytes=abc-", 100), Ignore);
    }

    #[test]
    fn percent_decoding_keeps_slashes_and_decodes_escapes() {
        assert_eq!(
            percent_decode("data/one%20file.parquet"),
            "data/one file.parquet"
        );
        assert_eq!(percent_decode("a%2Fb"), "a/b");
    }
}

#[cfg(test)]
mod serve_tests {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    use super::*;

    /// A tiny HTTP/1.1 client: these tests only need request lines, a few headers and
    /// a body read to EOF.
    struct Reply {
        status: u16,
        headers: BTreeMap<String, String>,
        body: Vec<u8>,
    }

    async fn request(endpoint: &str, method: &str, path: &str, headers: &[(&str, &str)]) -> Reply {
        let address = endpoint.trim_start_matches("http://");
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let mut head =
            format!("{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n");
        for (name, value) in headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str("\r\n");
        stream.write_all(head.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        // A client that reads to EOF; a truncated body would also end here.
        let _ = stream.read_to_end(&mut raw).await;
        let split = raw
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .map(|index| index + 4)
            .unwrap_or(raw.len());
        let head_text = String::from_utf8_lossy(&raw[..split]).into_owned();
        let mut lines = head_text.split("\r\n");
        let status = lines
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse().ok())
            .unwrap_or(0);
        let mut map = BTreeMap::new();
        for line in lines {
            if let Some((name, value)) = line.split_once(':') {
                map.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
            }
        }
        Reply {
            status,
            headers: map,
            body: raw[split..].to_vec(),
        }
    }

    async fn start(root: &std::path::Path, faults: ReadFaults) -> (String, Arc<Stats>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let stats = Arc::new(Stats::new());
        let config = Config {
            bucket: "goose".into(),
            root: root.to_path_buf(),
            faults,
            // Small parts are the point of a test; the size rule is exercised on its own.
            min_part_size: 0,
        };
        let stats_clone = Arc::clone(&stats);
        tokio::spawn(async move { serve(config, listener, stats_clone).await });
        (format!("http://{address}"), stats)
    }

    async fn request_with_body(
        endpoint: &str,
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> Reply {
        let address = endpoint.trim_start_matches("http://");
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let mut head = format!(
            "{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nContent-Length: {}\r\n",
            body.len()
        );
        for (name, value) in headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str("\r\n");
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.write_all(body).await.unwrap();
        let mut raw = Vec::new();
        let _ = stream.read_to_end(&mut raw).await;
        let split = raw
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .map(|index| index + 4)
            .unwrap_or(raw.len());
        let head_text = String::from_utf8_lossy(&raw[..split]).into_owned();
        let status = head_text
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse().ok())
            .unwrap();
        let mut parsed = BTreeMap::new();
        for line in head_text.lines().skip(1) {
            if let Some((name, value)) = line.split_once(':') {
                parsed.insert(name.trim().to_lowercase(), value.trim().to_owned());
            }
        }
        Reply {
            status,
            headers: parsed,
            body: raw[split..].to_vec(),
        }
    }

    async fn write_file(root: &std::path::Path, name: &str, bytes: &[u8]) {
        let path = root.join(name);
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(path, bytes).await.unwrap();
    }

    #[tokio::test]
    async fn serves_ranges_listing_and_stats() {
        let dir = tempfile::tempdir().unwrap();
        let payload: Vec<u8> = (0..1000_u32).map(|value| value as u8).collect();
        write_file(dir.path(), "data/one.parquet", &payload).await;
        write_file(dir.path(), "data/two.parquet", b"second").await;
        let (endpoint, stats) = start(dir.path(), ReadFaults::default()).await;

        // A suffix range comes back as 206 with the object length.
        let reply = request(
            &endpoint,
            "GET",
            "/goose/data/one.parquet",
            &[("Range", "bytes=-10")],
        )
        .await;
        assert_eq!(reply.status, 206);
        assert_eq!(reply.headers["content-range"], "bytes 990-999/1000");
        assert_eq!(reply.body.len(), 10);

        // HEAD reports the size without a body.
        let reply = request(&endpoint, "HEAD", "/goose/data/one.parquet", &[]).await;
        assert_eq!(reply.status, 200);
        assert_eq!(reply.headers["content-length"], "1000");
        assert!(reply.body.is_empty());

        // Listing carries both keys under the requested prefix.
        let reply = request(&endpoint, "GET", "/goose?list-type=2&prefix=data/", &[]).await;
        let listing = String::from_utf8_lossy(&reply.body).into_owned();
        assert!(listing.contains("<Key>data/one.parquet</Key>"), "{listing}");
        assert!(listing.contains("<Key>data/two.parquet</Key>"), "{listing}");

        // A missing key is a 404, and the stats separate the request kinds.
        let reply = request(&endpoint, "GET", "/goose/data/missing.parquet", &[]).await;
        assert_eq!(reply.status, 404);
        let snapshot = stats.snapshot(None);
        // One whole-object GET (the 404), one ranged GET, one HEAD, one listing; the
        // statistics lookup itself is not counted.
        assert_eq!(snapshot["by_request_type"]["get"]["requests"], 1);
        assert_eq!(snapshot["by_request_type"]["range"]["requests"], 1);
        assert_eq!(snapshot["by_request_type"]["range"]["body_bytes"], 10);
        assert_eq!(
            snapshot["by_request_type"]["range"]["content_length_bytes"],
            10
        );
        assert_eq!(snapshot["by_request_type"]["head"]["requests"], 1);
        // A HEAD transfers nothing; its advertised size is recorded separately.
        assert_eq!(snapshot["by_request_type"]["head"]["body_bytes"], 0);
        assert_eq!(
            snapshot["by_request_type"]["head"]["content_length_bytes"],
            1000
        );
        assert_eq!(snapshot["by_request_type"]["list"]["requests"], 1);
        // The prefix selector sums the keys under it.
        let keys = stats.snapshot(Some("data"));
        assert_eq!(keys["by_prefix"]["requests"], 3);
        // The range's 10 bytes, no HEAD body, and the 404 error document; the selector
        // sums only the keys under it.
        let body_bytes = keys["by_prefix"]["body_bytes"].as_u64().unwrap();
        assert!(
            body_bytes >= 10,
            "the range's bytes must be included, saw {body_bytes}"
        );
        assert_eq!(
            keys["by_request_type"]["head"]["body_bytes"], 0,
            "a HEAD contributes no transferred bytes to the selected keys"
        );
        assert_eq!(keys["by_request_type"]["head"]["requests"], 1);
        assert_eq!(stats.snapshot(Some("nothing"))["by_prefix"]["requests"], 0);
    }

    #[tokio::test]
    async fn writes_read_back_and_deletes() {
        let dir = tempfile::tempdir().unwrap();
        let (endpoint, stats) = start(dir.path(), ReadFaults::default()).await;

        let reply = request_with_body(
            &endpoint,
            "PUT",
            "/goose/runs/one/data.parquet",
            &[],
            b"payload",
        )
        .await;
        assert_eq!(reply.status, 200);
        assert!(reply.headers.contains_key("etag"));

        let read = request(&endpoint, "GET", "/goose/runs/one/data.parquet", &[]).await;
        assert_eq!(read.status, 200);
        assert_eq!(read.body, b"payload");
        assert!(
            !dir.path()
                .join("runs/one")
                .join(".tmp-placeholder")
                .exists(),
            "no temporary file is left behind"
        );
        let leftovers: Vec<_> = std::fs::read_dir(dir.path().join("runs/one"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(leftovers.len(), 1, "only the object remains: {leftovers:?}");

        let deleted = request(&endpoint, "DELETE", "/goose/runs/one/data.parquet", &[]).await;
        assert_eq!(deleted.status, 204);
        let gone = request(&endpoint, "GET", "/goose/runs/one/data.parquet", &[]).await;
        assert_eq!(gone.status, 404);
        // Deleting what is not there still succeeds, so a retry is not an error.
        let again = request(&endpoint, "DELETE", "/goose/runs/one/data.parquet", &[]).await;
        assert_eq!(again.status, 204);

        let totals = &stats.snapshot(Some("runs/one"))["by_request_type"];
        assert_eq!(totals["put"]["requests"], 1);
        assert_eq!(totals["delete"]["requests"], 2);
    }

    #[tokio::test]
    async fn a_conditional_write_answers_412_when_the_object_changed() {
        let dir = tempfile::tempdir().unwrap();
        let (endpoint, stats) = start(dir.path(), ReadFaults::default()).await;

        // `If-None-Match: *` creates only when nothing is there.
        let created = request_with_body(
            &endpoint,
            "PUT",
            "/goose/table/metadata.json",
            &[("If-None-Match", "*")],
            b"first",
        )
        .await;
        assert_eq!(created.status, 200);
        let etag = created.headers["etag"].clone();
        let duplicate = request_with_body(
            &endpoint,
            "PUT",
            "/goose/table/metadata.json",
            &[("If-None-Match", "*")],
            b"second",
        )
        .await;
        assert_eq!(duplicate.status, 412);
        let read = request(&endpoint, "GET", "/goose/table/metadata.json", &[]).await;
        assert_eq!(
            read.body, b"first",
            "the loser must not overwrite the winner"
        );

        // `If-Match` replaces only when the caller saw the current state.
        let stale = request_with_body(
            &endpoint,
            "PUT",
            "/goose/table/metadata.json",
            &[("If-Match", "\"stale-tag\"")],
            b"third",
        )
        .await;
        assert_eq!(stale.status, 412);
        let replacing = request_with_body(
            &endpoint,
            "PUT",
            "/goose/table/metadata.json",
            &[("If-Match", &etag)],
            b"fourth",
        )
        .await;
        assert_eq!(replacing.status, 200);
        let read = request(&endpoint, "GET", "/goose/table/metadata.json", &[]).await;
        assert_eq!(read.body, b"fourth");

        let totals = &stats.snapshot(Some("table/metadata.json"))["by_request_type"];
        assert_eq!(totals["put_conditional"]["requests"], 2);
        assert_eq!(totals["put_rejected"]["requests"], 2);
    }

    #[tokio::test]
    async fn concurrent_conditional_writes_have_one_winner() {
        let dir = tempfile::tempdir().unwrap();
        let (endpoint, stats) = start(dir.path(), ReadFaults::default()).await;

        // Both requests want to create the same key with `If-None-Match: *`; exactly one
        // may win, whichever order they run in.
        let first = request_with_body(
            &endpoint,
            "PUT",
            "/goose/race/metadata.json",
            &[("If-None-Match", "*")],
            b"one",
        );
        let second = request_with_body(
            &endpoint,
            "PUT",
            "/goose/race/metadata.json",
            &[("If-None-Match", "*")],
            b"two",
        );
        let (first, second) = tokio::join!(first, second);
        let statuses = [first.status, second.status];
        assert!(
            statuses.contains(&200),
            "one write must succeed, saw {statuses:?}"
        );
        assert_eq!(
            statuses.iter().filter(|status| **status == 412).count(),
            1,
            "and exactly one must lose, saw {statuses:?}"
        );
        let stored = std::fs::read(dir.path().join("race/metadata.json")).unwrap();
        let winner = if first.status == 200 {
            b"one".to_vec()
        } else {
            b"two".to_vec()
        };
        assert_eq!(stored, winner, "the object holds the winner's bytes");
        let totals = &stats.snapshot(Some("race/metadata.json"))["by_request_type"];
        assert_eq!(totals["put_conditional"]["requests"], 1);
        assert_eq!(totals["put_rejected"]["requests"], 1);
    }

    #[tokio::test]
    async fn a_streamed_body_is_accounted_when_it_finishes() {
        let dir = tempfile::tempdir().unwrap();
        // 512 KiB at 512 KiB/s: the pacing is about one second and the transfer is real.
        let payload = vec![3_u8; 512 * 1024];
        write_file(dir.path(), "data/big.parquet", &payload).await;
        let faults = ReadFaults {
            bytes_per_second: 512 * 1024,
            ..Default::default()
        };
        let (endpoint, stats) = start(dir.path(), faults).await;
        let reply = request(&endpoint, "GET", "/goose/data/big.parquet", &[]).await;
        assert_eq!(reply.body.len(), payload.len());
        // The body records itself when it ends, so give the drop a moment to run.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let entry = &stats.snapshot(Some("data"))["by_prefix"];
        assert_eq!(entry["body_bytes"], payload.len() as u64);
        let processing = entry["server_elapsed_us_total"].as_u64().unwrap();
        let injected = entry["injected_us_total"].as_u64().unwrap();
        // Real read and send time is measured, not just the header creation.
        assert!(
            processing > 0,
            "processing must include the streamed transfer"
        );
        // The injected part is the pacing: about length over rate, one second.
        assert!(
            (800_000..1_400_000).contains(&injected),
            "pacing should be about one second, saw {injected} us"
        );
    }

    fn upload_id_in(body: &[u8]) -> String {
        let text = String::from_utf8_lossy(body).into_owned();
        let start = text.find("<UploadId>").expect("an upload id") + "<UploadId>".len();
        let end = text.find("</UploadId>").expect("a closing tag");
        text[start..end].to_owned()
    }

    async fn initiate(endpoint: &str, key: &str) -> String {
        let reply =
            request_with_body(endpoint, "POST", &format!("/goose/{key}?uploads"), &[], b"").await;
        assert_eq!(reply.status, 200, "initiating an upload");
        upload_id_in(&reply.body)
    }

    fn completion_body(parts: &[(u32, String)]) -> Vec<u8> {
        let mut body = String::from("<CompleteMultipartUpload>");
        for (number, tag) in parts {
            body.push_str(&format!(
                "<Part><PartNumber>{number}</PartNumber><ETag>{tag}</ETag></Part>"
            ));
        }
        body.push_str("</CompleteMultipartUpload>");
        body.into_bytes()
    }

    #[tokio::test]
    async fn a_listing_is_paged_with_a_continuation_token() {
        let dir = tempfile::tempdir().unwrap();
        for number in 0..5 {
            write_file(dir.path(), &format!("runs/p/seg-{number}"), b"data").await;
        }
        let (endpoint, _stats) = start(dir.path(), ReadFaults::default()).await;

        let first = request(
            &endpoint,
            "GET",
            "/goose?list-type=2&prefix=runs/p/&max-keys=2",
            &[],
        )
        .await;
        let body = String::from_utf8_lossy(&first.body).into_owned();
        assert!(body.contains("<IsTruncated>true</IsTruncated>"), "{body}");
        assert!(body.contains("seg-0") && body.contains("seg-1"), "{body}");
        assert!(!body.contains("seg-2"), "only the first page is returned");
        let token = body
            .split("<NextContinuationToken>")
            .nth(1)
            .and_then(|rest| rest.split("</NextContinuationToken>").next())
            .expect("a continuation token")
            .to_owned();
        assert_eq!(token, "runs/p/seg-1");

        // The next page continues after the token, and the last page ends the listing.
        let mut seen = vec!["runs/p/seg-0".to_owned(), "runs/p/seg-1".to_owned()];
        let mut token = token;
        loop {
            let reply = request(
                &endpoint,
                "GET",
                &format!("/goose?list-type=2&prefix=runs/p/&max-keys=2&continuation-token={token}"),
                &[],
            )
            .await;
            let body = String::from_utf8_lossy(&reply.body).into_owned();
            for part in body.split("<Key>").skip(1) {
                seen.push(part.split("</Key>").next().unwrap().to_owned());
            }
            if !body.contains("<IsTruncated>true</IsTruncated>") {
                break;
            }
            token = body
                .split("<NextContinuationToken>")
                .nth(1)
                .and_then(|rest| rest.split("</NextContinuationToken>").next())
                .expect("a continuation token")
                .to_owned();
        }
        assert_eq!(seen.len(), 5, "every key is seen exactly once: {seen:?}");
    }

    #[tokio::test]
    async fn a_batch_delete_removes_every_named_key() {
        let dir = tempfile::tempdir().unwrap();
        let (endpoint, stats) = start(dir.path(), ReadFaults::default()).await;
        for name in ["runs/a/seg-1", "runs/a/seg-2", "runs/a/keep"] {
            write_file(dir.path(), name, b"data").await;
        }

        // A key that is already gone is not an error, and Quiet omits the acknowledgements.
        let body = b"<Delete><Object><Key>runs/a/seg-1</Key></Object>\
                     <Object><Key>runs/a/seg-2</Key></Object>\
                     <Object><Key>runs/a/never-there</Key></Object></Delete>";
        let reply = request_with_body(&endpoint, "POST", "/goose/?delete", &[], body).await;
        assert_eq!(reply.status, 200);
        let response = String::from_utf8_lossy(&reply.body).into_owned();
        assert!(response.contains("<Key>runs/a/seg-1</Key>"), "{response}");
        assert!(
            response.contains("<Key>runs/a/never-there</Key>"),
            "{response}"
        );

        assert!(std::fs::metadata(dir.path().join("runs/a/seg-1")).is_err());
        assert!(std::fs::metadata(dir.path().join("runs/a/seg-2")).is_err());
        assert!(
            std::fs::metadata(dir.path().join("runs/a/keep")).is_ok(),
            "a key that was not named stays"
        );
        let totals = &stats.snapshot(None)["by_request_type"];
        assert_eq!(totals["delete_batch"]["requests"], 1);
        assert_eq!(totals["delete_batch"]["deleted_objects"], 2);

        // Quiet keeps the response short, which a caller tidying thousands of objects wants.
        write_file(dir.path(), "runs/a/seg-3", b"data").await;
        let quiet = b"<Delete><Quiet>true</Quiet><Object><Key>runs/a/seg-3</Key></Object></Delete>";
        let reply = request_with_body(&endpoint, "POST", "/goose/?delete", &[], quiet).await;
        assert_eq!(reply.status, 200);
        assert!(!String::from_utf8_lossy(&reply.body).contains("<Deleted>"));
        assert!(std::fs::metadata(dir.path().join("runs/a/seg-3")).is_err());

        // A body that names nothing is refused rather than answered as success.
        let empty = request_with_body(&endpoint, "POST", "/goose/?delete", &[], b"<Delete/>").await;
        assert_eq!(empty.status, 400);
    }

    #[tokio::test]
    async fn a_listing_reports_modification_times_and_tags() {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "runs/b/one.parquet", b"payload").await;
        let (endpoint, _stats) = start(dir.path(), ReadFaults::default()).await;

        // A client that deserialises a listing insists on these fields.
        let listing = request(&endpoint, "GET", "/goose?list-type=2&prefix=runs/", &[]).await;
        let body = String::from_utf8_lossy(&listing.body).into_owned();
        assert!(body.contains("<LastModified>"), "{body}");
        assert!(body.contains("<ETag>"), "{body}");
        assert!(
            body.contains("<StorageClass>STANDARD</StorageClass>"),
            "{body}"
        );
        assert!(body.contains("<Size>7</Size>"), "{body}");
    }

    #[tokio::test]
    async fn a_multipart_upload_assembles_in_order_and_publishes_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let (endpoint, stats) = start(dir.path(), ReadFaults::default()).await;

        let upload = initiate(&endpoint, "runs/multi/data.parquet").await;
        let mut uploaded: Vec<(u32, String)> = Vec::new();
        for (number, bytes) in [
            (1_u32, b"first-".to_vec()),
            (2, b"second-".to_vec()),
            (3, b"third".to_vec()),
        ] {
            let reply = request_with_body(
                &endpoint,
                "PUT",
                &format!("/goose/runs/multi/data.parquet?partNumber={number}&uploadId={upload}"),
                &[],
                &bytes,
            )
            .await;
            assert_eq!(reply.status, 200, "part {number}");
            uploaded.push((number, reply.headers["etag"].clone()));
        }

        // Parts are visible while the upload is open, but the object is not.
        let listed = request(
            &endpoint,
            "GET",
            &format!("/goose/runs/multi/data.parquet?uploadId={upload}"),
            &[],
        )
        .await;
        let listing = String::from_utf8_lossy(&listed.body).into_owned();
        assert!(listing.contains("<PartNumber>3</PartNumber>"), "{listing}");
        assert_eq!(
            request(&endpoint, "GET", "/goose/runs/multi/data.parquet", &[])
                .await
                .status,
            404,
            "nothing is visible before the upload is completed"
        );

        let completed = request_with_body(
            &endpoint,
            "POST",
            &format!("/goose/runs/multi/data.parquet?uploadId={upload}"),
            &[],
            &completion_body(&uploaded),
        )
        .await;
        assert_eq!(completed.status, 200);
        let read = request(&endpoint, "GET", "/goose/runs/multi/data.parquet", &[]).await;
        assert_eq!(read.body, b"first-second-third");
        let from_completion = String::from_utf8_lossy(&completed.body).into_owned();
        assert!(
            from_completion.contains(&read.headers["etag"]),
            "the completion reports the tag the object now has"
        );
        // Nothing of the staging area is left, and the object is listed normally.
        let staging: Vec<_> = std::fs::read_dir(dir.path().join("runs/multi"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(staging, vec!["data.parquet"], "only the object remains");

        let totals = &stats.snapshot(Some("runs/multi"))["by_request_type"];
        assert_eq!(totals["multipart_init"]["requests"], 1);
        assert_eq!(totals["upload_part"]["requests"], 3);
        assert_eq!(totals["upload_part"]["body_bytes"], 18);
        assert_eq!(totals["multipart_complete"]["requests"], 1);
    }

    #[tokio::test]
    async fn a_completion_is_checked_against_what_was_received() {
        let dir = tempfile::tempdir().unwrap();
        // The size rule is measured on its own below; here small parts are allowed.
        let (endpoint, _stats) = start(dir.path(), ReadFaults::default()).await;

        let upload = initiate(&endpoint, "check/data.parquet").await;
        let first = request_with_body(
            &endpoint,
            "PUT",
            &format!("/goose/check/data.parquet?partNumber=1&uploadId={upload}"),
            &[],
            b"0123456789",
        )
        .await;
        let second = request_with_body(
            &endpoint,
            "PUT",
            &format!("/goose/check/data.parquet?partNumber=2&uploadId={upload}"),
            &[],
            b"abcdefghij",
        )
        .await;
        let good = vec![
            (1_u32, first.headers["etag"].clone()),
            (2, second.headers["etag"].clone()),
        ];
        let target = format!("/goose/check/data.parquet?uploadId={upload}");

        // A stale tag for a part that was re-uploaded is refused.
        let stale = vec![(1_u32, String::from("\"stale\"")), (2, good[1].1.clone())];
        let reply =
            request_with_body(&endpoint, "POST", &target, &[], &completion_body(&stale)).await;
        assert_eq!(reply.status, 400);
        assert!(String::from_utf8_lossy(&reply.body).contains("InvalidPart"));

        // Parts out of order, and a repeated part, are both refused.
        let unordered = vec![(2_u32, good[1].1.clone()), (1, good[0].1.clone())];
        let reply = request_with_body(
            &endpoint,
            "POST",
            &target,
            &[],
            &completion_body(&unordered),
        )
        .await;
        assert!(String::from_utf8_lossy(&reply.body).contains("InvalidPartOrder"));
        let repeated = vec![(1_u32, good[0].1.clone()), (1, good[0].1.clone())];
        let reply =
            request_with_body(&endpoint, "POST", &target, &[], &completion_body(&repeated)).await;
        assert!(String::from_utf8_lossy(&reply.body).contains("InvalidPartOrder"));

        // A body that is not a completion request at all, and an empty list.
        let reply = request_with_body(&endpoint, "POST", &target, &[], b"not xml").await;
        assert!(String::from_utf8_lossy(&reply.body).contains("MalformedXML"));
        let empty = b"<CompleteMultipartUpload></CompleteMultipartUpload>";
        let reply = request_with_body(&endpoint, "POST", &target, &[], empty).await;
        assert!(String::from_utf8_lossy(&reply.body).contains("MalformedXML"));
        assert!(
            request(&endpoint, "GET", "/goose/check/data.parquet", &[])
                .await
                .status
                == 404,
            "a refused completion must not publish anything"
        );

        // The correct list completes, and the object is the two parts in order.
        let reply =
            request_with_body(&endpoint, "POST", &target, &[], &completion_body(&good)).await;
        assert_eq!(reply.status, 200);
        let read = request(&endpoint, "GET", "/goose/check/data.parquet", &[]).await;
        assert_eq!(read.body, b"0123456789abcdefghij");
    }

    #[tokio::test]
    async fn a_part_below_the_minimum_size_is_refused_before_publishing() {
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let stats = Arc::new(Stats::new());
        let config = Config {
            bucket: "goose".into(),
            root: dir.path().to_path_buf(),
            faults: ReadFaults::default(),
            min_part_size: 8,
        };
        let stats_clone = Arc::clone(&stats);
        tokio::spawn(async move { serve(config, listener, stats_clone).await });
        let endpoint = format!("http://{address}");

        let upload = initiate(&endpoint, "small/data.parquet").await;
        let first = request_with_body(
            &endpoint,
            "PUT",
            &format!("/goose/small/data.parquet?partNumber=1&uploadId={upload}"),
            &[],
            b"short",
        )
        .await;
        let second = request_with_body(
            &endpoint,
            "PUT",
            &format!("/goose/small/data.parquet?partNumber=2&uploadId={upload}"),
            &[],
            b"last",
        )
        .await;
        let parts = vec![
            (1_u32, first.headers["etag"].clone()),
            (2, second.headers["etag"].clone()),
        ];
        let reply = request_with_body(
            &endpoint,
            "POST",
            &format!("/goose/small/data.parquet?uploadId={upload}"),
            &[],
            &completion_body(&parts),
        )
        .await;
        assert!(String::from_utf8_lossy(&reply.body).contains("EntityTooSmall"));

        // The last part may be small: only the others have a minimum.
        let last_only = vec![(2_u32, parts[1].1.clone())];
        let reply = request_with_body(
            &endpoint,
            "POST",
            &format!("/goose/small/data.parquet?uploadId={upload}"),
            &[],
            &completion_body(&last_only),
        )
        .await;
        assert_eq!(reply.status, 200, "a small final part is allowed");
    }

    #[tokio::test]
    async fn part_numbers_are_range_checked() {
        let dir = tempfile::tempdir().unwrap();
        let (endpoint, _stats) = start(dir.path(), ReadFaults::default()).await;
        let upload = initiate(&endpoint, "range/data.parquet").await;

        for number in [0_u32, 10_001] {
            let reply = request_with_body(
                &endpoint,
                "PUT",
                &format!("/goose/range/data.parquet?partNumber={number}&uploadId={upload}"),
                &[],
                b"payload",
            )
            .await;
            assert_eq!(reply.status, 400, "part {number} is out of range");
        }
    }

    #[tokio::test]
    async fn an_interrupted_completion_is_cleared_at_start() {
        let dir = tempfile::tempdir().unwrap();
        // What a completion killed mid-assembly leaves behind.
        write_file(
            dir.path(),
            "runs/killed/.multipart-7.claimed/parts/00001",
            b"half",
        )
        .await;
        write_file(dir.path(), "runs/killed/.tmp-leftover", b"half").await;
        // An upload that is merely open is not abandoned and must survive.
        write_file(dir.path(), "runs/killed/.multipart-8/parts/00001", b"open").await;

        let (_endpoint, _stats) = start(dir.path(), ReadFaults::default()).await;
        // The server clears what it finds as it starts.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(
            std::fs::metadata(dir.path().join("runs/killed/.multipart-7.claimed")).is_err(),
            "a claimed directory left by a dead request is cleared"
        );
        assert!(
            std::fs::metadata(dir.path().join("runs/killed/.tmp-leftover")).is_err(),
            "so is a temporary file"
        );
        assert!(
            std::fs::metadata(dir.path().join("runs/killed/.multipart-8/parts/00001")).is_ok(),
            "an open upload survives a restart"
        );
    }

    #[tokio::test]
    async fn only_one_completion_of_an_upload_can_succeed() {
        let dir = tempfile::tempdir().unwrap();
        let (endpoint, stats) = start(dir.path(), ReadFaults::default()).await;

        let upload = initiate(&endpoint, "race/multi/data.parquet").await;
        let part = request_with_body(
            &endpoint,
            "PUT",
            &format!("/goose/race/multi/data.parquet?partNumber=1&uploadId={upload}"),
            &[],
            b"payload",
        )
        .await;

        let body = completion_body(&[(1, part.headers["etag"].clone())]);
        let target = format!("/goose/race/multi/data.parquet?uploadId={upload}");
        let first = request_with_body(&endpoint, "POST", &target, &[], &body);
        let second = request_with_body(&endpoint, "POST", &target, &[], &body);
        let (first, second) = tokio::join!(first, second);
        let statuses = [first.status, second.status];
        assert_eq!(
            statuses.iter().filter(|status| **status == 200).count(),
            1,
            "exactly one completion may succeed, saw {statuses:?}"
        );
        assert_eq!(
            statuses.iter().filter(|status| **status == 404).count(),
            1,
            "the other must report that the upload is gone, saw {statuses:?}"
        );
        let read = request(&endpoint, "GET", "/goose/race/multi/data.parquet", &[]).await;
        assert_eq!(read.body, b"payload");
        let _ = stats;
    }

    #[tokio::test]
    async fn an_aborted_upload_leaves_nothing_behind() {
        let dir = tempfile::tempdir().unwrap();
        let (endpoint, stats) = start(dir.path(), ReadFaults::default()).await;

        let upload = initiate(&endpoint, "runs/abort/data.parquet").await;
        request_with_body(
            &endpoint,
            "PUT",
            &format!("/goose/runs/abort/data.parquet?partNumber=1&uploadId={upload}"),
            &[],
            b"discarded",
        )
        .await;
        let aborted = request(
            &endpoint,
            "DELETE",
            &format!("/goose/runs/abort/data.parquet?uploadId={upload}"),
            &[],
        )
        .await;
        assert_eq!(aborted.status, 204);
        assert_eq!(
            request(&endpoint, "GET", "/goose/runs/abort/data.parquet", &[])
                .await
                .status,
            404
        );
        let leftovers: Vec<_> = std::fs::read_dir(dir.path().join("runs/abort"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert!(
            leftovers.is_empty(),
            "an abort leaves nothing: {leftovers:?}"
        );
        let totals = &stats.snapshot(Some("runs/abort"))["by_request_type"];
        assert_eq!(totals["multipart_abort"]["requests"], 1);

        // Completing an aborted upload is refused rather than creating an empty object.
        let completed = request_with_body(
            &endpoint,
            "POST",
            &format!("/goose/runs/abort/data.parquet?uploadId={upload}"),
            &[],
            &completion_body(&[(1, String::from("\"irrelevant\""))]),
        )
        .await;
        assert_eq!(
            completed.status, 404,
            "an aborted upload cannot be completed"
        );
    }

    #[tokio::test]
    async fn a_listing_hides_an_open_upload() {
        let dir = tempfile::tempdir().unwrap();
        let (endpoint, _stats) = start(dir.path(), ReadFaults::default()).await;

        let upload = initiate(&endpoint, "runs/open/data.parquet").await;
        request_with_body(
            &endpoint,
            "PUT",
            &format!("/goose/runs/open/data.parquet?partNumber=1&uploadId={upload}"),
            &[],
            b"in-flight",
        )
        .await;
        let listing = request(&endpoint, "GET", "/goose?list-type=2&prefix=runs/", &[]).await;
        let body = String::from_utf8_lossy(&listing.body).into_owned();
        assert!(
            !body.contains(".multipart-"),
            "an open upload must not be listed: {body}"
        );
        assert!(!body.contains("data.parquet"));
    }

    #[tokio::test]
    async fn a_refused_write_still_counts_the_bytes_it_received() {
        let dir = tempfile::tempdir().unwrap();
        let (endpoint, stats) = start(dir.path(), ReadFaults::default()).await;

        // One winner and then a loser, both 32 bytes: the loser's upload really happened,
        // so its bytes belong in the totals.
        let first = request_with_body(
            &endpoint,
            "PUT",
            "/goose/race/meta.json",
            &[("If-None-Match", "*")],
            &[b'a'; 32],
        )
        .await;
        assert_eq!(first.status, 200);
        let loser = request_with_body(
            &endpoint,
            "PUT",
            "/goose/race/meta.json",
            &[("If-None-Match", "*")],
            &[b'b'; 32],
        )
        .await;
        assert_eq!(loser.status, 412);

        let totals = &stats.snapshot(Some("race/meta.json"))["by_request_type"];
        assert_eq!(totals["put_conditional"]["body_bytes"], 32);
        assert_eq!(totals["put_rejected"]["body_bytes"], 32);
    }

    #[tokio::test]
    async fn a_write_rate_limit_is_reported_as_injected_write_time() {
        let dir = tempfile::tempdir().unwrap();
        let faults = ReadFaults {
            write_bytes_per_second: 64 * 1024,
            ..Default::default()
        };
        let (endpoint, stats) = start(dir.path(), faults).await;

        // 128 KiB at 64 KiB/s: about two seconds of pacing, none of it server work.
        let started = fastant::Instant::now();
        let reply = request_with_body(
            &endpoint,
            "PUT",
            "/goose/slow/data.bin",
            &[],
            &[7_u8; 128 * 1024],
        )
        .await;
        let wall = started.elapsed();
        assert_eq!(reply.status, 200);
        assert!(
            wall.as_secs_f64() > 1.5,
            "the upload should have been paced, took {wall:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let totals = &stats.snapshot(Some("slow/data.bin"))["by_request_type"];
        let write_wait = totals["put"]["injected_write_us_total"].as_u64().unwrap();
        let read_wait = totals["put"]["injected_read_us_total"].as_u64().unwrap();
        assert!(
            write_wait > 1_500_000,
            "the pacing should be reported as injected write time, saw {write_wait} us"
        );
        assert_eq!(read_wait, 0, "and not as read time");
    }

    #[tokio::test]
    async fn two_writes_of_one_length_get_different_tags() {
        let dir = tempfile::tempdir().unwrap();
        let (endpoint, _stats) = start(dir.path(), ReadFaults::default()).await;

        // Same length, different content, back to back: a tag derived from length and
        // modification time would not change here, and a stale If-Match would be let in.
        let first = request_with_body(
            &endpoint,
            "PUT",
            "/goose/tbl/meta.json",
            &[],
            b"version-one",
        )
        .await;
        assert_eq!(first.status, 200);
        let first_tag = first.headers["etag"].clone();
        let second = request_with_body(
            &endpoint,
            "PUT",
            "/goose/tbl/meta.json",
            &[],
            b"version-two",
        )
        .await;
        assert_eq!(second.status, 200);
        let second_tag = second.headers["etag"].clone();
        assert_ne!(first_tag, second_tag, "a same-length rewrite must re-tag");

        // The read agrees with the write, and the old tag is refused.
        let read = request(&endpoint, "HEAD", "/goose/tbl/meta.json", &[]).await;
        assert_eq!(read.headers["etag"], second_tag);
        let stale = request_with_body(
            &endpoint,
            "PUT",
            "/goose/tbl/meta.json",
            &[("If-Match", &first_tag)],
            b"version-one",
        )
        .await;
        assert_eq!(stale.status, 412);
    }

    #[tokio::test]
    async fn a_listing_hides_uploads_in_progress() {
        let dir = tempfile::tempdir().unwrap();
        let (endpoint, _stats) = start(dir.path(), ReadFaults::default()).await;
        write_file(dir.path(), "runs/one/data.parquet", b"done").await;
        // An upload in flight, which sits beside its target until it is published.
        write_file(dir.path(), "runs/one/.tmp-in-flight", b"half").await;

        let listing = request(&endpoint, "GET", "/goose?list-type=2&prefix=runs/", &[]).await;
        let body = String::from_utf8_lossy(&listing.body).into_owned();
        assert!(body.contains("runs/one/data.parquet"));
        assert!(
            !body.contains(".tmp-"),
            "a listing must not show an upload in progress: {body}"
        );
    }

    #[tokio::test]
    async fn only_a_wildcard_if_none_match_is_understood() {
        let dir = tempfile::tempdir().unwrap();
        let (endpoint, _stats) = start(dir.path(), ReadFaults::default()).await;

        let refused = request_with_body(
            &endpoint,
            "PUT",
            "/goose/tbl/meta.json",
            &[("If-None-Match", "\"some-tag\"")],
            b"payload",
        )
        .await;
        assert_eq!(
            refused.status, 400,
            "a value other than * must not be read as *"
        );
        assert!(
            std::fs::metadata(dir.path().join("tbl/meta.json")).is_err(),
            "and must not create the object"
        );
    }

    #[tokio::test]
    async fn a_failed_upload_leaves_no_object_behind() {
        let dir = tempfile::tempdir().unwrap();
        let faults = ReadFaults {
            put_fail_after_bytes: 8,
            ..Default::default()
        };
        let (endpoint, _stats) = start(dir.path(), faults).await;

        let reply = request_with_body(
            &endpoint,
            "PUT",
            "/goose/runs/failed/data.parquet",
            &[],
            b"0123456789abcdef",
        )
        .await;
        assert_eq!(reply.status, 500);
        assert!(
            std::fs::metadata(dir.path().join("runs/failed/data.parquet")).is_err(),
            "a failed upload must not publish an object"
        );
        let leftovers: Vec<_> = std::fs::read_dir(dir.path().join("runs/failed"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert!(
            leftovers.is_empty(),
            "and must not leave its temporary file: {leftovers:?}"
        );
    }

    #[tokio::test]
    async fn a_truncated_read_stops_short_of_the_advertised_length() {
        let dir = tempfile::tempdir().unwrap();
        let payload: Vec<u8> = (0..4096_u32).map(|value| value as u8).collect();
        write_file(dir.path(), "data/big.parquet", &payload).await;
        let faults = ReadFaults {
            short_read_bytes: 100,
            ..Default::default()
        };
        let (endpoint, _stats) = start(dir.path(), faults).await;

        let reply = request(&endpoint, "GET", "/goose/data/big.parquet", &[]).await;
        let advertised = reply
            .headers
            .get("content-length")
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap();
        assert_eq!(advertised, payload.len(), "the length is the whole object");
        assert_eq!(
            reply.body.len(),
            100,
            "but the body stops where it was told to"
        );
    }

    #[tokio::test]
    async fn a_client_that_disconnects_mid_body_counts_only_what_it_read() {
        let dir = tempfile::tempdir().unwrap();
        let payload = vec![5_u8; 4 * 1024 * 1024];
        write_file(dir.path(), "data/partial.parquet", &payload).await;
        let faults = ReadFaults {
            bytes_per_second: 4 * 1024 * 1024,
            ..Default::default()
        };
        let (endpoint, stats) = start(dir.path(), faults).await;

        // Read only the first chunk, then hang up.
        let address = endpoint.trim_start_matches("http://").to_owned();
        let mut stream = tokio::net::TcpStream::connect(&address).await.unwrap();
        stream
            .write_all(
                format!("GET /goose/data/partial.parquet HTTP/1.1\r\nHost: {address}\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut buffer = vec![0_u8; 4096];
        let _ = stream.read(&mut buffer).await.unwrap();
        drop(stream);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let entry = &stats.snapshot(Some("data"))["by_prefix"];
        let counted = entry["body_bytes"].as_u64().unwrap();
        assert!(
            counted < payload.len() as u64,
            "a client that stopped early must not be counted as a full transfer, saw {counted}"
        );
    }
}
