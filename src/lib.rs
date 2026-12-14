// Copyright 2026 s1 Developers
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
use http::{HeaderMap, Method, Request, Response, StatusCode, header};
use tokio::net::TcpListener;

mod aws_chunked;
mod copy;
#[cfg(feature = "hyper")]
mod hyper_server;
mod listing;
mod metadata;
#[cfg(not(feature = "hyper"))]
mod native;
pub mod page_cache;
mod profile;
pub mod snapshot;
mod stats;

use listing::ListingPage;
pub use profile::{Overload, StorageProfile};

type Params = BTreeMap<String, String>;
type ReqBody = http_body_util::combinators::UnsyncBoxBody<Bytes, std::io::Error>;

enum ResBody {
    Bytes(Bytes),
    File(FileResponse),
}

struct FileResponse {
    file: std::fs::File,
    offset: u64,
    remaining: u64,
    rate: u64,
    accounting: Arc<BodyAccounting>,
}

fn full(bytes: Bytes) -> ResBody {
    ResBody::Bytes(bytes)
}

/// Statistics for a streamed response: the numbers are only known when the body ends,
/// errors, or is dropped because the client went away, so they are recorded then.
struct BodyAccounting {
    stats: Arc<Stats>,
    kind: &'static str,
    path: String,
    attempt: Option<String>,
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
        attempt: Option<String>,
        content_length: u64,
        started: fastant::Instant,
        injected: std::time::Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            stats,
            kind,
            path: path.to_owned(),
            attempt,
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
        self.stats.observe(
            self.kind,
            &self.path,
            self.attempt.as_deref(),
            stats::Observation {
                body_bytes: self.body_bytes.load(Ordering::Relaxed),
                content_length: self.content_length,
                processing: total.saturating_sub(injected),
                injected,
                deleted_objects: 0,
            },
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
    profile: std::sync::RwLock<Arc<profile::Epoch>>,
    previous_profiles: std::sync::Mutex<Vec<serde_json::Value>>,
    next_connection: std::sync::atomic::AtomicU64,
    config: Config,
    stats: Arc<Stats>,
    // Serialize replacement and deletion with If-Match. A fixed set of locks keeps
    // memory bounded as benchmarks create and remove new keys.
    key_locks: [std::sync::Mutex<()>; 256],
}

pub async fn serve(
    config: Config,
    listener: TcpListener,
    stats: Arc<Stats>,
) -> std::io::Result<()> {
    serve_until(config, listener, stats, std::future::pending()).await
}

/// Stop accepting connections when shutdown resolves, drain active requests, then
/// synchronize the data root. Ordinary requests leave writeback to the filesystem.
pub async fn serve_until(
    config: Config,
    listener: TcpListener,
    stats: Arc<Stats>,
    shutdown: impl Future<Output = ()>,
) -> std::io::Result<()> {
    serve_until_with_profile(config, listener, stats, StorageProfile::Zero, 0, shutdown).await
}

pub async fn serve_until_with_profile(
    config: Config,
    listener: TcpListener,
    stats: Arc<Stats>,
    profile: StorageProfile,
    seed: u64,
    shutdown: impl Future<Output = ()>,
) -> std::io::Result<()> {
    serve_until_with_overload(
        config,
        listener,
        stats,
        profile,
        seed,
        Overload::default(),
        shutdown,
    )
    .await
}

pub async fn serve_until_with_overload(
    config: Config,
    listener: TcpListener,
    stats: Arc<Stats>,
    profile: StorageProfile,
    seed: u64,
    overload: Overload,
    shutdown: impl Future<Output = ()>,
) -> std::io::Result<()> {
    std::fs::create_dir_all(&config.root)?;
    clear_abandoned(&config.root);
    let server = Arc::new(Server {
        config,
        stats,
        profile: std::sync::RwLock::new(Arc::new(profile::Epoch::new(profile, seed, 1, overload))),
        previous_profiles: Default::default(),
        next_connection: Default::default(),
        key_locks: std::array::from_fn(|_| std::sync::Mutex::new(())),
    });
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let mut connections = tokio::task::JoinSet::new();
    tokio::pin!(shutdown);
    let accept_result = loop {
        tokio::select! {
            biased;
            () = &mut shutdown => break Ok(()),
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
            accepted = listener.accept(), if cfg!(feature = "hyper") || connections.len() < 256 => match accepted {
                Ok((stream, _peer)) => {
                    if let Err(error) = stream.set_nodelay(true) {
                        eprintln!("s1: warning: could not enable TCP_NODELAY: {error}");
                    }
                    let server = Arc::clone(&server);
                    let stopped = stopped.clone();
                    let connection = server.stats.connection();
                    let connection_id=server.connection_id();
                    #[cfg(feature = "hyper")]
                    connections.spawn(async move {
                        let _connection = connection;
                        hyper_server::serve(stream, server, stopped, connection_id).await;
                    });
                    #[cfg(not(feature = "hyper"))]
                    {
                        match native::start_connection(stream, server, stopped, connection_id) {
                            Ok(done) => { connections.spawn(async move {
                                let _connection = connection;
                                let _ = done.await;
                            }); }
                            Err(error) => break Err(error),
                        }
                    }
                }
                Err(error) => break Err(error),
            },
        }
    };
    drop(listener);
    stop.send_replace(true);
    while connections.join_next().await.is_some() {}
    let flush_result = sync_data_root(&server.config.root);
    accept_result.and(flush_result)
}

#[cfg(target_os = "linux")]
fn sync_data_root(root: &std::path::Path) -> std::io::Result<()> {
    let directory = std::fs::File::open(root)?;
    rustix::fs::syncfs(&directory).map_err(Into::into)
}

#[cfg(not(target_os = "linux"))]
fn sync_data_root(root: &std::path::Path) -> std::io::Result<()> {
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        if entry.file_name() == snapshot::DIRECTORY {
            continue;
        }
        let kind = entry.file_type()?;
        if kind.is_dir() {
            sync_data_root(&entry.path())?;
        } else if kind.is_file() {
            std::fs::File::open(entry.path())?.sync_all()?;
        }
    }
    std::fs::File::open(root)?.sync_all()
}

impl Server {
    fn connection_id(&self) -> u64 {
        self.next_connection
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }
    async fn handle(
        self: &Arc<Self>,
        request: Request<ReqBody>,
        connection: u64,
        ordinal: u64,
    ) -> Response<ResBody> {
        let (request, body) = request.into_parts();
        let method = request.method;
        let headers = &request.headers;
        let path = request.uri.path();
        let query = request.uri.query().unwrap_or_default();
        if path == "/__stats" {
            // Statistics lookups are not object traffic: they are answered directly and
            // never counted, so a client cannot pollute its own numbers.
            return self.stats_response(query).response;
        }
        if path == "/__cache" && method == Method::GET {
            return self.cache_response(query).await.response;
        }
        if path == "/__profile" {
            let mut current = self.profile.write().unwrap();
            match method {
                Method::GET => {}
                Method::PUT => {
                    let params = parse_query(query);
                    let Ok(name) = params.get("name").map_or("", String::as_str).parse() else {
                        return error_handled(
                            StatusCode::BAD_REQUEST,
                            "InvalidArgument",
                            "invalid profile name",
                        )
                        .response;
                    };
                    let seed = match params.get("seed").map(|s| s.parse()).transpose() {
                        Ok(value) => value.unwrap_or(current.seed),
                        Err(_) => {
                            return error_handled(
                                StatusCode::BAD_REQUEST,
                                "InvalidArgument",
                                "invalid seed",
                            )
                            .response;
                        }
                    };
                    self.previous_profiles
                        .lock()
                        .unwrap()
                        .push(serde_json::to_value(current.as_ref()).unwrap());
                    *current = Arc::new(profile::Epoch::new(
                        name,
                        seed,
                        current.version + 1,
                        current.overload,
                    ));
                }
                _ => {
                    return error_handled(
                        StatusCode::METHOD_NOT_ALLOWED,
                        "MethodNotAllowed",
                        "use GET or PUT",
                    )
                    .response;
                }
            }
            return json_response(serde_json::to_vec(current.as_ref()).unwrap()).response;
        }
        let started = fastant::Instant::now();
        let epoch = {
            let active = self.profile.read().unwrap();
            active
                .requests_started
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Arc::clone(&active)
        };
        let rate = epoch.bandwidth(connection);
        let params = parse_query(query);
        let bucket = path.trim_matches('/');
        let bucket_request = !bucket.contains('/');
        let listing = method == Method::GET && bucket_request;
        let key = if listing {
            params.get("prefix").cloned().unwrap_or_default()
        } else {
            percent_decode(
                path.trim_start_matches('/')
                    .split_once('/')
                    .map_or("", |(_, key)| key),
            )
        };
        let admission = epoch.wait(
            connection,
            ordinal,
            &key,
            method != Method::GET && method != Method::HEAD,
        );
        let wait = admission.unwrap_or_default();
        // GET can open and stat the object while modeled storage latency elapses.
        // Writes still pay admission before consuming their incoming body.
        let read = method == Method::GET || method == Method::HEAD;
        let mut injected = if read {
            std::time::Duration::ZERO
        } else {
            profile::sleep(wait).await
        };
        let attempt = ["x-s1-attempt", "x-goose-attempt"]
            .into_iter()
            .filter_map(|name| header_str(headers, name))
            .find(|v| !v.is_empty())
            .map(str::to_owned);
        let request_kind =
            stats::request_kind(&method, listing, headers.contains_key(header::RANGE));
        let upload = params.get("uploadId");
        let mut handled = if admission.is_none() {
            let mut rejected = error_handled(
                StatusCode::SERVICE_UNAVAILABLE,
                "SlowDown",
                "Please reduce your request rate.",
            );
            rejected.stats_key = key;
            rejected
        } else if params.get("versionId").is_some_and(|v| v != "null") {
            error_handled(StatusCode::NOT_FOUND, "NoSuchVersion", "no such version")
        } else if upload.is_some_and(|id| {
            id.is_empty() || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        }) {
            error_handled(StatusCode::NOT_FOUND, "NoSuchUpload", "no such upload")
        } else if bucket_request && (method == Method::HEAD || method == Method::PUT) {
            self.bucket_request(bucket, method == Method::PUT, body)
                .await
        } else if listing {
            self.list_objects(bucket, &params).await
        } else if method == Method::GET
            && let Some(id) = upload
        {
            self.list_parts(path, id).await
        } else if read {
            self.get_object(
                path,
                headers,
                &params,
                started,
                rate,
                request_kind,
                attempt.clone(),
            )
            .await
        } else if method == Method::PUT
            && let Some(id) = upload
        {
            self.upload_part(path, id, &params, headers, body, rate)
                .await
        } else if method == Method::PUT && headers.contains_key("x-amz-copy-source") {
            self.copy_object(path, headers).await
        } else if method == Method::PUT {
            self.put_object(path, headers, body, rate).await
        } else if method == Method::POST && params.contains_key("delete") {
            self.delete_objects(path, body).await
        } else if method == Method::POST && params.contains_key("uploads") {
            self.initiate_multipart(path, headers).await
        } else if method == Method::POST
            && let Some(id) = upload
        {
            self.complete_multipart(path, id, headers, body).await
        } else if method == Method::DELETE
            && let Some(id) = upload
        {
            self.abort_multipart(path, id).await
        } else if method == Method::DELETE {
            self.delete_object(path, headers).await
        } else {
            error_handled(
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                "operation is not supported",
            )
        };
        if method == Method::HEAD {
            handled.body_bytes = 0;
            *handled.response.body_mut() = full(Bytes::new());
        }
        if read && !wait.is_zero() {
            let processing = started.elapsed().saturating_sub(handled.injected);
            // The zero-profile measurement includes the handler's own work.
            // Deduct whichever is larger so that time is counted only once.
            let overhead = std::time::Duration::from_micros(epoch.read_transport_overhead_us);
            let mut target = wait;
            if let ResBody::File(file) = handled.response.body_mut() {
                // A small response can pay its entire transfer budget in the
                // first-byte timer. Two short sleeps otherwise incur two wakeups.
                if file.remaining <= 16 * 1024 && file.rate != 0 {
                    target += std::time::Duration::from_secs_f64(
                        file.remaining as f64 / file.rate as f64,
                    );
                    file.rate = 0;
                }
            }
            injected = profile::sleep(target.saturating_sub(processing.max(overhead))).await;
            if let Some(accounting) = &handled.accounted {
                accounting.add_injected(injected);
            }
        }
        // A streamed body already recorded itself when it finished; anything else is
        // accounted here, where the whole response is complete.
        if handled.accounted.is_none() {
            handled.injected += injected;
            let elapsed = started.elapsed();
            let processing = elapsed.saturating_sub(handled.injected);
            self.stats.observe(
                handled.kind_override.unwrap_or(request_kind),
                &handled.stats_key,
                attempt.as_deref(),
                stats::Observation {
                    body_bytes: handled.body_bytes,
                    content_length: handled.content_length,
                    processing,
                    injected: handled.injected,
                    deleted_objects: handled.deleted_objects,
                },
            );
        }
        handled
            .response
            .headers_mut()
            .insert("x-s1-profile-version", epoch.version.into());
        if rate > 0 {
            handled
                .response
                .headers_mut()
                .insert("x-s1-profile-bytes-per-second", rate.into());
        }
        handled.response
    }

    async fn bucket_request(&self, bucket: &str, create: bool, mut body: ReqBody) -> Handled {
        use http_body_util::BodyExt as _;
        if create {
            // SDKs may send a CreateBucketConfiguration document.
            while let Some(frame) = body.frame().await {
                if frame.is_err() {
                    return error_handled(
                        StatusCode::BAD_REQUEST,
                        "IncompleteBody",
                        "incomplete bucket request",
                    );
                }
            }
        }
        if bucket != self.config.bucket {
            if create {
                return error_handled(
                    StatusCode::CONFLICT,
                    "BucketAlreadyExists",
                    "only the configured bucket is available",
                );
            }
            return error_handled(StatusCode::NOT_FOUND, "NoSuchBucket", "unknown bucket");
        }
        let response = Response::builder()
            .header("x-amz-bucket-region", "us-east-1")
            .header(header::CONTENT_LENGTH, 0)
            .body(full(Bytes::new()))
            .unwrap();
        Handled::plain(response, 0, 0)
    }

    /// Creates or replaces an object. The body streams to a temporary file next to the
    /// target. A conditional create publishes only to a free name. A conditional
    /// replacement compares the current version and publishes under the key lock.
    async fn put_object(
        &self,
        request_path: &str,
        headers: &HeaderMap,
        body: ReqBody,
        rate: u64,
    ) -> Handled {
        let (path, key) = match self.object_path(request_path) {
            Ok(found) => found,
            Err(handled) => return *handled,
        };
        let injected = self.inject_latency().await;
        let if_none_match = header_str(headers, "if-none-match");
        let if_match = header_str(headers, "if-match");
        let Ok(offset) = header_str(headers, "x-amz-write-offset-bytes")
            .map(str::parse::<u64>)
            .transpose()
        else {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidWriteOffset",
                "invalid write offset",
            );
        };
        // Only `*` is understood here; silently treating another value as `*` would
        // create an object a caller expected to be refused.
        if if_none_match.is_some_and(|value| value.trim() != "*") {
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
        let (written, metadata, write_injected) = match write_body_to(
            aws_chunked::decode(headers, body),
            &temporary,
            self.config.faults.put_fail_after_bytes,
            profile::rate(rate, self.config.faults.write_bytes_per_second),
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

        let fields = metadata::capture(headers);
        let (append_tag, metadata) = if let Some(offset) = offset {
            match copy::stage_append(path.clone(), temporary.clone(), offset, fields).await {
                Ok(pair) => pair,
                Err(h) => {
                    let _ = std::fs::remove_file(&temporary);
                    let mut h = *h;
                    h.stats_key = key;
                    h.injected = injected + write_injected;
                    h.body_bytes = written;
                    h.content_length = written;
                    return h;
                }
            }
        } else {
            if let Err(e) = metadata::save(&temporary, &fields) {
                let _ = std::fs::remove_file(&temporary);
                return io_error_handled(&e);
            }
            (None, metadata)
        };
        let publish = || {
            let _guard = self.key_lock(&key);
            if offset.is_some()
                && !metadata::may_replace(&path, append_tag.as_deref(), append_tag.is_none())?
            {
                return Ok(false);
            }
            if if_none_match.is_some() && if_match.is_none() {
                return match create_object(&temporary, &path) {
                    Ok(()) => Ok(true),
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
                    Err(error) => Err(error),
                };
            }
            if metadata::may_replace(&path, if_match, if_none_match.is_some())? {
                std::fs::rename(&temporary, &path).map(|()| true)
            } else {
                Ok(false)
            }
        };
        let published = match publish() {
            Ok(true) => true,
            Ok(false) => {
                let _ = std::fs::remove_file(&temporary);
                false
            }
            Err(error) => {
                let _ = std::fs::remove_file(&temporary);
                return io_error_handled(&error);
            }
        };

        if !published {
            // The loser uploaded its whole body before it could be refused, so those
            // bytes are reported: they are traffic the store really served.
            let mut handled = precondition_failed();
            handled.body_bytes = written;
            handled.content_length = written;
            // A lost race is its own request type, so the number of conflicts is visible
            // without reading through the successes.
            handled.stats_key = key;
            handled.injected = injected + write_injected;
            handled.kind_override = Some("put_rejected");
            return handled;
        };

        let response = Response::builder()
            .status(StatusCode::OK)
            .header(header::ETAG, metadata_tag(&metadata))
            .header("x-amz-object-size", metadata.len())
            .header(header::CONTENT_LENGTH, 0)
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
    async fn initiate_multipart(&self, request_path: &str, headers: &HeaderMap) -> Handled {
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
        if let Err(e) = metadata::save(&staging, &metadata::capture(headers)) {
            let _ = tokio::fs::remove_dir_all(&staging).await;
            return io_error_handled(&e);
        }
        let body = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>{}</Bucket><Key>{}</Key><UploadId>{}</UploadId></InitiateMultipartUploadResult>"#,
            escape(&self.config.bucket),
            escape(&key),
            escape(&upload_id)
        );
        let mut handled = xml_response(body, key, injected);
        handled.kind_override = Some("multipart_init");
        handled
    }

    /// Receives one part. Each part is its own request type in the statistics, so the
    /// cost of a part can be told from the cost of the completion.
    async fn upload_part(
        self: &Arc<Self>,
        request_path: &str,
        upload_id: &str,
        params: &Params,
        headers: &HeaderMap,
        body: ReqBody,
        rate: u64,
    ) -> Handled {
        let (path, key) = match self.object_path(request_path) {
            Ok(found) => found,
            Err(handled) => return *handled,
        };
        let injected = self.inject_latency().await;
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
        let staging = staging_root(&path, upload_id);
        if tokio::fs::metadata(&staging).await.is_err() {
            return error_handled(StatusCode::NOT_FOUND, "NoSuchUpload", "no such upload");
        }
        let parts = staging.join("parts");
        let part = parts.join(format!("{number:05}"));
        if headers.contains_key("x-amz-copy-source") {
            return self.copy_to(part, key, headers, true, injected).await;
        }
        let temporary = parts.join(format!(".tmp-{}", next_temporary_name()));
        let (written, metadata, waited) = match write_body_to(
            aws_chunked::decode(headers, body),
            &temporary,
            self.config.faults.put_fail_after_bytes,
            profile::rate(rate, self.config.faults.write_bytes_per_second),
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
        if let Err(error) = tokio::fs::rename(&temporary, &part).await {
            let _ = tokio::fs::remove_file(&temporary).await;
            return io_error_handled(&error);
        }
        let response = Response::builder()
            .status(StatusCode::OK)
            .header(header::ETAG, metadata_tag(&metadata))
            .header("x-amz-object-size", metadata.len())
            .header(header::CONTENT_LENGTH, 0)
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
    async fn complete_multipart(
        &self,
        request_path: &str,
        upload_id: &str,
        headers: &HeaderMap,
        body: ReqBody,
    ) -> Handled {
        let (path, key) = match self.object_path(request_path) {
            Ok(found) => found,
            Err(handled) => return *handled,
        };
        let injected = self.inject_latency().await;
        let staging = staging_root(&path, upload_id);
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
        let Some(parent) = path.parent() else {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "key has no parent",
            );
        };
        let temporary = parent.join(format!(".tmp-{}", next_temporary_name()));
        let metadata =
            match assemble_parts(&staging, listed, &temporary, self.config.min_part_size).await {
                Ok(metadata) => metadata,
                Err(handled) => return *handled,
            };

        let fields = std::fs::File::open(&staging).and_then(|f| metadata::load(&f));
        if let Err(e) = fields.and_then(|f| metadata::save(&temporary, &f)) {
            let _ = std::fs::remove_file(&temporary);
            return if e.kind() == std::io::ErrorKind::NotFound {
                error_handled(
                    StatusCode::NOT_FOUND,
                    "NoSuchUpload",
                    "the upload is finished",
                )
            } else {
                io_error_handled(&e)
            };
        }
        let claimed = staging.with_extension("claimed");
        let published = {
            let _guard = self.key_lock(&key);
            if let Err(mut refused) = check_destination(&path, headers) {
                let _ = std::fs::remove_file(&temporary);
                refused.kind_override = Some("multipart_rejected");
                refused.stats_key = key;
                refused.injected = injected;
                return *refused;
            }
            std::fs::rename(&staging, &claimed).map(|()| std::fs::rename(&temporary, &path))
        };
        match published {
            Ok(Ok(())) => {
                let _ = tokio::fs::remove_dir_all(&claimed).await;
            }
            Ok(Err(error)) => {
                let _ = tokio::fs::remove_file(&temporary).await;
                let _ = tokio::fs::remove_dir_all(&claimed).await;
                return io_error_handled(&error);
            }
            Err(_) => {
                let _ = tokio::fs::remove_file(&temporary).await;
                return error_handled(
                    StatusCode::NOT_FOUND,
                    "NoSuchUpload",
                    "the upload is finished",
                );
            }
        }
        let tag = metadata_tag(&metadata);

        let body = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>{}</Bucket><Key>{}</Key><ETag>{}</ETag></CompleteMultipartUploadResult>"#,
            escape(&self.config.bucket),
            escape(&key),
            escape(&tag)
        );
        let mut handled = xml_response(body, key, injected);
        let headers = handled.response.headers_mut();
        headers.insert(header::ETAG, tag.parse().expect("valid tag"));
        headers.insert("x-amz-object-size", metadata.len().into());
        handled.kind_override = Some("multipart_complete");
        handled
    }

    /// Drops an upload and everything already received for it.
    async fn abort_multipart(&self, request_path: &str, upload_id: &str) -> Handled {
        let (path, key) = match self.object_path(request_path) {
            Ok(found) => found,
            Err(handled) => return *handled,
        };
        let injected = self.inject_latency().await;
        let staging = staging_root(&path, upload_id);
        let _ = tokio::fs::remove_dir_all(&staging).await;
        let response = Response::builder()
            .status(StatusCode::NO_CONTENT)
            .header(header::CONTENT_LENGTH, 0)
            .body(full(Bytes::new()))
            .expect("valid response");
        let mut handled = Handled::plain(response, 0, 0);
        handled.stats_key = key;
        handled.injected = injected;
        handled.kind_override = Some("multipart_abort");
        handled
    }

    /// Reports the parts received so far for an upload.
    async fn list_parts(&self, request_path: &str, upload_id: &str) -> Handled {
        let (path, key) = match self.object_path(request_path) {
            Ok(found) => found,
            Err(handled) => return *handled,
        };
        let injected = self.inject_latency().await;
        let staging = staging_root(&path, upload_id);
        let mut parts = Vec::new();
        let mut entries = match tokio::fs::read_dir(staging.join("parts")).await {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return error_handled(StatusCode::NOT_FOUND, "NoSuchUpload", "no such upload");
            }
            Err(e) => return io_error_handled(&e),
        };
        while let Ok(Some(entry)) = entries.next_entry().await {
            if let Ok(number) = entry.file_name().to_string_lossy().parse::<u32>()
                && let Ok(meta) = entry.metadata().await
            {
                parts.push((number, meta));
            }
        }
        parts.sort_unstable_by_key(|(n, _)| *n);
        let mut body = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><ListPartsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>{}</Bucket><Key>{}</Key><UploadId>{}</UploadId>"#,
            escape(&self.config.bucket),
            escape(&key),
            escape(upload_id)
        );
        for (number, meta) in &parts {
            body.push_str(&format!(
                "<Part><PartNumber>{number}</PartNumber><Size>{}</Size><ETag>{}</ETag><LastModified>{}</LastModified></Part>",
                meta.len(), metadata_tag(meta), iso8601(metadata::modified(meta)),
            ));
        }
        body.push_str("</ListPartsResult>");
        let mut handled = xml_response(body, key, injected);
        handled.kind_override = Some("multipart_list");
        handled
    }

    /// Removes several objects in one request, which is how a client tidies up a run:
    /// every key named is deleted, and a key that is already gone is not an error.
    async fn delete_objects(&self, request_path: &str, body: ReqBody) -> Handled {
        let bucket = request_path.trim_matches('/');
        if bucket != self.config.bucket {
            return error_handled(StatusCode::NOT_FOUND, "NoSuchBucket", "unknown bucket");
        }
        let injected = self.inject_latency().await;
        let request_body = match collect_body(body).await {
            Ok(body) => body,
            Err(handled) => return *handled,
        };
        let Ok(DeleteRequest::Delete { quiet, objects }) =
            quick_xml::de::from_reader(request_body.as_slice())
        else {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "MalformedXML",
                "invalid delete request",
            );
        };
        if objects.is_empty() || objects.iter().any(|o| !valid_object_key(&o.key)) {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "MalformedXML",
                "the request must name valid object keys",
            );
        }
        let mut removed = 0_u64;
        let mut deleted = String::new();
        for object in objects {
            let key = object.key;
            let path = self.config.root.join(&key);
            let _guard = self.key_lock(&key);
            let version = object.version_id.as_deref();
            let result = if version.is_some_and(|v| v != "null") {
                Err("NoSuchVersion")
            } else {
                match metadata::may_replace(&path, object.etag.as_deref(), false) {
                    Ok(true) => match std::fs::remove_file(&path) {
                        Ok(()) => {
                            removed += 1;
                            Ok(())
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                        Err(_) => Err("InternalError"),
                    },
                    Ok(false) => Err("PreconditionFailed"),
                    Err(_) => Err("InternalError"),
                }
            };
            if let Err(code) = result {
                let version = version
                    .map(|v| format!("<VersionId>{}</VersionId>", escape(v)))
                    .unwrap_or_default();
                deleted.push_str(&format!(
                    "<Error><Key>{}</Key>{version}<Code>{code}</Code><Message>delete failed</Message></Error>",
                    escape(&key),
                ));
            } else if !quiet {
                deleted.push_str(&format!("<Deleted><Key>{}</Key></Deleted>", escape(&key)));
            }
        }

        let body = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{deleted}</DeleteResult>"#
        );
        let mut handled = xml_response(body, String::new(), injected);
        handled.kind_override = Some("delete_batch");
        handled.deleted_objects = removed;
        handled
    }

    /// Removes an object. Deleting something that is not there succeeds, as in S3, so a
    /// caller retrying a delete does not fail on its own success.
    async fn delete_object(&self, request_path: &str, headers: &HeaderMap) -> Handled {
        let (path, key) = match self.object_path(request_path) {
            Ok(found) => found,
            Err(handled) => return *handled,
        };
        let injected = self.inject_latency().await;
        {
            let _guard = self.key_lock(&key);
            if let Err(mut h) = check_destination(&path, headers) {
                h.stats_key = key;
                h.injected = injected;
                return *h;
            }
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return io_error_handled(&error),
            }
        }
        let response = Response::builder()
            .status(StatusCode::NO_CONTENT)
            .header(header::CONTENT_LENGTH, 0)
            .body(full(Bytes::new()))
            .expect("valid response");
        let mut handled = Handled::plain(response, 0, 0);
        handled.stats_key = key;
        handled.injected = injected;
        handled
    }

    fn key_lock(&self, key: &str) -> std::sync::MutexGuard<'_, ()> {
        let index = hashcrew::xxhash::xxh3_64(key.as_bytes()) as usize % self.key_locks.len();
        self.key_locks[index]
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn stats_response(&self, query: &str) -> Handled {
        let params = parse_query(query);
        let mut stats = self.stats.filtered(
            params.get("prefix").map(String::as_str),
            params.get("attempt").map(String::as_str),
        );
        let active = self.profile.read().unwrap();
        stats["profile"] = serde_json::to_value(active.as_ref()).unwrap();
        stats["previous_profiles"] =
            serde_json::Value::Array(self.previous_profiles.lock().unwrap().clone());
        json_response(serde_json::to_vec_pretty(&stats).unwrap())
    }

    async fn cache_response(&self, query: &str) -> Handled {
        let params = parse_query(query);
        let prefix = params.get("prefix").cloned().unwrap_or_default();
        let evict = params.get("evict").is_some_and(|value| value == "1");
        let root = self.config.root.clone();
        let operation =
            tokio::task::spawn_blocking(move || cache_report(root, &prefix, evict)).await;
        match operation {
            Ok(Ok(report)) => json_response(serde_json::to_vec_pretty(&report).unwrap_or_default()),
            Ok(Err(error)) if error.kind() == std::io::ErrorKind::Unsupported => error_handled(
                StatusCode::NOT_IMPLEMENTED,
                "EvictionUnavailable",
                &error.to_string(),
            ),
            Ok(Err(error)) => io_error_handled(&error),
            Err(error) => io_error_handled(&std::io::Error::other(error)),
        }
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
        if !valid_object_key(&decoded) {
            return Err(Box::new(error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "key escapes the data root",
            )));
        }
        Ok((self.config.root.join(decoded.clone()), decoded))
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

    #[allow(clippy::too_many_arguments)]
    async fn get_object(
        &self,
        request_path: &str,
        headers: &HeaderMap,
        params: &Params,
        started_at: fastant::Instant,
        rate: u64,
        kind: &'static str,
        attempt: Option<String>,
    ) -> Handled {
        let (path, key) = match self.object_path(request_path) {
            Ok(found) => found,
            Err(handled) => return *handled,
        };
        // Native requests already run on dedicated blocking connection threads.
        // Hyper performs the same filesystem calls in one blocking-pool visit.
        let open = move || {
            let file = std::fs::File::open(path).map_err(|_| {
                Box::new(error_handled(
                    StatusCode::NOT_FOUND,
                    "NoSuchKey",
                    "no such key",
                ))
            })?;
            let metadata = file.metadata().map_err(|_| {
                Box::new(error_handled(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalError",
                    "metadata",
                ))
            })?;
            let fields = metadata::load(&file).map_err(|e| Box::new(io_error_handled(&e)))?;
            Ok::<_, Box<Handled>>((file, metadata, fields))
        };
        #[cfg(feature = "hyper")]
        let opened = match tokio::task::spawn_blocking(open).await {
            Ok(result) => result,
            Err(_) => {
                return error_handled(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", "open");
            }
        };
        #[cfg(not(feature = "hyper"))]
        let opened = open();
        let (file, metadata, fields) = match opened {
            Ok(pair) => pair,
            Err(error) => return *error,
        };
        if !metadata.is_file() {
            return error_handled(StatusCode::NOT_FOUND, "NoSuchKey", "no such key");
        }
        let length = metadata.len();
        let delay_injected = self.inject_latency().await;
        let tag = metadata_tag(&metadata);
        let modified = metadata::modified(&metadata);
        let date = httpdate::fmt_http_date(std::time::UNIX_EPOCH + modified);
        if let Some(status) = metadata::read_condition(headers, &tag, modified, false) {
            let mut h = if status == StatusCode::NOT_MODIFIED {
                Handled::plain(
                    Response::builder()
                        .status(status)
                        .header(header::ETAG, tag)
                        .header(header::LAST_MODIFIED, date)
                        .body(full(Bytes::new()))
                        .unwrap(),
                    0,
                    0,
                )
            } else {
                precondition_failed()
            };
            h.stats_key = key;
            h.injected = delay_injected;
            return h;
        }
        let range = header_str(headers, "range");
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
                        header::CONTENT_RANGE,
                        format!("bytes */{length}").parse().expect("valid header"),
                    );
                    handled.injected = delay_injected;
                    return handled;
                }
                // A malformed range is ignored, as a real store does.
                RangeOutcome::Ignore => (0, length, StatusCode::OK),
            },
        };
        let body_len = end_byte - start_byte;
        let mut builder = Response::builder()
            .status(status)
            .header(header::CONTENT_LENGTH, body_len)
            .header(header::ACCEPT_RANGES, "bytes")
            .header(header::ETAG, tag)
            .header(header::LAST_MODIFIED, date);
        if let Err(h) = metadata::apply(builder.headers_mut().unwrap(), fields, params) {
            return *h;
        }
        if status == StatusCode::PARTIAL_CONTENT {
            builder = builder.header(
                header::CONTENT_RANGE,
                format!(
                    "bytes {}-{}/{length}",
                    start_byte,
                    end_byte.saturating_sub(1)
                ),
            );
        }
        if kind == "head" {
            let mut h = Handled::plain(builder.body(full(Bytes::new())).unwrap(), 0, body_len);
            h.stats_key = key;
            h.injected = delay_injected;
            return h;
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
            attempt,
            body_len,
            started_at,
            delay_injected,
        );
        let body = ResBody::File(FileResponse {
            file,
            offset: start_byte,
            remaining: body_len,
            rate: profile::rate(rate, self.config.faults.bytes_per_second),
            accounting: Arc::clone(&accounting),
        });
        let response = builder.body(body).expect("valid response");
        Handled {
            response,
            body_bytes: body_len,
            content_length: body_len,
            injected: delay_injected,
            accounted: Some(accounting),
            stats_key: key,
            kind_override: None,
            deleted_objects: 0,
        }
    }
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

fn precondition_failed() -> Handled {
    error_handled(
        StatusCode::PRECONDITION_FAILED,
        "PreconditionFailed",
        "the condition did not match",
    )
}

fn check_destination(path: &std::path::Path, headers: &HeaderMap) -> Result<(), Box<Handled>> {
    let create = header_str(headers, "if-none-match");
    if create.is_some_and(|v| v.trim() != "*") {
        return Err(Box::new(error_handled(
            StatusCode::BAD_REQUEST,
            "InvalidRequest",
            "If-None-Match supports only *",
        )));
    }
    match metadata::may_replace(path, header_str(headers, "if-match"), create.is_some()) {
        Ok(true) => Ok(()),
        Ok(false) => Err(Box::new(precondition_failed())),
        Err(e) => Err(Box::new(io_error_handled(&e))),
    }
}

/// Streams a request body into `temporary`, returning the number of bytes written.
async fn write_body_to(
    mut body: ReqBody,
    temporary: &std::path::Path,
    fail_after_bytes: u64,
    bytes_per_second: u64,
) -> Result<(u64, std::fs::Metadata, std::time::Duration), (Box<Handled>, u64, std::time::Duration)>
{
    use http_body_util::BodyExt as _;

    let mut injected = std::time::Duration::ZERO;
    let mut file = match tokio::fs::File::create(temporary).await {
        Ok(file) => file,
        Err(error) => return Err((Box::new(io_error_handled(&error)), 0, injected)),
    };
    let transfer_start = tokio::time::Instant::now();
    let mut written = 0_u64;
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
        // A rate limit on the write side, paced per chunk so the wait is spread over the
        // upload rather than applied once at the end.
        if bytes_per_second > 0 {
            // Pace cumulative bytes so timer rounding on small HTTP frames does
            // not compound into a much lower effective connection bandwidth.
            let deadline = transfer_start
                + std::time::Duration::from_secs_f64(written as f64 / bytes_per_second as f64);
            let before = tokio::time::Instant::now();
            if deadline > before {
                tokio::time::sleep_until(deadline).await;
                injected += before.elapsed();
            }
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
    let metadata = match finish_file(&mut file).await {
        Ok(metadata) => metadata,
        Err(error) => {
            let _ = tokio::fs::remove_file(temporary).await;
            return Err((Box::new(io_error_handled(&error)), written, injected));
        }
    };
    Ok((written, metadata, injected))
}

/// Flush Tokio's pending writes before publishing. The OS can write them back later.
async fn finish_file(file: &mut tokio::fs::File) -> std::io::Result<std::fs::Metadata> {
    use tokio::io::AsyncWriteExt as _;

    file.flush().await?;
    file.metadata().await
}

/// How many keys one page of a listing holds, as S3's default is.
pub const DEFAULT_MAX_KEYS: usize = 1000;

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
            if name == snapshot::DIRECTORY {
                continue;
            }
            if name.starts_with(".multipart-")
                && (name.ends_with(".claimed") || name.ends_with(".claimed.parts"))
            {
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
    // Bind a multipart ID to its destination, even for keys in the same directory.
    let name = path.file_name().expect("validated key").as_encoded_bytes();
    let hash = hashcrew::xxhash::xxh3_128(name);
    parent.join(format!(".multipart-{hash:032x}-{upload_id}"))
}

/// An identifier no other upload will pick.
fn next_upload_id() -> String {
    use std::sync::atomic::AtomicU64;
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let ticket = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = fastant::Instant::now().elapsed().as_nanos();
    format!("{}-{nanos:x}-{ticket}", std::process::id())
}

fn cache_report(root: PathBuf, prefix: &str, evict: bool) -> std::io::Result<serde_json::Value> {
    let mut page = ListingPage {
        prefix,
        after: "",
        delimiter: "",
        limit: usize::MAX,
        entries: Vec::new(),
    };
    page.visit(&root, "")?;
    let mut objects = BTreeMap::new();
    let mut before = 0;
    let mut after = 0;
    for entry in page.entries {
        let key = entry.key();
        let file = std::fs::File::open(root.join(key))?;
        let present = page_cache::resident_pages(&file)?;
        let remaining = if evict {
            page_cache::evict(&file)?;
            page_cache::resident_pages(&file)?
        } else {
            present
        };
        before += present;
        after += remaining;
        objects.insert(
            key.to_owned(),
            serde_json::json!({
                "resident_pages_before": present,
                "resident_pages_after": remaining,
            }),
        );
    }
    Ok(serde_json::json!({
        "prefix": prefix,
        "eviction_requested": evict,
        "resident_pages_before": before,
        "resident_pages_after": after,
        "objects": objects,
    }))
}

fn xml_response(body: String, key: String, injected: std::time::Duration) -> Handled {
    let length = body.len() as u64;
    let response = Response::builder()
        .header(header::CONTENT_TYPE, "application/xml")
        .header(header::CONTENT_LENGTH, length)
        .body(full(Bytes::from(body)))
        .unwrap();
    let mut h = Handled::plain(response, length, length);
    h.stats_key = key;
    h.injected = injected;
    h
}

fn json_response(body: Vec<u8>) -> Handled {
    let length = body.len() as u64;
    let response = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CONTENT_LENGTH, length)
        .body(full(Bytes::from(body)))
        .expect("valid response");
    Handled::plain(response, length, length)
}

fn valid_object_key(key: &str) -> bool {
    key.split('/').all(|part| {
        !matches!(part, "" | "." | ".." | snapshot::DIRECTORY)
            && !part.starts_with(".tmp-")
            && !part.starts_with(".multipart-")
    })
}

/// Reads a whole request body, which for a completion is a short list of parts.
async fn collect_body(mut body: ReqBody) -> Result<Vec<u8>, Box<Handled>> {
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

// XML text is entity-escaped. In particular a Key is never URL-decoded
// here and OpenDAL serializes the quotes in part ETags as &quot;.
#[derive(serde::Deserialize)]
enum DeleteRequest {
    Delete {
        #[serde(rename = "Quiet", default)]
        quiet: bool,
        #[serde(rename = "Object")]
        objects: Vec<DeleteTarget>,
    },
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
struct DeleteTarget {
    key: String,
    version_id: Option<String>,
    #[serde(rename = "ETag")]
    etag: Option<String>,
}

fn parse_completion(body: &[u8]) -> Option<Vec<(u32, String)>> {
    #[derive(serde::Deserialize)]
    enum Completion {
        CompleteMultipartUpload {
            #[serde(rename = "Part")]
            parts: Vec<Part>,
        },
    }
    #[derive(serde::Deserialize)]
    struct Part {
        #[serde(rename = "PartNumber")]
        number: u32,
        #[serde(rename = "ETag")]
        etag: String,
    }
    let Completion::CompleteMultipartUpload { parts } = quick_xml::de::from_reader(body).ok()?;
    Some(parts.into_iter().map(|p| (p.number, p.etag)).collect())
}

/// Validates and copies each part through the same file handle. An upload that
/// replaces a part while completion is in flight cannot change the bytes being copied.
async fn assemble_parts(
    staging: &std::path::Path,
    parts: Vec<(u32, String)>,
    temporary: &std::path::Path,
    min_part_size: u64,
) -> Result<std::fs::Metadata, Box<Handled>> {
    let staging = staging.to_owned();
    let temporary = temporary.to_owned();
    tokio::task::spawn_blocking(move || {
        let result = copy_parts(&staging, &parts, &temporary, min_part_size);
        if result.is_err() {
            let _ = std::fs::remove_file(&temporary);
        }
        result
    })
    .await
    .map_err(|error| Box::new(io_error_handled(&std::io::Error::other(error))))?
}

fn copy_parts(
    staging: &std::path::Path,
    parts: &[(u32, String)],
    temporary: &std::path::Path,
    min_part_size: u64,
) -> Result<std::fs::Metadata, Box<Handled>> {
    let mut output =
        std::fs::File::create(temporary).map_err(|error| Box::new(io_error_handled(&error)))?;
    for (index, (number, expected)) in parts.iter().enumerate() {
        let part = staging.join("parts").join(format!("{number:05}"));
        let mut input = std::fs::File::open(&part).map_err(|error| {
            Box::new(if error.kind() != std::io::ErrorKind::NotFound {
                io_error_handled(&error)
            } else if !staging.exists() {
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
            })
        })?;
        let metadata = input
            .metadata()
            .map_err(|error| Box::new(io_error_handled(&error)))?;
        if metadata_tag(&metadata) != expected.trim() {
            return Err(Box::new(error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidPart",
                "a part tag does not match what was received",
            )));
        }
        if index + 1 < parts.len() && metadata.len() < min_part_size {
            return Err(Box::new(error_handled(
                StatusCode::BAD_REQUEST,
                "EntityTooSmall",
                "a part other than the last is smaller than the minimum",
            )));
        }
        copy_part(&mut input, &mut output, index == 0)
            .map_err(|error| Box::new(io_error_handled(&error)))?;
    }
    output
        .metadata()
        .map_err(|error| Box::new(io_error_handled(&error)))
}

#[cfg(target_vendor = "apple")]
fn copy_part(
    input: &mut std::fs::File,
    output: &mut std::fs::File,
    first: bool,
) -> std::io::Result<()> {
    use std::io::{Seek as _, SeekFrom};
    use std::os::fd::AsRawFd as _;

    if !first {
        // fcopyfile is a whole-file copy. Append subsequent parts without letting
        // it truncate the already assembled bytes.
        output.seek(SeekFrom::End(0))?;
        return std::io::copy(input, output).map(|_| ());
    }

    // Both descriptors are valid and the destination is an empty staged file.
    let status = unsafe {
        libc::fcopyfile(
            input.as_raw_fd(),
            output.as_raw_fd(),
            std::ptr::null_mut(),
            libc::COPYFILE_DATA,
        )
    };
    if status == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(not(target_vendor = "apple"))]
fn copy_part(
    input: &mut std::fs::File,
    output: &mut std::fs::File,
    _first: bool,
) -> std::io::Result<()> {
    // File-to-file std::io::copy uses copy_file_range on Linux where supported.
    std::io::copy(input, output).map(|_| ())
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

/// Tag the file version using the device, inode, length and nanosecond mtime.
fn metadata_tag(metadata: &std::fs::Metadata) -> String {
    use std::os::unix::fs::MetadataExt as _;

    let mut identity = [0; 40];
    identity[..8].copy_from_slice(&metadata.dev().to_le_bytes());
    identity[8..16].copy_from_slice(&metadata.ino().to_le_bytes());
    identity[16..24].copy_from_slice(&metadata.len().to_le_bytes());
    identity[24..32].copy_from_slice(&metadata.mtime().to_le_bytes());
    identity[32..].copy_from_slice(&metadata.mtime_nsec().to_le_bytes());
    format!(r#""{:032x}""#, hashcrew::xxhash::xxh3_128(&identity))
}

/// Publish a complete file atomically without replacing an existing name.
fn create_object(temporary: &std::path::Path, path: &std::path::Path) -> std::io::Result<()> {
    #[cfg(any(target_os = "linux", target_vendor = "apple"))]
    {
        use rustix::fs::{CWD, RenameFlags, renameat_with};
        match renameat_with(CWD, temporary, CWD, path, RenameFlags::NOREPLACE) {
            Ok(()) => return Ok(()),
            Err(
                rustix::io::Errno::NOSYS | rustix::io::Errno::NOTSUP | rustix::io::Errno::INVAL,
            ) => {}
            Err(error) => return Err(error.into()),
        }
    }
    // Older filesystems may not implement no-replace rename. Linking the staged file
    // to a new name also fails atomically if the destination exists.
    std::fs::hard_link(temporary, path)?;
    let _ = std::fs::remove_file(temporary);
    Ok(())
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
        if suffix == 0 || length == 0 {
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
            Ok(end) if end < start => return RangeOutcome::Unsatisfiable,
            Ok(end) => end.saturating_add(1).min(length),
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
        // XML normalizes literal carriage returns to line feeds before parsing.
        .replace('\r', "&#xD;")
}

fn error_handled(status: StatusCode, code: &str, message: &str) -> Handled {
    let response = error_response(status, code, message);
    // An error body is still transferred bytes; nothing is advertised beyond it.
    let length = response
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    Handled::plain(response, length, length)
}

/// Reports a file-system failure the way a storage service would.
fn io_error_handled(error: &std::io::Error) -> Handled {
    if error.kind() == std::io::ErrorKind::StorageFull {
        return error_handled(
            StatusCode::INSUFFICIENT_STORAGE,
            "InsufficientStorage",
            &error.to_string(),
        );
    }
    let status = match error.kind() {
        std::io::ErrorKind::NotFound => StatusCode::NOT_FOUND,
        std::io::ErrorKind::PermissionDenied => StatusCode::FORBIDDEN,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    let message = error.to_string();
    error_handled(status, "IoError", &message)
}

fn error_response(status: StatusCode, code: &str, message: &str) -> Response<ResBody> {
    let message = escape(message);
    let body = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code><Message>{message}</Message></Error>"
    );
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/xml")
        .header(header::CONTENT_LENGTH, body.len())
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
    async fn storage_profile_switch_shapes_source_and_exchange() {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "source/item", b"source").await;
        let (endpoint, _) = start(dir.path(), ReadFaults::default()).await;
        for (index, name) in ["s3-express", "s3-standard", "zero"]
            .into_iter()
            .enumerate()
        {
            let changed = request(
                &endpoint,
                "PUT",
                &format!("/__profile?name={name}&seed=42"),
                &[],
            )
            .await;
            assert_eq!(changed.status, 200);
            let version = (index + 2).to_string();
            let model: serde_json::Value = serde_json::from_slice(&changed.body).unwrap();
            assert_eq!(model["seed"], 42);
            assert_eq!(model["profile"], name);
            let read = request(
                &endpoint,
                "GET",
                "/goose/source/item",
                &[("Range", "bytes=0-2")],
            )
            .await;
            assert_eq!(read.body, b"sou");
            assert_eq!(read.headers["x-s1-profile-version"], version);
            let write =
                request_with_body(&endpoint, "PUT", "/goose/exchange/item", &[], b"test").await;
            assert_eq!(write.headers["x-s1-profile-version"], version);
            let out = request(&endpoint, "GET", "/goose/exchange/item", &[]).await;
            assert_eq!(out.body, b"test");
        }
        let stats = request(&endpoint, "GET", "/__stats?prefix=exchange/", &[]).await;
        let totals: serde_json::Value = serde_json::from_slice(&stats.body).unwrap();
        assert_eq!(totals["profile"]["version"], 4);
        assert_eq!(totals["by_prefix"]["requests"], 6);
        for key in ["injected_read_us_total", "injected_write_us_total"] {
            assert!(totals["by_prefix"][key].as_u64().unwrap() >= 10_000);
        }
        let bad = request(&endpoint, "PUT", "/__profile?name=other", &[]).await;
        assert_eq!(bad.status, 400);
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
    async fn same_key_copy_and_conditional_put_have_one_winner() {
        let dir = tempfile::tempdir().unwrap();
        let (endpoint, _) = start(dir.path(), ReadFaults::default()).await;
        let path = "/goose/race/item";
        // Give the small PUT a chance to publish while the copy is moving data.
        let original = vec![42; 4 * 1024 * 1024];
        for _ in 0..4 {
            write_file(dir.path(), "race/item", &original).await;
            let head = request(&endpoint, "HEAD", path, &[]).await;
            let tag = head.headers["etag"].as_str();
            let copy_headers = [
                ("x-amz-copy-source", "/goose/race%2Fitem"),
                ("x-amz-copy-source-if-match", tag),
            ];
            let put_headers = [("If-Match", tag)];
            let (copy, put) = tokio::join!(
                request(&endpoint, "PUT", path, &copy_headers),
                request_with_body(&endpoint, "PUT", path, &put_headers, b"new"),
            );
            let stored = std::fs::read(dir.path().join("race/item")).unwrap();
            match (copy.status, put.status) {
                (200, 412) => assert!(stored == original),
                (412, 200) => assert_eq!(stored, b"new"),
                statuses => panic!("both requests used the same ETag, saw {statuses:?}"),
            }
        }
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
    async fn v2_pagination_preserves_carriage_returns() {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct Page {
            contents: Vec<Object>,
            is_truncated: bool,
            continuation_token: Option<String>,
            next_continuation_token: Option<String>,
        }
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct Object {
            key: String,
        }

        let dir = tempfile::tempdir().unwrap();
        let keys = ["a\rb", "a\rc"];
        for key in keys {
            write_file(dir.path(), key, b"data").await;
        }
        let (endpoint, _) = start(dir.path(), ReadFaults::default()).await;
        for encoding in ["", "&encoding-type=url"] {
            let mut token: Option<String> = None;
            for (i, key) in keys.iter().enumerate() {
                let mut path = format!("/goose?list-type=2&max-keys=1{encoding}");
                if let Some(value) = &token {
                    path.push_str("&continuation-token=");
                    path.push_str(&value.replace('\r', "%0D"));
                }
                let reply = request(&endpoint, "GET", &path, &[]).await;
                assert_eq!(reply.status, 200);
                assert!(
                    !reply.body.contains(&b'\r'),
                    "XML normalizes literal CR to LF"
                );
                let page: Page = quick_xml::de::from_reader(reply.body.as_slice()).unwrap();
                assert_eq!(page.continuation_token, token);
                assert_eq!(page.contents.len(), 1);
                let expected = if encoding.is_empty() {
                    key.to_string()
                } else {
                    key.replace('\r', "%0D")
                };
                assert_eq!(page.contents[0].key, expected);
                let more = i + 1 < keys.len();
                assert_eq!(page.is_truncated, more);
                assert_eq!(
                    page.next_continuation_token.as_deref(),
                    more.then_some(*key)
                );
                token = page.next_continuation_token;
            }
        }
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
    async fn upload_part_copy_rejects_ranges_past_the_source() {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "source", b"abcdef").await;
        write_file(dir.path(), "empty", b"").await;
        let (endpoint, _) = start(dir.path(), ReadFaults::default()).await;
        let upload = initiate(&endpoint, "dest").await;
        let path = format!("/goose/dest?uploadId={upload}&partNumber=1");
        let part = staging_root(&dir.path().join("dest"), &upload).join("parts/00001");
        for (source, range) in [
            ("/goose/source", "bytes=3-9"),
            ("/goose/source", "bytes=3-6"),
            ("/goose/source", "bytes=4-3"),
            ("/goose/empty", "bytes=0-0"),
        ] {
            let reply = request(
                &endpoint,
                "PUT",
                &path,
                &[
                    ("x-amz-copy-source", source),
                    ("x-amz-copy-source-range", range),
                ],
            )
            .await;
            assert_eq!(reply.status, 416, "{source} {range}");
            assert!(String::from_utf8_lossy(&reply.body).contains("<Code>InvalidRange</Code>"));
            assert!(!part.exists());
        }
        let reply = request(
            &endpoint,
            "PUT",
            &path,
            &[
                ("x-amz-copy-source", "/goose/source"),
                ("x-amz-copy-source-range", "bytes=3-5"),
            ],
        )
        .await;
        assert_eq!(reply.status, 200);
        assert_eq!(std::fs::read(part).unwrap(), b"def");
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
        assert!(listing.contains(&uploaded[2].1));
        let wrong_key = request(
            &endpoint,
            "GET",
            &format!("/goose/runs/multi/other?uploadId={upload}"),
            &[],
        )
        .await;
        assert_eq!(wrong_key.status, 404);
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

        // The replacement has a different inode even when its length and mtime
        // match the old object on a filesystem with coarse timestamps.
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
    async fn placed_fixture_uses_one_tag_in_head_get_and_list() {
        let dir = tempfile::tempdir().unwrap();
        let (endpoint, _stats) = start(dir.path(), ReadFaults::default()).await;
        write_file(dir.path(), "placed", b"old data").await;
        let original = request(&endpoint, "HEAD", "/goose/placed", &[]).await;

        // External writers can replace a fixture without changing its length or mtime.
        write_file(dir.path(), "replacement", b"new data").await;
        let mtime = std::fs::metadata(dir.path().join("placed"))
            .unwrap()
            .modified()
            .unwrap();
        let replacement = dir.path().join("replacement");
        std::fs::File::open(&replacement)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
        std::fs::rename(replacement, dir.path().join("placed")).unwrap();

        let head = request(&endpoint, "HEAD", "/goose/placed", &[]).await;
        assert_ne!(original.headers["etag"], head.headers["etag"]);
        let get = request(&endpoint, "GET", "/goose/placed", &[]).await;
        assert_eq!(get.headers["etag"], head.headers["etag"]);
        assert_eq!(get.body, b"new data");
        let listing = request(&endpoint, "GET", "/goose?list-type=2&prefix=placed", &[]).await;
        let body = String::from_utf8(listing.body).unwrap();
        assert!(body.contains(&format!("<ETag>{}</ETag>", escape(&head.headers["etag"]))));
    }

    #[tokio::test]
    async fn chunked_put_and_range_can_share_a_connection() {
        use tokio::io::{AsyncBufReadExt, BufReader};

        let dir = tempfile::tempdir().unwrap();
        let (endpoint, _) = start(dir.path(), ReadFaults::default()).await;
        let stream = tokio::net::TcpStream::connect(endpoint.trim_start_matches("http://"))
            .await
            .unwrap();
        let mut socket = BufReader::new(stream);
        socket.get_mut().write_all(
            b"PUT /goose/data HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\n\r\n"
        ).await.unwrap();
        let mut status = String::new();
        socket.read_line(&mut status).await.unwrap();
        assert!(status.starts_with("HTTP/1.1 100 "), "{status}");
        let mut line = String::new();
        socket.read_line(&mut line).await.unwrap();
        assert_eq!(line, "\r\n");
        socket.get_mut().write_all(
            b"4\r\n0123\r\n4\r\n4567\r\n0\r\n\r\nGET /goose/data HTTP/1.1\r\nHost: localhost\r\nRange: bytes=2-5\r\nConnection: close\r\n\r\n"
        ).await.unwrap();
        let mut rest = String::new();
        socket.read_to_string(&mut rest).await.unwrap();
        assert!(rest.starts_with("HTTP/1.1 200 "), "{rest}");
        assert!(rest.contains("HTTP/1.1 206 "), "{rest}");
        assert!(rest.ends_with("\r\n\r\n2345"), "{rest}");
    }

    #[tokio::test]
    async fn both_attempt_headers_share_a_label_and_s1_wins() {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "obj", b"data").await;
        let (endpoint, stats) = start(dir.path(), ReadFaults::default()).await;
        for headers in [
            vec![("x-goose-attempt", "run")],
            vec![("x-s1-attempt", "run")],
            vec![("x-goose-attempt", "ignored"), ("x-s1-attempt", "run")],
        ] {
            assert_eq!(
                request(&endpoint, "GET", "/goose/obj", &headers)
                    .await
                    .status,
                200
            );
        }
        let snapshot = stats.snapshot(None);
        assert_eq!(snapshot["by_attempt"]["run"]["requests"], 3);
        assert_eq!(snapshot["by_attempt"]["run"]["body_bytes"], 12);
        assert!(snapshot["by_attempt"].get("ignored").is_none());
    }

    #[tokio::test]
    async fn attempt_stats_and_cache_observations_keep_object_counts() {
        let dir = tempfile::tempdir().unwrap();
        let (endpoint, stats) = start(dir.path(), ReadFaults::default()).await;
        write_file(dir.path(), "source/data", b"12345678").await;
        let first = request(
            &endpoint,
            "GET",
            "/goose/source/data",
            &[("Range", "bytes=0-3"), ("x-goose-attempt", "first")],
        )
        .await;
        assert_eq!(first.body, b"1234");
        let second = request(
            &endpoint,
            "GET",
            "/goose/source/data",
            &[("x-goose-attempt", "second")],
        )
        .await;
        assert_eq!(second.body, b"12345678");

        let cache = request(&endpoint, "GET", "/__cache?prefix=source/", &[]).await;
        let observed: serde_json::Value = serde_json::from_slice(&cache.body).unwrap();
        assert_eq!(cache.status, 200);
        assert!(
            observed["objects"]["source/data"]["resident_pages_before"]
                .as_u64()
                .is_some()
        );
        let query = request(
            &endpoint,
            "GET",
            "/__stats?prefix=source/&attempt=first",
            &[],
        )
        .await;
        let selected: serde_json::Value = serde_json::from_slice(&query.body).unwrap();
        assert_eq!(selected["by_request_type"]["range"]["requests"], 1);
        assert_eq!(selected["by_request_type"]["get"]["requests"], 0);
        assert_eq!(selected["server"]["bytes_sent"], 12);
        let total = stats.snapshot(None);
        assert_eq!(total["by_prefix"]["requests"], 2);
        assert_eq!(total["by_attempt"]["second"]["requests"], 1);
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
