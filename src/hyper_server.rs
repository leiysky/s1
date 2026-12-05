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

//! The Hyper compatibility transport.

use std::sync::Arc;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tokio::sync::watch;

use crate::{BodyAccounting, ResBody};

type Body = http_body_util::combinators::UnsyncBoxBody<Bytes, std::io::Error>;

pub(super) async fn serve(
    stream: TcpStream,
    server: Arc<crate::Server>,
    stopped: watch::Receiver<bool>,
    connection_id: u64,
) {
    let budget = server.config.faults.short_read_bytes;
    if budget == 0 {
        serve_connection(TokioIo::new(stream), server, stopped, connection_id).await;
    } else {
        serve_connection(
            TruncatingIo::new(stream, budget),
            server,
            stopped,
            connection_id,
        )
        .await;
    }
}

fn to_hyper_body(body: ResBody) -> Body {
    match body {
        ResBody::Bytes(bytes) => Full::new(bytes)
            .map_err(|never| match never {})
            .boxed_unsync(),
        ResBody::File(body) => FileBody {
            file: Some(tokio::fs::File::from_std(body.file)),
            offset: Some(body.offset),
            remaining: body.remaining,
            bytes_per_second: body.rate,
            pacing_start: tokio::time::Instant::now(),
            total: body.remaining,
            pending: None,
            accounting: body.accounting,
        }
        .boxed_unsync(),
    }
}

async fn serve_connection(
    io: impl hyper::rt::Read + hyper::rt::Write + Unpin,
    server: Arc<crate::Server>,
    mut stopped: tokio::sync::watch::Receiver<bool>,
    connection_id: u64,
) {
    let ordinal = std::sync::atomic::AtomicU64::new(1);
    let service = service_fn(move |request| {
        let ordinal = ordinal.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let server = Arc::clone(&server);
        async move {
            let request = request.map(|body: hyper::body::Incoming| {
                body.map_err(std::io::Error::other).boxed_unsync()
            });
            let response = server.handle(request, connection_id, ordinal).await;
            Ok::<_, std::convert::Infallible>(response.map(to_hyper_body))
        }
    });
    let builder = hyper::server::conn::http1::Builder::new();
    let connection = builder.serve_connection(io, service);
    tokio::pin!(connection);
    tokio::select! {
        biased;
        () = async { let _ = stopped.wait_for(|stop| *stop).await; } => {
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        }
        _ = &mut connection => {}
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
    offset: Option<u64>,
    remaining: u64,
    bytes_per_second: u64,
    pacing_start: tokio::time::Instant,
    total: u64,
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
        use tokio::io::{AsyncReadExt, AsyncSeekExt};

        // Each chunk costs one blocking-pool hop, so the chunk is large enough to keep the
        // read overhead in the noise: see the throughput note in the README.
        const CHUNK: u64 = 4 * 1024 * 1024;
        loop {
            if let Some(pending) = self.pending.take() {
                let mut pending = pending;
                match pending.as_mut().poll(cx) {
                    std::task::Poll::Ready((file, result)) => {
                        self.file = Some(file);
                        match result {
                            Ok(bytes) => {
                                self.remaining = self.remaining.saturating_sub(bytes.len() as u64);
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
            let take = self.remaining.min(CHUNK) as usize;
            let offset = self.offset.take();
            let rate = self.bytes_per_second;
            let pacing_start = self.pacing_start;
            let cumulative = self.total - self.remaining + take as u64;
            let pacing = Arc::clone(&self.accounting);
            self.pending = Some(Box::pin(async move {
                if let Some(offset) = offset {
                    if let Err(error) = file.seek(std::io::SeekFrom::Start(offset)).await {
                        return (file, Err(error));
                    }
                }
                let mut buffer = vec![0_u8; take];
                match file.read_exact(&mut buffer).await {
                    Ok(_) => {
                        if rate > 0 {
                            // The real sleep, not an estimate, is what the caller sees
                            // as injected delay.
                            let deadline = pacing_start
                                + std::time::Duration::from_secs_f64(
                                    cumulative as f64 / rate as f64,
                                );
                            let before = tokio::time::Instant::now();
                            if before < deadline {
                                tokio::time::sleep_until(deadline).await;
                                pacing.add_injected(before.elapsed());
                            }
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
