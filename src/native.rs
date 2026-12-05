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

//! Blocking HTTP/1 transport for path-style object storage.

use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::net::TcpStream;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, Version, header};
use http_body::{Body, Frame};
use http_body_util::BodyExt;
use tokio::{runtime::Handle, sync::watch};

use crate::{FileResponse, ResBody, Server};

const MAX_HEAD: usize = 64 * 1024;
const CHUNK: usize = 1024 * 1024;
const IDLE_POLL: Duration = Duration::from_millis(250);
const KEEP_ALIVE_IDLE: Duration = Duration::from_secs(2);
const IO_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) fn start_connection(
    stream: tokio::net::TcpStream,
    server: Arc<Server>,
    stopped: watch::Receiver<bool>,
    connection: u64,
) -> io::Result<tokio::sync::oneshot::Receiver<()>> {
    let runtime = Handle::current();
    let (finished, done) = tokio::sync::oneshot::channel();
    std::thread::Builder::new().spawn(move || {
        let _ = serve(stream, server, stopped, connection, runtime);
        let _ = finished.send(());
    })?;
    Ok(done)
}

fn serve(
    stream: tokio::net::TcpStream,
    server: Arc<Server>,
    stopped: watch::Receiver<bool>,
    connection: u64,
    runtime: Handle,
) -> io::Result<()> {
    let mut socket = stream.into_std()?;
    socket.set_nonblocking(false)?;
    socket.set_nodelay(true)?;
    socket.set_write_timeout(Some(IO_TIMEOUT))?;
    let mut input = BufReader::with_capacity(64 * 1024, socket.try_clone()?);

    let mut ordinal = 0;
    let mut idle_since = Instant::now();
    while !should_stop(&stopped) {
        socket.set_read_timeout(Some(IDLE_POLL))?;
        match input.fill_buf() {
            Ok([]) => break,
            Ok(_) => {}
            Err(error) if timed_out(&error) => {
                if idle_since.elapsed() >= KEEP_ALIVE_IDLE {
                    break;
                }
                continue;
            }
            Err(error) => return Err(error),
        }
        if should_stop(&stopped) {
            break;
        }
        socket.set_read_timeout(Some(IO_TIMEOUT))?;
        let (request, framing) = match parse_request(&mut input) {
            Ok(request) => request,
            Err(error) => {
                socket.write_all(
                    b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
                )?;
                return Err(error);
            }
        };
        let is_head = request.method() == Method::HEAD;
        let version = request.version();
        let keep_alive = if has_token(request.headers(), header::CONNECTION, "close") {
            false
        } else {
            version == Version::HTTP_11
                || has_token(request.headers(), header::CONNECTION, "keep-alive")
        };
        if request.headers().contains_key(header::EXPECT) {
            if !has_token(request.headers(), header::EXPECT, "100-continue") {
                socket.write_all(b"HTTP/1.1 417 Expectation Failed\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")?;
                break;
            }
            if framing != Framing::Done {
                socket.write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
            }
        }

        let state = Arc::new(Mutex::new(Inbound { input, framing }));
        let request = request.map(|()| RequestBody(Arc::clone(&state)).boxed_unsync());
        ordinal += 1;
        let response = runtime.block_on(server.handle(request, connection, ordinal));
        let inbound = Arc::into_inner(state)
            .expect("the handler released the request body")
            .into_inner()
            .expect("request reader did not panic");
        let keep_alive = keep_alive && inbound.framing == Framing::Done && !should_stop(&stopped);
        input = inbound.input;
        let whole_body = write_response(
            &mut socket,
            version,
            is_head,
            keep_alive,
            server.config.faults.short_read_bytes,
            response,
            &runtime,
        )?;
        idle_since = Instant::now();
        if !keep_alive || !whole_body {
            break;
        }
    }
    Ok(())
}

fn should_stop(stopped: &watch::Receiver<bool>) -> bool {
    *stopped.borrow() || stopped.has_changed().is_err()
}

fn timed_out(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
    )
}

fn invalid_data() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid HTTP message")
}

fn bounded_line(
    input: &mut impl BufRead,
    remaining: &mut usize,
    line: &mut Vec<u8>,
) -> io::Result<()> {
    line.clear();
    let read = input.take(*remaining as u64).read_until(b'\n', line)?;
    if read == 0 || !line.ends_with(b"\r\n") {
        return Err(invalid_data());
    }
    *remaining -= read;
    Ok(())
}

fn parse_request(input: &mut impl BufRead) -> io::Result<(Request<()>, Framing)> {
    let mut raw = Vec::with_capacity(1024);
    let mut line = Vec::with_capacity(256);
    let mut remaining = MAX_HEAD;
    loop {
        bounded_line(input, &mut remaining, &mut line)?;
        raw.extend_from_slice(&line);
        if line == b"\r\n" {
            break;
        }
    }
    let mut headers = [httparse::EMPTY_HEADER; 96];
    let mut parsed = httparse::Request::new(&mut headers);
    if !parsed
        .parse(&raw)
        .map_err(|_| invalid_data())?
        .is_complete()
    {
        return Err(invalid_data());
    }
    let method = parsed.method.ok_or_else(invalid_data)?;
    let target = parsed.path.ok_or_else(invalid_data)?;
    let version = match parsed.version {
        Some(0) => Version::HTTP_10,
        Some(1) => Version::HTTP_11,
        _ => return Err(invalid_data()),
    };
    if !target.starts_with('/') {
        return Err(invalid_data());
    }
    let mut request = Request::builder()
        .method(method)
        .uri(target)
        .version(version);
    for field in parsed.headers {
        request = request.header(field.name, field.value);
    }
    let request = request.body(()).map_err(|_| invalid_data())?;
    let headers = request.headers();
    if version == Version::HTTP_11 && !headers.contains_key(header::HOST) {
        return Err(invalid_data());
    }
    let length = singleton(headers, header::CONTENT_LENGTH)?;
    let transfer = singleton(headers, header::TRANSFER_ENCODING)?;
    let framing = match (length, transfer) {
        (None, None) => Framing::Done,
        (Some(length), None) => {
            let raw = length.as_bytes();
            if raw.is_empty() || !raw.iter().all(u8::is_ascii_digit) {
                return Err(invalid_data());
            }
            match length
                .to_str()
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
            {
                Some(0) => Framing::Done,
                Some(length) => Framing::Fixed(length),
                None => return Err(invalid_data()),
            }
        }
        (None, Some(value))
            if version == Version::HTTP_11 && value.as_bytes().eq_ignore_ascii_case(b"chunked") =>
        {
            Framing::Chunked {
                remaining: 0,
                end: false,
            }
        }
        _ => return Err(invalid_data()),
    };
    Ok((request, framing))
}

fn singleton(headers: &HeaderMap, name: HeaderName) -> io::Result<Option<&HeaderValue>> {
    let mut values = headers.get_all(name).into_iter();
    let first = values.next();
    if values.next().is_some() {
        return Err(invalid_data());
    }
    Ok(first)
}

fn has_token(headers: &HeaderMap, name: HeaderName, token: &str) -> bool {
    headers.get_all(name).iter().any(|value| {
        value.to_str().is_ok_and(|value| {
            value
                .split(',')
                .any(|candidate| candidate.trim().eq_ignore_ascii_case(token))
        })
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Framing {
    Done,
    Fixed(u64),
    Chunked { remaining: u64, end: bool },
    Failed,
}

struct Inbound {
    input: BufReader<TcpStream>,
    framing: Framing,
}

impl Inbound {
    fn next(&mut self) -> io::Result<Option<Bytes>> {
        let (count, chunked) = match self.framing {
            Framing::Done | Framing::Failed => return Ok(None),
            Framing::Fixed(count) => (count, false),
            Framing::Chunked { remaining, end } => {
                let Some(count) = self.next_chunk(remaining, end)? else {
                    self.framing = Framing::Done;
                    return Ok(None);
                };
                (count, true)
            }
        };
        let to_read = count.min(CHUNK as u64) as usize;
        let mut bytes = vec![0; to_read];
        let read = self.input.read(&mut bytes)?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "request body ended early",
            ));
        }
        bytes.truncate(read);
        let left = count - read as u64;
        self.framing = if chunked {
            Framing::Chunked {
                remaining: left,
                end: left == 0,
            }
        } else if left == 0 {
            Framing::Done
        } else {
            Framing::Fixed(left)
        };
        Ok(Some(Bytes::from(bytes)))
    }

    fn next_chunk(&mut self, remaining: u64, end: bool) -> io::Result<Option<u64>> {
        if remaining != 0 {
            return Ok(Some(remaining));
        }
        if end {
            let mut delimiter = [0; 2];
            self.input.read_exact(&mut delimiter)?;
            if &delimiter != b"\r\n" {
                return Err(invalid_data());
            }
        }
        let mut line = Vec::new();
        bounded_line(&mut self.input, &mut 4096, &mut line)?;
        let size = line[..line.len() - 2]
            .split(|byte| *byte == b';')
            .next()
            .unwrap_or_default();
        if size.is_empty() || !size.iter().all(u8::is_ascii_hexdigit) {
            return Err(invalid_data());
        }
        let size = std::str::from_utf8(size).map_err(|_| invalid_data())?;
        let count = u64::from_str_radix(size, 16).map_err(|_| invalid_data())?;
        if count != 0 {
            return Ok(Some(count));
        }
        let mut remaining = MAX_HEAD;
        loop {
            bounded_line(&mut self.input, &mut remaining, &mut line)?;
            if line == b"\r\n" {
                return Ok(None);
            }
        }
    }
}

struct RequestBody(Arc<Mutex<Inbound>>);

impl Body for RequestBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<Frame<Bytes>>>> {
        let mut inbound = self.0.lock().expect("request reader did not panic");
        let next = match inbound.next() {
            Ok(data) => data.map(|data| Ok(Frame::data(data))),
            Err(error) => {
                inbound.framing = Framing::Failed;
                Some(Err(error))
            }
        };
        Poll::Ready(next)
    }
}

fn write_response(
    socket: &mut TcpStream,
    version: Version,
    is_head: bool,
    keep_alive: bool,
    short_read: u64,
    response: Response<ResBody>,
    runtime: &Handle,
) -> io::Result<bool> {
    let (parts, body) = response.into_parts();
    let version = if version == Version::HTTP_10 {
        "HTTP/1.0"
    } else {
        "HTTP/1.1"
    };
    let truncated =
        matches!(&body, ResBody::File(file) if short_read > 0 && short_read < file.remaining);
    let connection = if keep_alive && !truncated {
        "keep-alive"
    } else {
        "close"
    };
    let mut head = Vec::with_capacity(512);
    write!(
        head,
        "{version} {} {}\r\nConnection: {connection}\r\n",
        parts.status.as_u16(),
        parts.status.canonical_reason().unwrap_or("")
    )?;
    for (name, value) in &parts.headers {
        write!(head, "{}: ", name.as_str())?;
        head.extend_from_slice(value.as_bytes());
        head.extend_from_slice(b"\r\n");
    }
    head.extend_from_slice(b"\r\n");
    socket.write_all(&head)?;
    if is_head {
        return Ok(true);
    }
    match body {
        ResBody::Bytes(bytes) => socket.write_all(&bytes)?,
        ResBody::File(file) => {
            write_file(socket, file, short_read, runtime)?;
        }
    }
    Ok(!truncated)
}

fn write_file(
    socket: &mut TcpStream,
    response: FileResponse,
    short_read: u64,
    runtime: &Handle,
) -> io::Result<()> {
    let mut file = runtime.block_on(response.file.into_std());
    let mut offset = response.offset;
    let mut remaining = if short_read > 0 {
        response.remaining.min(short_read)
    } else {
        response.remaining
    };
    let total = remaining;
    let pacing_start = Instant::now();
    while remaining != 0 {
        let count = if response.rate == 0 {
            // Linux caps one sendfile call below 2 GiB. A short write advances the
            // offset and the same loop handles both the cap and interrupted writes.
            remaining.min(0x7fff_f000) as usize
        } else {
            let count = remaining.min(CHUNK as u64) as usize;
            let due = Duration::from_secs_f64(
                (total - remaining + count as u64) as f64 / response.rate as f64,
            );
            if let Some(wait) = due.checked_sub(pacing_start.elapsed()) {
                let before = Instant::now();
                std::thread::sleep(wait);
                response.accounting.add_injected(before.elapsed());
            }
            count
        };
        let sent = match sendfile(socket, &file, &mut offset, count) {
            Ok(sent) => sent,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::Unsupported | io::ErrorKind::InvalidInput
                ) =>
            {
                file.seek(SeekFrom::Start(offset))?;
                let mut buffer = vec![0; count.min(CHUNK)];
                let sent = file.read(&mut buffer)?;
                socket.write_all(&buffer[..sent])?;
                offset += sent as u64;
                sent
            }
            Err(error) => return Err(error),
        };
        if sent == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "object changed during read",
            ));
        }
        response.accounting.add_bytes(sent);
        remaining -= sent as u64;
    }
    response.accounting.finish();
    Ok(())
}

#[cfg(target_os = "linux")]
fn sendfile(socket: &TcpStream, file: &File, offset: &mut u64, count: usize) -> io::Result<usize> {
    rustix::fs::sendfile(socket, file, Some(offset), count).map_err(Into::into)
}

#[cfg(target_vendor = "apple")]
fn sendfile(socket: &TcpStream, file: &File, offset: &mut u64, count: usize) -> io::Result<usize> {
    use std::os::fd::AsRawFd as _;

    let mut sent = count as libc::off_t;
    // The descriptors are live, and sendfile writes the number of bytes sent to sent.
    let result = unsafe {
        libc::sendfile(
            file.as_raw_fd(),
            socket.as_raw_fd(),
            *offset as libc::off_t,
            &mut sent,
            std::ptr::null_mut(),
            0,
        )
    };
    if result != 0 && sent == 0 {
        return Err(io::Error::last_os_error());
    }
    *offset += sent as u64;
    Ok(sent as usize)
}

#[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
fn sendfile(
    _socket: &TcpStream,
    _file: &File,
    _offset: &mut u64,
    _count: usize,
) -> io::Result<usize> {
    Err(io::ErrorKind::Unsupported.into())
}
