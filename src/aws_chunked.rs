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

//! AWS content framing is inside the HTTP body. Either transport may split a
//! line or a payload at any byte, or deliver several AWS chunks in one frame.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use bytes::{Buf, Bytes};
use http::{HeaderMap, header};
use http_body::{Body, Frame};
use http_body_util::BodyExt;

use crate::ReqBody;

pub(super) fn decode(headers: &HeaderMap, body: ReqBody) -> ReqBody {
    let encoded = headers.get_all(header::CONTENT_ENCODING).iter().any(|v| {
        v.to_str().is_ok_and(|value| {
            value
                .split(',')
                .any(|s| s.trim().eq_ignore_ascii_case("aws-chunked"))
        })
    }) || headers
        .get("x-amz-content-sha256")
        .is_some_and(|v| v.as_bytes().starts_with(b"STREAMING-"));
    if !encoded {
        return body;
    }
    let expected = headers
        .get("x-amz-decoded-content-length")
        .map(|v| v.to_str().ok()?.parse::<u64>().ok());
    Decoder {
        body,
        state: State::Size,
        input: Bytes::new(),
        line: Vec::new(),
        decoded: 0,
        expected,
    }
    .boxed_unsync()
}

enum State {
    Size,
    Payload(u64),
    Delimiter,
    Trailers,
    Done,
}

struct Decoder {
    body: ReqBody,
    state: State,
    input: Bytes,
    line: Vec<u8>,
    decoded: u64,
    expected: Option<Option<u64>>,
}

fn malformed() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid aws-chunked body")
}

impl Decoder {
    fn consume_line(&mut self) -> io::Result<()> {
        let count = self
            .input
            .iter()
            .position(|&b| b == b'\n')
            .map_or(self.input.len(), |i| i + 1);
        if self.line.len() + count > 8192 {
            return Err(malformed());
        }
        self.line.extend_from_slice(&self.input[..count]);
        self.input.advance(count);
        if !self.line.ends_with(b"\n") {
            return Ok(());
        }
        let line = self.line.strip_suffix(b"\r\n").ok_or_else(malformed)?;
        self.state = match self.state {
            State::Size => {
                let hex = line.split(|&b| b == b';').next().unwrap_or_default();
                if !hex.iter().all(u8::is_ascii_hexdigit) {
                    return Err(malformed());
                }
                match u64::from_str_radix(std::str::from_utf8(hex).map_err(|_| malformed())?, 16)
                    .map_err(|_| malformed())?
                {
                    0 => State::Trailers,
                    size => State::Payload(size),
                }
            }
            State::Delimiter if line.is_empty() => State::Size,
            State::Trailers if line.is_empty() => State::Done,
            State::Trailers if line.contains(&b':') => State::Trailers,
            _ => return Err(malformed()),
        };
        self.line.clear();
        Ok(())
    }
}

impl Body for Decoder {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<Frame<Bytes>>>> {
        loop {
            if self.input.is_empty() {
                match ready!(Pin::new(&mut self.body).poll_frame(cx)) {
                    Some(frame) => {
                        if let Ok(data) = frame?.into_data() {
                            self.input = data;
                        }
                        continue;
                    }
                    None if matches!(self.state, State::Done)
                        && self.expected.is_none_or(|len| len == Some(self.decoded)) =>
                    {
                        return Poll::Ready(None);
                    }
                    None => return Poll::Ready(Some(Err(malformed()))),
                }
            }
            match self.state {
                State::Payload(left) => {
                    let count = left.min(self.input.len() as u64);
                    self.state = if count == left {
                        State::Delimiter
                    } else {
                        State::Payload(left - count)
                    };
                    self.decoded += count;
                    return Poll::Ready(Some(Ok(Frame::data(self.input.split_to(count as usize)))));
                }
                State::Done => return Poll::Ready(Some(Err(malformed()))),
                _ => self.consume_line()?,
            }
        }
    }
}
