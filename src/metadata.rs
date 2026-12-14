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

//! Store optional HTTP metadata on the staged inode so it follows the same
//! atomic publication, snapshot and lifetime rules as the bytes.

use std::collections::BTreeMap;
use std::fs::{File, Metadata};
use std::io;
use std::path::Path;
use std::time::{Duration, UNIX_EPOCH};

use http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use xattr::FileExt;

use crate::{Handled, error_handled, metadata_tag};

const ATTRIBUTE: &str = "user.s1.headers";
pub(super) type Fields = BTreeMap<String, String>;

fn allowed(key: &str) -> bool {
    matches!(
        key,
        "content-type" | "content-disposition" | "content-encoding" | "cache-control"
    ) || key.starts_with("x-amz-meta-")
}

pub(super) fn capture(headers: &HeaderMap) -> Fields {
    let mut fields = Fields::new();
    for (key, value) in headers {
        let key = key.as_str();
        if !allowed(key) {
            continue;
        }
        let Ok(value) = value.to_str() else { continue };
        if key == "content-encoding" {
            let encoding = value
                .split(',')
                .map(str::trim)
                .filter(|v| !v.eq_ignore_ascii_case("aws-chunked"))
                .collect::<Vec<_>>()
                .join(", ");
            if !encoding.is_empty() {
                fields.insert(key.to_owned(), encoding);
            }
        } else if key != "content-type" || value != "application/octet-stream" {
            fields.insert(key.to_owned(), value.to_owned());
        }
    }
    fields
}

pub(super) fn save(path: &Path, fields: &Fields) -> io::Result<()> {
    if !fields.is_empty() {
        xattr::set(path, ATTRIBUTE, &serde_json::to_vec(fields)?)?;
    }
    Ok(())
}

pub(super) fn load(file: &File) -> io::Result<Fields> {
    match file.get_xattr(ATTRIBUTE) {
        Ok(Some(data)) => Ok(serde_json::from_slice(&data)?),
        Ok(None) => Ok(Fields::new()),
        Err(e) if e.kind() == io::ErrorKind::Unsupported => Ok(Fields::new()),
        Err(e) => Err(e),
    }
}

pub(super) fn modified(meta: &Metadata) -> Duration {
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .unwrap_or_default()
}

pub(super) fn apply(
    headers: &mut HeaderMap,
    fields: Fields,
    params: &BTreeMap<String, String>,
) -> Result<(), Box<Handled>> {
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    for (key, value) in fields {
        if allowed(&key)
            && let Ok(key) = HeaderName::try_from(key)
            && let Ok(value) = HeaderValue::try_from(value)
        {
            headers.insert(key, value);
        }
    }
    if !params.is_empty() {
        for (query, name) in [
            ("response-content-type", header::CONTENT_TYPE),
            ("response-content-disposition", header::CONTENT_DISPOSITION),
            ("response-cache-control", header::CACHE_CONTROL),
            ("response-content-encoding", header::CONTENT_ENCODING),
            ("response-content-language", header::CONTENT_LANGUAGE),
            ("response-expires", header::EXPIRES),
        ] {
            if let Some(value) = params.get(query) {
                let value = HeaderValue::try_from(value).map_err(|_| {
                    Box::new(error_handled(
                        StatusCode::BAD_REQUEST,
                        "InvalidArgument",
                        "invalid response header",
                    ))
                })?;
                headers.insert(name, value);
            }
        }
    }
    Ok(())
}

pub(super) fn matches_tag(value: &str, tag: &str) -> bool {
    value
        .split(',')
        .map(str::trim)
        .any(|v| v == "*" || v == tag)
}

/// A validator takes precedence over the corresponding date condition.
/// Copy sources use the same conditions but always fail with 412.
pub(super) fn read_condition(
    headers: &HeaderMap,
    tag: &str,
    modified: Duration,
    source: bool,
) -> Option<StatusCode> {
    if headers.is_empty() {
        return None;
    }
    let names = if source {
        [
            "x-amz-copy-source-if-match",
            "x-amz-copy-source-if-unmodified-since",
            "x-amz-copy-source-if-none-match",
            "x-amz-copy-source-if-modified-since",
        ]
    } else {
        [
            "if-match",
            "if-unmodified-since",
            "if-none-match",
            "if-modified-since",
        ]
    };
    let get = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    let date = |name| get(name).and_then(|v| httpdate::parse_http_date(v).ok());
    let time = UNIX_EPOCH + Duration::from_secs(modified.as_secs());
    if get(names[0]).map_or_else(
        || date(names[1]).is_some_and(|d| time > d),
        |v| !matches_tag(v, tag),
    ) {
        return Some(StatusCode::PRECONDITION_FAILED);
    }
    if get(names[2]).map_or_else(
        || date(names[3]).is_some_and(|d| time <= d),
        |v| {
            v.split(',')
                .any(|t| matches_tag(t.trim().trim_start_matches("W/"), tag))
        },
    ) {
        return Some(if source {
            StatusCode::PRECONDITION_FAILED
        } else {
            StatusCode::NOT_MODIFIED
        });
    }
    None
}

/// Call with the destination key locked, immediately before publishing or deleting.
pub(super) fn may_replace(
    path: &Path,
    expected: Option<&str>,
    create_only: bool,
) -> io::Result<bool> {
    if expected.is_none() && !create_only {
        return Ok(true);
    }
    match std::fs::metadata(path) {
        Ok(m) => Ok(!create_only
            && m.is_file()
            && expected.is_some_and(|v| matches_tag(v, &metadata_tag(&m)))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(expected.is_none()),
        Err(e) => Err(e),
    }
}
