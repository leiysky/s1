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

use std::fs::File;
use std::io::{self, Read, Seek};
use std::path::Path;
use std::time::Duration;

use tempfile::NamedTempFile;

use super::*;

impl Server {
    pub(super) async fn copy_object(self: &Arc<Self>, path: &str, headers: &HeaderMap) -> Handled {
        let (dest, key) = match self.object_path(path) {
            Ok(pair) => pair,
            Err(h) => return *h,
        };
        let injected = self.inject_latency().await;
        self.copy_to(dest, key, headers, false, injected).await
    }

    pub(super) async fn copy_to(
        self: &Arc<Self>,
        dest: PathBuf,
        key: String,
        headers: &HeaderMap,
        part: bool,
        injected: Duration,
    ) -> Handled {
        let server = Arc::clone(self);
        let dest_key = key.clone();
        let headers = headers.clone();
        let result = tokio::task::spawn_blocking(move || {
            let source = server.copy_source(&headers)?;
            // A self-copy must keep the source current from open through publication.
            // Other copies only need the destination lock when publishing.
            let lock = || server.key_lock(&dest_key);
            let guard = (source == dest).then(lock);
            let (temp, meta) = stage_copy(&source, &dest, &headers, part)?;
            let _guard = guard.unwrap_or_else(lock);
            if !part {
                check_destination(&dest, &headers)?;
            }
            temp.persist(dest)
                .map_err(|e| Box::new(io_error_handled(&e.error)))?;
            Ok(meta)
        })
        .await
        .unwrap_or_else(|e| Err(Box::new(io_error_handled(&io::Error::other(e)))));
        let mut h = match result {
            Ok(meta) => {
                let tag = if part {
                    "CopyPartResult"
                } else {
                    "CopyObjectResult"
                };
                let body = format!(
                    r#"<?xml version="1.0" encoding="UTF-8"?><{tag} xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><ETag>{}</ETag><LastModified>{}</LastModified></{tag}>"#,
                    metadata_tag(&meta),
                    iso8601(metadata::modified(&meta))
                );
                xml_response(body, key, injected)
            }
            Err(h) => {
                let mut h = *h;
                h.stats_key = key;
                h.injected = injected;
                h
            }
        };
        if part {
            h.kind_override = Some("upload_part");
        }
        h
    }

    fn copy_source(&self, headers: &HeaderMap) -> Result<PathBuf, Box<Handled>> {
        let source = header_str(headers, "x-amz-copy-source").unwrap_or_default();
        let (source, query) = source.split_once('?').unwrap_or((source, ""));
        if parse_query(query)
            .get("versionId")
            .is_some_and(|v| v != "null")
        {
            return Err(Box::new(error_handled(
                StatusCode::NOT_FOUND,
                "NoSuchVersion",
                "no such version",
            )));
        }
        let decoded = percent_decode(source);
        let Some((bucket, key)) = decoded
            .strip_prefix('/')
            .unwrap_or(&decoded)
            .split_once('/')
        else {
            return Err(Box::new(error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "invalid copy source",
            )));
        };
        if bucket != self.config.bucket {
            return Err(Box::new(error_handled(
                StatusCode::NOT_FOUND,
                "NoSuchBucket",
                "unknown bucket",
            )));
        }
        if !valid_object_key(key) {
            return Err(Box::new(error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "invalid source key",
            )));
        }
        Ok(self.config.root.join(key))
    }
}

/// Unlike GET, UploadPartCopy requires both endpoints to be inside the source.
fn copy_range(value: &str, length: u64) -> Option<std::ops::Range<u64>> {
    let (first, last) = value.strip_prefix("bytes=")?.split_once('-')?;
    if !first
        .bytes()
        .chain(last.bytes())
        .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let first = first.parse::<u64>().ok()?;
    let last = last.parse::<u64>().ok()?;
    (first <= last && last < length).then(|| first..last + 1)
}

fn stage_copy(
    source: &Path,
    dest: &Path,
    headers: &HeaderMap,
    part: bool,
) -> Result<(NamedTempFile, std::fs::Metadata), Box<Handled>> {
    let parent = dest.parent().unwrap();
    let io_error = |e: io::Error| Box::new(io_error_handled(&e));
    // Pin a single inode across validation, metadata and data copy.
    let mut input = File::open(source).map_err(|e| {
        if e.kind() == io::ErrorKind::NotFound {
            Box::new(error_handled(
                StatusCode::NOT_FOUND,
                "NoSuchKey",
                "no such copy source",
            ))
        } else {
            io_error(e)
        }
    })?;
    let meta = input.metadata().map_err(io_error)?;
    if !meta.is_file() {
        return Err(Box::new(error_handled(
            StatusCode::NOT_FOUND,
            "NoSuchKey",
            "no such copy source",
        )));
    }
    if metadata::read_condition(
        headers,
        &metadata_tag(&meta),
        metadata::modified(&meta),
        true,
    )
    .is_some()
    {
        return Err(Box::new(precondition_failed()));
    }
    if !part {
        std::fs::create_dir_all(parent).map_err(io_error)?;
    }
    let mut temp = tempfile::Builder::new()
        .prefix(".tmp-")
        .tempfile_in(parent)
        .map_err(io_error)?;
    if part && let Some(value) = headers.get("x-amz-copy-source-range") {
        let Some(range) = value.to_str().ok().and_then(|v| copy_range(v, meta.len())) else {
            return Err(Box::new(error_handled(
                StatusCode::RANGE_NOT_SATISFIABLE,
                "InvalidRange",
                "invalid source range",
            )));
        };
        input
            .seek(io::SeekFrom::Start(range.start))
            .map_err(io_error)?;
        let size = range.end - range.start;
        if io::copy(&mut input.take(size), temp.as_file_mut()).map_err(io_error)? != size {
            return Err(io_error(io::ErrorKind::UnexpectedEof.into()));
        }
    } else {
        copy_part(&mut input, temp.as_file_mut(), true).map_err(io_error)?;
        if !part {
            let fields = if header_str(headers, "x-amz-metadata-directive") == Some("REPLACE") {
                metadata::capture(headers)
            } else {
                metadata::load(&input).map_err(io_error)?
            };
            metadata::save(temp.path(), &fields).map_err(io_error)?;
        }
    }
    let meta = temp.as_file().metadata().map_err(io_error)?;
    Ok((temp, meta))
}

/// Build an append as a private replacement. The caller rechecks the source
/// tag under the destination lock, including absence on the first append.
pub(super) async fn stage_append(
    path: PathBuf,
    temporary: PathBuf,
    offset: u64,
    fields: metadata::Fields,
) -> Result<(Option<String>, std::fs::Metadata), Box<Handled>> {
    tokio::task::spawn_blocking(move || {
        let io_error = |e: io::Error| Box::new(io_error_handled(&e));
        let invalid = || {
            Box::new(error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidWriteOffset",
                "offset must equal the current object size",
            ))
        };
        let mut input = match File::open(path) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if offset != 0 {
                    return Err(invalid());
                }
                metadata::save(&temporary, &fields).map_err(io_error)?;
                return Ok((None, std::fs::metadata(temporary).map_err(io_error)?));
            }
            Err(e) => return Err(io_error(e)),
        };
        let current = input.metadata().map_err(io_error)?;
        if !current.is_file() || current.len() != offset {
            return Err(invalid());
        }
        let fields = if offset == 0 {
            fields
        } else {
            metadata::load(&input).map_err(io_error)?
        };
        let mut combined = tempfile::Builder::new()
            .prefix(".tmp-")
            .tempfile_in(temporary.parent().unwrap())
            .map_err(io_error)?;
        copy_part(&mut input, combined.as_file_mut(), true).map_err(io_error)?;
        let mut tail = File::open(&temporary).map_err(io_error)?;
        copy_part(&mut tail, combined.as_file_mut(), false).map_err(io_error)?;
        metadata::save(combined.path(), &fields).map_err(io_error)?;
        let file = combined.persist(temporary).map_err(|e| io_error(e.error))?;
        Ok((
            Some(metadata_tag(&current)),
            file.metadata().map_err(io_error)?,
        ))
    })
    .await
    .map_err(|e| Box::new(io_error_handled(&io::Error::other(e))))?
}
