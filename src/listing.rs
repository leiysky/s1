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

use super::*;

fn url_encode(value: &str) -> String {
    use std::fmt::Write;
    let mut result = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~/".contains(&byte) {
            result.push(byte as char);
        } else {
            write!(result, "%{byte:02X}").unwrap();
        }
    }
    result
}

impl Server {
    pub(super) async fn list_objects(&self, bucket: &str, params: &Params) -> Handled {
        if bucket != self.config.bucket {
            return error_handled(StatusCode::NOT_FOUND, "NoSuchBucket", "unknown bucket");
        }
        let injected = self.inject_latency().await;
        let prefix = params.get("prefix").cloned().unwrap_or_default();
        let delimiter = params.get("delimiter").cloned().unwrap_or_default();
        let versions = params.contains_key("versions");
        let v2 = params.get("list-type").is_some_and(|v| v == "2");
        let after = if versions {
            params.get("key-marker")
        } else if v2 {
            params
                .get("continuation-token")
                .or_else(|| params.get("start-after"))
        } else {
            params.get("marker")
        };
        let Ok(max_keys) = params
            .get("max-keys")
            .map_or(Ok(DEFAULT_MAX_KEYS), |v| v.parse::<usize>())
        else {
            return error_handled(
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "invalid max-keys",
            );
        };
        let max_keys = max_keys.min(DEFAULT_MAX_KEYS);
        let root = self.config.root.clone();
        let query_prefix = prefix.clone();
        let group = delimiter.clone();
        let marker = after.cloned().unwrap_or_default();
        let listed = tokio::task::spawn_blocking(move || {
            let mut page = ListingPage {
                prefix: &query_prefix,
                after: &marker,
                delimiter: &group,
                limit: if max_keys == 0 { 0 } else { max_keys + 1 },
                entries: Vec::new(),
            };
            if max_keys != 0 {
                page.visit(&root, "")?;
            }
            Ok::<_, std::io::Error>(page.entries)
        })
        .await;
        let mut entries = match listed {
            Ok(Ok(entries)) => entries,
            Ok(Err(error)) => return io_error_handled(&error),
            Err(error) => return io_error_handled(&std::io::Error::other(error)),
        };
        let truncated = entries.len() > max_keys;
        entries.truncate(max_keys);
        let url = params.get("encoding-type").is_some_and(|v| v == "url");
        let encode = |s: &str| if url { url_encode(s) } else { escape(s) };
        let root_tag = if versions {
            "ListVersionsResult"
        } else {
            "ListBucketResult"
        };
        let mut body = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><{root_tag} xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>{}</Name><Prefix>{}</Prefix><MaxKeys>{max_keys}</MaxKeys><IsTruncated>{truncated}</IsTruncated>"#,
            escape(bucket),
            encode(&prefix)
        );
        if v2 {
            body.push_str(&format!("<KeyCount>{}</KeyCount>", entries.len()));
        }
        if url {
            body.push_str("<EncodingType>url</EncodingType>");
        }
        if !delimiter.is_empty() {
            body.push_str(&format!("<Delimiter>{}</Delimiter>", encode(&delimiter)));
        }
        for (name, tag) in [
            ("start-after", "StartAfter"),
            ("marker", "Marker"),
            ("key-marker", "KeyMarker"),
            ("version-id-marker", "VersionIdMarker"),
            ("continuation-token", "ContinuationToken"),
        ] {
            if let Some(value) = params.get(name) {
                let value = if name == "continuation-token" {
                    escape(value)
                } else {
                    encode(value)
                };
                body.push_str(&format!("<{tag}>{value}</{tag}>"));
            }
        }
        if truncated && let Some(last) = entries.last() {
            let key = last.key();
            if versions {
                body.push_str(&format!(
                    "<NextKeyMarker>{}</NextKeyMarker><NextVersionIdMarker>null</NextVersionIdMarker>",
                    encode(key),
                ));
            } else if v2 {
                body.push_str(&format!(
                    "<NextContinuationToken>{}</NextContinuationToken>",
                    escape(key)
                ));
            } else {
                body.push_str(&format!("<NextMarker>{}</NextMarker>", encode(key)));
            }
        }
        // The page boundary is determined in combined key order. Group XML
        // elements by type for readers that deserialize each run into a Vec.
        let mut groups = String::new();
        for entry in entries {
            match entry {
                Listed::Object { key, metadata } => {
                    let (tag, version) = if versions {
                        (
                            "Version",
                            "<VersionId>null</VersionId><IsLatest>true</IsLatest>",
                        )
                    } else {
                        ("Contents", "")
                    };
                    body.push_str(&format!(
                        "<{tag}><Key>{}</Key>{version}<Size>{}</Size><LastModified>{}</LastModified><ETag>{}</ETag><StorageClass>STANDARD</StorageClass></{tag}>",
                        encode(&key),
                        metadata.len(),
                        iso8601(metadata::modified(&metadata)),
                        metadata_tag(&metadata),
                    ));
                }
                Listed::Prefix(key) => groups.push_str(&format!(
                    "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
                    encode(&key)
                )),
            }
        }
        body.push_str(&groups);
        body.push_str(&format!("</{root_tag}>"));
        xml_response(body, prefix, injected)
    }
}

/// One object as a listing reports it.
pub(super) enum Listed {
    Object {
        key: String,
        metadata: std::fs::Metadata,
    },
    Prefix(String),
}

impl Listed {
    pub(super) fn key(&self) -> &str {
        match self {
            Self::Object { key, .. } | Self::Prefix(key) => key,
        }
    }
}

pub(super) struct ListingPage<'a> {
    pub(super) prefix: &'a str,
    pub(super) after: &'a str,
    pub(super) delimiter: &'a str,
    pub(super) limit: usize,
    pub(super) entries: Vec<Listed>,
}

impl ListingPage<'_> {
    /// Walk a page in key order and prune directories covered by the continuation
    /// token. Only the entries that can appear in this page need a metadata lookup.
    pub(super) fn visit(&mut self, dir: &std::path::Path, parent: &str) -> std::io::Result<()> {
        let mut children = Vec::new();
        let entries = match std::fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            if name.starts_with(".tmp-") || name.starts_with(".multipart-") || name == ".snapshots"
            {
                continue;
            }
            let kind = entry.file_type()?;
            if kind.is_dir() {
                let key = format!("{parent}{name}/");
                let in_prefix = key.starts_with(self.prefix) || self.prefix.starts_with(&key);
                let past_token = key.as_str() > self.after || self.after.starts_with(&key);
                if in_prefix && past_token {
                    children.push((key, entry, true));
                }
            } else if kind.is_file() {
                let key = format!("{parent}{name}");
                if key.starts_with(self.prefix) && key.as_str() > self.after {
                    children.push((key, entry, false));
                }
            }
        }
        children.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        for (key, entry, directory) in children {
            if self.entries.len() == self.limit {
                break;
            }
            // Compare the collapsed prefix itself with the cursor. Descendants
            // of a prefix already returned never consume another page slot.
            if !self.delimiter.is_empty()
                && let Some(suffix) = key.strip_prefix(self.prefix)
                && let Some(pos) = suffix.find(self.delimiter)
            {
                let group = &key[..self.prefix.len() + pos + self.delimiter.len()];
                if group > self.after
                    && self.entries.last().is_none_or(|last| last.key() != group)
                    && (!directory || tree_has_object(&entry.path())?)
                {
                    self.entries.push(Listed::Prefix(group.to_owned()));
                }
            } else if directory {
                self.visit(&entry.path(), &key)?;
            } else if let Ok(metadata) = entry.metadata() {
                self.entries.push(Listed::Object { key, metadata });
            }
        }
        Ok(())
    }
}

fn tree_has_object(dir: &std::path::Path) -> std::io::Result<bool> {
    let mut page = ListingPage {
        prefix: "",
        after: "",
        delimiter: "",
        limit: 1,
        entries: Vec::new(),
    };
    page.visit(dir, "")?;
    Ok(!page.entries.is_empty())
}
