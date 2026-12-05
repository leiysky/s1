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

//! Per-request statistics, so a client-side timing can be split into server work and
//! everything else.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use http::Method;
use serde_json::json;

/// The kinds of request the store reports separately.
/// Every request type a caller can select in the statistics. `put_conditional` is a
/// write that carried a precondition and succeeded; `put_rejected` is one that lost and
/// answered 412.
pub const KINDS: [&str; 16] = [
    "head",
    "get",
    "range",
    "list",
    "put",
    "put_conditional",
    "put_rejected",
    "delete",
    "delete_batch",
    "multipart_init",
    "upload_part",
    "multipart_complete",
    "multipart_abort",
    "multipart_list",
    "multipart_rejected",
    "other",
];

/// Whether a request type carries data into the store rather than out of it.
pub fn is_write(kind: &str) -> bool {
    matches!(
        kind,
        "put"
            | "put_conditional"
            | "put_rejected"
            | "delete"
            | "delete_batch"
            | "upload_part"
            | "multipart_init"
            | "multipart_complete"
            | "multipart_abort"
            | "multipart_rejected"
    )
}

#[derive(Default, Debug, Clone)]
pub struct Totals {
    pub requests: u64,
    /// Bytes actually written as response bodies; a HEAD transfers none.
    pub body_bytes: u64,
    /// Object sizes advertised in `Content-Length`, kept apart from transferred bytes.
    pub content_length_bytes: u64,
    /// Time the server spent on the request, excluding injected delay. This covers
    /// reading the object and sending it, including time spent waiting for the client to
    /// take the bytes (backpressure), so it is not pure computation.
    pub server_elapsed_us: u64,
    /// Cumulative injected delay (latency and rate limiting), timed on its own so the
    /// two can be reported apart.
    pub injected_us: u64,
    /// The injected delay of reads and of writes, kept apart: a store that limits reads
    /// but not writes would otherwise flatter whichever side writes more.
    pub injected_read_us: u64,
    pub injected_write_us: u64,
    /// Fixed-bucket histogram of processing time, in microseconds.
    pub histogram_us: BTreeMap<u64, u64>,
    /// Objects removed by batch requests, which is not the number of requests: one
    /// request can delete many, and a caller tidying a run cares about the objects.
    pub deleted_objects: u64,
}

impl Totals {
    fn record(
        &mut self,
        kind: &str,
        body_bytes: u64,
        content_length: u64,
        processing: Duration,
        injected: Duration,
    ) {
        self.requests += 1;
        self.body_bytes += body_bytes;
        self.content_length_bytes += content_length;
        self.server_elapsed_us += processing.as_micros() as u64;
        self.injected_us += injected.as_micros() as u64;
        if is_write(kind) {
            self.injected_write_us += injected.as_micros() as u64;
        } else {
            self.injected_read_us += injected.as_micros() as u64;
        }
        *self.histogram_us.entry(bucket_us(processing)).or_default() += 1;
    }

    fn record_deleted(&mut self, deleted: u64) {
        self.deleted_objects += deleted;
    }

    fn merge(&mut self, other: &Totals) {
        self.requests += other.requests;
        self.body_bytes += other.body_bytes;
        self.content_length_bytes += other.content_length_bytes;
        self.server_elapsed_us += other.server_elapsed_us;
        self.injected_us += other.injected_us;
        self.injected_read_us += other.injected_read_us;
        self.injected_write_us += other.injected_write_us;
        self.deleted_objects += other.deleted_objects;
        for (bucket, count) in &other.histogram_us {
            *self.histogram_us.entry(*bucket).or_default() += count;
        }
    }

    fn quantile(&self, fraction: f64) -> u64 {
        let total: u64 = self.histogram_us.values().sum();
        if total == 0 {
            return 0;
        }
        let target = (total as f64 * fraction).ceil() as u64;
        let mut seen = 0;
        for (bucket, count) in &self.histogram_us {
            seen += count;
            if seen >= target {
                return *bucket;
            }
        }
        *self.histogram_us.keys().next_back().unwrap_or(&0)
    }

    fn to_json(&self) -> serde_json::Value {
        json!({
            "requests": self.requests,
            "body_bytes": self.body_bytes,
            "content_length_bytes": self.content_length_bytes,
            "server_elapsed_us_total": self.server_elapsed_us,
            "injected_us_total": self.injected_us,
            "injected_read_us_total": self.injected_read_us,
            "injected_write_us_total": self.injected_write_us,
            "deleted_objects": self.deleted_objects,
            "server_elapsed_us_mean": if self.requests == 0 {
                0.0
            } else {
                self.server_elapsed_us as f64 / self.requests as f64
            },
            "server_elapsed_us_p50": self.quantile(0.50),
            "server_elapsed_us_p95": self.quantile(0.95),
            "server_elapsed_us_p99": self.quantile(0.99),
            "histogram_us": self.histogram_us,
        })
    }
}

/// Processing-time bucket, in microseconds: 1, 2, 4, ... up to one second, then one
/// bucket. Finer than milliseconds because a served read is often far below one.
fn bucket_us(processing: Duration) -> u64 {
    let micros = processing.as_micros() as u64;
    if micros <= 1 {
        return 1;
    }
    if micros > 1_000_000 {
        return 1_048_576;
    }
    micros.next_power_of_two()
}

pub fn request_kind(method: &Method, query: &str, ranged: bool) -> &'static str {
    if query.contains("list-type=2") {
        "list"
    } else if *method == Method::HEAD {
        "head"
    } else if *method == Method::GET {
        // A ranged read transfers a different amount from a whole-object read, so the
        // two are reported apart and a throughput figure cannot mix them.
        if ranged { "range" } else { "get" }
    } else if *method == Method::PUT {
        "put"
    } else if *method == Method::DELETE {
        "delete"
    } else {
        "other"
    }
}

type ByKey = BTreeMap<String, BTreeMap<&'static str, Totals>>;

#[derive(Default, Debug)]
struct Shard {
    by_key: ByKey,
    by_attempt: BTreeMap<String, ByKey>,
}

#[derive(Default, Debug)]
pub struct Stats {
    shards: [Mutex<Shard>; 32],
    sent_bytes: AtomicU64,
    active: AtomicU64,
    peak: AtomicU64,
}

pub(crate) struct Observation {
    pub body_bytes: u64,
    pub content_length: u64,
    pub processing: Duration,
    pub injected: Duration,
    pub deleted_objects: u64,
}

pub(crate) struct Connection(Arc<Stats>);

impl Drop for Connection {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Stats {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn connection(self: &Arc<Self>) -> Connection {
        let active = self.active.fetch_add(1, Ordering::Relaxed) + 1;
        self.peak.fetch_max(active, Ordering::Relaxed);
        Connection(Arc::clone(self))
    }

    /// Records one served request against its bucket key.
    pub fn record(
        &self,
        kind: &'static str,
        key: &str,
        body_bytes: u64,
        content_length: u64,
        processing: Duration,
        injected: Duration,
    ) {
        self.observe(
            kind,
            key,
            None,
            Observation {
                body_bytes,
                content_length,
                processing,
                injected,
                deleted_objects: 0,
            },
        );
    }

    pub(crate) fn observe(
        &self,
        kind: &'static str,
        key: &str,
        attempt: Option<&str>,
        data: Observation,
    ) {
        let slot = hashcrew::xxhash::xxh3_64(key.as_bytes()) as usize % self.shards.len();
        let mut shard = self.shards[slot]
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let record = |by_key: &mut ByKey| {
            let totals = by_key
                .entry(key.to_owned())
                .or_default()
                .entry(kind)
                .or_default();
            totals.record(
                kind,
                data.body_bytes,
                data.content_length,
                data.processing,
                data.injected,
            );
            totals.record_deleted(data.deleted_objects);
        };
        record(&mut shard.by_key);
        if let Some(attempt) = attempt {
            record(shard.by_attempt.entry(attempt.to_owned()).or_default());
        }
        if !is_write(kind) {
            self.sent_bytes
                .fetch_add(data.body_bytes, Ordering::Relaxed);
        }
    }

    /// Totals for the keys under `prefix`, or for the whole bucket when it is empty.
    pub fn snapshot(&self, prefix: Option<&str>) -> serde_json::Value {
        self.filtered(prefix, None)
    }

    pub(crate) fn filtered(
        &self,
        prefix: Option<&str>,
        attempt: Option<&str>,
    ) -> serde_json::Value {
        let prefix = prefix.unwrap_or("");
        let mut by_key = ByKey::new();
        let mut attempts: BTreeMap<String, Totals> = BTreeMap::new();
        for shard in &self.shards {
            let shard = shard
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let selected = match attempt {
                Some(attempt) => shard.by_attempt.get(attempt),
                None => Some(&shard.by_key),
            };
            if let Some(selected) = selected {
                by_key.extend(
                    selected
                        .iter()
                        .filter(|(key, _)| key.starts_with(prefix))
                        .map(|(key, values)| (key.clone(), values.clone())),
                );
            }
            for (name, keys) in &shard.by_attempt {
                if attempt.is_some_and(|attempt| attempt != name) {
                    continue;
                }
                for (key, kinds) in keys {
                    if key.starts_with(prefix) {
                        let total = attempts.entry(name.clone()).or_default();
                        for value in kinds.values() {
                            total.merge(value);
                        }
                    }
                }
            }
        }

        let mut kinds: BTreeMap<&'static str, Totals> = BTreeMap::new();
        // What each key was asked for, so a caller can tell a length probe from a read.
        let mut per_key_kinds: BTreeMap<String, BTreeMap<&'static str, u64>> = BTreeMap::new();
        let mut selected: BTreeMap<String, Totals> = BTreeMap::new();
        let mut matched = Totals::default();
        for (key, per_kind) in &by_key {
            let mut key_total = Totals::default();
            for (kind, totals) in per_kind {
                if totals.requests > 0 {
                    per_key_kinds
                        .entry(key.clone())
                        .or_default()
                        .insert(kind, totals.requests);
                }
                kinds.entry(kind).or_default().merge(totals);
                key_total.merge(totals);
            }
            matched.merge(&key_total);
            selected.insert(key.clone(), key_total);
        }

        let mut kind_json = serde_json::Map::new();
        for kind in KINDS {
            let totals = kinds.get(kind).cloned().unwrap_or_default();
            kind_json.insert(kind.to_owned(), totals.to_json());
        }
        let mut key_json = serde_json::Map::new();
        for (key, totals) in selected {
            key_json.insert(key, totals.to_json());
        }
        json!({
            "prefix": prefix,
            "by_request_type": kind_json,
            "by_prefix": matched.to_json(),
            "by_key": key_json,
            "by_key_request_type": per_key_kinds,
            "by_attempt": attempts.into_iter().map(|(name, totals)| (name, totals.to_json())).collect::<BTreeMap<_, _>>(),
            "server": self.server(),
        })
    }
    fn server(&self) -> serde_json::Value {
        let cpu = process_cpu_us();
        json!({
            "user_cpu_us": cpu.map(|times| times.0),
            "system_cpu_us": cpu.map(|times| times.1),
            "bytes_sent": self.sent_bytes.load(Ordering::Relaxed),
            "active_connections": self.active.load(Ordering::Relaxed),
            "peak_connections": self.peak.load(Ordering::Relaxed),
        })
    }
}

fn process_cpu_us() -> Option<(u64, u64)> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // getrusage initializes the struct when it succeeds, and its pointer is writable.
    let status = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    if status != 0 {
        return None;
    }
    let usage = unsafe { usage.assume_init() };
    let micros = |time: libc::timeval| time.tv_sec as u64 * 1_000_000 + time.tv_usec as u64;
    Some((micros(usage.ru_utime), micros(usage.ru_stime)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds_prefixes_and_injected_time_are_counted_separately() {
        let stats = Stats::new();
        stats.record(
            "get",
            "/b/runs/one/data/a.parquet",
            100,
            100,
            Duration::from_millis(3),
            Duration::from_millis(10),
        );
        stats.record(
            "range",
            "/b/runs/one/data/b.parquet",
            50,
            4000,
            Duration::from_millis(5),
            Duration::ZERO,
        );
        stats.record(
            "head",
            "/b/runs/two/data/c.parquet",
            0,
            4000,
            Duration::from_millis(1),
            Duration::from_millis(10),
        );

        // Processing time is reported without the injected delay.
        let all = stats.snapshot(None);
        assert_eq!(all["by_request_type"]["get"]["requests"], 1);
        assert_eq!(all["by_request_type"]["get"]["body_bytes"], 100);
        assert_eq!(all["by_request_type"]["get"]["injected_us_total"], 10_000);
        assert_eq!(all["by_request_type"]["range"]["body_bytes"], 50);
        assert_eq!(
            all["by_request_type"]["range"]["content_length_bytes"],
            4000
        );
        // A HEAD transfers no body; only the advertised object size is recorded.
        assert_eq!(all["by_request_type"]["head"]["requests"], 1);
        assert_eq!(all["by_request_type"]["head"]["body_bytes"], 0);
        assert_eq!(all["by_request_type"]["head"]["content_length_bytes"], 4000);
        assert!(
            all["by_request_type"]["get"]["server_elapsed_us_p50"]
                .as_u64()
                .unwrap()
                >= 1000
        );

        // A prefix selects one run's keys, which is how a matrix cell is measured.
        let run_one = stats.snapshot(Some("/b/runs/one"));
        assert_eq!(run_one["by_prefix"]["requests"], 2);
        assert_eq!(run_one["by_prefix"]["body_bytes"], 150);
        assert_eq!(run_one["by_key"].as_object().unwrap().len(), 2);
        let run_two = stats.snapshot(Some("/b/runs/two"));
        assert_eq!(run_two["by_prefix"]["requests"], 1);
        assert_eq!(run_two["by_prefix"]["body_bytes"], 0);
    }

    #[test]
    fn buckets_grow_with_processing_time() {
        assert_eq!(bucket_us(Duration::from_micros(1)), 1);
        assert_eq!(bucket_us(Duration::from_micros(3)), 4);
        assert_eq!(bucket_us(Duration::from_millis(3)), 4096);
        // Anything slower than a second shares the last bucket.
        assert_eq!(bucket_us(Duration::from_secs(120)), 1_048_576);
    }
}
