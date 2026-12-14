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

//! Reproducible storage latency and throughput estimates for benchmark traffic.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum StorageProfile {
    #[default]
    Zero,
    S3Standard,
    S3StandardPessimistic,
    S3Express,
}

impl std::str::FromStr for StorageProfile {
    type Err = &'static str;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "zero" => Ok(Self::Zero),
            "s3-standard-pessimistic" => Ok(Self::S3StandardPessimistic),
            "s3-standard" => Ok(Self::S3Standard),
            "s3-express" => Ok(Self::S3Express),
            _ => Err("expected zero, s3-standard, s3-standard-pessimistic or s3-express"),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Overload {
    #[default]
    Slowdown,
    Queue,
}

impl std::str::FromStr for Overload {
    type Err = &'static str;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "slowdown" => Ok(Self::Slowdown),
            "queue" => Ok(Self::Queue),
            _ => Err("expected slowdown or queue"),
        }
    }
}

#[derive(serde::Serialize)]
pub(super) struct Epoch {
    profile: StorageProfile,
    pub(super) overload: Overload,
    pub(super) requests_throttled: std::sync::atomic::AtomicU64,
    pub(super) requests_started: std::sync::atomic::AtomicU64,
    pub(super) seed: u64,
    pub(super) version: u64,
    latency_us_min_p50_p95_p99_max: [u64; 5],
    pub(super) read_transport_overhead_us: u64,
    connection_mib_per_second: [u64; 2],
    prefix_read_write_rps: [u64; 2],
    #[serde(skip)]
    next: Mutex<HashMap<(String, bool), Instant>>,
}

impl Epoch {
    pub(super) fn new(
        profile: StorageProfile,
        seed: u64,
        version: u64,
        overload: Overload,
    ) -> Self {
        let (latency, bandwidth, quota) = match profile {
            StorageProfile::Zero => ([0; 5], [0; 2], [0; 2]),
            StorageProfile::S3Standard => (
                [10_000, 30_000, 63_750, 150_000, 300_000],
                [50, 100],
                [11000, 3500],
            ),
            StorageProfile::S3StandardPessimistic => (
                [50_000, 100_000, 200_000, 400_000, 800_000],
                [50, 100],
                [11000, 3500],
            ),
            StorageProfile::S3Express => (
                [500, 3_000, 8_000, 15_000, 30_000],
                [100, 250],
                [200_000, 100_000],
            ),
        };
        Self {
            profile,
            overload,
            requests_throttled: Default::default(),
            requests_started: Default::default(),
            seed,
            version,
            latency_us_min_p50_p95_p99_max: latency,
            // The unshaped 4 KiB Range measured 436 us median on the Linux
            // data machine. This only calibrates the native loopback model.
            read_transport_overhead_us: if matches!(profile, StorageProfile::S3Express)
                && cfg!(all(target_os = "linux", not(feature = "hyper")))
            {
                436
            } else {
                0
            },
            connection_mib_per_second: bandwidth,
            prefix_read_write_rps: quota,
            next: Mutex::default(),
        }
    }

    fn sample(&self, connection: u64, ordinal: u64) -> u64 {
        let mut bytes = [0; 24];
        for (slot, value) in bytes
            .as_chunks_mut::<8>()
            .0
            .iter_mut()
            .zip([self.seed, connection, ordinal])
        {
            slot.copy_from_slice(&value.to_le_bytes());
        }
        hashcrew::xxhash::xxh3_64(&bytes)
    }

    pub(super) fn bandwidth(&self, connection: u64) -> u64 {
        let [low, high] = self.connection_mib_per_second;
        if high == 0 {
            return 0;
        }
        (low + self.sample(connection, 0) % (high - low + 1)) * 1_048_576
    }

    pub(super) fn wait(
        &self,
        connection: u64,
        ordinal: u64,
        key: &str,
        write: bool,
    ) -> Option<Duration> {
        let quota = self.prefix_read_write_rps[usize::from(write)];
        if quota == 0 {
            return Some(Duration::ZERO);
        }
        self.admission(key, write, quota, Instant::now())
            .map(|wait| wait + self.latency(connection, ordinal))
    }

    fn latency(&self, connection: u64, ordinal: u64) -> Duration {
        let draw = self.sample(connection, ordinal) % 10_000;
        let bounds = [0, 5000, 9500, 9900, 10000];
        let i = bounds.partition_point(|&bound| bound <= draw) - 1;
        let times = self.latency_us_min_p50_p95_p99_max;
        let latency =
            times[i] + (times[i + 1] - times[i]) * (draw - bounds[i]) / (bounds[i + 1] - bounds[i]);
        Duration::from_micros(latency)
    }

    fn admission(&self, key: &str, write: bool, quota: u64, now: Instant) -> Option<Duration> {
        let prefix = key.split_once('/').map_or("", |(prefix, _)| prefix);
        let mut next = self.next.lock().unwrap();
        if next.len() >= 4096 {
            next.retain(|_, deadline| *deadline > now);
        }
        let deadline = next.entry((prefix.to_owned(), write)).or_insert(now);
        let scheduled = (*deadline).max(now);
        let interval = Duration::from_nanos(1_000_000_000_u64.div_ceil(quota));
        let wait = scheduled.duration_since(now);
        // A full bucket holds one second of requests. Rejections consume no credit.
        if self.overload == Overload::Slowdown && wait >= interval * quota as u32 {
            self.requests_throttled
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return None;
        }
        *deadline = scheduled + interval;
        Some(if self.overload == Overload::Queue {
            wait
        } else {
            Duration::ZERO
        })
    }
}

pub(super) async fn sleep(wait: Duration) -> Duration {
    if wait.is_zero() {
        return Duration::ZERO;
    }
    let before = Instant::now();
    #[cfg(feature = "hyper")]
    tokio::time::sleep(wait).await;
    // Native dispatch owns a dedicated connection thread.
    #[cfg(not(feature = "hyper"))]
    {
        // Estimate this connection thread's timer overshoot. Keep the estimate
        // bounded when an unrelated scheduling stall interrupts one request.
        thread_local! { static OVERSHOOT: std::cell::Cell<Duration> = const { std::cell::Cell::new(Duration::ZERO) }; }
        OVERSHOOT.with(|estimate| {
            let requested = wait.saturating_sub(estimate.get());
            if !requested.is_zero() {
                std::thread::sleep(requested);
                let late = before
                    .elapsed()
                    .saturating_sub(requested)
                    .min(Duration::from_millis(1));
                estimate.set((estimate.get() * 3 + late) / 4);
            }
        });
    }
    before.elapsed()
}

pub(super) fn rate(profile: u64, manual: u64) -> u64 {
    match (manual, profile) {
        (0, n) | (n, 0) => n,
        (a, b) => a.min(b),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_and_latency_draws_repeat_with_the_seed() {
        let model = Epoch::new(StorageProfile::S3Standard, 42, 1, Overload::Slowdown);
        let replay = Epoch::new(StorageProfile::S3Standard, 42, 2, Overload::Slowdown);
        let rates: std::collections::HashSet<_> = (0..100).map(|id| model.bandwidth(id)).collect();
        assert!(rates.len() > 1);
        assert!(
            rates
                .iter()
                .all(|rate| (50 * 1048576..=100 * 1048576).contains(rate))
        );
        let mut draws: Vec<_> = (1..=10000)
            .map(|n| {
                let latency = model.latency(7, n);
                assert_eq!(latency, replay.latency(7, n));
                latency.as_micros()
            })
            .collect();
        draws.sort_unstable();
        assert!((28_000..32_000).contains(&draws[5000]));
        assert!((130_000..180_000).contains(&draws[9900]));
    }

    #[test]
    fn slowdown_caps_bursts_and_refills_without_charging_rejections() {
        let model = Epoch::new(StorageProfile::S3Standard, 0, 1, Overload::Slowdown);
        let now = Instant::now();
        for _ in 0..2 {
            assert_eq!(model.admission("a/x", false, 2, now), Some(Duration::ZERO));
        }
        assert_eq!(model.admission("a/y", false, 2, now), None);
        assert!(model.admission("b/x", false, 2, now).is_some());
        assert!(model.admission("a/x", true, 2, now).is_some());
        let refill = now + Duration::from_millis(500);
        assert!(model.admission("a/x", false, 2, refill).is_some());
        assert_eq!(model.admission("a/x", false, 2, refill), None);
    }

    #[tokio::test]
    async fn throttled_put_returns_s3_error_before_mutating_the_object() {
        use crate::{Config, ReadFaults, ResBody, Server, Stats};
        use http_body_util::BodyExt;
        use std::sync::Arc;

        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("item");
        std::fs::write(&path, b"original").unwrap();
        let epoch = Epoch::new(StorageProfile::S3Standard, 0, 1, Overload::Slowdown);
        epoch.next.lock().unwrap().insert(
            (String::new(), true),
            Instant::now() + Duration::from_secs(2),
        );
        let server = Arc::new(Server {
            config: Config {
                bucket: "bench".into(),
                root: root.path().into(),
                faults: ReadFaults::default(),
                min_part_size: 0,
            },
            stats: Arc::new(Stats::new()),
            profile: std::sync::RwLock::new(Arc::new(epoch)),
            previous_profiles: Default::default(),
            next_connection: Default::default(),
            key_locks: std::array::from_fn(|_| Mutex::new(())),
        });
        let body = http_body_util::Full::new(bytes::Bytes::from_static(b"replacement"))
            .map_err(|never| match never {})
            .boxed_unsync();
        let request = http::Request::put("/bench/item").body(body).unwrap();
        let response = server.handle(request, 0, 0).await;
        assert_eq!(response.status(), 503);
        assert_eq!(response.headers()["x-s1-profile-version"], "1");
        let ResBody::Bytes(body) = response.into_body() else {
            panic!("expected XML")
        };
        assert!(
            std::str::from_utf8(&body)
                .unwrap()
                .contains("<Code>SlowDown</Code>")
        );
        assert_eq!(std::fs::read(path).unwrap(), b"original");
        assert_eq!(
            server
                .profile
                .read()
                .unwrap()
                .requests_throttled
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
    }

    #[test]
    fn prefix_admission_spaces_reads_and_writes_independently() {
        let model = Epoch::new(StorageProfile::S3Standard, 0, 1, Overload::Queue);
        let now = Instant::now();
        assert!(
            model
                .admission("source/a", false, 10, now)
                .unwrap()
                .is_zero()
        );
        assert_eq!(
            model.admission("source/b", false, 10, now),
            Some(Duration::from_millis(100))
        );
        assert!(model.admission("source/a", true, 5, now).unwrap().is_zero());
        assert!(
            model
                .admission("exchange/a", false, 10, now)
                .unwrap()
                .is_zero()
        );
    }
}
