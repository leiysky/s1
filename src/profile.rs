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
    S3Express,
}

impl std::str::FromStr for StorageProfile {
    type Err = &'static str;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "zero" => Ok(Self::Zero),
            "s3-standard" => Ok(Self::S3Standard),
            "s3-express" => Ok(Self::S3Express),
            _ => Err("expected zero, s3-standard or s3-express"),
        }
    }
}

#[derive(serde::Serialize)]
pub(super) struct Epoch {
    profile: StorageProfile,
    pub(super) seed: u64,
    pub(super) version: u64,
    latency_us_min_p50_p95_p99_max: [u64; 5],
    connection_mib_per_second: [u64; 2],
    prefix_read_write_rps: [u64; 2],
    #[serde(skip)]
    next: Mutex<HashMap<(String, bool), Instant>>,
}

impl Epoch {
    pub(super) fn new(profile: StorageProfile, seed: u64, version: u64) -> Self {
        let (latency, bandwidth, quota) = match profile {
            StorageProfile::Zero => ([0; 5], [0; 2], [0; 2]),
            StorageProfile::S3Standard => (
                [50_000, 100_000, 200_000, 400_000, 800_000],
                [50, 100],
                [5500, 3500],
            ),
            StorageProfile::S3Express => (
                [500, 3_000, 8_000, 15_000, 30_000],
                [100, 250],
                [200_000, 100_000],
            ),
        };
        Self {
            profile,
            seed,
            version,
            latency_us_min_p50_p95_p99_max: latency,
            connection_mib_per_second: bandwidth,
            prefix_read_write_rps: quota,
            next: Mutex::default(),
        }
    }

    fn sample(&self, connection: u64, ordinal: u64) -> u64 {
        let mut bytes = [0; 24];
        for (slot, value) in bytes
            .chunks_exact_mut(8)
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

    pub(super) fn wait(&self, connection: u64, ordinal: u64, key: &str, write: bool) -> Duration {
        let quota = self.prefix_read_write_rps[usize::from(write)];
        if quota == 0 {
            return Duration::ZERO;
        }
        let draw = self.sample(connection, ordinal) % 10_000;
        let bounds = [0, 5000, 9500, 9900, 10000];
        let i = bounds.partition_point(|&bound| bound <= draw) - 1;
        let times = self.latency_us_min_p50_p95_p99_max;
        let latency =
            times[i] + (times[i + 1] - times[i]) * (draw - bounds[i]) / (bounds[i + 1] - bounds[i]);
        let prefix = key.split_once('/').map_or("", |(prefix, _)| prefix);
        let mut next = self.next.lock().unwrap();
        let now = Instant::now();
        if next.len() >= 4096 {
            next.retain(|_, deadline| *deadline > now);
        }
        let deadline = next.entry((prefix.to_owned(), write)).or_insert(now);
        let scheduled = (*deadline).max(now);
        *deadline = scheduled + Duration::from_nanos(1_000_000_000_u64.div_ceil(quota));
        scheduled.duration_since(now) + Duration::from_micros(latency)
    }
}

pub(super) fn rate(profile: u64, manual: u64) -> u64 {
    match (manual, profile) {
        (0, n) | (n, 0) => n,
        (a, b) => a.min(b),
    }
}
