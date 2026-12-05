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

//! Runs the minimal object store.

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use s1::Config;
use s1::DEFAULT_MIN_PART_SIZE;
use s1::ReadFaults;
use s1::Stats;
use s1::{Overload, StorageProfile, serve_until_with_overload};

mod bench;

struct Args {
    profile: StorageProfile,
    seed: u64,
    overload: Overload,
    bucket: String,
    root: PathBuf,
    address: String,
    delay_ms: u64,
    bytes_per_second: u64,
    write_bytes_per_second: u64,
    short_read_bytes: u64,
    put_fail_after_bytes: u64,
    min_part_size: u64,
    snapshot: Option<String>,
    reset_on_start: bool,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args {
        profile: StorageProfile::Zero,
        seed: 0,
        overload: Overload::default(),
        bucket: "bench".to_owned(),
        root: PathBuf::from("."),
        address: "127.0.0.1:9000".to_owned(),
        delay_ms: 0,
        bytes_per_second: 0,
        // Unset means "the same as reads", so a limit can never quietly apply to one
        // direction only.
        write_bytes_per_second: u64::MAX,
        short_read_bytes: 0,
        put_fail_after_bytes: 0,
        min_part_size: DEFAULT_MIN_PART_SIZE,
        snapshot: None,
        reset_on_start: false,
    };
    let mut items = std::env::args().skip(1);
    while let Some(item) = items.next() {
        let mut value = || items.next().ok_or_else(|| format!("{item} needs a value"));
        match item.as_str() {
            "--overload" => args.overload = value()?.parse()?,
            "--profile" => args.profile = value()?.parse()?,
            "--seed" => args.seed = value()?.parse().map_err(|_| "seed must be a u64")?,
            "--bucket" => args.bucket = value()?,
            "--snapshot" => args.snapshot = Some(value()?),
            "--reset-on-start" => args.reset_on_start = true,
            "--root" => args.root = PathBuf::from(value()?),
            "--address" => args.address = value()?,
            "--delay-ms" => {
                args.delay_ms = value()?.parse().map_err(|_| "delay must be milliseconds")?
            }
            "--bytes-per-second" => {
                args.bytes_per_second = value()?
                    .parse()
                    .map_err(|_| "rate must be bytes per second")?
            }
            "--write-bytes-per-second" => {
                args.write_bytes_per_second = value()?
                    .parse()
                    .map_err(|_| "write rate must be bytes per second")?
            }
            "--min-part-size" => {
                args.min_part_size = value()?.parse().map_err(|_| "part size must be bytes")?
            }
            "--short-read-bytes" => {
                args.short_read_bytes = value()?.parse().map_err(|_| "short read must be bytes")?
            }
            "--put-fail-after-bytes" => {
                args.put_fail_after_bytes = value()?
                    .parse()
                    .map_err(|_| "upload failure point must be bytes")?
            }
            "-h" | "--help" => {
                println!(
                    "s1 --root <dir> [--bucket bench] [--address 127.0.0.1:9000]\n\
                     \x20               [--profile zero|s3-standard|s3-standard-pessimistic|s3-express] [--overload slowdown|queue] [--seed N] [--delay-ms N] [--bytes-per-second N]\n\
                     \x20               [--write-bytes-per-second N] [--short-read-bytes N]\n\
                     \x20               [--put-fail-after-bytes N] [--min-part-size N]\n\
                     Serves /<bucket>/<key> from <dir> and reports /__stats."
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument {other}")),
        }
    }
    Ok(args)
}

#[tokio::main]
async fn main() -> ExitCode {
    match std::env::args().nth(1).as_deref() {
        Some("bench") => return report(bench::run(std::env::args().skip(2))),
        Some("snapshot") => return report(s1::snapshot::run(std::env::args().skip(2))),
        _ => {}
    }
    let args = match parse_args() {
        Ok(args) => args,
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::FAILURE;
        }
    };
    if args.reset_on_start {
        let Some(name) = &args.snapshot else {
            eprintln!("--reset-on-start needs --snapshot NAME");
            return ExitCode::FAILURE;
        };
        if let Err(error) = s1::snapshot::restore(&args.root, name) {
            eprintln!("cannot restore snapshot {name}: {error}");
            return ExitCode::FAILURE;
        }
    } else if args.snapshot.is_some() {
        eprintln!("--snapshot needs --reset-on-start");
        return ExitCode::FAILURE;
    }
    let config = Config {
        bucket: args.bucket,
        root: args.root,
        faults: ReadFaults {
            delay_ms: args.delay_ms,
            bytes_per_second: args.bytes_per_second,
            write_bytes_per_second: if args.write_bytes_per_second == u64::MAX {
                args.bytes_per_second
            } else {
                args.write_bytes_per_second
            },
            short_read_bytes: args.short_read_bytes,
            put_fail_after_bytes: args.put_fail_after_bytes,
        },
        min_part_size: args.min_part_size,
    };
    let listener = match tokio::net::TcpListener::bind(&args.address).await {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("cannot bind {}: {error}", args.address);
            return ExitCode::FAILURE;
        }
    };
    let mut terminate =
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(signal) => signal,
            Err(error) => {
                eprintln!("cannot register SIGTERM handler: {error}");
                return ExitCode::FAILURE;
            }
        };
    let mut interrupt =
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()) {
            Ok(signal) => signal,
            Err(error) => {
                eprintln!("cannot register SIGINT handler: {error}");
                return ExitCode::FAILURE;
            }
        };
    let shutdown = async {
        tokio::select! {
            _ = terminate.recv() => {},
            _ = interrupt.recv() => {},
        }
    };
    println!(
        "s1 serving s3://{} from {} on http://{} (stats at /__stats)",
        config.bucket,
        config.root.display(),
        listener.local_addr().expect("bound listener address")
    );
    let stats = Arc::new(Stats::new());
    if let Err(error) = serve_until_with_overload(
        config,
        listener,
        stats,
        args.profile,
        args.seed,
        args.overload,
        shutdown,
    )
    .await
    {
        eprintln!("server stopped: {error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

fn report(result: Result<(), impl std::fmt::Display>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
