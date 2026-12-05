# s1

A small S3-compatible object store for tests and benchmarks, with request accounting.

It serves one bucket from a local directory over path-style requests, needs no
authentication, and reports what each key was asked for. That last part is the point:
a benchmark can count the round trips an engine really makes instead of estimating
them, and can tell a length probe from a read.

```
s1 --root /var/tmp/bench-bucket --bucket bench --address 127.0.0.1:9000
```

## What it speaks

| request | behaviour |
| --- | --- |
| `GET /<bucket>/<key>` | the object; `Range` gives `206` with `Content-Range`, an unsatisfiable range `416` |
| `HEAD /<bucket>/<key>` | the length and tag, no body |
| `GET /<bucket>?list-type=2` | `ListObjectsV2` with `prefix`, `max-keys` and `continuation-token` |
| `PUT /<bucket>/<key>` | upload; `If-None-Match: *` creates only if absent, `If-Match` replaces only if the tag matches, either answering `412` otherwise |
| `DELETE /<bucket>/<key>` | remove one object; `204` whether or not it was there |
| `POST /<bucket>?delete` | remove many objects in one request, honouring `Quiet` |
| `POST /<bucket>/<key>?uploads` | start a multipart upload |
| `PUT …?partNumber=N&uploadId=…` | upload one part |
| `GET …?uploadId=…` | list the parts received so far |
| `POST …?uploadId=…` | complete the upload; the parts are assembled and published with a rename |
| `DELETE …?uploadId=…` | abort the upload |

Writes are published by renaming a temporary file, so a half-written object is never
visible, and a conditional write compares and renames under a per-key lock, so two
requests racing for one key cannot both succeed. Completion validates the part tags,
the order and the size of every part but the last, as a real store does.

`GET /__stats?prefix=…` answers counters, not objects:

```json
{
  "prefix": "runs/",
  "by_request_type": { "head": {"requests": 3}, "range": {"requests": 12}, "…": {"…": 0} },
  "by_prefix": { "requests": 15, "body_bytes": 4194304, "server_elapsed_us_total": 8123,
                 "injected_us_total": 0, "injected_read_us_total": 0,
                 "injected_write_us_total": 0, "deleted_objects": 0 },
  "by_key": { "runs/1/seg-0": {"requests": 2, "body_bytes": 65536, "…": 0} },
  "by_key_request_type": { "runs/1/seg-0": {"head": 1, "range": 1} }
}
```

`body_bytes` counts bytes actually transferred, so a `HEAD` contributes none and a
client that disconnects mid-transfer is only credited with what it read. Counters are
recorded when a transfer ends rather than when its headers are sent.

## Deliberately disturbing a run

```
--delay-ms N               sleep before answering
--bytes-per-second N       cap reads; the wait is reported as injected, not as work
--write-bytes-per-second N cap writes; defaults to the read cap so a limit never
                           applies to one direction only
--short-read-bytes N       advertise the real length but deliver only N bytes
--put-fail-after-bytes N   fail an upload part-way, leaving nothing behind
--min-part-size N          the smallest part other than the last
```

## One instance per data directory

The directory is the database: an object is a file, and a rename publishes it. Nothing
coordinates two processes writing the same directory, and the startup cleanup of what
an interrupted request left behind assumes it is alone. Run one instance per directory;
for more concurrency use more connections, not more servers.

## What it does not do

- **Authentication.** Every request is treated as allowed. Do not expose it.
- **Pagination beyond one page per request.** A listing is paged with `max-keys`, but
  delimiters (`delimiter=/` and `CommonPrefixes`) are not implemented: keys are always
  returned flat.
- **Object versioning, lifecycle rules, tagging, ACLs.** None of them.

## Installing

```
cargo install --locked --git https://github.com/leiysky/s1 --tag v0.1.1 s1
```

## Versions

Changing the service means a new `v0.x.y` tag: anything that alters the `/__stats`
fields, the endpoint behaviour or a flag defaults can change what a benchmark
reports, so a replay record names a tag rather than a branch. Every change that
touches those is listed in `CHANGELOG.md` under the field or behaviour it affects.

Pin a tag, never a branch: a benchmark result is only reproducible if the service
it ran against is.

When the backing filesystem reports that it is full, s1 returns HTTP 507 with XML code `InsufficientStorage` and the operating system error message.

## Licence

Apache-2.0.

## Measure the service on your machine

Run `s1 bench --root /path/to/test-filesystem` on an otherwise idle machine. It
creates a temporary 1 GiB fixture and 100,000 listing keys under that directory,
starts a loopback s1 process and emits JSON. The report compares full GET, 4 MiB
Range at 8, 16 and 32 concurrent requests, and PUT with the same filesystem
workloads. It also reports paged LIST time and the first HEAD of a sparse 16 GB
file. Linux reports process CPU for hot GET and verifies zero resident pages
before each cold GET comparison.

`--check` fails if the measured workload misses the acceptance thresholds.
`--quick` uses a 64 MiB fixture and 1,000 keys. With `--quick --check`, the exit
status checks the 80% ratios and the small Range latency limit. For 4 MiB
Range reads the denominator is a pooled loopback TCP server sending a 4 MiB
in-memory block per one-byte request, with the same concurrency and client
buffer. Both modes print TCP throughput and the filesystem ratio.

Both modes measure 100 serial 8 KiB and 64 KiB Range reads per size after one
warm-up on a persistent loopback connection. The report gives p50 and p99 in
microseconds for the complete HTTP request and for pread at matching offsets
in the same hot file. Either HTTP median above 1 ms fails the small Range check.
Linux also reports client CPU core-seconds per GB for hot GET and each 4 MiB
Range width and connection mode.

## Reuse a benchmark dataset

Run snapshot commands with the server stopped. Names accept letters, digits,
hyphens and underscores.

```sh
s1 snapshot create --root /path/to/bucket baseline
s1 snapshot list --root /path/to/bucket
s1 snapshot restore --root /path/to/bucket baseline
s1 snapshot pack --root /path/to/bucket baseline /path/to/baseline.tar
s1 snapshot unpack --root /path/to/another-bucket /path/to/baseline.tar
s1 --root /path/to/bucket --snapshot baseline --reset-on-start
```

Create and restore use filesystem clones where available and hard links
otherwise. Use the service or an atomic file replacement to change live
objects. In-place edits can change a snapshot that shares a hard link.
Restore replaces the current bucket contents and leaves the named snapshots
available for the next run. It neither warms nor evicts the file cache.

Bundles contain the data and a manifest of object lengths and XXH3-128
checksums. Unpack verifies the manifest before publishing the imported
snapshot. Write archive files outside the live bucket if they should survive
future restores.

## Observe service CPU and file residency

`GET /__stats?prefix=...` retains the request totals and adds cumulative process
CPU time (user and system microseconds), response-body bytes for reads,
and active and peak connections under `server`. A client can send
`x-goose-attempt` and select that attempt with `&attempt=...`. The
`by_attempt` object groups requests by label.

`GET /__cache?prefix=...` reports resident pages per matching object and in
total without counting the lookup as object traffic. On Linux, `&evict=1`
requests eviction of clean file pages and reports residency again. Start a
cold trial only when the after count is zero. On macOS the endpoint can
measure residency. Eviction requests return HTTP 501 because macOS does
not expose Linux's per-file eviction operation.

### Data-host measurement

On leiysky-PC (Linux x86-64), commit `996fa29` completed the full 1 GiB fixture run on 2026-12-05 with `s1 bench --root DIR --check`. Overall acceptance failed. Rates use decimal GB/s.

| Operation | Observed | Target |
| --- | ---: | ---: |
| First HEAD on a 16 GB file | 0.623 ms | ≤ 1 ms |
| Cold GET, both files verified at zero resident pages | 0.602 GB/s, 59.6% of raw | ≥ 90% of raw |
| Hot GET | 5.017 GB/s, 46.3% of raw | ≥ 5 GB/s or ≥ 80% of raw |
| Server CPU per GB of hot GET | 0.106 core·s | ≤ 0.100 core·s |
| 4 MiB Range, 8 / 16 / 32 concurrent clients | 12.96 / 14.90 / 15.69 GB/s | ≥ 80% of raw at each width |
| Range throughput relative to raw, same widths | 39.4% / 41.2% / 46.3% | ≥ 80% |
| PUT | 1.133 GB/s | ≥ 1.5 GB/s |
| Paginated listing of 100,000 keys | 0.475 s | ≤ 1 s |

The Range client opens one TCP connection for each request. Cold GET and raw cold read each use one sample from separate inodes. These conditions matter when comparing with pooled clients or a different filesystem.

The current benchmark also runs a persistent HTTP/1.1 connection per Range worker and reports both connection modes. Only pooled Range rows count toward acceptance. The JSON field `pooled_ranges_pass` compares all measured pooled widths with 80% of the same-width in-memory TCP throughput. The raw-file ratios above are historical.

On the same host at commit `00044fd`, hot GET reached 56.2% of raw throughput.
Pooled 4 MiB Range reached 54.2%, 54.2% and 55.4% at 8, 16 and 32 lanes.
The complete `--check` returned 1. Both small Range checks passed. At 8 KiB,
HTTP p50 was 460 µs and pread p50 was 4 µs. At 64 KiB they were 433 µs and
12 µs. These are end-to-end latencies on a persistent loopback connection.

### Storage profiles

Choose a storage model with `--profile zero|s3-standard|s3-standard-pessimistic|s3-express` and a
repeatable integer `--seed` (default 0). Start all comparison runs with the
same binary, seed, request sequence and connection pattern. Save the response
to `GET /__profile` with the benchmark. The initial version is 1.

| Profile | First-byte delay in ms (min / median / p95 / p99 / max) | Per-connection MiB/s | Read / write requests/s per prefix |
|---|---|---|---|
| zero (default) | 0 | unlimited | unlimited |
| s3-standard | 10 / 30 / 63.75 / 150 / 300 | 50–100 | 11,000 / 3,500 |
| s3-standard-pessimistic | 50 / 100 / 200 / 400 / 800 | 50–100 | 11,000 / 3,500 |
| s3-express | 0.5 / 3 / 8 / 15 / 30 | 100–250 | 200,000 / 100,000 |

These are initial simulator estimates pending same-region cloud calibration.
The Standard median follows the 30 ms base latency in [AnyBlob, §2.8](https://www.vldb.org/pvldb/vol16/p2769-durner.pdf). Its p90 and p99 (60 and 150 ms) are model estimates. The pessimistic preset keeps a 100 ms median for sensitivity checks. The Standard bandwidth range comes from leiysky's measurements. AWS describes
typical Standard latency and per-prefix request rates in its
[performance guide](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html).
Its [Express guide](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-express-optimizing-performance.html)
describes single-digit millisecond latency. The [AWS S3 FAQ](https://aws.amazon.com/s3/faqs/) lists the default directory-bucket rates. Applying
Express rates to each simulated prefix and assigning its bandwidth and tail
percentiles are modeling choices.

The seed, TCP accept order and per-connection request ordinal determine the
latency draw. s1 interpolates between the five percentile points. Each
connection draws one integer MiB/s ceiling per profile and seed for streaming
object reads, writes and part uploads. Manual latency adds to the profile delay.
An explicit nonzero manual read or write ceiling can lower that direction's
rate. By default each first key directory has separate read and write buckets.
Each starts with one second of credit and replenishes continuously at its configured
rate. An excess request receives HTTP 503 with S3 code `SlowDown` before any
object operation. Set `--overload queue` to use evenly spaced admissions
instead. The zero profile has unlimited admission in either mode. The simulator
keeps its rates fixed to make retries reproducible. AWS describes the Standard
rates above as minimum supported rates and can scale beyond them. Root keys share one prefix, LIST uses its requested prefix,
and a bucket-level batch delete consumes one root write admission.

Switch profiles during a scan with
`curl -X PUT 'http://localhost:9000/__profile?name=s3-standard&seed=42'`.
The response and the `profile` field of `GET /__stats`
include the effective parameters, seed and version. Each object response carries
`x-s1-profile-version`; active transfers finish under their original version.
A switch resets admission state and preserves the chosen overload policy. Each profile reports its cumulative `requests_throttled`. The existing
`injected_us_total`, `injected_read_us_total` and `injected_write_us_total`
counters include profile waits and stream pacing. Take counter differences
between phases after draining earlier requests. The management and statistics
endpoints bypass shaping.

Statistics also retain the parameter set and number of object requests started
under each previous version in `previous_profiles`. These counts cover the
entire server regardless of the statistics prefix or attempt filter.

The native Linux Express read model includes the measured 436 µs median
client-to-first-payload cost of a zero-profile 4 KiB loopback Range on the
data machine. Before emitting a read response it subtracts the larger of this
baseline and the actual handler preparation time from the first-byte target.
The effective allowance is reported as `read_transport_overhead_us`. Other
transports currently use their observed handler preparation time alone.
