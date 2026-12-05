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
status checks the 80% filesystem ratios and the small Range latency limit.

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

The current benchmark also runs a persistent HTTP/1.1 connection per Range worker and reports both connection modes. Only pooled Range rows count toward acceptance. The JSON field `pooled_ranges_pass` compares all measured pooled widths with the 80% target.

On the same host at commit `00044fd`, hot GET reached 56.2% of raw throughput.
Pooled 4 MiB Range reached 54.2%, 54.2% and 55.4% at 8, 16 and 32 lanes.
The complete `--check` returned 1. Both small Range checks passed. At 8 KiB,
HTTP p50 was 460 µs and pread p50 was 4 µs. At 64 KiB they were 433 µs and
12 µs. These are end-to-end latencies on a persistent loopback connection.
