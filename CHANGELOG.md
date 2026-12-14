# Changelog

The service is what a benchmark measures against, so anything that changes what it
reports or how it answers is written down here. `/__stats` fields are named
explicitly, because a replay that compares counters across versions depends on them.

## v0.2.0

### Object service and storage

- Native HTTP/1 uses kernel sendfile on Linux and macOS for whole and ranged
  reads. It opens files on the connection thread, reclaims idle keep-alive slots
  and supports HTTP chunked uploads and `100-continue`. Hyper remains available
  with `--features hyper` and groups file opens and metadata reads in one task.
  Both transports enable TCP_NODELAY when possible.
- Object and multipart ETags now use XXH3-128 over device, inode, length and
  nanosecond modification time. **Refresh cached ETags and restart v0.1.x
  multipart uploads after upgrading.** Treat tags as opaque version identifiers.
- Writes publish complete files atomically. Conditional creation uses a
  no-replace rename where supported. Multipart assembly uses kernel file copies
  and appends subsequent parts correctly on macOS. SIGTERM and SIGINT drain
  active requests and synchronize the data root. Crashes can lose recent writes.
- Filesystem exhaustion returns HTTP 507 with XML code `InsufficientStorage`.
- Added offline snapshot create, list, restore, pack and unpack commands, plus
  `--snapshot` and `--reset-on-start`. Snapshots use clones or hard links.
  Portable bundles verify lengths and XXH3-128 checksums and retain object headers.

### S3 compatibility

- Added HeadBucket and idempotent CreateBucket for the configured bucket.
  Parsed query parameters handle bare and empty `uploads` and `delete` flags.
- PUT and UploadPart decode AWS streaming frames, including signed chunks and
  trailers. Invalid framing and decoded length mismatches fail before publication.
  Ordinary bodies still stream directly to the staged file.
- GET and HEAD return HTTP dates, byte-range support and consistent object
  metadata. They evaluate ETag and date conditions and accept response header
  overrides. Fixed empty, reversed and overflowing byte-range boundaries.
- Persisted content headers and user metadata with objects. Added atomic
  offset appends, same-bucket CopyObject and ranged UploadPartCopy, including
  source validators and destination write conditions.
- Listings support delimiter grouping, shared prefix and object page limits,
  `start-after`, URL encoding, V1 markers and current-only version listings.
- Multipart IDs are bound to their target. Completion accepts XML-escaped
  part ETags and checks write conditions at publication. Single and batch deletes
  support ETag conditions. Batch XML preserves escaped and literal percent keys
  and reports per-key errors even in quiet mode.
- Expanded the OpenDAL and wire protocol tests for both HTTP transports.
  See the [operation and header checklist](docs/opendal-s3.md).

### Measurement and release tooling

- `/__stats` adds `server` CPU, bytes sent and connection counters, `by_attempt`
  totals and an `attempt` filter. Prefer `x-s1-attempt`. The legacy
  `x-goose-attempt` remains a fallback and shares the same labels (issue #1).
- `/__cache` reports per-object and total page residency and supports optional
  Linux eviction. Management requests bypass object accounting and shaping.
- Added seeded zero, S3 Standard, pessimistic Standard and Express profiles for
  latency, per-connection bandwidth and per-prefix admission. Overload returns
  503 `SlowDown` by default. Use `--overload queue` for pacing. `/__profile`
  switches profiles live. `/__stats` includes `profile`, `previous_profiles`,
  started and throttled counts, and profile waits in the injected-time totals.
  Object responses report `x-s1-profile-version` and any profile bandwidth cap.
- Added `s1 bench` with quick and threshold-checking modes, cold and hot reads,
  pooled and fresh ranges, an in-memory TCP comparison, small-range latency,
  PUT, paginated LIST, sparse HEAD and Linux CPU measurements.
- CI checks formatting, Clippy and tests on native and Hyper builds, Rust 1.89
  service builds, Linux small-range latency and profile calibration. Tag builds
  package Linux x86-64 and macOS ARM64 binaries with SHA-256 checksums.

## v0.1.2

- Simplified a condition in the fixture tag reader. No `/__stats` field changed.

## v0.1.1

- **Fixed: the first request for a large placed fixture took a full read.** A file
  the store did not write was tagged by reading it whole, so a 64 KiB suffix range on
  a 16.05 GB file took 51.31 s and the client timed out. The tag now comes from the
  length, the modification time, and the first and last 64 KiB. Objects written
  through the store keep exact content tags.
  No `/__stats` field changed.

## v0.1.0

- First release: path-style reads with ranges, writes published by rename with
  conditional create and replace, batch delete, multipart uploads, paged listings,
  and `/__stats` counters per key and per request type.
