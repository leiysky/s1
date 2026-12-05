# Changelog

The service is what a benchmark measures against, so anything that changes what it
reports or how it answers is written down here. `/__stats` fields are named
explicitly, because a replay that compares counters across versions depends on them.

## Unreleased

- Native GET and Range now open and stat the object on the connection thread.
  Hyper runs both calls together on its blocking pool.

- Set TCP_NODELAY on accepted sockets so small keep-alive responses can send
  their body immediately after the headers.

- Object and multipart ETags are now opaque XXH3 values derived from filesystem
  metadata. HEAD, GET, LIST and writes use the same file identity. Obtain fresh
  ETags after upgrading and restart any multipart uploads started with v0.1.x.
- Writes publish complete files atomically. Conditional creation uses a
  no-replace rename where supported. SIGTERM and SIGINT drain active requests and
  synchronize the data root before exiting. Crashes can lose recent writes.
- No `/__stats` field changed.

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
