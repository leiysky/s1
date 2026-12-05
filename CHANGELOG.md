# Changelog

The service is what a benchmark measures against, so anything that changes what it
reports or how it answers is written down here. `/__stats` fields are named
explicitly, because a replay that compares counters across versions depends on them.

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
