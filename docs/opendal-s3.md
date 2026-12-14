# OpenDAL S3 checklist for s1 v0.2.0

This audit uses the exact `opendal-service-s3 0.59.5` in `Cargo.lock`.
`backend.rs` selects the operation, `core.rs` constructs the requests and
defines the XML models, and `reader.rs`, `writer.rs`, `copier.rs`, `lister.rs`
and `deleter.rs` consume the replies. Error classification lives in
`core.rs` in this version. The reader also calls OpenDAL Core's shared
`parse_into_metadata` function.

The target is a path-style client using one local, unversioned bucket. The
same handler builds responses for native HTTP/1 and Hyper. The native path
opens the selected inode on its connection thread and uses sendfile. Hyper
opens it through the blocking pool. Both use the same transfer counters.

## Operations and wire formats

| Client operation | Request | s1 response and behaviour |
| --- | --- | --- |
| Region detection | `HEAD /bucket` | 200, `x-amz-bucket-region: us-east-1`. Unknown bucket gives 404. HEAD never sends an XML body |
| Bucket setup by other SDKs | `PUT /bucket` with optional configuration XML | 200 for the configured bucket, 409 `BucketAlreadyExists` otherwise. No additional buckets are created |
| Stat and read | `HEAD` or `GET /bucket/key`, optional `Range` and conditions | 200 or 206, object metadata below. Unsatisfiable ranges return 416 `InvalidRange` and `Content-Range: bytes */size` |
| Write and append | `PUT /bucket/key`, optional conditions, content headers and `x-amz-write-offset-bytes` | 200, quoted ETag and `x-amz-object-size`. Appends require the current length and recheck the file version before replacement |
| Copy | PUT with `x-amz-copy-source`, empty body | Decodes the same-bucket source once, accepts an optional leading slash and checks the opened inode. Publishes atomically. 200 `CopyObjectResult` contains `ETag` and ISO 8601 `LastModified` |
| Start multipart write or copy | `POST ?uploads` or `?uploads=` | 200 `InitiateMultipartUploadResult` with `Bucket`, `Key` and `UploadId`. Saves object headers for completion |
| Upload part | PUT with `partNumber` and `uploadId` | 200 with required ETag. Part numbers run from 1 through 10,000 |
| Copy part, including writer copy-from | Part PUT with `x-amz-copy-source` and `x-amz-copy-source-range` | Copies the requested byte interval. 200 `CopyPartResult` contains ETag and modification time |
| Inspect parts | `GET ?uploadId=…` | `ListPartsResult` with part number, size, ETag and modification time. OpenDAL does not require this operation |
| Complete multipart write or copy | `POST ?uploadId=…` with `CompleteMultipartUpload` containing ordered `Part` entries | Reads `PartNumber` and XML-decoded `ETag`. Checks tags and nonfinal minimum sizes, then checks destination conditions under lock. 200 `CompleteMultipartUploadResult` includes bucket, key and ETag. OpenDAL allows an absent Location |
| Abort | `DELETE ?uploadId=…` | 204, discards staged parts |
| Delete | DELETE with optional `If-Match` | 204, including an absent unconditional target. Failed conditions give 412 |
| Batch delete | `POST ?delete` or `?delete=`, XML `Delete` with `Quiet` and repeated `Object` elements | Reads `Key`, optional `VersionId` and `ETag`. XML entities decode once. Literal percent sequences survive. 200 `DeleteResult` includes `Deleted` unless quiet, and per-key `Error` with code, message, key and applicable version |
| List V2 | Bucket GET with `list-type=2`, `prefix`, `delimiter`, `max-keys`, `start-after`, `continuation-token` | 200 `ListBucketResult`. A continuation token takes precedence over start-after. `KeyCount` counts objects and collapsed prefixes together. `IsTruncated` and `NextContinuationToken` describe the next page |
| List V1 | Bucket GET without list-type, optional `marker` and the same prefix, delimiter and page limit | `ListBucketResult` with `NextMarker` on truncated pages. Used with OpenDAL's `disable_list_objects_v2` option |
| List versions and restore | `?versions`, `prefix`, `delimiter`, `max-keys`, `key-marker`, `version-id-marker`. Object requests and copy sources can specify `versionId` | `ListVersionsResult` contains one current `Version` per live key, `IsLatest=true`, `VersionId=null` and next markers when truncated. Only the key advances. Historical IDs give `NoSuchVersion`. OpenDAL can confirm a live key or copy its null version. There is no deleted history to restore |
| Presign | OpenDAL signs stat, read, write and delete requests locally | Same handling as ordinary requests. Signing parameters do not change routing. No signature or expiry enforcement |
| Directory creation and rename | OpenDAL's S3 backend marks these operations unsupported | No dedicated protocol operation. Prefixes are inferred from live keys |

All list variants compare decoded keys in lexical order. The default and
maximum page size is 1,000. Zero returns an empty page. Recursive OpenDAL
requests omit the delimiter. Nonrecursive requests use `/`. Each
`CommonPrefixes/Prefix` occupies one slot even when it covers many objects.
`Contents` includes `Key`, `Size`, ISO 8601 `LastModified`, quoted `ETag` and
`StorageClass=STANDARD`. The client emits common prefixes before files within
each page. The pinned lister never requests `encoding-type=url`. It is opt-in
for other clients and does not change the opaque V2 token.

## Header and error handling

- The HTTP transports handle `Host`, `Connection`, `Content-Length`,
  `Transfer-Encoding: chunked` and `Expect: 100-continue`. PUT and UploadPart
  additionally decode AWS framing when `Content-Encoding` contains
  `aws-chunked` or `x-amz-content-sha256` starts with `STREAMING-`.
  The decoder consumes chunk extensions and trailers and checks
  `x-amz-decoded-content-length` when present. It forwards payload slices to
  the ordinary staged writer, including rate limiting, failure injection and
  decoded-byte accounting.
- GET and HEAD send `Content-Length`, `Content-Type` (default
  `application/octet-stream`), `Accept-Ranges: bytes`, quoted `ETag` and
  `Last-Modified` in HTTP-date format. Partial replies include `Content-Range`.
  `Content-Disposition`, `Content-Encoding` excluding AWS framing,
  `Cache-Control` and `x-amz-meta-*` round-trip with the object. Custom fields
  require user extended attributes. Whole copies inherit these fields unless
  `x-amz-metadata-directive: REPLACE` is set. Multipart copies inherit the
  headers supplied at initiation.
- `response-content-type`, `response-content-disposition` and
  `response-cache-control` override response headers without changing the
  object. The handler also accepts `response-content-encoding`,
  `response-content-language` and `response-expires`.
- GET and HEAD evaluate `If-Match` and `If-Unmodified-Since` for 412,
  `If-None-Match` and `If-Modified-Since` for 304. ETags take precedence
  over the corresponding dates. Copy sources accept the four corresponding
  `x-amz-copy-source-if-*` headers and fail with 412. PUT, CopyObject and
  completion support `If-Match` and `If-None-Match: *`. OpenDAL sends no
  object validators on LIST.
- XML replies use `application/xml` and explicit lengths. Errors use a
  non-success HTTP status with `Error/Code` and `Error/Message` where a body
  is permitted. Optional request IDs and resources are absent. OpenDAL maps
  `NoSuchKey`, `NoSuchBucket`, `InvalidRange` and `PreconditionFailed` by code
  or falls back to status. A failed automatic copy-source pin can map to a
  conflict. `SlowDown` is retryable. Storage exhaustion uses 507
  `InsufficientStorage`, which has no special OpenDAL classification.

## Boundaries of the simulator

- `Authorization`, `x-amz-date`, session tokens, SigV4 query parameters,
  chunk signatures and ordinary payload hashes are accepted without validation.
  S3 Express session creation and virtual-host addressing are outside the
  path-style service. The Express profile models performance only.
- `Content-MD5`, `x-amz-checksum-algorithm`, `x-amz-checksum-crc32c`,
  `ChecksumCRC32C` in completion XML and checksum trailers are accepted but
  not verified. ETags identify file versions. No MD5, checksum or
  `x-amz-version-id` response header is promised.
- `x-amz-acl`, `x-amz-storage-class`, `x-amz-request-payer`,
  `x-amz-server-side-encryption`, its KMS key ID and customer algorithm,
  key and key-MD5 headers, and the copy-source encryption equivalents have
  no effect. Data is stored as local files without S3 encryption.
- The test suite uses OpenDAL and direct HTTP fixtures. It does not run Spark,
  Iceberg, the AWS CLI or boto3 themselves.

Run `cargo +stable test --locked` and `cargo +stable test --locked --features hyper`
to exercise the two transports. The wire tests include nested HTTP and AWS
chunking, malformed and incomplete bodies, keep-alive reuse, empty query flags,
validators, response overrides, copy errors and mixed listing pages.
