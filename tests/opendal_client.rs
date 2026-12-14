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

//! Drives the store with a real `opendal` client.
//!
//! The engine talks to object storage through opendal, so a listing or a cleanup that
//! opendal cannot deserialise breaks a query even when the wire format looks right.
//! Exercise the signed client and check wire details directly for both transports.

use std::sync::Arc;

use s1::Config;
use s1::ReadFaults;
use s1::Stats;
use s1::serve;

struct Running {
    endpoint: String,
    stats: Arc<Stats>,
    root: tempfile::TempDir,
}

async fn start() -> Running {
    let root = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let config = Config {
        bucket: "goose".into(),
        root: root.path().to_path_buf(),
        faults: ReadFaults::default(),
        min_part_size: 0,
    };
    let stats = Arc::new(Stats::new());
    let server_stats = Arc::clone(&stats);
    tokio::spawn(async move { serve(config, listener, server_stats).await });
    Running {
        stats,
        endpoint: format!("http://{address}"),
        root,
    }
}

/// The engine installs this transport for its own store; a test that speaks to the
/// store must use the same one, or it is not testing the client the engine uses.
fn install_transport() {
    use std::sync::Once;

    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let client = reqwest::Client::builder().build().unwrap();
        let transport = opendal::HttpTransporter::new(
            opendal_http_transport_reqwest::ReqwestTransport::new(client),
        );
        opendal::HttpTransporter::install_default(transport);
    });
}

fn operator(endpoint: &str) -> opendal::Operator {
    install_transport();
    opendal::Operator::new(s3(endpoint)).unwrap()
}

fn s3(endpoint: &str) -> opendal::services::S3 {
    opendal::services::S3::default()
        .bucket("goose")
        .endpoint(endpoint)
        .region("us-east-1")
        .access_key_id("test")
        .secret_access_key("test")
        .disable_config_load()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_real_client_lists_reads_and_clears_a_run() {
    let running = start().await;
    // What an exchange leaves behind: a few segments and an index, in two runs.
    for name in [
        "runs/1/seg-0",
        "runs/1/seg-1",
        "runs/1/part.idx",
        "runs/2/seg-0",
    ] {
        let path = running.root.path().join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, b"payload").unwrap();
    }

    let op = operator(&running.endpoint);

    // Listing a non-empty prefix: opendal deserialises the response, so a listing
    // without LastModified or ETag fails here rather than in a caller's own parsing.
    let mut listed = Vec::new();
    for entry in op.list_with("runs/").recursive(true).await.unwrap() {
        listed.push(entry.path().to_owned());
    }
    listed.sort();
    assert_eq!(
        listed,
        vec![
            "runs/1/part.idx",
            "runs/1/seg-0",
            "runs/1/seg-1",
            "runs/2/seg-0"
        ]
    );

    // Reading one object back through the client.
    let bytes = op.read("runs/1/seg-0").await.unwrap().to_vec();
    assert_eq!(bytes, b"payload");

    // Cleaning up one run leaves the other alone.
    for path in &listed {
        if path.starts_with("runs/1/") {
            op.delete(path).await.unwrap();
        }
    }
    let mut remaining = Vec::new();
    for entry in op.list_with("runs/").recursive(true).await.unwrap() {
        remaining.push(entry.path().to_owned());
    }
    assert_eq!(
        remaining,
        vec!["runs/2/seg-0"],
        "the other run is untouched"
    );

    // Deleting what is already gone is not an error for a caller tidying twice.
    op.delete("runs/1/seg-0").await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn small_ranges_on_one_connection_have_submillisecond_median() {
    use std::time::{Duration, Instant};

    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    let running = start().await;
    let body = [0xa5; 8192];
    std::fs::write(running.root.path().join("small"), body).unwrap();
    let addr = running.endpoint.strip_prefix("http://").unwrap();
    let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let mut reader = BufReader::new(stream);
    let request = b"GET /goose/small HTTP/1.1\r\nHost: localhost\r\nRange: bytes=0-8191\r\n\r\n";
    let mut samples = Vec::new();
    for i in 0..33 {
        reader.get_mut().write_all(request).await.unwrap();
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert!(line.starts_with("HTTP/1.1 206 "), "{line}");
        loop {
            line.clear();
            assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
        }
        let start = Instant::now();
        let mut received = [0; 8192];
        reader.read_exact(&mut received).await.unwrap();
        let elapsed = start.elapsed();
        assert_eq!(received, body);
        if i > 0 {
            samples.push(elapsed);
        }
    }
    samples.sort_unstable();
    let median = (samples[15] + samples[16]) / 2;
    eprintln!("8 KiB header-to-body median over 32 reads: {median:?}");
    assert!(median < Duration::from_millis(1), "median {median:?}");
}

#[tokio::test]
async fn object_metadata_conditions_and_copy() {
    use opendal::ErrorKind::ConditionNotMatch;
    let running = start().await;
    let op = operator(&running.endpoint);
    let key = "dir/source & +%2F";
    let written = op
        .write_with(key, "abcdef")
        .if_not_exists(true)
        .content_type("text/plain")
        .cache_control("no-cache")
        .content_disposition("inline")
        .user_metadata([("owner".to_owned(), "bench".to_owned())])
        .await
        .unwrap();
    let stat = op.stat(key).await.unwrap();
    let tag = stat.etag().unwrap();
    assert_eq!(written.etag(), Some(tag));
    assert_eq!(stat.content_length(), 6);
    assert!(stat.last_modified().is_some());
    assert_eq!(stat.content_type(), Some("text/plain"));
    assert_eq!(stat.cache_control(), Some("no-cache"));
    assert_eq!(stat.content_disposition(), Some("inline"));
    assert_eq!(stat.user_metadata().unwrap().get("owner"), Some("bench"));
    assert_eq!(
        op.read_with(key)
            .range(1..4)
            .if_match(tag)
            .await
            .unwrap()
            .to_vec(),
        b"bcd"
    );
    assert_eq!(
        op.stat_with(key)
            .if_none_match(tag)
            .await
            .unwrap_err()
            .kind(),
        ConditionNotMatch
    );
    assert_eq!(
        op.read_with(key)
            .if_match("\"stale\"")
            .await
            .unwrap_err()
            .kind(),
        ConditionNotMatch
    );
    assert_eq!(
        op.write_with(key, "bad")
            .if_not_exists(true)
            .await
            .unwrap_err()
            .kind(),
        ConditionNotMatch
    );
    let copied = op.copy(key, "dst").await.unwrap();
    assert!(copied.last_modified().is_some());
    let dst = op.stat("dst").await.unwrap();
    assert_eq!(dst.etag(), copied.etag());
    assert_eq!(dst.content_type(), Some("text/plain"));
    assert_eq!(
        op.copy_with(key, "dst")
            .if_not_exists(true)
            .await
            .unwrap_err()
            .kind(),
        ConditionNotMatch
    );
    op.write_with(key, "new").if_match(tag).await.unwrap();
    assert_eq!(
        op.write_with(key, "bad")
            .if_match(tag)
            .await
            .unwrap_err()
            .kind(),
        ConditionNotMatch
    );
    assert_eq!(
        op.delete_with(key).if_match(tag).await.unwrap_err().kind(),
        ConditionNotMatch
    );
    assert_eq!(op.read(key).await.unwrap().to_vec(), b"new");
    assert_eq!(op.read("dst").await.unwrap().to_vec(), b"abcdef");
    op.delete_with("dst")
        .if_match(dst.etag().unwrap())
        .await
        .unwrap();
    assert!(!op.exists("dst").await.unwrap());
}

#[tokio::test]
async fn paged_list_and_batch_delete() {
    let running = start().await;
    let op = operator(&running.endpoint);
    let names = ["p/a", "p/b &/1", "p/b &/2", "p/c", "p/d/3", "p/e%2F"];
    for name in names {
        op.write(name, "data").await.unwrap();
    }
    let entries = op.list_with("p/").limit(1).await.unwrap();
    assert_eq!(
        entries.iter().map(|e| e.path()).collect::<Vec<_>>(),
        ["p/a", "p/b &/", "p/c", "p/d/", "p/e%2F"]
    );
    assert!(entries[1].metadata().is_dir());
    let entries = op
        .list_with("p/")
        .start_after("p/b &/1")
        .limit(2)
        .await
        .unwrap();
    assert_eq!(
        entries.iter().map(|e| e.path()).collect::<Vec<_>>(),
        // OpenDAL yields common prefixes before objects within each page.
        ["p/d/", "p/c", "p/e%2F"]
    );
    let entries = op
        .list_with("p/")
        .recursive(true)
        .limit(2)
        .start_after("p/a")
        .await
        .unwrap();
    assert_eq!(
        entries.iter().map(|e| e.path()).collect::<Vec<_>>(),
        names[1..]
    );
    for entry in entries {
        let meta = entry.metadata();
        assert!(meta.last_modified().is_some());
        assert_eq!(meta.content_length(), 4);
        assert_eq!(meta.etag(), op.stat(entry.path()).await.unwrap().etag());
    }
    let versions = op
        .list_with("p/")
        .versions(true)
        .recursive(true)
        .limit(2)
        .await
        .unwrap();
    assert_eq!(versions.len(), names.len());
    assert!(
        versions
            .iter()
            .all(|e| e.metadata().version() == Some("null"))
    );
    op.delete_iter(names).await.unwrap();
    assert!(op.list("p/").await.unwrap().is_empty());
    assert_eq!(
        running.stats.snapshot(None)["by_request_type"]["delete_batch"]["deleted_objects"],
        6
    );
}

#[tokio::test]
async fn multipart_write_copy_and_conditional_completion() {
    let running = start().await;
    let op = operator(&running.endpoint);
    let size = s1::DEFAULT_MIN_PART_SIZE as usize;
    let mut bytes = vec![0x5a; size];
    bytes.extend_from_slice(b"end");
    let meta = op
        .write_with("large", bytes.clone())
        .chunk(size)
        .content_type("application/test")
        .await
        .unwrap();
    let stat = op.stat("large").await.unwrap();
    assert_eq!(stat.etag(), meta.etag());
    assert_eq!(stat.content_type(), Some("application/test"));
    assert_eq!(op.read("large").await.unwrap().to_vec(), bytes);
    assert_eq!(
        running.stats.snapshot(None)["by_request_type"]["upload_part"]["requests"],
        2
    );
    op.copy_with("large", "copy").chunk(size).await.unwrap();
    assert_eq!(op.read("copy").await.unwrap().to_vec(), bytes);
    assert_eq!(
        op.write_with("large", vec![42; size + 1])
            .chunk(size)
            .if_not_exists(true)
            .await
            .unwrap_err()
            .kind(),
        opendal::ErrorKind::ConditionNotMatch
    );
    assert_eq!(op.stat("large").await.unwrap().etag(), stat.etag());
    let totals = &running.stats.snapshot(None)["by_request_type"];
    assert_eq!(totals["multipart_complete"]["requests"], 2);
    assert_eq!(totals["multipart_rejected"]["requests"], 1);
}

#[tokio::test]
async fn bucket_operations_and_query_flags() {
    let running = start().await;
    let client = reqwest::Client::new();
    let bucket = format!("{}/goose", running.endpoint);
    let other = format!("{}/other", running.endpoint);
    let head = client.head(&bucket).send().await.unwrap();
    assert_eq!(head.status(), 200);
    assert_eq!(head.headers()["x-amz-bucket-region"], "us-east-1");
    assert_eq!(client.head(&other).send().await.unwrap().status(), 404);
    for _ in 0..2 {
        assert_eq!(
            client
                .put(&bucket)
                .body("<CreateBucketConfiguration/>")
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
    }
    assert_eq!(client.put(&other).send().await.unwrap().status(), 409);
    let url = format!("{bucket}/item?x=uploadId=not-an-upload");
    assert_eq!(
        client.put(&url).body("data").send().await.unwrap().status(),
        200
    );
    assert_eq!(
        client.get(&url).send().await.unwrap().text().await.unwrap(),
        "data"
    );
    let xml = "<Delete><Object><Key>item</Key></Object></Delete>";
    let deleted = client
        .post(format!("{bucket}/?a=b&delete=&x=y"))
        .body(xml)
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), 200);
    assert!(
        deleted
            .text()
            .await
            .unwrap()
            .contains("<Deleted><Key>item</Key>")
    );
    assert_eq!(client.head(&url).send().await.unwrap().status(), 404);
}

#[tokio::test]
async fn aws_chunked_put_and_part_are_decoded_before_publication() {
    let running = start().await;
    let client = reqwest::Client::new();
    let url = format!("{}/goose/aws", running.endpoint);
    let signed = "3;chunk-signature=abcd\r\na\0b\r\n2;chunk-signature=ef\r\ncd\r\n0;chunk-signature=00\r\n\r\n";
    let put = client
        .put(&url)
        .header("Content-Encoding", "gzip, AWS-chunked")
        .header("x-amz-decoded-content-length", "5")
        .body(signed)
        .send()
        .await
        .unwrap();
    assert_eq!(put.status(), 200);
    let get = client.get(&url).send().await.unwrap();
    assert_eq!(get.headers()["content-encoding"], "gzip");
    assert_eq!(get.headers()["content-length"], "5");
    assert_eq!(get.bytes().await.unwrap().as_ref(), b"a\0bcd");
    assert_eq!(
        running.stats.snapshot(None)["by_request_type"]["put"]["body_bytes"],
        5
    );
    for bad in [
        "3\r\nabc\r\n",
        "1\r\naXX\r\n0\r\n\r\n",
        "Z\r\n",
        "0\r\n\r\nextra",
        "0\r\n\r\n",
    ] {
        let response = client
            .put(&url)
            .header("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD")
            .header("x-amz-decoded-content-length", "3")
            .body(bad)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 400, "{bad:?}");
    }
    assert_eq!(
        std::fs::read(running.root.path().join("aws")).unwrap(),
        b"a\0bcd"
    );
    let init = client
        .post(format!("{url}?a=b&uploads=&x=y"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let id = init
        .split_once("<UploadId>")
        .unwrap()
        .1
        .split_once("</UploadId>")
        .unwrap()
        .0;
    let target = format!("{url}?uploadId={id}");
    let part = client
        .put(format!("{target}&partNumber=1"))
        .header("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
        .body(
            "4\r\npart\r\n0\r\nx-amz-checksum-crc32: abc=\r\nx-amz-trailer-signature: abc\r\n\r\n",
        )
        .send()
        .await
        .unwrap();
    assert_eq!(part.status(), 200);
    let tag = part.headers()["etag"].to_str().unwrap();
    let xml = format!(
        "<CompleteMultipartUpload><Part><ETag>{tag}</ETag><PartNumber>1</PartNumber></Part></CompleteMultipartUpload>"
    );
    assert_eq!(
        client.post(target).body(xml).send().await.unwrap().status(),
        200
    );
    assert_eq!(
        client.get(&url).send().await.unwrap().text().await.unwrap(),
        "part"
    );
    assert_eq!(
        running.stats.snapshot(None)["by_request_type"]["upload_part"]["body_bytes"],
        4
    );
}

#[tokio::test]
async fn append_preserves_metadata_and_checks_offsets() {
    let running = start().await;
    let op = operator(&running.endpoint);
    op.write_with("log", "one")
        .append(true)
        .content_type("text/plain")
        .await
        .unwrap();
    let result = op.write_with("log", "two").append(true).await.unwrap();
    assert_eq!(result.content_length(), 6);
    assert_eq!(
        op.stat("log").await.unwrap().content_type(),
        Some("text/plain")
    );
    let bad = reqwest::Client::new()
        .put(format!("{}/goose/log", running.endpoint))
        .header("x-amz-write-offset-bytes", 2)
        .body("bad")
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), 400);
    assert_eq!(op.read("log").await.unwrap().to_vec(), b"onetwo");
}

#[tokio::test]
async fn http_chunks_can_split_every_aws_boundary() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let running = start().await;
    let addr = running.endpoint.strip_prefix("http://").unwrap();
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut request = b"PUT /goose/fragment HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\nContent-Encoding: aws-chunked\r\nx-amz-decoded-content-length: 10\r\n\r\n".to_vec();
    for b in b"A;chunk-signature=ff\r\n01\r\n456789\r\n0\r\nx-amz-checksum-crc32: a=\r\n\r\n" {
        request.extend_from_slice(&[b'1', b'\r', b'\n', *b, b'\r', b'\n']);
    }
    request.extend_from_slice(
        b"0\r\n\r\nGET /goose/fragment HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    stream.write_all(&request).await.unwrap();
    let mut reply = String::new();
    stream.read_to_string(&mut reply).await.unwrap();
    assert_eq!(reply.matches("HTTP/1.1 200 ").count(), 2, "{reply}");
    assert!(reply.ends_with("01\r\n456789"));
}

#[tokio::test]
async fn wire_metadata_and_copy_preconditions() {
    let running = start().await;
    let client = reqwest::Client::new();
    let url = format!("{}/goose/a%20b", running.endpoint);
    let dest = format!("{}/goose/target", running.endpoint);
    let put = client.put(&url).body("payload").send().await.unwrap();
    let tag = &put.headers()["etag"];
    let head = client.head(&url).send().await.unwrap();
    let date = &head.headers()["last-modified"];
    httpdate::parse_http_date(date.to_str().unwrap()).unwrap();
    let get = client.get(&url).send().await.unwrap();
    for response in [&head, &get] {
        let h = response.headers();
        assert_eq!(h["etag"], *tag);
        assert_eq!(h["last-modified"], *date);
        assert_eq!(h["content-type"], "application/octet-stream");
        assert_eq!(h["content-length"], "7");
        assert_eq!(h["accept-ranges"], "bytes");
    }
    let overrides = client.head(format!("{url}?response-content-type=text%2Fplain&response-cache-control=no-store&response-content-disposition=inline")).send().await.unwrap();
    assert_eq!(overrides.headers()["content-type"], "text/plain");
    assert_eq!(overrides.headers()["cache-control"], "no-store");
    assert_eq!(overrides.headers()["content-disposition"], "inline");
    for method in [reqwest::Method::HEAD, reqwest::Method::GET] {
        for (name, value, expected) in [
            ("if-match", "\"wrong\"", 412),
            ("if-none-match", tag.to_str().unwrap(), 304),
            ("if-modified-since", date.to_str().unwrap(), 304),
            ("if-unmodified-since", "Sun, 06 Nov 1994 08:49:37 GMT", 412),
        ] {
            let reply = client
                .request(method.clone(), &url)
                .header(name, value)
                .send()
                .await
                .unwrap();
            assert_eq!(reply.status(), expected);
            if expected == 304 || method == reqwest::Method::HEAD {
                assert!(reply.bytes().await.unwrap().is_empty());
            }
        }
    }
    let copy = |from: &str| client.put(&dest).header("x-amz-copy-source", from);
    let result = copy("/goose/a%20b")
        .header("x-amz-copy-source-if-match", tag)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        result.contains("<CopyObjectResult ")
            && result.contains("<ETag>")
            && result.contains("<LastModified>")
    );
    assert_eq!(copy("other/a%20b").send().await.unwrap().status(), 404);
    assert_eq!(copy("goose/missing").send().await.unwrap().status(), 404);
    assert_eq!(
        copy("goose/a%20b")
            .header("x-amz-copy-source-if-match", "\"wrong\"")
            .send()
            .await
            .unwrap()
            .status(),
        412
    );
    assert_eq!(
        client
            .get(&dest)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap(),
        "payload"
    );
}

#[tokio::test]
async fn listing_groups_and_objects_share_one_page_limit() {
    let running = start().await;
    let op = operator(&running.endpoint);
    for key in ["a", "b one/1", "b one/2", "c", "d/x", "d/y", "e &"] {
        op.write(key, "ok").await.unwrap();
    }
    let url = format!(
        "{}/goose?list-type=2&delimiter=%2F&encoding-type=url",
        running.endpoint
    );
    let page = reqwest::get(format!("{url}&max-keys=2"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(page.contains("<KeyCount>2</KeyCount>") && page.contains("<Key>a</Key>"));
    assert!(page.contains("<CommonPrefixes><Prefix>b%20one/</Prefix></CommonPrefixes>"));
    assert!(page.contains("<NextContinuationToken>b one/</NextContinuationToken>"));
    let next = reqwest::get(format!("{url}&start-after=z&continuation-token=b%20one%2F"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        next.contains("<KeyCount>3</KeyCount>")
            && next.contains("<Key>c</Key>")
            && next.contains("<Key>e%20%26</Key>")
    );
    assert_eq!(next.matches("<CommonPrefixes>").count(), 1);
    assert!(next.contains("<IsTruncated>false</IsTruncated>"));
    let zero = reqwest::get(format!("{url}&max-keys=0"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        zero.contains("<KeyCount>0</KeyCount>")
            && zero.contains("<IsTruncated>false</IsTruncated>")
    );
    let v1 = opendal::Operator::new(s3(&running.endpoint).disable_list_objects_v2()).unwrap();
    let entries = v1.list_with("/").limit(1).start_after("a").await.unwrap();
    assert_eq!(
        entries.iter().map(|e| e.path()).collect::<Vec<_>>(),
        ["b one/", "c", "d/", "e &"]
    );
}
