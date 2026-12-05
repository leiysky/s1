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

//! Drives the store with a real `opendal` client.
//!
//! The engine talks to object storage through opendal, so a listing or a cleanup that
//! opendal cannot deserialise breaks a query even when the wire format looks right.
//! These tests use the client itself: list a non-empty prefix, read one object back,
//! and remove several keys the way a caller tidying a run does.

use std::sync::Arc;

use s1::Config;
use s1::ReadFaults;
use s1::Stats;
use s1::serve;

struct Running {
    endpoint: String,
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
    tokio::spawn(async move { serve(config, listener, stats).await });
    Running {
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
    let builder = opendal::services::S3::default()
        .bucket("goose")
        .endpoint(endpoint)
        .region("us-east-1")
        .access_key_id("test")
        .secret_access_key("test")
        .disable_config_load();
    opendal::Operator::new(builder).unwrap()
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
