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

//! Compare the loopback service with the same filesystem and workload.

use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

const MIB: u64 = 1024 * 1024;
const RANGE: u64 = 4 * MIB;
const GB: f64 = 1_000_000_000.0;

pub fn run(mut args: impl Iterator<Item = String>) -> Result<(), Box<dyn std::error::Error>> {
    let mut root = None;
    let mut quick = false;
    let mut check = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--root" => root = Some(PathBuf::from(args.next().ok_or("--root needs a path")?)),
            "--quick" => quick = true,
            "--check" => check = true,
            _ => return Err(format!("unknown bench argument {arg}").into()),
        }
    }
    let root = root.ok_or("usage: s1 bench --root DIR [--quick] [--check]")?;
    let scratch = tempfile::Builder::new()
        .prefix(".s1-bench-")
        .tempdir_in(root)?;
    let input = scratch.path().join("fixture");
    let bytes = if quick { 64 * MIB } else { 1024 * MIB };
    let keys = if quick { 1000 } else { 100_000 };
    let lanes = if quick { vec![8] } else { vec![8, 16, 32] };
    let mut source = File::create(&input)?;
    io::copy(&mut File::open("/dev/urandom")?.take(bytes), &mut source)?;
    source.sync_all()?;
    drop(source);
    File::create(scratch.path().join("fixture-16g"))?.set_len(16_000_000_000)?;
    for group in 0..keys / 1000 {
        let dir = scratch.path().join(format!("listing/{group:03}"));
        fs::create_dir_all(&dir)?;
        for key in 0..1000 {
            File::create(dir.join(format!("{key:03}")))?;
        }
    }

    let server = BenchServer::start(scratch.path())?;
    let addr = server.addr;
    let mut dev_null = File::options().write(true).open("/dev/null")?;
    let mut measures = Vec::new();
    let head = timed(|| {
        let res = request(addr, "HEAD", "/bench/fixture-16g", "", None)?;
        require(
            res.status == 200 && res.len == 16_000_000_000,
            "unexpected HEAD response",
        )
    })?;
    measures.push(json!({"name": "first_head", "seconds": head, "pass": head <= 0.001}));

    let cold = cold_read(addr, &input, bytes, &mut dev_null)?;
    if let Some(value) = cold {
        measures.push(value);
    }
    read_file(&input, &mut dev_null, bytes)?;
    let cpu_start = cpu_seconds(server.child.id());
    let client_start = cpu_seconds(std::process::id());
    let (hot_server, hot_total) = best(3, || get(addr, "/bench/fixture", 200, "", bytes))?;
    let client_cpu = client_cpu_per_gb(client_start, 3 * bytes);
    let cpu_end = cpu_seconds(server.child.id());
    let hot_raw = best(3, || read_file(&input, &mut dev_null, bytes))?.0;
    let cpu = cpu_start
        .zip(cpu_end)
        .map(|(before, after)| (after - before) * GB / (bytes * 3) as f64);
    measures.push(json!({
        "name": "hot_get", "service_seconds": hot_server, "raw_seconds": hot_raw,
        "service_seconds_total": hot_total, "gb_per_second": bytes as f64 / hot_server / GB,
        "service_to_raw": hot_raw / hot_server,
        "cpu_core_seconds_per_gb": cpu, "client_cpu_core_seconds_per_gb": client_cpu,
        "pass": bytes as f64 / hot_server / GB >= 5.0 || hot_raw / hot_server >= 0.8,
    }));
    for lanes in lanes {
        let raw = best(3, || {
            ranges(lanes, bytes, |blocks| {
                let mut file = File::open(&input)?;
                for block in blocks {
                    file.seek(SeekFrom::Start(block * RANGE))?;
                    read_exact_count(&mut file, RANGE)?;
                }
                Ok(())
            })
        })?
        .0;
        let tcp = memory_tcp_baseline(lanes, bytes)?;
        for pooled in [false, true] {
            let client_start = cpu_seconds(std::process::id());
            let served = best(3, || {
                ranges(lanes, bytes, |blocks| {
                    let mut socket = None;
                    for block in blocks {
                        let offset = block * RANGE;
                        let range = format!("Range: bytes={offset}-{}\r\n", offset + RANGE - 1);
                        if !pooled {
                            get(addr, "/bench/fixture", 206, &range, RANGE)?;
                            continue;
                        }
                        if socket.is_none() {
                            socket = Some(connect(addr)?);
                        }
                        let stream = socket.as_mut().unwrap();
                        let head =
                            format!("GET /bench/fixture HTTP/1.1\r\nHost: {addr}\r\n{range}\r\n");
                        stream.get_mut().write_all(head.as_bytes())?;
                        let (status, len) = read_head(stream)?;
                        require(
                            status == 206 && len == RANGE,
                            "unexpected pooled Range response",
                        )?;
                        consume_body(stream, len)?;
                    }
                    Ok(())
                })
            })?
            .0;
            let mut row = ratio("hot_range", bytes, raw, served, 0.8, Some(lanes));
            row["client_cpu_core_seconds_per_gb"] =
                json!(client_cpu_per_gb(client_start, 3 * bytes));
            row["raw_gb_per_second"] = json!(bytes as f64 / raw / GB);
            row["tcp_seconds"] = json!(tcp);
            row["tcp_gb_per_second"] = json!(bytes as f64 / tcp / GB);
            row["service_to_tcp"] = json!(tcp / served);
            row["pass"] = json!(tcp / served >= 0.8);
            row["connection"] = json!(if pooled { "pooled" } else { "fresh" });
            measures.push(row);
        }
    }
    for size in [8192, 65536] {
        measures.push(small_range(addr, &input, bytes, size)?);
    }
    let put_bytes = bytes / 2;
    let served = best(3, || {
        let res = request(
            addr,
            "PUT",
            "/bench/put",
            "",
            Some((File::open(&input)?, put_bytes)),
        )?;
        require(
            res.status == 200 && fs::metadata(scratch.path().join("put"))?.len() == put_bytes,
            "PUT did not publish the intended size",
        )
    })?
    .0;
    let raw = best(3, || {
        let mut dest = File::create(scratch.path().join(".raw-put"))?;
        read_file(&input, &mut dest, put_bytes)
    })?
    .0;
    let mut put = ratio("put", put_bytes, raw, served, 0.8, None);
    put["pass"] = json!(put_bytes as f64 / served / GB >= 1.5);
    measures.push(put);

    let list = timed(|| list_objects(addr, keys))?;
    measures.push(json!({"name": "list", "keys": keys, "seconds": list, "pass": list <= 1.0}));
    // Fresh connections measure setup overhead. Engine Range traffic uses pools.
    let scored = || measures.iter().filter(|row| row["connection"] != "fresh");
    let pooled_ranges_pass = scored()
        .filter(|row| row["name"] == "hot_range")
        .all(|row| row["pass"] == true);
    let small_ranges_pass = scored()
        .filter(|row| row["name"] == "small_range")
        .all(|row| row["pass"] == true);
    let ratios_pass = scored()
        .filter_map(|row| {
            row["service_to_tcp"]
                .as_f64()
                .or(row["service_to_raw"].as_f64())
        })
        .all(|ratio| ratio >= 0.8);
    let accepted = scored().all(|row| row["pass"] == true)
        && cpu.is_some_and(|ratio| ratio <= 0.1)
        && measures.iter().any(|row| row["name"] == "cold_get");
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "bytes": bytes, "quick": quick, "accepted": accepted, "ratios_pass": ratios_pass,
            "small_ranges_pass": small_ranges_pass, "pooled_ranges_pass": pooled_ranges_pass, "measures": measures,
        }))?
    );
    if check
        && !(if quick {
            ratios_pass && small_ranges_pass
        } else {
            accepted
        })
    {
        return Err("benchmark did not meet the required thresholds".into());
    }
    Ok(())
}

// One byte requests one memory-resident block. Establish every connection
// before timing so startup costs cannot lower the transport reference.
fn memory_tcp_baseline(lanes: usize, bytes: u64) -> io::Result<f64> {
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let addr = listener.local_addr()?;
    let payload = vec![0x5a; RANGE as usize];
    thread::scope(|scope| {
        let mut clients = Vec::with_capacity(lanes);
        let mut servers = Vec::with_capacity(lanes);
        for _ in 0..lanes {
            clients.push(connect(addr)?);
            let (mut sender, _) = listener.accept()?;
            sender.set_nodelay(true)?;
            sender.set_read_timeout(Some(Duration::from_secs(60)))?;
            sender.set_write_timeout(Some(Duration::from_secs(60)))?;
            let block = &payload;
            servers.push(scope.spawn(move || -> io::Result<()> {
                let mut request = [0];
                while sender.read(&mut request)? != 0 {
                    sender.write_all(block)?;
                }
                Ok(())
            }));
        }
        let result = best(3, || {
            thread::scope(|scope| {
                let mut workers = Vec::with_capacity(lanes);
                for (lane, client) in clients.iter_mut().enumerate() {
                    workers.push(scope.spawn(move || -> io::Result<()> {
                        for _ in (lane as u64..bytes / RANGE).step_by(lanes) {
                            client.get_mut().write_all(&[1])?;
                            consume_body(client, RANGE)?;
                        }
                        Ok(())
                    }));
                }
                for worker in workers {
                    worker
                        .join()
                        .map_err(|_| io::Error::other("TCP client panicked"))??;
                }
                Ok(())
            })
        });
        drop(clients);
        for server in servers {
            server
                .join()
                .map_err(|_| io::Error::other("TCP sender panicked"))??;
        }
        result.map(|(fastest, _)| fastest)
    })
}

fn consume_body(reader: &mut impl BufRead, mut remaining: u64) -> io::Result<()> {
    while remaining > 0 {
        let count = remaining.min(reader.fill_buf()?.len() as u64);
        require(count > 0, "response ended before the expected size")?;
        reader.consume(count as usize);
        remaining -= count;
    }
    Ok(())
}

fn client_cpu_per_gb(start: Option<f64>, bytes: u64) -> Option<f64> {
    Some((cpu_seconds(std::process::id())? - start?) * GB / bytes as f64)
}

fn small_range(addr: SocketAddr, path: &Path, bytes: u64, size: usize) -> io::Result<Value> {
    let file = File::open(path)?;
    let mut socket = connect(addr)?;
    let mut expected = vec![0; size];
    let mut received = vec![0; size];
    let mut raw = Vec::new();
    let mut service = Vec::new();
    // One warm-up, then 100 paired requests at aligned offsets across the hot file.
    for i in 0..=100 {
        let offset = ((i * 7919) % (bytes / size as u64)) * size as u64;
        let end = offset + size as u64 - 1;
        let request = format!(
            "GET /bench/fixture HTTP/1.1\r\nHost: {addr}\r\nRange: bytes={offset}-{end}\r\n\r\n"
        );
        let raw_start = Instant::now();
        file.read_exact_at(&mut expected, offset)?;
        let raw_elapsed = raw_start.elapsed();
        let start = Instant::now();
        socket.get_mut().write_all(request.as_bytes())?;
        let (status, len) = read_head(&mut socket)?;
        require(
            status == 206 && len == size as u64,
            "invalid small Range response",
        )?;
        socket.read_exact(&mut received)?;
        let elapsed = start.elapsed();
        require(received == expected, "small Range differs from pread")?;
        if i > 0 {
            raw.push(raw_elapsed);
            service.push(elapsed);
        }
    }
    raw.sort_unstable();
    service.sort_unstable();
    let micros = |d: Duration| d.as_secs_f64() * 1e6;
    let median = |samples: &[Duration]| (samples[49] + samples[50]) / 2;
    Ok(
        json!({"name":"small_range", "connection":"pooled", "bytes":size, "samples":service.len(),
        "service_p50_us":micros(median(&service)), "service_p99_us":micros(service[98]),
        "pread_p50_us":micros(median(&raw)), "pread_p99_us":micros(raw[98]),
        "pass":median(&service) <= Duration::from_millis(1)}),
    )
}

fn ratio(
    name: &str,
    bytes: u64,
    raw: f64,
    service: f64,
    threshold: f64,
    lanes: Option<usize>,
) -> Value {
    json!({
        "name": name, "lanes": lanes, "service_seconds": service, "raw_seconds": raw,
        "gb_per_second": bytes as f64 / service / GB,
        "service_to_raw": raw / service, "pass": raw / service >= threshold,
    })
}

fn timed(run: impl FnOnce() -> io::Result<()>) -> io::Result<f64> {
    let start = Instant::now();
    run()?;
    Ok(start.elapsed().as_secs_f64())
}

fn best(repeats: usize, mut run: impl FnMut() -> io::Result<()>) -> io::Result<(f64, f64)> {
    let mut fastest = f64::INFINITY;
    let mut total = 0.0;
    for _ in 0..repeats {
        let value = timed(&mut run)?;
        fastest = fastest.min(value);
        total += value;
    }
    Ok((fastest, total))
}

#[cfg(target_os = "linux")]
fn cold_read(
    addr: SocketAddr,
    path: &Path,
    bytes: u64,
    sink: &mut File,
) -> io::Result<Option<Value>> {
    // Use distinct inodes so a completed sendfile cannot pin the raw reader's pages.
    let raw_path = path.with_file_name(".raw-cold");
    let mut raw_file = File::create(&raw_path)?;
    io::copy(&mut File::open(path)?, &mut raw_file)?;
    raw_file.sync_all()?;
    drop(raw_file);
    let check = |path: &Path| {
        let file = File::open(path)?;
        // sendfile may finish before the kernel releases its last socket references.
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            s1::page_cache::evict(&file)?;
            let resident = s1::page_cache::resident_pages(&file)?;
            if resident == 0 {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(io::Error::other(format!(
                    "{resident} pages still resident after eviction of {bytes} bytes"
                )));
            }
            thread::sleep(Duration::from_millis(20));
        }
    };
    check(path)?;
    let service = timed(|| get(addr, "/bench/fixture", 200, "", bytes))?;
    check(&raw_path)?;
    let raw = timed(|| read_file(&raw_path, sink, bytes))?;
    fs::remove_file(raw_path)?;
    Ok(Some(ratio("cold_get", bytes, raw, service, 0.9, None)))
}

#[cfg(not(target_os = "linux"))]
fn cold_read(
    _addr: SocketAddr,
    _path: &Path,
    _bytes: u64,
    _sink: &mut File,
) -> io::Result<Option<Value>> {
    Ok(None)
}

#[cfg(target_os = "linux")]
fn cpu_seconds(pid: u32) -> Option<f64> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let (_, stats) = stat.rsplit_once(')')?;
    let ticks: Vec<_> = stats.split_whitespace().skip(11).take(2).collect();
    let ticks = ticks.first()?.parse::<u64>().ok()? + ticks.get(1)?.parse::<u64>().ok()?;
    // sysconf returns process accounting ticks per second.
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    (hz > 0).then_some(ticks as f64 / hz as f64)
}

#[cfg(not(target_os = "linux"))]
fn cpu_seconds(_pid: u32) -> Option<f64> {
    None
}

fn ranges(
    lanes: usize,
    bytes: u64,
    run: impl Fn(std::iter::StepBy<std::ops::Range<u64>>) -> io::Result<()> + Sync,
) -> io::Result<()> {
    thread::scope(|scope| {
        let mut workers = Vec::with_capacity(lanes);
        for lane in 0..lanes {
            let run = &run;
            workers.push(scope.spawn(move || -> io::Result<()> {
                run((lane as u64..bytes / RANGE).step_by(lanes))
            }));
        }
        for worker in workers {
            worker
                .join()
                .map_err(|_| io::Error::other("range worker panicked"))??;
        }
        Ok(())
    })
}

fn read_exact_count(file: &mut File, bytes: u64) -> io::Result<()> {
    read_count(&mut file.take(bytes), bytes)
}

fn read_file(path: &Path, sink: &mut File, mut bytes: u64) -> io::Result<()> {
    let mut source = File::open(path)?;
    let mut buffer = vec![0; MIB as usize];
    while bytes != 0 {
        let read = bytes.min(buffer.len() as u64) as usize;
        source.read_exact(&mut buffer[..read])?;
        sink.write_all(&buffer[..read])?;
        bytes -= read as u64;
    }
    Ok(())
}

fn read_count(reader: &mut impl Read, exact: u64) -> io::Result<()> {
    require(
        io::copy(reader, &mut io::sink())? == exact,
        "response body size differed from the expected size",
    )
}

fn get(addr: SocketAddr, path: &str, status: u16, extra: &str, len: u64) -> io::Result<()> {
    let mut res = request(addr, "GET", path, extra, None)?;
    require(
        res.status == status && res.len == len,
        "unexpected GET status or length",
    )?;
    read_count(&mut res.body, len)
}

fn list_objects(addr: SocketAddr, keys: usize) -> io::Result<()> {
    let mut found = 0;
    let mut path = "/bench?list-type=2&prefix=listing/".to_owned();
    loop {
        let res = request(addr, "GET", &path, "", None)?;
        require(res.status == 200, "LIST failed")?;
        let mut xml = String::new();
        res.body.take(res.len).read_to_string(&mut xml)?;
        found += xml.matches("<Contents>").count();
        if !xml.contains("<IsTruncated>true</IsTruncated>") {
            return require(found == keys, "LIST returned an unexpected number of keys");
        }
        let (_, token) = xml
            .split_once("<NextContinuationToken>")
            .ok_or_else(|| io::Error::other("LIST omitted the next token"))?;
        let (token, _) = token
            .split_once("</NextContinuationToken>")
            .ok_or_else(|| io::Error::other("LIST returned an invalid token"))?;
        require(
            found < keys,
            "LIST did not terminate at the expected key count",
        )?;
        path = format!("/bench?list-type=2&prefix=listing/&continuation-token={token}");
    }
}

struct HttpResponse {
    status: u16,
    len: u64,
    body: BufReader<TcpStream>,
}

fn request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    extra: &str,
    source: Option<(File, u64)>,
) -> io::Result<HttpResponse> {
    let mut body = connect(addr)?;
    let socket = body.get_mut();
    let len = source.as_ref().map_or(0, |(_, len)| *len);
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {len}\r\n{extra}\r\n"
    );
    socket.write_all(head.as_bytes())?;
    if let Some((file, len)) = source {
        require(
            io::copy(&mut file.take(len), socket)? == len,
            "PUT input ended early",
        )?;
    }
    let (status, len) = read_head(&mut body)?;
    Ok(HttpResponse { status, len, body })
}

fn connect(addr: SocketAddr) -> io::Result<BufReader<TcpStream>> {
    let socket = TcpStream::connect(addr)?;
    socket.set_nodelay(true)?;
    socket.set_read_timeout(Some(Duration::from_secs(60)))?;
    socket.set_write_timeout(Some(Duration::from_secs(60)))?;
    Ok(BufReader::with_capacity(64 * 1024, socket))
}

fn read_head(body: &mut BufReader<TcpStream>) -> io::Result<(u16, u64)> {
    let mut line = String::new();
    body.read_line(&mut line)?;
    let status = line
        .split_whitespace()
        .nth(1)
        .and_then(|field| field.parse().ok())
        .ok_or_else(|| io::Error::other("missing HTTP status"))?;
    let mut len = 0;
    loop {
        line.clear();
        if body.read_line(&mut line)? == 0 {
            return Err(io::Error::other("HTTP headers ended early"));
        }
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                len = value.trim().parse().map_err(io::Error::other)?;
            }
        }
    }
    Ok((status, len))
}

fn require(condition: bool, message: &str) -> io::Result<()> {
    if condition {
        Ok(())
    } else {
        Err(io::Error::other(message))
    }
}

struct BenchServer {
    child: Child,
    addr: SocketAddr,
}

impl BenchServer {
    fn start(root: &Path) -> io::Result<Self> {
        let mut child = Command::new(std::env::current_exe()?)
            .current_dir(root)
            .args(["--root", ".", "--address", "127.0.0.1:0"])
            .stdout(Stdio::piped())
            .spawn()?;
        let mut banner = String::new();
        let mut stdout = BufReader::new(child.stdout.take().expect("piped stdout"));
        let address = stdout.read_line(&mut banner).and_then(|_| {
            banner
                .split_once(" on http://")
                .and_then(|(_, tail)| tail.split_whitespace().next())
                .and_then(|address| address.parse().ok())
                .ok_or_else(|| {
                    io::Error::other("bench server did not report its listening address")
                })
        });
        match address {
            Ok(addr) => {
                let server = Self { child, addr };
                let response = request(addr, "GET", "/__stats", "", None)?;
                require(
                    response.status == 200,
                    "bench server readiness check failed",
                )?;
                Ok(server)
            }
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                Err(error)
            }
        }
    }
}

impl Drop for BenchServer {
    fn drop(&mut self) {
        // All fixtures belong to this temporary run; timed samples have already
        // completed and the child is waited on before the directory is removed.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
