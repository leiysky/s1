"""Run with python3 scripts/check-profiles.py /path/to/s1 > profile-check.json."""
import hashlib
import http.client
import json
import math
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time


def percentiles(values):
    ordered = sorted(values)
    return [ordered[math.ceil(len(ordered) * p / 100) - 1] for p in (50, 90, 99)]


def measure(binary, root, name):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    server = subprocess.Popen([
        binary, "--root", root, "--address", f"127.0.0.1:{port}",
        "--profile", name, "--seed", "42",
    ], stdout=sys.stderr)
    try:
        client = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        for _ in range(100):
            try:
                client.connect()
                break
            except ConnectionRefusedError:
                time.sleep(.02)
        client.request("GET", "/__profile")
        model = json.loads(client.getresponse().read())
        delays = []
        for _ in range(1000):
            start = time.perf_counter()
            client.request("GET", "/bench/data/file", headers={"Range": "bytes=0-4095"})
            response = client.getresponse()
            first = response.read(1)
            delays.append(1000 * (time.perf_counter() - start))
            assert response.status == 206 and len(first + response.read()) == 4096
        client.close()
        transfers = []
        for _ in range(20):
            client = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
            buffer = memoryview(bytearray(128 * 1024))
            client.request("GET", "/bench/data/file")
            response = client.getresponse()
            start = time.perf_counter()
            size = 0
            while size < 16 * 1048576:
                received = response.readinto(buffer)
                if not received:
                    break
                size += received
            elapsed = time.perf_counter() - start
            assert response.status == 200 and size == 16 * 1048576
            rate = 16 / elapsed
            cap = int(response.getheader("x-s1-profile-bytes-per-second", 0)) / 1048576
            transfers.append(dict(mib_s=rate, cap_mib_s=cap, deviation_pct=100*(rate/cap-1) if cap else None))
            client.close()
        return dict(model=model, small_range_ms_p50_p90_p99=percentiles(delays),
                    range_ms=delays, transfer_16mib=transfers)
    finally:
        server.terminate()
        server.wait(timeout=10)


if __name__ == "__main__":
    binary = Path(sys.argv[1]).resolve()
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        (root / "data").mkdir()
        (root / "data/file").write_bytes(bytes(16 * 1048576))
        results = {name: measure(binary, root, name) for name in ("zero", "s3-standard", "s3-express", "s3-standard-pessimistic")}
        print(json.dumps(dict(binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                              profiles=results), indent=2))
