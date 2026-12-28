#!/usr/bin/env python3
"""Reproducible BloodRoute microbenchmark.

Compares the Rust reference binary and the Blood/Synergy port on:
  * cold CLI startup (`--version`)
  * `routes providers` JSON generation
  * `status --json` ledger inspection
  * sequential local named-route chat
  * concurrent local named-route chat (fresh connection per request)
  * SSE streaming chat
  * checked-account receipt validation over loopback

Run from the repository root after building both binaries:
  cargo build --release --locked --bin rr
  (cd blood && blood build --release -o rr)
  python3 scripts/bench.py
"""
import argparse
import concurrent.futures
import http.client
import json
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CLIENT_KEY = "bench-client-" + "x" * 30
PROVIDER_KEY = "bench-provider-" + "z" * 30


class MockUpstream(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_message(self, *args):
        pass

    def send_bytes(self, code, body, content_type="application/json", headers=None):
        self.send_response(code)
        self.send_header("content-type", content_type)
        self.send_header("content-length", str(len(body)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        n = int(self.headers.get("content-length", "0"))
        raw = self.rfile.read(n) if n else b"{}"
        try:
            body = json.loads(raw)
        except Exception:
            self.send_bytes(400, b'{"error":"bad"}')
            return
        model = body.get("model", "vendor/model:free")
        checked = "provider" in body
        if checked:
            reply = {
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "ok"},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": 3,
                    "completion_tokens": 2,
                    "total_tokens": 5,
                    "cost": 0,
                    "is_byok": False,
                },
            }
            self.send_bytes(
                200,
                json.dumps(reply, separators=(",", ":")).encode(),
                headers={"x-hk-stage": "settled"},
            )
            return
        if body.get("stream"):
            events = [
                {
                    "model": model,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"role": "assistant", "content": "ok"},
                            "finish_reason": None,
                        }
                    ],
                },
                {
                    "model": model,
                    "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                },
                {
                    "model": model,
                    "choices": [],
                    "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5},
                },
            ]
            text = "".join(f"data: {json.dumps(e, separators=(',', ':'))}\n\n" for e in events)
            text += "data: [DONE]\n\n"
            self.send_bytes(200, text.encode(), content_type="text/event-stream")
            return
        reply = {
            "model": model,
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": "ok"},
                    "finish_reason": "stop",
                }
            ],
            "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5},
        }
        self.send_bytes(200, json.dumps(reply, separators=(",", ":")).encode())


def elapsed_ms(cmd, env=None, rounds=25):
    for _ in range(3):
        subprocess.run(cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
    values = []
    for _ in range(rounds):
        start = time.perf_counter_ns()
        subprocess.run(cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
        values.append((time.perf_counter_ns() - start) / 1e6)
    values.sort()
    return statistics.median(values)


def make_ledger(path):
    return {
        "PATH": os.environ.get("PATH", ""),
        "RR_MODEL": "vendor/model:free",
        "RR_LEDGER": path,
        "RR_MAX_REQUESTS": "5",
    }


def init_ledger(rust_bin, path):
    env = make_ledger(path)
    subprocess.run([rust_bin, "init"], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
    return env


def free_port():
    import socket

    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def route_manifest(root, upstream_port, checked=False, accounts=1):
    if checked:
        account = {
            "id": "a",
            "api": "checked",
            "base_url": f"http://127.0.0.1:{upstream_port}/v1",
            "key_env": "RR_KEY_A",
            "daily": 100000,
            "rpm": 600,
        }
        route = {
            "id": "chat",
            "access": "checked",
            "max_attempts": 1,
            "targets": [{"account": "a", "model": "vendor/model:free", "max_tokens": 4096}],
        }
        accounts_spec = [account]
    else:
        count = max(1, accounts)
        accounts_spec = [
            {
                "id": f"a{i}",
                "api": "local",
                "base_url": f"http://127.0.0.1:{upstream_port}/v1",
                "daily": 100000,
                "rpm": 600,
            }
            for i in range(count)
        ]
        targets = [
            {
                "account": f"a{i}",
                "model": "vendor/model:free",
                "max_tokens": 4096,
                "stream": True,
            }
            for i in range(count)
        ]
        route = {
            "id": "chat",
            "access": "unpriced",
            "max_attempts": 1,
            "targets": targets,
        }
    return {
        "port": free_port(),
        "state": os.path.join(root, "state"),
        "accounts": accounts_spec,
        "routes": [route],
    }


def percentile(values, q):
    return values[min(len(values) - 1, int(len(values) * q))]


def bench_route(binary, label, requests, concurrency, stream=False, checked=False, accounts=1):
    root = tempfile.mkdtemp(prefix=f"rr-bench-{label}-")
    os.chmod(root, 0o700)
    upstream = ThreadingHTTPServer(("127.0.0.1", 0), MockUpstream)
    up_thread = threading.Thread(target=upstream.serve_forever, daemon=True)
    up_thread.start()
    try:
        manifest = route_manifest(root, upstream.server_address[1], checked, accounts)
        manifest_path = os.path.join(root, "routes.json")
        with open(manifest_path, "w") as f:
            json.dump(manifest, f)
        os.chmod(manifest_path, 0o600)
        env = {
            "PATH": os.environ.get("PATH", ""),
            "RR_CLIENT_KEY": CLIENT_KEY,
            "RR_KEY_A": PROVIDER_KEY,
        }
        subprocess.run(
            [binary, "routes", "init", manifest_path],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=True,
        )
        serve = [binary, "routes", "serve", manifest_path]
        if manifest["routes"][0]["access"] == "unpriced":
            serve.append("--allow-unpriced")
        proc = subprocess.Popen(
            serve,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            line = proc.stderr.readline()
            if "listening on" not in line:
                raise RuntimeError(f"{label}: server did not start: {line!r}")
            payload = {
                "model": "chat",
                "messages": [{"role": "user", "content": "benchmark"}],
                "max_tokens": 16,
            }
            if stream:
                payload["stream"] = True
            body = json.dumps(payload, separators=(",", ":"))
            headers = {
                "authorization": "Bearer " + CLIENT_KEY,
                "content-type": "application/json",
            }

            def one():
                start = time.perf_counter_ns()
                conn = http.client.HTTPConnection("127.0.0.1", manifest["port"], timeout=20)
                conn.request("POST", "/v1/chat/completions", body=body, headers=headers)
                resp = conn.getresponse()
                data = resp.read()
                conn.close()
                elapsed = (time.perf_counter_ns() - start) / 1e6
                if resp.status != 200:
                    raise RuntimeError(f"{label}: status {resp.status}: {data[:200]!r}")
                if stream and b"[DONE]" not in data:
                    raise RuntimeError(f"{label}: incomplete stream")
                if checked and b"verified_zero" not in data:
                    raise RuntimeError(f"{label}: checked reply was not verified: {data[:200]!r}")
                return elapsed

            for _ in range(3):
                one()
            latencies = []
            wall_start = time.perf_counter()
            if concurrency <= 1:
                for _ in range(requests):
                    latencies.append(one())
            else:
                with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
                    latencies.extend(pool.map(lambda _: one(), range(requests)))
            wall = time.perf_counter() - wall_start
            latencies.sort()
            return {
                "rps": len(latencies) / wall,
                "p50_ms": statistics.median(latencies),
                "p95_ms": percentile(latencies, 0.95),
            }
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
    finally:
        upstream.shutdown()
        upstream.server_close()
        shutil.rmtree(root, ignore_errors=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rust", default="target/release/rr")
    parser.add_argument("--blood", default="blood/rr")
    parser.add_argument("--rounds", type=int, default=25)
    parser.add_argument("--requests", type=int, default=60)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    for name, path in [("rust", args.rust), ("blood", args.blood)]:
        if not os.path.isfile(path):
            sys.exit(f"missing {name} binary: {path}")

    work = tempfile.mkdtemp(prefix="rr-bench-ledger-")
    os.chmod(work, 0o700)
    try:
        ledger = os.path.join(work, "ledger")
        ledger_env = init_ledger(args.rust, ledger)
        rows = []
        for label, binary in [("Rust", args.rust), ("Blood", args.blood)]:
            label_l = label.lower()
            rows.append(
                {
                    "label": label,
                    "binary": binary,
                    "size_kib": os.path.getsize(binary) / 1024.0,
                    "version_ms": elapsed_ms([binary, "--version"], rounds=args.rounds),
                    "providers_ms": elapsed_ms(
                        [binary, "routes", "providers"],
                        env={"PATH": os.environ.get("PATH", "")},
                        rounds=args.rounds,
                    ),
                    "status_ms": elapsed_ms([binary, "status", "--json"], env=ledger_env, rounds=args.rounds),
                    "seq": bench_route(binary, label_l, args.requests, 1),
                    "concurrent": bench_route(
                        binary, label_l, args.requests, args.concurrency, accounts=args.concurrency
                    ),
                    "stream": bench_route(binary, label_l, args.requests, 1, stream=True),
                    "checked": bench_route(binary, label_l, args.requests, 1, checked=True),
                }
            )
        if args.json:
            print(json.dumps(rows, indent=2))
            return
        r, b = rows
        print("| metric | Rust | Blood |")
        print("| --- | ---: | ---: |")
        print(f"| binary size | {r['size_kib']:.0f} KiB | {b['size_kib']:.0f} KiB |")
        print(f"| `--version` startup | {r['version_ms']:.2f} ms | {b['version_ms']:.2f} ms |")
        print(f"| `routes providers` | {r['providers_ms']:.2f} ms | {b['providers_ms']:.2f} ms |")
        print(f"| `status --json` | {r['status_ms']:.2f} ms | {b['status_ms']:.2f} ms |")
        print(f"| route chat sequential | {r['seq']['rps']:.0f} req/s | {b['seq']['rps']:.0f} req/s |")
        print(f"| route chat p50 (sequential) | {r['seq']['p50_ms']:.2f} ms | {b['seq']['p50_ms']:.2f} ms |")
        print(f"| route chat p95 (sequential) | {r['seq']['p95_ms']:.2f} ms | {b['seq']['p95_ms']:.2f} ms |")
        print(
            f"| route chat concurrent ×{args.concurrency} | {r['concurrent']['rps']:.0f} req/s | {b['concurrent']['rps']:.0f} req/s |"
        )
        print(
            f"| route chat concurrent p95 | {r['concurrent']['p95_ms']:.2f} ms | {b['concurrent']['p95_ms']:.2f} ms |"
        )
        print(f"| SSE stream | {r['stream']['rps']:.0f} streams/s | {b['stream']['rps']:.0f} streams/s |")
        print(f"| SSE stream p95 | {r['stream']['p95_ms']:.2f} ms | {b['stream']['p95_ms']:.2f} ms |")
        print(f"| checked receipt route | {r['checked']['rps']:.0f} req/s | {b['checked']['rps']:.0f} req/s |")
        print(f"| checked receipt p95 | {r['checked']['p95_ms']:.2f} ms | {b['checked']['p95_ms']:.2f} ms |")
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
