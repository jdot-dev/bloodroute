#!/usr/bin/env python3
"""Reproducible RattleRoute/BloodRoute microbenchmark.

Compares the Rust reference binary and the Blood/Synergy port on:
  * cold CLI startup (`--version`)
  * `routes providers` JSON generation
  * `status --json` ledger inspection
  * one local named-route chat request over loopback

Run from the repository root after building both binaries:
  cargo build --release --locked --bin rr
  (cd blood && blood build --release -o rr)
  python3 scripts/bench.py
"""
import argparse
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


class MockUpstream(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_POST(self):
        n = int(self.headers.get("content-length", "0"))
        if n:
            self.rfile.read(n)
        body = json.dumps(
            {
                "model": "vendor/model:free",
                "choices": [
                    {"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}
                ],
                "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5},
            },
            separators=(",", ":"),
        ).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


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
    env = {
        "PATH": os.environ.get("PATH", ""),
        "RR_MODEL": "vendor/model:free",
        "RR_LEDGER": path,
        "RR_MAX_REQUESTS": "5",
    }
    return env


def init_ledger(rust_bin, path):
    env = make_ledger(path)
    subprocess.run([rust_bin, "init"], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
    return env


def route_manifest(root, upstream_port):
    return {
        "port": 0,
        "state": os.path.join(root, "state"),
        "accounts": [
            {
                "id": "a",
                "api": "local",
                "base_url": f"http://127.0.0.1:{upstream_port}/v1",
                "daily": 100000,
                "rpm": 600,
            }
        ],
        "routes": [
            {
                "id": "chat",
                "access": "unpriced",
                "max_attempts": 1,
                "targets": [
                    {"account": "a", "model": "vendor/model:free", "max_tokens": 4096}
                ],
            }
        ],
    }


def free_port():
    import socket

    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def bench_route_chat(binary, label, requests):
    root = tempfile.mkdtemp(prefix=f"rr-bench-{label}-")
    os.chmod(root, 0o700)
    upstream = ThreadingHTTPServer(("127.0.0.1", 0), MockUpstream)
    up_thread = threading.Thread(target=upstream.serve_forever, daemon=True)
    up_thread.start()
    try:
        manifest = route_manifest(root, upstream.server_address[1])
        manifest["port"] = free_port()
        manifest_path = os.path.join(root, "routes.json")
        with open(manifest_path, "w") as f:
            json.dump(manifest, f)
        os.chmod(manifest_path, 0o600)
        env = {
            "PATH": os.environ.get("PATH", ""),
            "RR_CLIENT_KEY": CLIENT_KEY,
        }
        subprocess.run(
            [binary, "routes", "init", manifest_path],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=True,
        )
        proc = subprocess.Popen(
            [binary, "routes", "serve", manifest_path, "--allow-unpriced"],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            line = proc.stderr.readline()
            if "listening on" not in line:
                raise RuntimeError(f"{label}: server did not start: {line!r}")
            body = json.dumps(
                {
                    "model": "chat",
                    "messages": [{"role": "user", "content": "benchmark"}],
                    "max_tokens": 16,
                },
                separators=(",", ":"),
            )
            headers = {
                "authorization": "Bearer " + CLIENT_KEY,
                "content-type": "application/json",
            }
            latencies = []
            # warmup
            for _ in range(3):
                conn = http.client.HTTPConnection("127.0.0.1", manifest["port"], timeout=10)
                conn.request("POST", "/v1/chat/completions", body=body, headers=headers)
                resp = conn.getresponse()
                resp.read()
                conn.close()
                if resp.status != 200:
                    raise RuntimeError(f"{label}: warmup status {resp.status}")
            for _ in range(requests):
                start = time.perf_counter_ns()
                conn = http.client.HTTPConnection("127.0.0.1", manifest["port"], timeout=10)
                conn.request("POST", "/v1/chat/completions", body=body, headers=headers)
                resp = conn.getresponse()
                resp.read()
                conn.close()
                latencies.append((time.perf_counter_ns() - start) / 1e6)
                if resp.status != 200:
                    raise RuntimeError(f"{label}: request status {resp.status}")
            latencies.sort()
            p50 = statistics.median(latencies)
            p95 = latencies[min(len(latencies) - 1, int(len(latencies) * 0.95))]
            rps = len(latencies) / (sum(latencies) / 1000.0)
            return {"rps": rps, "p50_ms": p50, "p95_ms": p95}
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
    parser.add_argument("--requests", type=int, default=100)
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
            rows.append(
                {
                    "label": label,
                    "binary": binary,
                    "size_kib": os.path.getsize(binary) / 1024.0,
                    "version_ms": elapsed_ms([binary, "--version"], rounds=args.rounds),
                    "providers_ms": elapsed_ms(
                        [binary, "routes", "providers"], env={"PATH": os.environ.get("PATH", "")}, rounds=args.rounds
                    ),
                    "status_ms": elapsed_ms(
                        [binary, "status", "--json"], env=ledger_env, rounds=args.rounds
                    ),
                    "route": bench_route_chat(binary, label.lower(), args.requests),
                }
            )
        if args.json:
            print(json.dumps(rows, indent=2))
            return
        print(f"| metric | Rust | Blood |")
        print(f"| --- | ---: | ---: |")
        print(f"| binary size | {rows[0]['size_kib']:.0f} KiB | {rows[1]['size_kib']:.0f} KiB |")
        print(f"| `--version` startup | {rows[0]['version_ms']:.2f} ms | {rows[1]['version_ms']:.2f} ms |")
        print(f"| `routes providers` | {rows[0]['providers_ms']:.2f} ms | {rows[1]['providers_ms']:.2f} ms |")
        print(f"| `status --json` | {rows[0]['status_ms']:.2f} ms | {rows[1]['status_ms']:.2f} ms |")
        print(
            f"| route chat p50 | {rows[0]['route']['p50_ms']:.2f} ms | {rows[1]['route']['p50_ms']:.2f} ms |"
        )
        print(
            f"| route chat p95 | {rows[0]['route']['p95_ms']:.2f} ms | {rows[1]['route']['p95_ms']:.2f} ms |"
        )
        print(
            f"| route chat throughput | {rows[0]['route']['rps']:.0f} req/s | {rows[1]['route']['rps']:.0f} req/s |"
        )
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
