#!/usr/bin/env python3
"""Live loopback end-to-end checks for BloodRoute router strategies.

Runs against one binary (Rust or Blood/Synergy):
  * cost selection picks the cheaper target
  * weighted selection follows the deterministic weight schedule and persists
    its sequence across a restart
  * health selection falls back on a definite refusal, records a failure streak,
    and still prefers the healthy account after cooldown and restart

Usage:
  python3 scripts/router_e2e.py --binary target/debug/rr
  python3 scripts/router_e2e.py --binary blood/rr
"""
import argparse
import http.client
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CLIENT_KEY = "e2e-client-" + "y" * 30
KEYS = {name: f"fixture-{name}" for name in ("RR_KEY_A", "RR_KEY_B", "RR_KEY_C")}


class MockUpstream(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def send_json(self, code, body, headers=None):
        raw = json.dumps(body, separators=(",", ":")).encode()
        self.send_response(code)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(raw)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(raw)

    def do_POST(self):
        n = int(self.headers.get("content-length", "0"))
        raw = self.rfile.read(n)
        try:
            body = json.loads(raw)
        except Exception:
            self.send_json(400, {"error": "bad"})
            return
        prompt = ""
        try:
            prompt = body["messages"][-1].get("content") or ""
        except Exception:
            pass
        auth = self.headers.get("authorization", "")
        self.server.log.append((prompt, auth))
        if prompt == "limit" and auth.endswith("RR_KEY_A"):
            self.send_json(429, {"error": {"message": "rate limited"}}, {"retry-after": "1"})
            return
        model = body.get("model", "m")
        self.send_json(
            200,
            {
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "ok"},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {"prompt_tokens": 2, "completion_tokens": 1, "total_tokens": 3},
            },
        )


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Server:
    def __init__(self, binary, root, manifest, mock_port):
        self.binary = binary
        self.root = root
        self.manifest_path = os.path.join(root, "routes.json")
        manifest = dict(manifest)
        manifest["port"] = free_port()
        manifest["state"] = os.path.join(root, "state")
        manifest["accounts"] = [
            dict(a, base_url=f"http://127.0.0.1:{mock_port}/v1") for a in manifest["accounts"]
        ]
        with open(self.manifest_path, "w") as f:
            json.dump(manifest, f)
        os.chmod(self.manifest_path, 0o600)
        self.port = manifest["port"]
        self.proc = None
        self.initialized = False

    def env(self):
        e = {"PATH": os.environ.get("PATH", ""), "RR_CLIENT_KEY": CLIENT_KEY}
        e.update(KEYS)
        return e

    def start(self):
        env = self.env()
        if not self.initialized:
            subprocess.run(
                [self.binary, "routes", "init", self.manifest_path],
                env=env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
                check=True,
            )
            self.initialized = True
        self.proc = subprocess.Popen(
            [self.binary, "routes", "serve", self.manifest_path],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        line = self.proc.stderr.readline()
        if "listening on" not in line:
            raise RuntimeError(f"server did not start: {line!r} {self.proc.stderr.read()!r}")

    def stop(self):
        if self.proc is None:
            return
        self.proc.terminate()
        try:
            self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        self.proc = None

    def request(self, method, path, body=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = {"authorization": "Bearer " + CLIENT_KEY}
        if body is not None:
            body = json.dumps(body)
            headers["content-type"] = "application/json"
        conn.request(method, path, body=body, headers=headers)
        resp = conn.getresponse()
        raw = resp.read()
        result = (resp.status, {k.lower(): v for k, v in resp.getheaders()}, raw)
        conn.close()
        return result

    def chat(self, prompt):
        status, headers, raw = self.request(
            "POST",
            "/v1/chat/completions",
            {
                "model": "chat",
                "messages": [{"role": "user", "content": prompt}],
                "max_tokens": 16,
            },
        )
        if status != 200:
            raise AssertionError(f"chat status {status}: {raw[:200]!r}")
        return headers, json.loads(raw)


def account(id):
    return {"id": id, "api": "local", "key_env": f"RR_KEY_{id.upper()}", "daily": 20, "rpm": 20}


def target(id, **extra):
    t = {"account": id, "model": f"model-{id}", "max_tokens": 16}
    t.update(extra)
    return t


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def scenario_cost(binary, mock):
    root = tempfile.mkdtemp(prefix="rr-e2e-cost-")
    os.chmod(root, 0o700)
    server = Server(
        binary,
        root,
        {
            "accounts": [account("a"), account("b"), account("c")],
            "routes": [
                {
                    "id": "chat",
                    "access": "local",
                    "strategy": "cost",
                    "targets": [target("a", cost=9), target("b", cost=2), target("c", cost=5)],
                }
            ],
        },
        mock.server_address[1],
    )
    try:
        server.start()
        headers, body = server.chat("cost")
        check(headers.get("x-rr-account") == "b", f"cost selected {headers.get('x-rr-account')}")
        check(body["rr"]["account"] == "b", body)
        status, _, raw = server.request("GET", "/v1/routes")
        check(status == 200, status)
        view = json.loads(raw)["routes"][0]
        check(view["selected"]["account"] == "b", view)
        costs = {c["account"]: c["cost"] for c in view["candidates"]}
        check(costs == {"a": 9, "b": 2, "c": 5}, view)
        check(view["candidates"][0]["account"] == "b", view["candidates"])
        check(mock.log[-1][1].endswith("RR_KEY_B"), mock.log[-1])
    finally:
        server.stop()
        shutil.rmtree(root, ignore_errors=True)


def scenario_weighted(binary, mock):
    root = tempfile.mkdtemp(prefix="rr-e2e-weighted-")
    os.chmod(root, 0o700)
    server = Server(
        binary,
        root,
        {
            "accounts": [account("a"), account("b"), account("c")],
            "routes": [
                {
                    "id": "chat",
                    "access": "local",
                    "strategy": "weighted",
                    "targets": [
                        target("a", weight=1),
                        target("b", weight=2),
                        target("c", weight=3),
                    ],
                }
            ],
        },
        mock.server_address[1],
    )
    expected = ["a", "b", "b", "c", "c", "c"]
    try:
        server.start()
        first = [server.chat("weighted")[0].get("x-rr-account") for _ in range(6)]
        check(first == expected, f"weighted first span {first}")
        server.stop()
        server.start()
        second = [server.chat("weighted")[0].get("x-rr-account") for _ in range(6)]
        check(second == expected, f"weighted after restart {second}")
    finally:
        server.stop()
        shutil.rmtree(root, ignore_errors=True)


def scenario_health(binary, mock):
    root = tempfile.mkdtemp(prefix="rr-e2e-health-")
    os.chmod(root, 0o700)
    server = Server(
        binary,
        root,
        {
            "accounts": [account("a"), account("b")],
            "routes": [
                {
                    "id": "chat",
                    "access": "local",
                    "strategy": "health",
                    "max_attempts": 2,
                    "targets": [target("a"), target("b")],
                }
            ],
        },
        mock.server_address[1],
    )
    try:
        server.start()
        headers, body = server.chat("limit")
        check(headers.get("x-rr-account") == "b", f"failover selected {headers.get('x-rr-account')}")
        check(body["rr"]["attempts"] == 2, body["rr"])
        server.stop()
        time.sleep(1.3)
        server.start()
        status, _, raw = server.request("GET", "/v1/routes")
        check(status == 200, status)
        view = json.loads(raw)["routes"][0]
        by_id = {c["account"]: c for c in view["candidates"]}
        check(by_id["a"]["failure_streak"] == 1, by_id["a"])
        check(by_id["b"]["failure_streak"] == 0, by_id["b"])
        check(by_id["a"]["blocked"] is None, by_id["a"])
        headers, body = server.chat("next")
        check(headers.get("x-rr-account") == "b", f"health after restart chose {headers.get('x-rr-account')}")
        check(body["rr"]["attempts"] == 1, body["rr"])
    finally:
        server.stop()
        shutil.rmtree(root, ignore_errors=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", default="target/debug/rr")
    args = parser.parse_args()
    if not os.path.isfile(args.binary):
        sys.exit(f"missing binary: {args.binary}")
    mock = ThreadingHTTPServer(("127.0.0.1", 0), MockUpstream)
    mock.log = []
    thread = threading.Thread(target=mock.serve_forever, daemon=True)
    thread.start()
    passed = 0
    try:
        for name, fn in [
            ("cost selection", scenario_cost),
            ("weighted selection and restart", scenario_weighted),
            ("health failover and restart", scenario_health),
        ]:
            fn(args.binary, mock)
            passed += 1
            print(f"PASS {name}")
    finally:
        mock.shutdown()
        mock.server_close()
    print(f"RESULT {passed}/3 passed for {args.binary}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
