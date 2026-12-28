#!/usr/bin/env python3
"""Compare the Rust and Blood RattleRoute binaries on the same scenarios.

Usage:
  python3 scripts/parity.py --rust target/release/rr --blood blood/rr

The harness drives both binaries against local mock upstreams and reports the
first semantic difference per scenario. Scenarios cover CLI/ledger, named
routes, ask, MCP protocol/concurrency and in-flight stdin EOF, crash and
cut-stream recovery, and serve-pool HTTP/restart behavior. Dynamic fields
(ports, timestamps, latency and timing breakdowns) are normalized; protocol
fields, status codes, headers, route state and MCP responses are compared.

Exit status is non-zero if any scenario differs.
"""
import argparse
import http.client
import json
import os
import select
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CLIENT_KEY = "client-key-" + "x" * 32
PROVIDER_KEY = "provider-key-" + "y" * 32

DYNAMIC_KEYS = {
    "created",
    "latency_ms",
    "cooldown_seconds",
    "cooldown_until",
    "before_send",
    "upstream",
    "after_read",
    "total",
    "expires_at",
    "now",
}


def norm_json(value):
    if isinstance(value, dict):
        out = {}
        for key, item in value.items():
            if key in DYNAMIC_KEYS or key in (
                "x-hk-epoch",
                "x-hk-ticket",
                "x-rr-attempt",
            ):
                out[key] = "<dynamic>"
            elif key == "id" and isinstance(item, str) and item.startswith("chatcmpl-"):
                out[key] = "<dynamic-id>"
            else:
                out[key] = norm_json(item)
        return out
    if isinstance(value, list):
        return [norm_json(item) for item in value]
    return value


def replace_root(value, root):
    if isinstance(value, dict):
        return {key: replace_root(item, root) for key, item in value.items()}
    if isinstance(value, list):
        return [replace_root(item, root) for item in value]
    if isinstance(value, str):
        return value.replace(root, "<ROOT>")
    return value


def clean_text(text, root, port):
    text = text.replace(root, "<ROOT>")
    if port is not None:
        text = text.replace(str(port), "<PORT>")
    return text


class Upstream(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True
    hold_started = None
    hold_release = None

    def log_message(self, *args):
        pass

    def send_json(self, status, obj, extra=None):
        body = json.dumps(obj, separators=(",", ":")).encode()
        try:
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            for key, value in (extra or {}).items():
                self.send_header(key, value)
            self.end_headers()
            self.wfile.write(body)
        except OSError:
            pass

    def do_GET(self):
        if self.path.endswith("/models"):
            self.send_json(200, {"data": [{"id": "vendor/model:free"}]})
        else:
            self.send_json(404, {"error": "not found"})

    def do_POST(self):
        length = int(self.headers.get("content-length", "0"))
        raw = self.rfile.read(length) if length else b""
        try:
            request = json.loads(raw)
        except Exception:
            self.send_json(400, {"error": "bad request"})
            return
        prompt = ""
        try:
            prompt = request["messages"][-1]["content"]
        except Exception:
            pass
        account = "b" if self.path.startswith("/b/") else "a"
        model = request.get("model", "vendor/model:free")
        if prompt == "hold":
            if type(self).hold_started is not None:
                type(self).hold_started.set()
            if type(self).hold_release is not None:
                type(self).hold_release.wait(timeout=15)
        if prompt == "hold-stream" and request.get("stream"):
            try:
                self.send_response(200)
                self.send_header("content-type", "text/event-stream")
                self.send_header("cache-control", "no-cache")
                self.send_header("connection", "close")
                self.end_headers()
                first = {
                    "id": "upstream-stream",
                    "object": "chat.completion.chunk",
                    "created": 1,
                    "model": model,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"role": "assistant", "content": "partial-"},
                            "finish_reason": None,
                        }
                    ],
                }
                self.wfile.write(
                    b"data: " + json.dumps(first, separators=(",", ":")).encode() + b"\n\n"
                )
                self.wfile.flush()
                if type(self).hold_started is not None:
                    type(self).hold_started.set()
                if type(self).hold_release is not None:
                    type(self).hold_release.wait(timeout=15)
                last = {
                    "id": "upstream-stream",
                    "object": "chat.completion.chunk",
                    "created": 1,
                    "model": model,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"content": "rest"},
                            "finish_reason": "stop",
                        }
                    ],
                }
                self.wfile.write(
                    b"data: " + json.dumps(last, separators=(",", ":")).encode() + b"\n\n"
                )
                self.wfile.write(b"data: [DONE]\n\n")
                self.wfile.flush()
                self.connection.shutdown(socket.SHUT_WR)
            except OSError:
                pass
            return
        if prompt == "cut-stream" and request.get("stream"):
            try:
                self.send_response(200)
                self.send_header("content-type", "text/event-stream")
                self.send_header("cache-control", "no-cache")
                self.send_header("connection", "close")
                self.end_headers()
                first = {
                    "id": "upstream-stream",
                    "object": "chat.completion.chunk",
                    "created": 1,
                    "model": model,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"role": "assistant", "content": "partial-"},
                            "finish_reason": None,
                        }
                    ],
                }
                self.wfile.write(
                    b"data: " + json.dumps(first, separators=(",", ":")).encode() + b"\n\n"
                )
                self.wfile.flush()
                self.connection.shutdown(socket.SHUT_WR)
            except OSError:
                pass
            return
        if account == "a" and "trigger-fallback" in prompt:
            self.send_json(429, {"error": {"message": "rate limited"}})
            return
        if "slow" in prompt:
            time.sleep(0.8)
        if "trigger-400" in prompt:
            self.send_json(400, {"error": {"message": "bad request"}})
            return
        if request.get("stream"):
            self.send_response(200)
            self.send_header("content-type", "text/event-stream")
            self.send_header("cache-control", "no-cache")
            self.send_header("connection", "close")
            self.end_headers()
            chunks = [
                {
                    "id": "upstream-stream",
                    "object": "chat.completion.chunk",
                    "created": 1,
                    "model": model,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"role": "assistant", "content": f"streamed-{account}-"},
                            "finish_reason": None,
                        }
                    ],
                },
                {
                    "id": "upstream-stream",
                    "object": "chat.completion.chunk",
                    "created": 1,
                    "model": model,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"content": "done"},
                            "finish_reason": "stop",
                        }
                    ],
                },
            ]
            for chunk in chunks:
                self.wfile.write(
                    b"data: " + json.dumps(chunk, separators=(",", ":")).encode() + b"\n\n"
                )
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()
            try:
                self.wfile.flush()
                self.connection.shutdown(socket.SHUT_WR)
            except OSError:
                pass
            return
        self.send_json(
            200,
            {
                "id": "upstream-chat",
                "object": "chat.completion",
                "created": 1,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": f"reply from {account}",
                        },
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": 3,
                    "completion_tokens": 4,
                    "total_tokens": 7,
                },
            },
        )


def free_port():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def read_line_timeout(stream, timeout=5.0):
    deadline = time.time() + timeout
    while True:
        remaining = deadline - time.time()
        if remaining <= 0:
            return None
        ready, _, _ = select.select([stream], [], [], remaining)
        if not ready:
            return None
        line = stream.readline()
        if line == "":
            return None
        return line.rstrip("\n")


def run(binary, args, env=None, stdin=""):
    base = {"PATH": os.environ.get("PATH", "")}
    if env:
        base.update(env)
    result = subprocess.run(
        [binary] + args,
        input=stdin,
        env=base,
        capture_output=True,
        text=True,
        timeout=30,
    )
    return result


def observe_cli(binary):
    obs = {}
    root = tempfile.mkdtemp(prefix="rr-parity-cli-")
    os.chmod(root, 0o700)
    try:
        for name, args in [
            ("help", ["--help"]),
            ("noargs", []),
            ("version", ["--version"]),
            ("ask_help", ["ask", "--help"]),
            ("mcp_help", ["mcp", "--help"]),
            ("routes_help", ["routes", "--help"]),
            ("bad", ["--bogus"]),
            ("routes_rel", ["routes", "example", "relative"]),
            ("ask_bad", ["ask", "--bogus"]),
            ("mcp_bad", ["mcp", "extra"]),
        ]:
            r = run(binary, args)
            obs[name] = {
                "rc": r.returncode,
                "stdout": clean_text(r.stdout, root, None),
                "stderr": clean_text(r.stderr, root, None),
            }
        for name, args in [
            ("providers", ["routes", "providers"]),
            ("example", ["routes", "example", root + "/state"]),
            ("example_claude", ["routes", "example", root + "/state", "--claude"]),
        ]:
            r = run(binary, args)
            body = None
            if r.returncode == 0:
                body = replace_root(norm_json(json.loads(r.stdout)), root)
            obs[name] = {
                "rc": r.returncode,
                "stdout": body,
                "stderr": clean_text(r.stderr, root, None),
            }
        ledger = root + "/ledger"
        base_env = {
            "RR_MODEL": "vendor/model:free",
            "RR_LEDGER": ledger,
            "RR_MAX_REQUESTS": "2",
        }
        for name, args in [
            ("missing_model_init", ["init"]),
            ("init", ["init"]),
            ("init_again", ["init"]),
            ("status", ["status"]),
            ("status_json", ["status", "--json"]),
            ("status_extra", ["status", "extra"]),
        ]:
            env = dict(base_env)
            if name == "missing_model_init":
                env.pop("RR_MODEL", None)
            r = run(binary, args, env=env)
            if name == "status_json" and r.returncode == 0:
                out = replace_root(norm_json(json.loads(r.stdout)), root)
            else:
                out = clean_text(r.stdout, root, None)
            obs[name] = {
                "rc": r.returncode,
                "stdout": out,
                "stderr": clean_text(r.stderr, root, None),
            }
        r = run(binary, ["demo"], env={"TMPDIR": root, "RR_LEDGER": root + "/live"})
        obs["demo"] = {
            "rc": r.returncode,
            "stdout": clean_text(r.stdout, root, None),
            "stderr": clean_text(r.stderr, root, None),
        }
    finally:
        shutil.rmtree(root, ignore_errors=True)
    return obs


def route_manifest(root, upstream_port, port):
    return {
        "port": port,
        "state": root + "/state",
        "accounts": [
            {
                "id": "a",
                "api": "local",
                "base_url": f"http://127.0.0.1:{upstream_port}/a/v1",
                "daily": 100,
                "rpm": 600,
            },
            {
                "id": "b",
                "api": "local",
                "base_url": f"http://127.0.0.1:{upstream_port}/b/v1",
                "daily": 100,
                "rpm": 600,
            },
        ],
        "routes": [
            {
                "id": "chat",
                "access": "unpriced",
                "max_attempts": 2,
                "targets": [
                    {"account": "a", "model": "vendor/model:free", "max_tokens": 4096},
                    {"account": "b", "model": "vendor/model:free", "max_tokens": 4096},
                ],
            },
            {
                "id": "weighted",
                "access": "unpriced",
                "strategy": "weighted",
                "targets": [
                    {
                        "account": "a",
                        "model": "vendor/model:free",
                        "max_tokens": 4096,
                        "weight": 1,
                    },
                    {
                        "account": "b",
                        "model": "vendor/model:free",
                        "max_tokens": 4096,
                        "weight": 2,
                    },
                ],
            },
            {
                "id": "cost",
                "access": "unpriced",
                "strategy": "cost",
                "targets": [
                    {
                        "account": "a",
                        "model": "vendor/model:free",
                        "max_tokens": 4096,
                        "cost": 9,
                    },
                    {
                        "account": "b",
                        "model": "vendor/model:free",
                        "max_tokens": 4096,
                        "cost": 2,
                    },
                ],
            },
            {
                "id": "stream",
                "access": "unpriced",
                "targets": [
                    {
                        "account": "a",
                        "model": "vendor/model:free",
                        "max_tokens": 4096,
                        "stream": True,
                    }
                ],
            },
        ],
    }


def http_req(port, method, path, body=None, headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    data = None
    if body is not None:
        data = body if isinstance(body, bytes) else json.dumps(body, separators=(",", ":")).encode()
    conn.request(method, path, body=data, headers=headers or {})
    resp = conn.getresponse()
    raw = resp.read()
    result = {
        "status": resp.status,
        "headers": {
            key.lower(): value
            for key, value in resp.getheaders()
            if key.lower() in ("content-type", "cache-control")
            or key.lower().startswith("x-rr-")
            or key.lower().startswith("x-hk-")
        },
        "raw": raw,
    }
    conn.close()
    return result


def normalize_http(result, root, port):
    out = {
        "status": result["status"],
        "headers": norm_json(result["headers"]),
    }
    raw = result["raw"]
    ctype = result["headers"].get("content-type", "")
    if "event-stream" in ctype:
        events = []
        for line in raw.decode(errors="replace").splitlines():
            if line.startswith("data:"):
                payload = line[5:].strip()
                if payload == "[DONE]":
                    events.append("[DONE]")
                else:
                    try:
                        events.append(norm_json(json.loads(payload)))
                    except Exception:
                        events.append("<unparseable data>")
            elif line.startswith("event:"):
                events.append(line.strip())
        out["body"] = events
    else:
        try:
            out["body"] = norm_json(json.loads(raw))
        except Exception:
            out["body"] = clean_text(raw.decode(errors="replace"), root, port)
    return out


def observe_routes(binary):
    obs = {}
    root = tempfile.mkdtemp(prefix="rr-parity-routes-")
    os.chmod(root, 0o700)
    upstream = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
    threading.Thread(target=upstream.serve_forever, daemon=True).start()
    port = free_port()
    proc = None
    try:
        manifest = route_manifest(root, upstream.server_address[1], port)
        manifest_path = root + "/routes.json"
        with open(manifest_path, "w") as fh:
            json.dump(manifest, fh)
        os.chmod(manifest_path, 0o600)
        base_env = {"RR_CLIENT_KEY": CLIENT_KEY}
        for name, args in [
            ("init", ["routes", "init", manifest_path]),
            ("init_again", ["routes", "init", manifest_path]),
            ("status", ["routes", "status", manifest_path, "--allow-unpriced"]),
            ("explain", ["routes", "explain", manifest_path, "chat", "--allow-unpriced"]),
            ("explain_weighted", ["routes", "explain", manifest_path, "weighted", "--allow-unpriced"]),
            ("explain_cost", ["routes", "explain", manifest_path, "cost", "--allow-unpriced"]),
            ("unknown_route", ["routes", "explain", manifest_path, "nope", "--allow-unpriced"]),
            ("models", ["routes", "models", manifest_path, "a"]),
            ("unknown_account", ["routes", "models", manifest_path, "nope"]),
        ]:
            r = run(binary, args, env=base_env)
            stdout = clean_text(r.stdout, root, port)
            if name != "init" and name != "init_again" and r.returncode == 0:
                try:
                    stdout = replace_root(norm_json(json.loads(r.stdout)), root)
                except Exception:
                    pass
            obs[name] = {
                "rc": r.returncode,
                "stdout": stdout,
                "stderr": clean_text(r.stderr, root, port),
            }
        proc = subprocess.Popen(
            [binary, "routes", "serve", manifest_path, "--allow-unpriced"],
            env={"PATH": os.environ.get("PATH", ""), **base_env},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        start_line = proc.stderr.readline()
        obs["serve_line"] = clean_text(start_line, root, port)
        auth = {"authorization": "Bearer " + CLIENT_KEY, "content-type": "application/json"}
        bad_auth = {"authorization": "Bearer " + "z" * 40, "content-type": "application/json"}

        def chat(prompt, model="chat", stream=False, headers=auth):
            return http_req(
                port,
                "POST",
                "/v1/chat/completions",
                body={
                    "model": model,
                    "messages": [{"role": "user", "content": prompt}],
                    "max_tokens": 16,
                    "stream": stream,
                },
                headers=headers,
            )

        def record(name, result):
            obs[name] = normalize_http(result, root, port)

        record("models", http_req(port, "GET", "/v1/models", headers=auth))
        record("models_bad_auth", http_req(port, "GET", "/v1/models", headers=bad_auth))
        record("routes_view", http_req(port, "GET", "/v1/routes", headers=auth))
        record("chat_bad_auth", chat("hello", headers=bad_auth))
        record("chat_bad_json", http_req(port, "POST", "/v1/chat/completions", body=b"{", headers=auth))
        record("chat_unknown_model", chat("hello", model="nope"))
        record("chat_a", chat("hello"))
        record("chat_fallback", chat("trigger-fallback"))
        record("chat_400", chat("trigger-400"))

        # Weighted picks are exposed as the reply text's account.
        picks = []
        for idx in range(3):
            raw = chat("weighted", model="weighted")
            body = json.loads(raw["raw"])
            picks.append(body["choices"][0]["message"]["content"])
        obs["weighted_picks"] = picks
        record("chat_cost", chat("cost", model="cost"))
        record("chat_stream", chat("stream", model="stream", stream=True))
        record("routes_after", http_req(port, "GET", "/v1/routes", headers=auth))
        proc.terminate()
        proc.wait(timeout=5)
        proc = None
        for name, args in [
            ("status_after", ["routes", "status", manifest_path, "--allow-unpriced"]),
            ("explain_after", ["routes", "explain", manifest_path, "chat", "--allow-unpriced"]),
        ]:
            r = run(binary, args, env=base_env)
            obs[name] = {
                "rc": r.returncode,
                "stdout": replace_root(norm_json(json.loads(r.stdout)), root)
                if r.returncode == 0
                else clean_text(r.stdout, root, port),
                "stderr": clean_text(r.stderr, root, port),
            }
        # Restart: persisted sequence and health remain visible.
        proc = subprocess.Popen(
            [binary, "routes", "serve", manifest_path, "--allow-unpriced"],
            env={"PATH": os.environ.get("PATH", ""), **base_env},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        proc.stderr.readline()
        record("chat_after_restart", chat("again", model="cost"))
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
        upstream.shutdown()
        upstream.server_close()
        shutil.rmtree(root, ignore_errors=True)
    return obs


def observe_ask(binary):
    obs = {}
    root = tempfile.mkdtemp(prefix="rr-parity-ask-")
    os.chmod(root, 0o700)
    upstream = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
    threading.Thread(target=upstream.serve_forever, daemon=True).start()
    port = free_port()
    server = None
    try:
        manifest = route_manifest(root, upstream.server_address[1], port)
        manifest_path = root + "/routes.json"
        with open(manifest_path, "w") as fh:
            json.dump(manifest, fh)
        os.chmod(manifest_path, 0o600)
        base_env = {"PATH": os.environ.get("PATH", ""), "RR_CLIENT_KEY": CLIENT_KEY}
        subprocess.run(
            [binary, "routes", "init", manifest_path],
            env=base_env,
            capture_output=True,
            check=True,
        )
        server = subprocess.Popen(
            [binary, "routes", "serve", manifest_path, "--allow-unpriced"],
            env=base_env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        server.stderr.readline()
        client_env = {"RR_CLIENT_KEY": CLIENT_KEY, "RR_PORT": str(port)}
        system_path = root + "/system.txt"
        with open(system_path, "w") as fh:
            fh.write("be brief")
        os.chmod(system_path, 0o600)
        empty_path = root + "/empty.txt"
        with open(empty_path, "w") as fh:
            fh.write("")
        os.chmod(empty_path, 0o600)
        cases = [
            ("text", ["ask", "--route", "cost"], "hello", client_env),
            ("json", ["ask", "--route", "cost", "--json"], "hello", client_env),
            (
                "system",
                ["ask", "--route", "cost", "--system-file", system_path],
                "hello",
                client_env,
            ),
            (
                "empty_system",
                ["ask", "--route", "cost", "--system-file", empty_path],
                "hello",
                client_env,
            ),
            ("whitespace", ["ask", "--route", "cost"], "  \n\t", client_env),
            ("unknown_route", ["ask", "--route", "nope"], "hello", client_env),
            ("missing_key", ["ask", "--route", "cost"], "hello", {"RR_PORT": str(port)}),
        ]
        for name, args, stdin, extra in cases:
            r = run(binary, args, env=extra, stdin=stdin)
            out = clean_text(r.stdout, root, port)
            if name == "json" and r.returncode == 0:
                out = replace_root(norm_json(json.loads(r.stdout)), root)
            obs[name] = {
                "rc": r.returncode,
                "stdout": out,
                "stderr": clean_text(r.stderr, root, port),
            }
    finally:
        if server is not None:
            server.terminate()
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()
        upstream.shutdown()
        upstream.server_close()
        shutil.rmtree(root, ignore_errors=True)
    return obs


def norm_mcp_result(value):
    value = norm_json(value)
    result = value.get("result") if isinstance(value, dict) else None
    if isinstance(result, dict):
        content = result.get("content")
        if isinstance(content, list):
            for block in content:
                if isinstance(block, dict) and isinstance(block.get("text"), str):
                    try:
                        block["text"] = norm_json(json.loads(block["text"]))
                    except Exception:
                        pass
    return value


class MCP:
    def __init__(self, binary, env):
        self.proc = subprocess.Popen(
            [binary, "mcp", "--route", "chat"],
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
        )
        self.buf = b""

    def send(self, obj):
        self.proc.stdin.write(json.dumps(obj, separators=(",", ":")).encode() + b"\n")
        self.proc.stdin.flush()

    def read_line(self, timeout=4.0):
        deadline = time.time() + timeout
        while True:
            if b"\n" in self.buf:
                line, self.buf = self.buf.split(b"\n", 1)
                return json.loads(line)
            remaining = deadline - time.time()
            if remaining <= 0:
                return None
            ready, _, _ = select.select([self.proc.stdout], [], [], remaining)
            if not ready:
                return None
            chunk = os.read(self.proc.stdout.fileno(), 65536)
            if not chunk:
                return None
            self.buf += chunk

    def close(self):
        try:
            self.proc.stdin.close()
        except Exception:
            pass
        try:
            self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()

    def call(self, msg, timeout=4.0):
        start = time.time()
        self.send(msg)
        value = self.read_line(timeout)
        return value, time.time() - start


def observe_mcp(binary):
    obs = {}
    root = tempfile.mkdtemp(prefix="rr-parity-mcp-")
    os.chmod(root, 0o700)
    upstream = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
    threading.Thread(target=upstream.serve_forever, daemon=True).start()
    port = free_port()
    server = None
    mcp = None
    try:
        manifest = route_manifest(root, upstream.server_address[1], port)
        manifest_path = root + "/routes.json"
        with open(manifest_path, "w") as fh:
            json.dump(manifest, fh)
        os.chmod(manifest_path, 0o600)
        base_env = {"PATH": os.environ.get("PATH", ""), "RR_CLIENT_KEY": CLIENT_KEY}
        subprocess.run(
            [binary, "routes", "init", manifest_path],
            env=base_env,
            capture_output=True,
            check=True,
        )
        server = subprocess.Popen(
            [binary, "routes", "serve", manifest_path, "--allow-unpriced"],
            env=base_env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        server.stderr.readline()
        client_env = {
            "PATH": os.environ.get("PATH", ""),
            "RR_CLIENT_KEY": CLIENT_KEY,
            "RR_PORT": str(port),
        }
        mcp = MCP(binary, client_env)
        init, _ = mcp.call(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-11-25",
                    "capabilities": {},
                    "clientInfo": {"name": "parity", "version": "1"},
                },
            }
        )
        obs["initialize"] = norm_mcp_result(init)
        mcp.send({"jsonrpc": "2.0", "method": "notifications/initialized"})
        for name, msg in [
            ("ping", {"jsonrpc": "2.0", "id": 2, "method": "ping"}),
            ("tools_list", {"jsonrpc": "2.0", "id": 3, "method": "tools/list"}),
            ("invalid_json", None),
            ("invalid_request", {"jsonrpc": "2.0", "id": 4}),
            ("unknown_method", {"jsonrpc": "2.0", "id": 5, "method": "nope"}),
            (
                "unknown_tool",
                {
                    "jsonrpc": "2.0",
                    "id": 6,
                    "method": "tools/call",
                    "params": {"name": "nope", "arguments": {"prompt": "hi"}},
                },
            ),
            (
                "missing_prompt",
                {
                    "jsonrpc": "2.0",
                    "id": 7,
                    "method": "tools/call",
                    "params": {"name": "rr_ask", "arguments": {}},
                },
            ),
            (
                "call_ok",
                {
                    "jsonrpc": "2.0",
                    "id": 8,
                    "method": "tools/call",
                    "params": {"name": "rr_ask", "arguments": {"prompt": "hello"}},
                },
            ),
            ("method_nonstring", {"jsonrpc": "2.0", "id": 9, "method": 5}),
            ("call_no_params", {"jsonrpc": "2.0", "id": 10, "method": "tools/call"}),
            (
                "call_params_null",
                {"jsonrpc": "2.0", "id": 11, "method": "tools/call", "params": None},
            ),
            (
                "call_params_string",
                {"jsonrpc": "2.0", "id": 12, "method": "tools/call", "params": "x"},
            ),
            (
                "call_no_args",
                {
                    "jsonrpc": "2.0",
                    "id": 13,
                    "method": "tools/call",
                    "params": {"name": "rr_ask"},
                },
            ),
            (
                "call_args_null",
                {
                    "jsonrpc": "2.0",
                    "id": 14,
                    "method": "tools/call",
                    "params": {"name": "rr_ask", "arguments": None},
                },
            ),
            (
                "call_args_string",
                {
                    "jsonrpc": "2.0",
                    "id": 15,
                    "method": "tools/call",
                    "params": {"name": "rr_ask", "arguments": "x"},
                },
            ),
            (
                "call_prompt_null",
                {
                    "jsonrpc": "2.0",
                    "id": 16,
                    "method": "tools/call",
                    "params": {"name": "rr_ask", "arguments": {"prompt": None}},
                },
            ),
            (
                "call_prompt_num",
                {
                    "jsonrpc": "2.0",
                    "id": 17,
                    "method": "tools/call",
                    "params": {"name": "rr_ask", "arguments": {"prompt": 5}},
                },
            ),
            (
                "call_system_num",
                {
                    "jsonrpc": "2.0",
                    "id": 18,
                    "method": "tools/call",
                    "params": {
                        "name": "rr_ask",
                        "arguments": {"prompt": "hi", "system": 5},
                    },
                },
            ),
            (
                "call_extra",
                {
                    "jsonrpc": "2.0",
                    "id": 19,
                    "method": "tools/call",
                    "params": {
                        "name": "rr_ask",
                        "arguments": {"prompt": "hi", "extra": 1},
                    },
                },
            ),
        ]:
            if msg is None:
                mcp.proc.stdin.write(b"{not-json\n")
                mcp.proc.stdin.flush()
                value = mcp.read_line(timeout=0.3)
                obs[name] = norm_mcp_result(value) if value else None
            else:
                value, _ = mcp.call(msg)
                obs[name] = norm_mcp_result(value) if value else None

        # Concurrency: a slow call is in flight; the next must fail busy at once,
        # ping must still answer, and the first completes before the third call.
        start = time.time()
        first_msg = {
            "jsonrpc": "2.0",
            "id": 20,
            "method": "tools/call",
            "params": {"name": "rr_ask", "arguments": {"prompt": "slow"}},
        }
        second_msg = {
            "jsonrpc": "2.0",
            "id": 21,
            "method": "tools/call",
            "params": {"name": "rr_ask", "arguments": {"prompt": "second"}},
        }
        ping_msg = {"jsonrpc": "2.0", "id": 22, "method": "ping"}
        mcp.send(first_msg)
        time.sleep(0.15)
        send_second = time.time()
        mcp.send(second_msg)
        mcp.send(ping_msg)
        events = []
        concurrency_ok = True
        for _ in range(3):
            value = mcp.read_line(timeout=5.0)
            if value is None:
                concurrency_ok = False
                break
            elapsed = time.time() - start
            events.append(
                {
                    "elapsed": round(elapsed, 2),
                    "response": norm_mcp_result(value),
                }
            )
        obs["concurrency"] = {
            "concurrency_ok": concurrency_ok
            and len(events) == 3
            and events[0]["response"].get("id") == 21
            and events[0]["elapsed"] < 0.6
            and events[1]["response"].get("id") == 22
            and events[1]["elapsed"] < 0.6
            and events[2]["response"].get("id") == 20
            and events[2]["elapsed"] >= 0.7,
            "order": [event["response"].get("id") for event in events],
            "responses": [event["response"] for event in events],
        }
        third, elapsed = mcp.call(
            {
                "jsonrpc": "2.0",
                "id": 23,
                "method": "tools/call",
                "params": {"name": "rr_ask", "arguments": {"prompt": "third"}},
            }
        )
        obs["after_busy"] = {
            "fast": elapsed < 1.2,
            "response": norm_mcp_result(third) if third else None,
        }

        # EOF while a call is held upstream: finish the in-flight call, write
        # its response, then exit cleanly without accepting new work.
        started = threading.Event()
        release = threading.Event()
        Upstream.hold_started = started
        Upstream.hold_release = release
        mcp.send(
            {
                "jsonrpc": "2.0",
                "id": 24,
                "method": "tools/call",
                "params": {"name": "rr_ask", "arguments": {"prompt": "hold"}},
            }
        )
        started_ok = started.wait(timeout=3.0)
        mcp.proc.stdin.close()
        time.sleep(0.2)
        alive_while_held = mcp.proc.poll() is None
        release.set()
        eof_value = mcp.read_line(timeout=5.0)
        try:
            eof_exit = mcp.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            mcp.proc.kill()
            mcp.proc.wait()
            eof_exit = None
        obs["eof_inflight"] = {
            "started": started_ok,
            "alive_while_held": alive_while_held,
            "response": norm_mcp_result(eof_value) if eof_value else None,
            "exit_code": eof_exit,
        }
    finally:
        if Upstream.hold_release is not None:
            Upstream.hold_release.set()
        Upstream.hold_started = None
        Upstream.hold_release = None
        if mcp is not None:
            mcp.close()
        if server is not None:
            server.terminate()
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()
        upstream.shutdown()
        upstream.server_close()
        shutil.rmtree(root, ignore_errors=True)
    return obs


def observe_recovery(binary):
    obs = {}
    roots = []
    procs = []
    upstream = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
    threading.Thread(target=upstream.serve_forever, daemon=True).start()

    def setup(prefix):
        root = tempfile.mkdtemp(prefix=prefix)
        os.chmod(root, 0o700)
        roots.append(root)
        port = free_port()
        manifest = {
            "port": port,
            "state": root + "/state",
            "accounts": [
                {
                    "id": "box",
                    "api": "local",
                    "base_url": f"http://127.0.0.1:{upstream.server_address[1]}/a/v1",
                    "daily": 4,
                    "rpm": 600,
                }
            ],
            "routes": [
                {
                    "id": "work",
                    "access": "unpriced",
                    "max_attempts": 1,
                    "targets": [
                        {
                            "account": "box",
                            "model": "vendor/model:free",
                            "max_tokens": 4096,
                            "stream": True,
                        }
                    ],
                }
            ],
        }
        manifest_path = root + "/routes.json"
        with open(manifest_path, "w") as fh:
            json.dump(manifest, fh)
        os.chmod(manifest_path, 0o600)
        env = {"PATH": os.environ.get("PATH", ""), "RR_CLIENT_KEY": CLIENT_KEY}
        subprocess.run(
            [binary, "routes", "init", manifest_path],
            env=env,
            capture_output=True,
            check=True,
        )
        return root, port, manifest_path, env

    def start(manifest_path, env):
        proc = subprocess.Popen(
            [binary, "routes", "serve", manifest_path, "--allow-unpriced"],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        procs.append(proc)
        line = read_line_timeout(proc.stderr, timeout=5.0)
        return proc, line

    def cli(args, env, root):
        r = run(binary, args, env=env)
        out = clean_text(r.stdout, root, None)
        if r.returncode == 0:
            try:
                out = replace_root(norm_json(json.loads(r.stdout)), root)
            except Exception:
                pass
        return {
            "rc": r.returncode,
            "stdout": out,
            "stderr": clean_text(r.stderr, root, None),
        }

    def chat(port, prompt, stream=False):
        return http_req(
            port,
            "POST",
            "/v1/chat/completions",
            body={
                "model": "work",
                "messages": [{"role": "user", "content": prompt}],
                "max_tokens": 16,
                "stream": stream,
            },
            headers={
                "authorization": "Bearer " + CLIENT_KEY,
                "content-type": "application/json",
            },
        )

    try:
        # Crash while a buffered request is held upstream.
        root, port, manifest_path, env = setup("rr-parity-crash-")
        proc, line = start(manifest_path, env)
        obs["crash_ready"] = clean_text(line or "", root, port)
        initial = chat(port, "hello")
        obs["crash_initial"] = normalize_http(initial, root, port)

        started = threading.Event()
        release = threading.Event()
        Upstream.hold_started = started
        Upstream.hold_release = release
        result = {}

        def held_request():
            try:
                result["response"] = chat(port, "hold")
            except Exception as exc:
                result["failure"] = type(exc).__name__

        thread = threading.Thread(target=held_request, daemon=True)
        thread.start()
        obs["crash_started"] = started.wait(timeout=3.0)
        proc.kill()
        proc.wait(timeout=5)
        release.set()
        thread.join(timeout=5.0)
        if "response" in result:
            obs["crash_client"] = normalize_http(result["response"], root, port)
        else:
            obs["crash_client"] = {"failed": True}
        obs["crash_explain"] = cli(
            ["routes", "explain", manifest_path, "work", "--allow-unpriced"], env, root
        )
        obs["crash_ack_wrong"] = cli(
            ["routes", "ack", manifest_path, "box", "1"], env, root
        )
        obs["crash_ack"] = cli(["routes", "ack", manifest_path, "box", "2"], env, root)
        obs["crash_explain_acked"] = cli(
            ["routes", "explain", manifest_path, "work", "--allow-unpriced"], env, root
        )
        proc, line = start(manifest_path, env)
        obs["crash_restart_ready"] = clean_text(line or "", root, port)
        restart_reply = chat(port, "hello")
        obs["crash_restart_chat"] = normalize_http(restart_reply, root, port)
        proc.terminate()
        proc.wait(timeout=5)
        procs.remove(proc)
        obs["crash_final_explain"] = cli(
            ["routes", "explain", manifest_path, "work", "--allow-unpriced"], env, root
        )

        # Upstream interruption mid-stream leaves the debit pending for review.
        root2, port2, manifest_path2, env2 = setup("rr-parity-cut-")
        proc2, line2 = start(manifest_path2, env2)
        obs["cut_ready"] = clean_text(line2 or "", root2, port2)
        try:
            cut = chat(port2, "cut-stream", stream=True)
            obs["cut_client"] = normalize_http(cut, root2, port2)
        except Exception as exc:
            obs["cut_client"] = {"failure": type(exc).__name__}
        obs["cut_explain"] = cli(
            ["routes", "explain", manifest_path2, "work", "--allow-unpriced"], env2, root2
        )
        proc2.terminate()
        proc2.wait(timeout=5)
        procs.remove(proc2)
        obs["cut_ack"] = cli(["routes", "ack", manifest_path2, "box", "1"], env2, root2)
        obs["cut_explain_acked"] = cli(
            ["routes", "explain", manifest_path2, "work", "--allow-unpriced"], env2, root2
        )
        proc2, line2 = start(manifest_path2, env2)
        obs["cut_restart_ready"] = clean_text(line2 or "", root2, port2)
        cut_reply = chat(port2, "hello")
        obs["cut_restart_chat"] = normalize_http(cut_reply, root2, port2)
        proc2.terminate()
        proc2.wait(timeout=5)
        procs.remove(proc2)
        obs["cut_final_explain"] = cli(
            ["routes", "explain", manifest_path2, "work", "--allow-unpriced"], env2, root2
        )
    finally:
        if Upstream.hold_release is not None:
            Upstream.hold_release.set()
        Upstream.hold_started = None
        Upstream.hold_release = None
        for proc in list(procs):
            if proc.poll() is None:
                proc.kill()
            try:
                proc.wait(timeout=5)
            except Exception:
                pass
        upstream.shutdown()
        upstream.server_close()
        for root in roots:
            shutil.rmtree(root, ignore_errors=True)
    return obs


def observe_pool(binary):
    obs = {}
    root = tempfile.mkdtemp(prefix="rr-parity-pool-")
    os.chmod(root, 0o700)
    proc = None

    def status_obs():
        r = run(binary, ["pool-status", manifest_path])
        if r.returncode == 0:
            body = replace_root(norm_json(json.loads(r.stdout)), root)
            for lane in body.get("lanes", []):
                lane["port"] = "<PORT>"
                for key in ("ledger", "lease"):
                    if key in lane:
                        lane[key] = clean_text(str(lane[key]), root, None)
            return {"rc": 0, "stdout": body, "stderr": clean_text(r.stderr, root, None)}
        return {
            "rc": r.returncode,
            "stdout": clean_text(r.stdout, root, None),
            "stderr": clean_text(r.stderr, root, None),
        }

    def start_pool(env):
        return subprocess.Popen(
            [binary, "serve-pool", manifest_path],
            env={"PATH": os.environ.get("PATH", ""), **env},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )

    def record_http(name, method, path, port, key, body=None, extra=None):
        headers = {"authorization": "Bearer " + key}
        if extra:
            headers.update(extra)
        try:
            result = http_req(port, method, path, body=body, headers=headers)
            obs[name] = normalize_http(result, root, port)
        except Exception as exc:
            obs[name] = {"failure": type(exc).__name__}

    try:
        lanes = []
        for idx in range(2):
            model = f"vendor/model-{idx}:free"
            ledger = root + f"/ledger-{idx}"
            lease = root + f"/lease-{idx}"
            env = {
                "RR_MODEL": model,
                "RR_LEDGER": ledger,
                "RR_MAX_REQUESTS": "2",
            }
            r = run(binary, ["init"], env=env)
            if r.returncode != 0:
                obs[f"init_{idx}"] = {"rc": r.returncode, "stderr": clean_text(r.stderr, root, None)}
            with open(lease, "w") as fh:
                json.dump({"revision": "one", "expires_at": 4102444800}, fh)
            os.chmod(lease, 0o600)
            lanes.append(
                {
                    "model": model,
                    "requests": 2,
                    "port": free_port(),
                    "ledger": ledger,
                    "lease": lease,
                    "client_env": f"RR_{idx}_CLIENT",
                    "provider_env": "RR_OPENROUTER_KEY",
                }
            )
        manifest_path = root + "/pool.json"
        with open(manifest_path, "w") as fh:
            json.dump({"limit": 5, "lanes": lanes}, fh)
        os.chmod(manifest_path, 0o600)
        obs["pool_status"] = status_obs()
        r = run(binary, ["pool-status", root + "/missing.json"])
        obs["pool_missing"] = {
            "rc": r.returncode,
            "stdout": clean_text(r.stdout, root, None),
            "stderr": clean_text(r.stderr, root, None),
        }

        client0 = "lane-zero-" + "0" * 32
        client1 = "lane-one-" + "1" * 32
        serve_env = {
            "RR_0_CLIENT": client0,
            "RR_1_CLIENT": client1,
            "RR_OPENROUTER_KEY": PROVIDER_KEY,
        }
        missing_env = dict(serve_env)
        missing_env.pop("RR_1_CLIENT")
        r = run(binary, ["serve-pool", manifest_path], env=missing_env)
        obs["serve_missing_key"] = {
            "rc": r.returncode,
            "stdout": clean_text(r.stdout, root, None),
            "stderr": clean_text(r.stderr, root, None),
        }

        holder = socket.socket()
        holder.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        holder.bind(("127.0.0.1", lanes[1]["port"]))
        holder.listen(1)
        try:
            r = run(binary, ["serve-pool", manifest_path], env=serve_env)
        finally:
            holder.close()
        obs["serve_bind_failure"] = {
            "rc": r.returncode,
            "stdout": clean_text(r.stdout, root, None),
            "stderr": clean_text(r.stderr, root, None),
        }
        obs["pool_status_after_bind_failure"] = status_obs()

        proc = start_pool(serve_env)
        line = read_line_timeout(proc.stderr, timeout=5.0)
        obs["serve_line"] = clean_text(line or "", root, None)
        r = run(binary, ["pool-status", manifest_path])
        obs["pool_status_live"] = {
            "rc": r.returncode,
            "stdout": clean_text(r.stdout, root, None),
            "stderr": clean_text(r.stderr, root, None),
        }

        os.remove(lanes[0]["lease"])
        record_http("http_cross_key", "GET", "/v1/models", lanes[0]["port"], client1)
        record_http("http_lease_closed", "GET", "/v1/models", lanes[0]["port"], client0)
        record_http("http_query", "GET", "/v1/models?refresh=1", lanes[1]["port"], client1)
        record_http(
            "http_origin",
            "GET",
            "/v1/models",
            lanes[1]["port"],
            client1,
            extra={"origin": "http://example.test"},
        )
        record_http(
            "http_bad_json",
            "POST",
            "/v1/chat/completions",
            lanes[1]["port"],
            client1,
            body=b"{",
            extra={"content-type": "application/json"},
        )
        record_http(
            "http_bad_mime",
            "POST",
            "/v1/chat/completions",
            lanes[1]["port"],
            client1,
            body=b"{}",
            extra={"content-type": "text/plain"},
        )
        record_http("http_wrong_method", "DELETE", "/v1/models", lanes[1]["port"], client1)
        record_http("http_unknown_path", "GET", "/nope", lanes[1]["port"], client1)
        record_http("http_unknown_path_bad_key", "GET", "/nope", lanes[1]["port"], "x" * 40)

        proc.kill()
        proc.wait(timeout=5)
        proc = None
        obs["pool_status_after_kill"] = status_obs()
        with open(lanes[0]["lease"], "w") as fh:
            json.dump({"revision": "one", "expires_at": 4102444800}, fh)
        os.chmod(lanes[0]["lease"], 0o600)
        obs["pool_status_after_restore"] = status_obs()

        proc = start_pool(serve_env)
        line = read_line_timeout(proc.stderr, timeout=5.0)
        obs["restart_line"] = clean_text(line or "", root, None)
        record_http("http_restart_cross_key", "GET", "/v1/models", lanes[0]["port"], client1)
        record_http(
            "http_restart_query",
            "GET",
            "/v1/models?a=1",
            lanes[1]["port"],
            client1,
        )
        proc.kill()
        proc.wait(timeout=5)
        proc = None
        obs["pool_status_after_second_kill"] = status_obs()
    finally:
        if proc is not None:
            try:
                proc.kill()
                proc.wait(timeout=5)
            except Exception:
                pass
        shutil.rmtree(root, ignore_errors=True)
    return obs


def diff_values(a, b, path=""):
    if type(a) is not type(b):
        return f"{path}: type {type(a).__name__} != {type(b).__name__}"
    if isinstance(a, dict):
        for key in sorted(set(a) | set(b)):
            if key not in a:
                return f"{path}.{key}: only Blood has it"
            if key not in b:
                return f"{path}.{key}: only Rust has it"
            diff = diff_values(a[key], b[key], f"{path}.{key}")
            if diff:
                return diff
        return None
    if isinstance(a, list):
        if len(a) != len(b):
            return f"{path}: list length {len(a)} != {len(b)}"
        for idx, (left, right) in enumerate(zip(a, b)):
            diff = diff_values(left, right, f"{path}[{idx}]")
            if diff:
                return diff
        return None
    if a != b:
        return f"{path}: Rust {a!r} != Blood {b!r}"
    return None


def summarize(value, limit=250):
    text = json.dumps(value, sort_keys=True, separators=(",", ":"))
    return text if len(text) <= limit else text[:limit] + "..."


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rust", default="target/debug/rr")
    parser.add_argument("--blood", default="blood/rr")
    args = parser.parse_args()
    for label, path in [("Rust", args.rust), ("Blood", args.blood)]:
        if not os.path.isfile(path):
            sys.exit(f"missing {label} binary: {path}")
    suites = [
        ("cli", observe_cli),
        ("routes", observe_routes),
        ("ask", observe_ask),
        ("mcp", observe_mcp),
        ("recovery", observe_recovery),
        ("pool", observe_pool),
    ]
    failed = 0
    for name, observe in suites:
        rust = observe(args.rust)
        blood = observe(args.blood)
        diff = diff_values(rust, blood, name)
        if diff:
            failed += 1
            print(f"DIFF {name}: {diff}")
            print(f"  Rust : {summarize(rust)}")
            print(f"  Blood: {summarize(blood)}")
        else:
            print(f"PASS {name}")
    if failed:
        print(f"{failed} parity suite(s) differed")
        return 1
    print("all parity suites matched")
    return 0


if __name__ == "__main__":
    sys.exit(main())
