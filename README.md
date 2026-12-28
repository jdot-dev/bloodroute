# BloodRoute

[![CI](https://github.com/jdot-dev/bloodroute/actions/workflows/ci.yml/badge.svg)](https://github.com/jdot-dev/bloodroute/actions/workflows/ci.yml)

> formerly RattleRoute

**one model name for a chat client. actual provider routing: cost, health, latency, weights, failover.**

BloodRoute is a local LLM router written in Rust, with a Blood/Synergy port under `blood/`. your operator keeps a route local, selects among cloud accounts, or requires a checked zero-cost OpenRouter receipt. every attempt reaches disk before the request leaves. if a provider accepts a request and the gateway dies, the unfinished attempt survives the restart. no surprises, no unapproved spend, no awkward follow-up meeting.

| strategic objective | onboarding path |
| --- | --- |
| route by priority, cost, health, latency or weights, with bounded failover | [named routes](docs/routing.md) with `rr routes serve` |
| issue a pinned Sonnet or Haiku alias to clients | [Claude routes](docs/routing.md#pin-a-claude-route) with `rr routes example STATE --claude` |
| verify an exact OpenRouter model, price and receipt | [checked gateway](docs/operations.md) with `rr serve` |
| issue an HK swarm a shared checked allowance | [HK walkthrough](docs/hk.md) with `rr serve` or `rr serve-pool` |

named routes support OpenAI-style Chat Completions and buffered Anthropic Messages. choose `balanced`, `latency`, `cost`, `health` or `weighted` per alias, with per-target `priority`, relative `cost` and `weight`, recorded health streaks and bounded `max_attempts` failover. the [endpoint presets](src/routes/providers.rs) include links to vendor documentation. a preset supplies an address and protocol. your account determines access, pricing and model availability.

## try a crash recovery offline

on Linux, use Rust 1.89 or newer and a C toolchain. the demo uses a temporary ledger. no keys, models, other services, or procurement tickets required.

```sh
git clone https://github.com/jdot-dev/bloodroute.git
cd bloodroute
cargo build --locked --bin rr
rr=./target/debug/rr
"$rr" demo
```

```text
Offline demo (no provider requests)
New ledger      remaining=4 state=ready
After reopen    remaining=3 state=review
Retry blocked. The first request has no verified receipt.
```

the demo simulates the missing receipt. to observe the failure with real processes, run the [test](src/tests/http.rs) that kills a worker after a loopback provider accepts its POST, then reopens the ledger and checks the dispatch count.

```sh
cargo test --locked --bin rr kill_after_upstream_acceptance_cannot_repeat_a_dispatch
```

## try named routes

generate a [starter manifest](examples/routes.json) and inspect it offline. the sample keeps its cloud route disabled. replace the example model IDs and local address before serving.

```sh
umask 077
d=$(mktemp -d)
"$rr" routes providers
"$rr" routes example "$d/attempts" > "$d/routes.json"
"$rr" routes init "$d/routes.json"
"$rr" routes explain "$d/routes.json" private --stream
```

the [routing guide](docs/routing.md) walks through a live local request, credentials, streaming, tool calls and recovery. after setup, clients can use `rr ask --route private`, `rr mcp --route private` or HTTP. keep the state file across restarts.

## ask the checked gateway without HK

with a [configured listener](docs/operations.md#serve-one-model) running, set `RR_MODEL` and `RR_CLIENT_KEY` in a separate client shell. this command sends one prompt to OpenRouter through the listener. add `--json` to inspect the verified usage.

```sh
printf '%s\n' 'What is 18 plus 24? Reply in digits.' | ./target/debug/rr ask
```

to [reuse instructions](docs/operations.md#send-one-live-request), run `./target/debug/rr ask --system-file review.md < diff.txt`. confirm that both files are safe to share with OpenRouter. alignment owns the prompt; the operator owns the approval.

the client needs no provider key or ledger access. an [MCP host](docs/operations.md#use-an-mcp-client) can launch `rr mcp` and call `rr_ask`. scripts and [HK](docs/hk.md) can use the same [HTTP contract](docs/operations.md#client-contract).

## how a checked OpenRouter request works

1. authenticate the local client. accept bounded, non-streaming text for one exact `:free` model per listener.
2. read a fresh catalog quote. require zero prices, disable provider fallback and set explicit zero price caps.
3. lock in one attempt by syncing the debit to disk. send one POST without redirects or automatic retries.
4. check the receipt and sync the settlement before releasing the answer. an uncertain outcome leaves the debit pending.

the trade-off is availability. even a lost reply to a successful request can stop a lane. an unchanged ledger constrains attempts across restarts. it cannot enforce an account-wide billing cap, guarantee external prices or recover a lost answer. keep provider-side limits in place. the ledger is a control, not a guarantee.

## use it

| objective | guide |
| --- | --- |
| inspect routes, serve model aliases and recover pending attempts | [routing](docs/routing.md) |
| start one checked listener, send a request and interpret the ledger | [operations](docs/operations.md) and [python client](examples/ask.py) |
| divide a budget among several listeners | [pool configuration](docs/operations.md#run-a-pool) |
| use the gateway with an agent swarm | [HK walkthrough](docs/hk.md) |
| check the policy with a second implementation | [Rattle source, proofs and tests](rattle/README.md) |
| check the same policy in Blood/Synergy | [Blood/Synergy gateway](blood/main.blood) and [boundary tests](blood/tests.blood) |

the Rust tree remains the reference implementation. the Blood/Synergy tree under `blood/` mirrors the full gateway: CLI, checked OpenRouter listener, pool, named routes, SSE streaming, ask and MCP clients, private ledger and route state, OpenRouter receipt validation and the optional Rattle checker. the proof covers selected policy rules under stated assumptions. network behavior, storage durability and provider billing remain outside that proof.

## build the Blood/Synergy port

```sh
export PATH="$HOME/.blood/bin:$PATH"
cd blood
blood pkg fetch
blood check
blood test
blood build -o rr
```

`./rr` then takes the same commands, environment variables, headers and JSON bodies as the Rust build.


## tests, regressions and speed

the Rust reference tree and the Blood/Synergy port are both checked in CI. the Blood suite is a regression net for the port: policy boundaries, manifest validation, durable route state and ledger recovery, checked OpenRouter receipts, chat/tool translation, streaming tool calls and relay heartbeats.

| check | command | what it covers |
| --- | --- | --- |
| Rust reference | `cargo test --workspace --locked` | ledger CLI, ask/MCP clients, routes CLI, named-route and checked-gateway regressions including crash recovery |
| Blood/Synergy port | `cd blood && blood pkg fetch && blood check && blood test` | 25 boundary and stream tests. `blood build --release -o rr` builds the matching `rr` binary. |
| live router e2e | `python3 scripts/router_e2e.py --binary <rr>` | cost selection, deterministic weighted selection across restart, health failover and persistence across restart; CI runs it against both binaries |
| Rust/Blood parity | `python3 scripts/parity.py --rust target/release/rr --blood blood/rr` | same CLI/ledger, named routes over HTTP/SSE/restart, `ask`, MCP protocol/concurrency/in-flight stdin EOF, crash and cut-stream recovery, and pool `serve-pool` HTTP/restart behavior against both binaries; normalizes ports, timestamps and latency fields |
| deeper loopback speed | `python3 scripts/bench.py` | sequential chat, concurrent chat, SSE streaming and checked-receipt validation against the same local mock upstream |

release builds measured on an AMD Ryzen 9 9900X, Linux 7.4 (`scripts/bench.py`, 60 fresh-connection requests per probe, concurrency 8):

| metric | Rust | Blood |
| --- | ---: | ---: |
| binary size | 10,339 KiB | 2,590 KiB |
| `--version` startup | 0.41 ms | 0.31 ms |
| `routes providers` | 0.41 ms | 0.32 ms |
| `status --json` | 0.44 ms | 0.36 ms |
| route chat sequential | 4,745 req/s | 1,663 req/s |
| route chat p50 / p95 (sequential) | 0.21 / 0.27 ms | 0.42 / 0.70 ms |
| route chat concurrent ×8 | 4,007 req/s | 2,383 req/s |
| route chat concurrent p95 | 2.84 ms | 11.60 ms |
| SSE stream | 4,604 streams/s | 1,590 streams/s |
| SSE stream p95 | 0.37 ms | 0.71 ms |
| checked receipt route | 3,488 req/s | 1,747 req/s |
| checked receipt p95 | 0.50 ms | 0.75 ms |

method: release binaries, one loopback mock provider per probe, fresh HTTP connection per request, 3 warmups, one local `unpriced` route (or one `checked` account pointing at the loopback mock to exercise zero-cost receipt validation). the mock upstream enables `TCP_NODELAY`; without it Python's mock server triggers 40 ms delayed-ACK stalls and measures the harness rather than the router. concurrency probes use one account per in-flight request because an account permits one active attempt. these are loopback boundary numbers, not model latency, public-network behavior or a checked listener talking to OpenRouter; rerun `scripts/bench.py` on your host rather than treating them as a guarantee.

## project status

this is an alpha for a trusted local operator. named routes can stream text, relay function calls and select eligible accounts. cloud routes marked `unpriced` require explicit opt-in and can incur charges. the checked OpenRouter gateway keeps its narrower text-only contract and separate ledger.

BloodRoute began as the `omni-hk` addition to a local fork of [omniroute-rs](https://github.com/ngnawfal/omniroute-rs). it builds independently and retains compatible headers for [HK](https://github.com/jdot-dev/hk). the [Rattle toolchain](https://github.com/anthropics/rattle) is a separate project, and so is the [Blood language](https://blood-lang.org) (enterprise edition: [Synergy](https://synergy-lang.org) — a programming language you can say at work).

[contributing](CONTRIBUTING.md) · [security](SECURITY.md) · [MIT license](LICENSE)
