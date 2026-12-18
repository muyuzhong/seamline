# Seamline

**Seamline is a standalone event broker for long-running AI tasks. Clients can reconnect, replay progress, and send commands while a worker keeps running.**

English | [简体中文](README.zh-CN.md)

[![CI](https://github.com/muyuzhong/seamline/actions/workflows/ci.yml/badge.svg)](https://github.com/muyuzhong/seamline/actions/workflows/ci.yml)
[![Go 1.23+](https://img.shields.io/badge/Go-1.23%2B-00ADD8?logo=go&logoColor=white)](go.mod)
[![Dependencies](https://img.shields.io/badge/Dependencies-stdlib-2ea44f)](go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-emerald.svg)](LICENSE)

---

## Why Seamline?

If your app saves only the final result, a page refresh can hide an entire run in progress. Seamline keeps the active run available for replay. Each subscriber reads the shared log at its own pace and follows live events over the same SSE connection.

Seamline runs as a single Go binary with no external services. Sessions live in process memory. Clients can reconnect while the server is running. Restarting the server clears all sessions, events, and commands.

### Scope

| Component | Responsibilities |
|---|---|
| Seamline | Orders events within a session, retains recent history, delivers commands, and tracks at most one active run per session. |
| Worker | Executes the task, publishes progress, handles commands, and decides how to recover execution after a failure. |
| Application | Schedules and orchestrates tasks, enforces approval decisions, and stores long-term history. |

Use HTTP and SSE from any language or agent framework. You can define your own event and command types and carry application data in a JSON `payload`. For example, if two users respond to a tool approval request, the application decides which response takes effect.

---

## Architecture

```text
  AI Worker / Agent                 Seamline (stateless broker + hot window)                    Browser / Mobile / SDK
 ┌────────────────────┐           ┌────────────────────────────────────────────────┐          ┌──────────────────────────────┐
 │ POST /events       │           │ seq 1  user_message           history          │          │ EventSource / any SSE client │
 │  run_started       ├──────────►│ seq 2  run_started   ◄── active_run_start_seq  ├─────────►│ id: 9f8e7d6c5b4a:57          │
 │  assistant_delta   │  {epoch,  │ seq 3  assistant_delta        pinned           │  every   │ data: {"seq":57,…}           │
 │  tool_call_delta   │   seq}    │ …                             (never evicted)  │  event   │                              │
 │  run_finished      │           │ seq 57 assistant_delta                         │          │ F5 / reconnect:              │
 └────────────────────┘           └────────────────────────────────────────────────┘          │ Last-Event-ID → seq 58 …     │
        ▲                                                                                     └──────────────┬───────────────┘
        │ GET /commands/stream    ┌────────────────────────────────────────────────┐   POST /commands        │
        └─────────────────────────┤ cmd 1  steer    cmd 2  cancel   (active run)   │◄────────────────────────┘
          id: 9f8e7d6c5b4a:2      └────────────────────────────────────────────────┘   {"type":"cancel"}
```

### Hot-Window Retention Zones

```text
 evicted history │ evictable history (HistoryTTL & MaxHistoryBytes) │ latest finished run (TTL from end) │ active run (pinned) + commands
─────────────────┴──────────────────────────────────────────────────┴────────────────────────────────────┴───────────────────────────────► seq
 1 .. earliest-1   earliest_seq                                                                            active_run_start_seq .. latest
```

While a run is active, history eviction skips every event since `run_started`. The most recently finished run stays protected for `HistoryTTL` after it ends. Older events are subject to both age and byte limits.

Publishing `run_finished`, `run_failed`, or `run_interrupted` returns `epoch` and `seq`. Store the resulting `<epoch>:<seq>` cursor with the application result. The sample worker logs this cursor as `seamline_cursor`.

Trimming history preserves the session epoch and sequence counters. A session with an active run cannot expire under `MetaTTL`. The idle timer restarts when Seamline records the terminal event, including an interruption or timeout. Recreating a session after expiry or a server restart generates a new epoch. Clients reconnecting with the old cursor receive `cursor_reset`.

---

## Quickstart

Building from source requires **Go 1.23+**.

### 1. Start the server

```bash
go run ./cmd/seamline --addr :8080    # or: make run
```

### 2. Stream & simulate an agent run

Open an SSE subscriber in one terminal (try `Ctrl+C` mid-run and reconnect with `-H 'Last-Event-ID: <epoch>:<seq>'`):

```bash
curl -N http://localhost:8080/v1/sessions/demo-1/stream
```

Publish a simulated run with parallel tool calls from a second terminal:

```bash
go run ./cmd/simworker --server http://localhost:8080 --session demo-1 --delay 30ms --tools 2
```

`simworker` publishes `run_started`, `user_message`, interleaved `assistant_delta` / `tool_call_delta` events, and `run_finished` — all fenced by its `run_id`, with per-event `idempotency_key` retries, background heartbeats, and command-stream subscription.

### 3. Try steering, cancellation, and preemption

<details>
<summary><strong>Steer or cancel a live run</strong></summary>

Start a slower worker and send commands from another terminal while it runs.

```bash
go run ./cmd/simworker --session demo-1 --delay 300ms --tools 2

curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands \
  -H 'Content-Type: application/json' -d '{"type":"steer","payload":{"text":"Focus on stream recovery"}}'

curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands \
  -H 'Content-Type: application/json' -d '{"type":"cancel","payload":{"reason":"user"}}'
```

Seamline delivers commands to the target worker. In this example, `simworker` handles `steer` by inserting a `user_message` at the next round boundary. On `cancel`, it stops generating and publishes `run_interrupted {"reason":"cancelled"}`.

</details>

<details>
<summary><strong>Concurrent starts (<code>reject</code> or <code>interrupt</code>)</strong></summary>

```bash
go run ./cmd/simworker --session demo-2 --run-id run_a --delay 1s &
# Wait for run_a to start before running the next two commands
go run ./cmd/simworker --session demo-2 --run-id run_b                         # 409 active_run_exists
go run ./cmd/simworker --session demo-2 --run-id run_c --run-policy interrupt  # atomically preempts run_a (reason: preempted)
```

The default `reject` policy leaves the active run untouched. With `interrupt`, Seamline records `run_interrupted {"reason":"preempted"}` and the new `run_started` in one commit. The previous worker's next write or heartbeat gets `409 run_mismatch` while the new run is active.

</details>

<details>
<summary><strong>Raw HTTP API with <code>curl</code></strong></summary>

```bash
curl -s http://localhost:8080/healthz

# Start a fenced run and publish an idempotent delta
curl -s -X POST http://localhost:8080/v1/sessions/chat-42/events \
  -H 'Content-Type: application/json' -d '{"type":"run_started","run_id":"run-1"}'
curl -s -X POST http://localhost:8080/v1/sessions/chat-42/events \
  -H 'Content-Type: application/json' \
  -d '{"type":"assistant_delta","run_id":"run-1","payload":{"text":"Hello "},"idempotency_key":"run-1:1"}'

# Send a command to the active run & inspect the command stream
curl -s -X POST http://localhost:8080/v1/sessions/chat-42/commands \
  -H 'Content-Type: application/json' -d '{"type":"steer","payload":{"text":"Shorter, please"},"idempotency_key":"ui-1"}'
curl -N --max-time 2 http://localhost:8080/v1/sessions/chat-42/commands/stream

# Finish the run, inspect session metadata, and resume after a cursor
curl -s -X POST http://localhost:8080/v1/sessions/chat-42/events \
  -H 'Content-Type: application/json' -d '{"type":"run_finished","run_id":"run-1"}'
curl -s http://localhost:8080/v1/sessions/chat-42
curl -N -H 'Last-Event-ID: <epoch>:2' http://localhost:8080/v1/sessions/chat-42/stream
```

</details>

---

## SSE Wire Protocol

The following examples show the connection comment, application events, and control frames separately.

```text
: connected epoch=9f8e7d6c5b4a

id: 9f8e7d6c5b4a:2
data: {"seq":2,"epoch":"9f8e7d6c5b4a","type":"run_started","run_id":"run_1","created_at":"2026-11-24T12:00:00Z"}

id: 9f8e7d6c5b4a:3
data: {"seq":3,"epoch":"9f8e7d6c5b4a","type":"assistant_delta","run_id":"run_1","payload":{"text":"Seamline "},"created_at":"2026-11-24T12:00:01Z"}

event: cursor_reset
data: {"reason":"cursor_expired","requested_epoch":"9f8e7d6c5b4a","requested_seq":0,"current_epoch":"9f8e7d6c5b4a","earliest_seq":2,"latest_seq":57,"active_run_start_seq":2}

event: stream_error
data: {"error":"insufficient_state"}
```

- **Resume.** Send the last event ID in `Last-Event-ID` or `?after_seq=<epoch>:<seq>`. The header takes precedence. A valid cursor resumes at the next event. Omitting both replays the retained window.
- **Reset.** If the epoch differs, the next event has expired, or the cursor is ahead of the log, Seamline sends `cursor_reset` before replaying the retained window. During a live subscription, losing continuity produces `stream_error` with `insufficient_state` and closes the stream. Reconnect with the last ID to resume or receive a reset.
- **Dispatch.** Business events carry `id: <epoch>:<seq>` and use the default `message` event in `EventSource`. Control frames carry no `id`. The name `error` stays available for network failures.
- **Commands.** Both streams use the same framing and session epoch. Track their sequence numbers separately.

---

## HTTP API Reference

| Method & Path | Request / Query | Response & Notes |
| :--- | :--- | :--- |
| `GET /healthz` | — | `200` `{"status":"ok","instance_id":"..."}`. |
| `POST /v1/sessions` | Optional `{"session_id":"..."}` | `201` `SessionMeta` (auto-generates ID when omitted). |
| `GET /v1/sessions` | — | `200` list of `{meta, subscriber_count}` snapshots. `subscriber_count` counts event stream subscribers only. |
| `GET /v1/sessions/{id}` | — | `200` `{meta, subscriber_count}` or `404 not_found`. |
| `POST /v1/sessions/{id}/events` | `type`, optional `run_id`, `run_policy`, `payload`, `idempotency_key` | `200` with `epoch`, `seq`, and `deduplicated=true` for a duplicate write. |
| `GET /v1/sessions/{id}/stream` | `Last-Event-ID` or `?after_seq=<epoch>:<seq>` | `200` `text/event-stream` resumable event feed. |
| `POST /v1/sessions/{id}/commands` | `type`, optional `run_id`, `payload`, `idempotency_key` | `200` with the command cursor fields and `deduplicated=true` for a duplicate write. Omitting `run_id` targets the active run. |
| `GET /v1/sessions/{id}/commands/stream` | `Last-Event-ID` or `?after_seq=<epoch>:<seq>` | `200` SSE command stream. Ending the run clears its commands and preserves the sequence counter. |
| `POST /v1/sessions/{id}/heartbeat` | `run_id`, optional `lease_ttl_ms` | `200` with `ttl_ms` and `expires_at`. No sequence number or SSE frame. TTL defaults to `--lease-ttl` and is capped at `--run-idle-timeout`. |

### Run lifecycle

A new session starts `idle`. Its `state` changes to `running` at the start of a run and records the outcome as `completed`, `failed`, or `interrupted` when the run ends.

- **Start.** Give each `run_started` a fresh `run_id` and include it on all later events for that run. Only `run_started` accepts `run_policy`. The default is `reject`. An `interrupt` requires a new ID. Anonymous runs omit `run_id` throughout and support neither leases nor preemption.
- **Progress.** Renew a lease with `POST /heartbeat`. Subsequent events also extend it. The sweeper records `run_failed` with `worker_lost` when a lease expires or `idle_timeout` when an unleased run stays silent.
- **End.** Commands require an active run. A successful `cancel` response confirms that Seamline recorded the request. The worker reports the outcome. Terminal events and `cancel` can still be written when the active run reaches its byte limit.
- **Retry.** Reuse the same `idempotency_key` only for retries of one write. The default deduplication window is five minutes. Each session tracks event and command keys separately across runs.

### Error Responses

API errors use the JSON body `{"error":"...","code":"..."}`.

| HTTP Status | Error `code` | Meaning |
| :---: | :--- | :--- |
| `400` | `invalid_request` | Missing required field, invalid JSON or cursor, invalid `run_policy`, or negative `lease_ttl_ms`. |
| `404` | `not_found` | Session does not exist (`GET /v1/sessions/{id}`). |
| `409` | `active_run_exists` / `run_not_interruptible` / `no_active_run` / `run_mismatch` | Conflicting start, attempt to preempt an anonymous run, missing active run, or mismatched ID. |
| `413` | `event_too_large` / `active_run_quota_exceeded` | Payload/body over `--max-event-bytes` or active run over `--max-active-run-bytes`. |
| `503` | `broker_closed` | The server is shutting down. |

### Server CLI Flags (`cmd/seamline`)

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--addr` | `:8080` | HTTP listen address |
| `--keepalive` | `15s` | SSE `: keepalive` comment interval |
| `--max-event-bytes` | `262144` (256 KiB) | Maximum payload bytes per event or command |
| `--run-idle-timeout` | `2m` | Seal unleased silent active runs with `idle_timeout` |
| `--lease-ttl` | `30s` | Default heartbeat lease TTL (capped at `--run-idle-timeout`) |
| `--history-ttl` | `15m` | Evict finished-run history older than this (latest run measured from its end) |
| `--max-history-bytes` | `8388608` (8 MiB) | Per-session eviction threshold for unprotected history |
| `--max-active-run-bytes` | `16777216` (16 MiB) | Combined event and command byte limit for the active run |
| `--meta-ttl` | `24h` | Drop idle session stream metadata and rotate epoch |

---

## Project Layout & Verification

```text
cmd/seamline/         HTTP/SSE server entrypoint & graceful shutdown
cmd/simworker/        Reference worker with retries, leases, commands, and run policies
internal/model/       Wire/domain types & <epoch>:<seq> cursor parser
internal/hotwindow/   Storage interface and in-memory event ring buffer, retention, leases, and notifications
internal/storagetest/ Storage contract tests, including randomized run lifecycle checks
internal/broker/      Stateless broker: request validation, cursor-pulled streams (one loop for replay and live), sweeper
internal/server/      REST + W3C SSE handler, pooled buffers, CORS & error mapping
internal/e2e/         HTTP/SSE tests for concurrent retries, replay, and worker commands
invariants_test.go    Executable architecture checks (go 1.23, standard library only, layered imports, lock hierarchy, wire safety)
budgets_test.go       Allocation, goroutine and memory budgets of the hot paths (checked without -race)
```

Run the full verification gate (`gofmt`, `go vet`, `golangci-lint` with `gocognit <= 15`, `go test -race -count=2 ./...`, the allocation and memory budgets without `-race`, one pass of every benchmark, and `CGO_ENABLED=0` static builds):

```bash
make check
```

Other useful targets: `make run`, `make test`, `make lint`, `make build`, `make help`. See [AGENTS.md](AGENTS.md) for repository agent instructions.

---

## Roadmap

| Round | Deliverable | Acceptance criteria |
|---|---|---|
| 1 · Performance baseline | Measure publish, SSE replay, fan-out, protected history, and idle memory after replay | Record versions, environment, workloads, and commands. Report the median and range of at least five runs in the same environment. Measure allocation per operation and retained idle memory separately |
| 2 · Recovery and interaction | Exercise publishing, resume after disconnect, steering, cancellation, and completion. Cover expired cursors and worker loss | Check that clients receive an explicit reset after a server restart, cancellation leaves the run active until it ends, and stale workers cannot continue writing |
| 3 · Optional authentication | Define endpoint permissions for workers, clients, and operators. Implement session-scoped access and verify native browser EventSource connections and reconnects | Existing clients continue to work with authentication off. With it on, test expired credentials, cross-session access, separate publish and subscribe permissions, command direction, and session listing |
| 4 · Operational metrics | Expose per-instance connections, publishes, replays, cursor resets, and storage latency through `/metrics` | Check counters against known traffic and verify endpoint access. Exclude session IDs, run IDs, and arbitrary event names from labels. Measure overhead against round 1 |
| 5 · Soak and restart tests | Run an isolated one-hour mixed workload before a 24-hour run. Cover reconnect bursts, hot sessions, slow consumers, and server restarts | Record end-to-end p99 latency, heap usage, goroutine count, and recovery time. Check resource use after load subsides and cursor resets after restart |

Verify each round independently. Document compatibility impact and rollback options before changing protocols, storage formats, or default behavior.

---

## License

[MIT License](LICENSE) © 2026 muyuzhong
