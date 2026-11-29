# Seamline

**Resumable AI Stream Broker in Pure Go — one event cursor, a pinned active run, plain SSE**  
**面向 AI Agent 的可恢复流式代理：纯事件游标 · 活跃轮锁定 · 标准 SSE（零外部依赖 · Go 标准库实现）**

[![CI](https://github.com/muyuzhong/seamline/actions/workflows/ci.yml/badge.svg)](https://github.com/muyuzhong/seamline/actions/workflows/ci.yml)
[![Go 1.23+](https://img.shields.io/badge/Go-1.23%2B-00ADD8?logo=go&logoColor=white)](go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-emerald.svg)](LICENSE)

---

## Why Seamline? / 为什么需要 Seamline？

Streaming an AI agent's output over Server-Sent Events breaks the moment the user hits **F5**, switches networks or opens a second tab: the half-finished answer is gone, and the application database only stores a turn after it finished.

**Seamline** keeps a short, resumable hot window for every session:
- **One cursor for every event:** text deltas, half-finished tool-call JSON, status events — every published event is payload-opaque and gets the next `<epoch>:<seq>`. Every SSE frame carries `id: <epoch>:<seq>`, so a reconnect with `Last-Event-ID` (or `?after_seq=`) continues exactly at the next event.
- **The active run is pinned:** between `run_started` and `run_finished` nothing of the run is evicted, so a page load in the middle of a long answer replays the whole run — the part that is not in your database yet.
- **Explicit gaps:** a cursor from an older epoch, one that fell out of the window, or one ahead of the stream receives a `cursor_reset` first; nothing is skipped silently.
- **Production guards:** byte quotas per event, per active run and per history, idle runs sealed with `run_failed`, `idempotency_key` deduplication for retries.
- **Worker control plane:** one run per session, chosen per `run_started` by `run_policy`: `reject` (default, `409 active_run_exists`), `interrupt` (atomically ends the active run with `run_interrupted {"reason":"preempted"}` and starts the new one) or `enqueue` (the call waits in a FIFO queue and starts right after the active run ends); optional `run_id` fencing so a stale worker can never write into or end a newer run, and a resumable command stream that delivers `cancel` / `steer` (or any custom command) to the worker of the active run.
- **Human-in-the-loop & worker leases:** `approval_requested` opens one gate per `interrupt_id` (the session reads `waiting_approval`); the first `approval_resolved` for it wins, a second tab gets `409 approval_not_pending`. A worker that heartbeats holds a lease: it may wait for a human as long as it beats, and a crashed one is sealed within the lease TTL with `run_failed {"reason":"worker_lost"}`.

> **一句话总结：** 每个事件进入会话就拿到单调递增的游标 `<epoch>:<seq>`，每帧 SSE 都带 `id:`；从 `run_started` 到终态事件之间的活跃轮绝不被淘汰，所以中途刷新也能补齐主库里还没有的半截内容；游标无法续接时显式发 `cursor_reset`，绝不静默丢帧。同一会话同时只允许一轮运行，`run_policy` 决定新轮如何对待当前轮：默认 `reject` 拒绝，`interrupt` 在同一次提交中顶替当前轮，`enqueue` 排队并在当前轮结束后立即开始；Worker 通过可续传的命令流接收 `cancel` / `steer` / `approval_resolved`；审批按 `interrupt_id` 原子放行，多端连点只放行第一次；持有心跳租约的 Worker 可以无限等待人工审批，失联后在租约到期时被封存为 `worker_lost`。

---

## Architecture / 系统架构

```text
  AI Worker / Agent                  Seamline (per-session actor + hot window)                   Browser / Mobile / Services
 ┌────────────────────┐            ┌────────────────────────────────────────────────┐          ┌─────────────────────────────┐
 │ POST /events       │            │ seq 1  user_message           history          │          │ EventSource / any SSE client│
 │  run_started       ├───────────►│ seq 2  run_started   ◄── active_run_start_seq  ├─────────►│ id: 9f8e7d6c5b4a:57         │
 │  assistant_delta   │  {epoch,   │ seq 3  assistant_delta        pinned           │  every   │ data: {"seq":57,…}          │
 │  tool_call_delta   │   seq}     │ …                             (never evicted)  │  event   │                             │
 │  run_finished      │            │ seq 57 assistant_delta                         │          │ F5 / reconnect:             │
 └────────────────────┘            └────────────────────────────────────────────────┘          │ Last-Event-ID → seq 58 …    │
        ▲                                                                                      └──────────────┬──────────────┘
        │ GET /commands/stream     ┌────────────────────────────────────────────────┐   POST /commands        │
        └──────────────────────────┤ cmd 1  steer    cmd 2  cancel   (active run)   │◄────────────────────────┘
          id: 9f8e7d6c5b4a:2       └────────────────────────────────────────────────┘   {"type":"cancel"}
```

---

## SSE Wire Protocol / 传输协议

```text
: connected epoch=9f8e7d6c5b4a

id: 9f8e7d6c5b4a:2
data: {"seq":2,"epoch":"9f8e7d6c5b4a","type":"run_started","run_id":"run_1","created_at":"2026-11-24T12:00:00Z"}

id: 9f8e7d6c5b4a:3
data: {"seq":3,"epoch":"9f8e7d6c5b4a","type":"assistant_delta","run_id":"run_1","payload":{"text":"Seamline "},"created_at":"2026-11-24T12:00:01Z"}

event: cursor_reset
data: {"reason":"cursor_expired","requested_epoch":"9f8e7d6c5b4a","requested_seq":1,"current_epoch":"9f8e7d6c5b4a","earliest_seq":2,"latest_seq":57,"active_run_start_seq":2}

event: stream_error
data: {"error":"slow_subscriber"}
```

- Business events have **no `event:` line** (`EventSource` delivers them as `message`) and always carry `id: <epoch>:<seq>`.
- `cursor_reset` (first frame only) and `stream_error` carry no `id:`. Control frames are never named `error`, which would collide with `EventSource`'s network error event.
- Every event of a run carries the run's `run_id` (stamped by Seamline; absent outside runs and for runs started without one). `interrupt_id` is carried on events and commands that name one.
- `GET /v1/sessions/{id}/commands/stream` speaks the same protocol for commands; command cursors share the session epoch but have their own seq.
- The epoch belongs to the session stream; `/healthz` reports the process `instance_id`.

---

## Quickstart / 快速上手

Requirements: **Go 1.23+** (standard library only).

### 1. Start the server

```bash
go run ./cmd/seamline --addr :8080    # or: make run
```

### 2. Subscribe & stream a simulated run

Open an SSE stream in another terminal (try stopping it mid-run and reconnecting with `Last-Event-ID`):

```bash
curl -N http://localhost:8080/v1/sessions/demo-1/stream
```

Then publish a simulated run from the CLI worker:

```bash
go run ./cmd/simworker --server http://localhost:8080 --session demo-1 --delay 30ms --tools 2
```

It publishes `run_started`, `user_message`, interleaved `assistant_delta` / `tool_call_delta` events and `run_finished`, all fenced with its `run_id`, with an `idempotency_key` per event and retries on transport errors, and prints the final `seamline_cursor`. Meanwhile it follows `/commands/stream` (resuming with `Last-Event-ID`): a `steer` becomes a `user_message` at the next round of the same run, and a `cancel` ends the run with `run_interrupted {"reason":"cancelled"}`.

Run it slower (`--delay 300ms`) and steer or cancel it from another terminal:

```bash
curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands \
  -H 'Content-Type: application/json' -d '{"type":"steer","payload":{"text":"Focus on Redis"}}'
curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands \
  -H 'Content-Type: application/json' -d '{"type":"cancel","payload":{"reason":"user"}}'
```

The worker heartbeats `POST /heartbeat` every third of its lease TTL (`--lease-ttl`, default: the server's). With `--approval` it asks for one approval per tool call after streaming and waits, however long it takes, until each is resolved; it then publishes a `tool_result` per call and finishes:

```bash
go run ./cmd/simworker --session demo-1 --tools 2 --approval
curl -s http://localhost:8080/v1/sessions/demo-1            # "state":"waiting_approval","pending_interrupt_ids":["call_1","call_2"]
curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands -H 'Content-Type: application/json' \
  -d '{"type":"approval_resolved","interrupt_id":"call_1","payload":{"decision":"approve"},"idempotency_key":"tab-a-1"}'
curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands -H 'Content-Type: application/json' \
  -d '{"type":"approval_resolved","interrupt_id":"call_1","payload":{"decision":"deny"},"idempotency_key":"tab-b-1"}'   # 409 approval_not_pending
curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands -H 'Content-Type: application/json' \
  -d '{"type":"approval_resolved","interrupt_id":"call_2","payload":{"decision":"deny"},"idempotency_key":"tab-a-2"}'
```

If the worker dies while it waits (for example `kill -9` on `bin/simworker`), its heartbeats stop and the run is sealed with `run_failed {"reason":"worker_lost"}` once the lease expires.

Run policies decide what a second worker does while a run is active (each worker needs its own `--run-id`):

```bash
go run ./cmd/simworker --session demo-2 --run-id run_a --delay 300ms &
go run ./cmd/simworker --session demo-2 --run-id run_b                         # 409 active_run_exists: "run fenced"
go run ./cmd/simworker --session demo-2 --run-id run_b --run-policy enqueue    # waits, starts right after run_a ends
go run ./cmd/simworker --session demo-2 --run-id run_c --run-policy interrupt  # run_a ends with run_interrupted {"reason":"preempted"}
```

A preempted worker learns at its next publish or heartbeat (`409 run_mismatch`) and stops without a terminal event.

### 3. Use the API with `curl`

```bash
curl -s http://localhost:8080/healthz

# Start a run, publish events, end the run (run_id is optional and fences stale workers)
curl -s -X POST http://localhost:8080/v1/sessions/chat-42/events \
  -H 'Content-Type: application/json' -d '{"type":"run_started","run_id":"run-1"}'
curl -s -X POST http://localhost:8080/v1/sessions/chat-42/events \
  -H 'Content-Type: application/json' \
  -d '{"type":"assistant_delta","run_id":"run-1","payload":{"text":"Hello "},"idempotency_key":"run-1:1"}'

# A second run while run-1 is active → 409 active_run_exists; a stale run_id → 409 run_mismatch
curl -s -X POST http://localhost:8080/v1/sessions/chat-42/events \
  -H 'Content-Type: application/json' -d '{"type":"run_started","run_id":"run-2"}'
# … unless it asks to queue (the call returns once run-1 ends) or to preempt run-1
#   -d '{"type":"run_started","run_id":"run-2","run_policy":"enqueue"}'
#   -d '{"type":"run_started","run_id":"run-2","run_policy":"interrupt"}'

# Commands for the worker of the active run (run_id optional), and the worker's resumable command stream
curl -s -X POST http://localhost:8080/v1/sessions/chat-42/commands \
  -H 'Content-Type: application/json' -d '{"type":"steer","payload":{"text":"Shorter, please"},"idempotency_key":"ui-1"}'
curl -N --max-time 2 http://localhost:8080/v1/sessions/chat-42/commands/stream

curl -s -X POST http://localhost:8080/v1/sessions/chat-42/events \
  -H 'Content-Type: application/json' -d '{"type":"run_finished","run_id":"run-1"}'

# Session state, window and active run
curl -s http://localhost:8080/v1/sessions/chat-42

# Resume after a cursor
curl -N -H 'Last-Event-ID: <epoch>:2' http://localhost:8080/v1/sessions/chat-42/stream
```

---

## HTTP API Summary

| Method & Path | Description |
| :--- | :--- |
| `GET /healthz` | Status and process `instance_id`. |
| `POST /v1/sessions` | Create a session stream (`201`). Optional `{"session_id":"..."}`. |
| `GET /v1/sessions` | List sessions (`meta` with `epoch`, `state`, `earliest_seq`, `latest_seq`, `active_run_start_seq`, `active_run_id`, `pending_interrupt_ids`, `lease` `{"ttl_ms","expires_at"}`, `command_earliest_seq`, `command_latest_seq`; `subscriber_count`). |
| `GET /v1/sessions/{id}` | Inspect one session (`200` / `404`). |
| `POST /v1/sessions/{id}/events` | Publish `{"type","run_id","interrupt_id","run_policy","payload","idempotency_key"}` → `{"epoch","seq","deduplicated"}`. `approval_requested` needs `interrupt_id`. `run_policy` (`run_started` only): `reject` (default), `interrupt` (the run_started seq follows the `run_interrupted` of the preempted run) or `enqueue` (the call blocks until the active run ends); both need a `run_id`. `400` invalid, `409` `active_run_exists` / `run_not_interruptible` (the active run has no `run_id`) / `no_active_run` / `run_mismatch`, `413` `event_too_large` / `active_run_quota_exceeded`, `503` `broker_closed` (also for a queued call at shutdown). |
| `GET /v1/sessions/{id}/stream` | Resumable SSE (`Last-Event-ID` header or `?after_seq=<epoch>:<seq>`). |
| `POST /v1/sessions/{id}/commands` | Submit a command for the active run, same body → command cursor `{"epoch","seq","deduplicated"}`. `409` `no_active_run` / `run_mismatch`; `approval_resolved` needs a pending `interrupt_id` (`409 approval_not_pending`; use one `idempotency_key` per click). `cancel` and `approval_resolved` are exempt from `413 active_run_quota_exceeded`. |
| `GET /v1/sessions/{id}/commands/stream` | Resumable SSE of the active run's commands; a fresh subscription replays every command of the run. |
| `POST /v1/sessions/{id}/heartbeat` | Lease the active run `{"run_id","lease_ttl_ms"}` → `{"ttl_ms","expires_at"}`; no seq, no SSE frame. `run_id` required, TTL defaults to `--lease-ttl` and is capped at `--run-idle-timeout`. `400` invalid, `409` `no_active_run` / `run_mismatch` (the worker is fenced). |

Server flags for the hot window: `--max-event-bytes`, `--max-active-run-bytes`, `--max-history-bytes`, `--history-ttl`, `--run-idle-timeout`, `--lease-ttl`, `--meta-ttl`.

---

## Testing / 测试验证

```bash
make check   # gofmt + go vet + go test -race -count=2
make lint    # golangci-lint (includes gocognit <= 15)
```

---

## Documentation & Engineering Specs / 架构与工程规范

- [Design decisions & roadmap (`docs/DESIGN_V2.md`)](docs/DESIGN_V2.md) — pure event cursor, pinned-run hot window and quotas, per-session epochs, idempotency, `seamline_cursor` database alignment, `cursor_reset`, and the stateful control plane that separates Seamline from Centrifugo.
- [Architecture specification (`docs/ARCHITECTURE.md`)](docs/ARCHITECTURE.md) — event model, commit consistency, zero-gap handoff proof sketch, lock hierarchy, SSE wire protocol.
- [Engineering constraints (`AGENTS.md`)](AGENTS.md) — hard invariants and verification gates.

---

## Roadmap / 演进路线图

- **Phase 1 (done):** Per-session actor broker, atomic catch-up to live handoff, slow-subscriber eviction (`stream_error`), idle actor eviction, HTTP/SSE server, CLI worker simulator, `gocognit <= 15` CI gates.
- **Phase 2a (implemented — Pure Event Cursor & Pinned-Run Hot Window):** Unify data events around a payload-opaque **monotonic event cursor (`<epoch>:<seq>`)** with per-session epochs (`MetaTTL`), **pinned active-run byte ring buffer** (`active_run_start_seq` exempting uncommitted runs from `HistoryTTL` / `MaxHistoryBytes` truncation, guarded by `MaxEventBytes` & `MaxActiveRunBytes`), `idempotency_key` deduplication, and explicit `event: cursor_reset` (`epoch_mismatch` / `cursor_expired` / `cursor_ahead`). See [`docs/DESIGN_V2.md`](docs/DESIGN_V2.md).
- **Phase 2b-1 (implemented — Run Guard & Worker Control Channel):** One run per session (`409 active_run_exists`), optional `run_id` fencing (`no_active_run` / `run_mismatch`) with `run_id` stamped on every event of a run, and a run-scoped, resumable command stream (`POST /commands` + `GET /commands/stream`) for `cancel` / `steer` and custom commands. `simworker` follows both.
- **Phase 2b-2 (implemented — Approval Gate & Worker Leases):** `approval_requested` / `approval_resolved` gates keyed by `interrupt_id` (parallel gates, `waiting_approval`, `409 approval_not_pending`), and opt-in heartbeat leases (`POST /heartbeat`) that replace the idle timeout and seal lost workers with `worker_lost`. `simworker` heartbeats and supports `--approval`.
- **Phase 2b-3 (implemented — Run Policies):** `run_policy` on `run_started`: `reject`, `interrupt` (one commit ends the active, fenced run with `run_interrupted {"reason":"preempted"}` and starts the new one) and `enqueue` (a FIFO queue in the session actor; the next run starts at the seq right after the run end, a caller that disconnects leaves the queue). `simworker` supports `--run-policy`.
- **Phase 3 (Production Scale-Out):** Pluggable **Redis hot-window backend** (`Streams + EXPIRE` with transparent pipeline micro-batching; permanent history stays in client storage or business primary DBs), publisher/subscriber token auth, and `/metrics` observability.

---

## License

[MIT License](LICENSE) © 2026 muyuzhong
