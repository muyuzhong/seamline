# Seamline

**Seamline is a real-time event broker for long-running AI tasks. It provides resumable event streams, run coordination, and two-way interaction so tasks can run independently of client connections.**

English | [简体中文](README.zh-CN.md)

[![CI](https://github.com/muyuzhong/seamline/actions/workflows/ci.yml/badge.svg)](https://github.com/muyuzhong/seamline/actions/workflows/ci.yml)
[![Go 1.23+](https://img.shields.io/badge/Go-1.23%2B-00ADD8?logo=go&logoColor=white)](go.mod)
[![Dependencies](https://img.shields.io/badge/Dependencies-stdlib%20%2B%20go--redis-2ea44f)](go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-emerald.svg)](LICENSE)

---

## Why Seamline?

If your application only saves results when a run finishes, how can users refresh the page or switch devices mid-run, catch up on what they missed, and still steer the task?

A background worker can keep running while the user is away. Seamline retains recent events so returning users can replay progress over standard SSE, follow live updates, and send commands to the worker.

Seamline is written in pure Go and ships as a single binary. Sessions live in process memory by default. Multiple instances can share sessions through Redis or Valkey.

- **One cursor for every event (`<epoch>:<seq>`):** Payloads are opaque `json.RawMessage` bytes (text deltas, partial tool-call JSON, reasoning chunks, status events). Every application event carries `id: <epoch>:<seq>`. Clients reconnect with `Last-Event-ID` or `?after_seq=`. If the cursor is still valid, delivery resumes at the next event.
- **Pinned active runs:** Everything between `run_started` and its terminal event (`run_finished`, `run_failed`, `run_interrupted`) is exempt from `HistoryTTL` and `MaxHistoryBytes` eviction. Mid-run reloads always replay the full uncommitted run.
- **Explicit gap protocol (`cursor_reset`):** Cursors from a previous epoch, evicted history, or beyond the stream head receive an explicit `event: cursor_reset` first frame, followed by the retained window and live stream on the same connection — never silent data loss.
- **Stateful run control plane:** Enforces one active root run per session (`run_policy`: `reject`, atomic `interrupt`, or FIFO `enqueue`), nested sub-runs (`parent_run_id`) that give cross-Pod sub-workers their own lease, terminal event and command target and end bottom-up with their parent in one commit, optional `run_id` fencing against stale workers, and a resumable command stream (`cancel`, `steer`, or custom commands).
- **Atomic human-in-the-loop approvals & worker leases:** Parallel `approval_requested` gates keyed by `interrupt_id` resolve via atomic CAS (`409 approval_not_pending` on duplicate clicks from another tab). Heartbeating workers hold a lease (`POST /heartbeat`) so they can wait indefinitely for humans while crashed workers are sealed promptly as `worker_lost`.
- **Production guards out of the box:** Three-tier byte quotas (`MaxEventBytes`, `MaxActiveRunBytes`, `MaxHistoryBytes`), `idempotency_key` retry deduplication, pull-based fan-out (every subscriber reads the shared log by cursor, so a slow client never blocks writers or other subscribers), and automatic idle-run sealing.
- **Stateless multi-instance mode:** `--redis-url` moves every session into Redis or Valkey (one atomic Lua script per write, sharded Pub/Sub wake-ups), so any instance can serve any session and hand queued runs to each other.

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

- **Not a permanent database:** Seamline owns the short hot window; long-term history belongs in your application DB or client storage, aligned atomically via the final `seamline_cursor` (`<epoch>:<seq>`) returned by `run_finished`.
- **Per-session epochs:** Retention trims old events without resetting `epoch` or `seq`. Only `MetaTTL` inactivity drops a stream and rotates its epoch.

---

## Quickstart

Requires **Go 1.23+**. The optional shared store needs Redis ≥ 7.0 or Valkey ≥ 7.2.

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

### 3. Try steering, cancellation, approvals, and run policies

<details>
<summary><strong>Steer &amp; cancel a live run</strong></summary>

Start a slower worker (`--delay 300ms`), then steer or cancel it from another terminal:

```bash
go run ./cmd/simworker --session demo-1 --delay 300ms --tools 2

curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands \
  -H 'Content-Type: application/json' -d '{"type":"steer","payload":{"text":"Focus on Redis"}}'

curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands \
  -H 'Content-Type: application/json' -d '{"type":"cancel","payload":{"reason":"user"}}'
```

Seamline delivers commands to the target worker. In this example, `simworker` handles `steer` by inserting a `user_message` at the next round boundary. On `cancel`, it stops generating and publishes `run_interrupted {"reason":"cancelled"}`.

</details>

<details>
<summary><strong>Parallel human-in-the-loop approvals &amp; worker crash sealing</strong></summary>

With `--approval`, `simworker` opens one gate per tool call and heartbeats until every gate is resolved:

```bash
go run ./cmd/simworker --session demo-1 --tools 2 --approval

# Inspect pending gates ("state":"waiting_approval","pending_interrupt_ids":["call_1","call_2"])
curl -s http://localhost:8080/v1/sessions/demo-1

# First click wins; a second tab with a new idempotency_key gets 409 approval_not_pending
curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands -H 'Content-Type: application/json' \
  -d '{"type":"approval_resolved","interrupt_id":"call_1","payload":{"decision":"approve"},"idempotency_key":"tab-a-1"}'
curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands -H 'Content-Type: application/json' \
  -d '{"type":"approval_resolved","interrupt_id":"call_1","payload":{"decision":"deny"},"idempotency_key":"tab-b-1"}'

# Resolve remaining gate so the worker emits tool_result events and finishes
curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands -H 'Content-Type: application/json' \
  -d '{"type":"approval_resolved","interrupt_id":"call_2","payload":{"decision":"deny"},"idempotency_key":"tab-a-2"}'
```

If the worker is killed (`kill -9`), heartbeats stop and Seamline seals the run with `run_failed {"reason":"worker_lost"}` once the lease expires.

</details>

<details>
<summary><strong>Concurrent run policies (<code>reject</code>, <code>enqueue</code>, <code>interrupt</code>)</strong></summary>

```bash
go run ./cmd/simworker --session demo-2 --run-id run_a --delay 300ms &
go run ./cmd/simworker --session demo-2 --run-id run_b                         # 409 active_run_exists
go run ./cmd/simworker --session demo-2 --run-id run_b --run-policy enqueue    # waits in FIFO queue, starts right after run_a
go run ./cmd/simworker --session demo-2 --run-id run_c --run-policy interrupt  # atomically preempts run_a (reason: preempted)
```

A preempted `simworker` receives `409 run_mismatch` on its next publish or heartbeat and stops without emitting a terminal event.

Waiting `enqueue` calls are listed in order in `queued_run_ids` of `GET /v1/sessions/{id}`; a caller that disconnects leaves the queue.

</details>

<details>
<summary><strong>Cross-Pod sub-workers (sub-runs)</strong></summary>

```bash
curl -s -X POST http://localhost:8080/v1/sessions/demo-3/events -H 'Content-Type: application/json' -d '{"type":"run_started","run_id":"root"}'
curl -s -X POST http://localhost:8080/v1/sessions/demo-3/events -H 'Content-Type: application/json' -d '{"type":"run_started","run_id":"search","parent_run_id":"root"}'
curl -s -X POST http://localhost:8080/v1/sessions/demo-3/heartbeat -H 'Content-Type: application/json' -d '{"run_id":"search"}'
curl -s -X POST http://localhost:8080/v1/sessions/demo-3/commands -H 'Content-Type: application/json' -d '{"type":"cancel"}'  # one cancel for root, one for search
```

- A sub-run's `run_started` carries a `run_id` and a `parent_run_id` naming any active run (sub-runs nest), and takes no `run_policy`. Parent and sub-run events share one event stream and cursor, so a frontend builds the tree from `parent_run_id` over a single connection; `sub_runs` in `GET /v1/sessions/{id}` lists the active ones.
- Each sub-run has its own lease and idle timer, so a crashed sub-worker seals only its own subtree. A parent that publishes nothing while it waits for its sub-runs must hold a lease.
- When any run ends (terminal event, sealing or preemption), its active descendants get `run_interrupted {"reason":"parent_ended"}` bottom-up in the same commit, right before its own terminal event.
- Commands address a run by `run_id` (empty means the root run). `cancel` is also written for every active descendant of its target; `approval_resolved` without `run_id` goes to the run holding its `interrupt_id`. An `interrupt_id` can be pending on one run at a time; requesting it from another run returns `409 run_mismatch`.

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

```text
: connected epoch=9f8e7d6c5b4a

id: 9f8e7d6c5b4a:2
data: {"seq":2,"epoch":"9f8e7d6c5b4a","type":"run_started","run_id":"run_1","created_at":"2026-11-24T12:00:00Z"}

id: 9f8e7d6c5b4a:3
data: {"seq":3,"epoch":"9f8e7d6c5b4a","type":"assistant_delta","run_id":"run_1","payload":{"text":"Seamline "},"created_at":"2026-11-24T12:00:01Z"}

event: cursor_reset
data: {"reason":"cursor_expired","requested_epoch":"9f8e7d6c5b4a","requested_seq":1,"current_epoch":"9f8e7d6c5b4a","earliest_seq":2,"latest_seq":57,"active_run_start_seq":2}

event: stream_error
data: {"error":"insufficient_state"}
```

- **Business event frames** always carry `id: <epoch>:<seq>` and **no `event:` line** (`EventSource` delivers them as `message`), preventing producer event types from colliding with control frames.
- **Control frames** (`cursor_reset` as first frame only; `stream_error` before closing) carry **no `id:` line** and never use `event: error` (which collides with `EventSource`'s network error event).
- **Falling behind:** a subscriber that has not read past history before `HistoryTTL` / `MaxHistoryBytes` evicts it receives `stream_error` `insufficient_state`; reconnecting with its last `id` yields a `cursor_reset`. The active run is pinned, so this only happens on finished history.
- **Cursor resolution:** `Last-Event-ID` header takes precedence over `?after_seq=<epoch>:<seq>`; omitting both replays the retained window without `cursor_reset`.
- **Command stream:** `GET /v1/sessions/{id}/commands/stream` uses the exact same wire framing with the session's `epoch` and an independent command `seq`.

---

## HTTP API Reference

| Method & Path | Request / Query | Response & Notes |
| :--- | :--- | :--- |
| `GET /healthz` | — | `200` `{"status":"ok","instance_id":"..."}`. |
| `POST /v1/sessions` | Optional `{"session_id":"..."}` | `201` `SessionMeta` (auto-generates ID when omitted). |
| `GET /v1/sessions` | — | `200` list of `{meta, subscriber_count}` snapshots. |
| `GET /v1/sessions/{id}` | — | `200` `{meta, subscriber_count}` or `404 not_found`. |
| `POST /v1/sessions/{id}/events` | `{"type","run_id?","parent_run_id?","interrupt_id?","run_policy?","payload?","idempotency_key?"}` | `200` `{"epoch","seq","deduplicated?"}`. `run_policy` (`run_started` only): `reject` (default), `interrupt`, or `enqueue` (`interrupt`/`enqueue` require `run_id`). `parent_run_id` (`run_started` only, requires `run_id`, no `run_policy`) starts a sub-run under that active run. While runs are active, events must carry the `run_id` of one of them (omit it only under a root run without `run_id`); terminal events and `approval_requested` (requires `interrupt_id`) require an active run. |
| `GET /v1/sessions/{id}/stream` | `Last-Event-ID` or `?after_seq=<epoch>:<seq>` | `200` `text/event-stream` resumable event feed. |
| `POST /v1/sessions/{id}/commands` | `{"type","run_id?","interrupt_id?","payload?","idempotency_key?"}` | `200` `{"epoch","seq","deduplicated?"}` (command seq). Requires an active run; an empty `run_id` targets the root run, and `approval_resolved` without `run_id` goes to the run holding its `interrupt_id`. `cancel` is also written for every active descendant of its target. `cancel` and `approval_resolved` are exempt from `MaxActiveRunBytes`. |
| `GET /v1/sessions/{id}/commands/stream` | `Last-Event-ID` or `?after_seq=<epoch>:<seq>` | `200` `text/event-stream` of the active runs' commands (cleared when the root run ends while keeping command seq). |
| `POST /v1/sessions/{id}/heartbeat` | `{"run_id","lease_ttl_ms?"}` | `200` `{"ttl_ms","expires_at"}`. No seq, no SSE frame; TTL defaults to `--lease-ttl` and caps at `--run-idle-timeout`. |

### Error Responses

All errors return JSON `{"error":"...","code":"..."}`:

| HTTP Status | Error `code` | Meaning |
| :---: | :--- | :--- |
| `400` | `invalid_request` | Missing `type`/`run_id`/`interrupt_id`, invalid JSON or trailing data, unknown/misplaced `run_policy` or `parent_run_id`, negative `lease_ttl_ms`, malformed cursor. |
| `404` | `not_found` | Session does not exist (`GET /v1/sessions/{id}`). |
| `409` | `active_run_exists` / `run_not_interruptible` / `no_active_run` / `run_mismatch` / `approval_not_pending` | Run guard, fencing, preemption of an unfenced run, or already-resolved approval gate. |
| `413` | `event_too_large` / `active_run_quota_exceeded` | Payload/body over `--max-event-bytes` or active run over `--max-active-run-bytes`. |
| `503` | `broker_closed` | Server is shutting down (including waiting `enqueue` calls). |

### Server CLI Flags (`cmd/seamline`)

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--addr` | `:8080` | HTTP listen address |
| `--keepalive` | `15s` | SSE `: keepalive` comment interval |
| `--max-event-bytes` | `262144` (256 KiB) | Maximum payload bytes per published event |
| `--run-idle-timeout` | `2m` | Seal unleased silent active runs with `idle_timeout` |
| `--lease-ttl` | `30s` | Default heartbeat lease TTL (capped at `--run-idle-timeout`) |
| `--history-ttl` | `15m` | Evict finished-run history older than this (latest run measured from its end) |
| `--max-history-bytes` | `8388608` (8 MiB) | Per-session byte cap for finished-run history |
| `--max-active-run-bytes` | `16777216` (16 MiB) | Per-session byte cap for the pinned active run and its sub-runs (events + commands) |
| `--meta-ttl` | `24h` | Drop idle session stream metadata and rotate epoch |
| `--redis-url` | *(empty)* | Share sessions across instances through Redis or Valkey (`redis://`/`rediss://` URL); empty keeps them in process memory |
| `--redis-cluster` | `false` | Treat `--redis-url` as a Redis Cluster seed (extra nodes via `?addr=host:port`) |

With `--redis-url`, run every instance with the same retention flags against a server with `maxmemory-policy noeviction`. Sessions spread over 1024 hash-tag buckets (`{bNNNN}`), so each write is one atomic script on one slot and all time-based rules use the Redis server clock. There is no in-memory fallback: if Redis is unreachable, requests fail. `subscriber_count` counts the local instance only.

Operational limits measured on Valkey 9.2 (`internal/e2e` experiments; the Lua scripts also run on Redis 7.4):

- **Asynchronous replication:** when a primary crashes, writes it acknowledged but had not yet replicated are lost. The first write or reconnect on the new primary rotates the session epoch (any `master_replid` change does, planned failovers included), so clients get an explicit `cursor_reset` and replay the surviving window instead of silently skipping reused seqs: 30 crash trials produced no silent fork. An approval resolved in the lost window can still be resolved again.
- **Failover recovery:** after a primary crash, the first network error makes go-redis refresh its slot map, so sessions on the lost slots serve again about 2 s after promotion (median 3.9 s after the kill, against 1.8 s for promotion). A planned `CLUSTER FAILOVER` recovers in about 1.4 s.
- **Redis cost:** live subscribers of one session on the same instance share one read script per event (about 25 µs), so read cost grows with instances rather than subscribers. Every instance runs 1024 tick scripts per second (about 1.3% of a Redis core while idle).

---

## Project Layout & Verification

```text
cmd/seamline/         HTTP/SSE server entrypoint & graceful shutdown
cmd/simworker/        Reference agent worker (retries, leases, commands, approvals, run policies)
internal/model/       Wire/domain types & <epoch>:<seq> cursor parser
internal/hotwindow/   Storage interface & MemoryStorage: per-stream ring buffer of pre-encoded events, change notification, run tree, FIFO run queue, run sealing
internal/redisstore/  Redis/Valkey Storage: one Lua script per operation, per-bucket wake index, sharded Pub/Sub wake hub
internal/storagetest/ Storage contract suite shared by both backends (including a randomized two-handle model trial)
internal/broker/      Stateless broker: request validation, cursor-pulled streams (one loop for replay and live), sweeper
internal/server/      REST + W3C SSE handler, pooled buffers, CORS & error mapping
internal/e2e/         Multi-instance end-to-end tests plus the fan-out benchmark and failover experiment
invariants_test.go    Executable architecture checks (go 1.23, go-redis only in redisstore, layered imports, lock hierarchy, wire safety)
budgets_test.go       Allocation, goroutine and memory budgets of the hot paths (checked without -race)
```

Run the full verification gate (`gofmt`, `go vet`, `golangci-lint` with `gocognit <= 15`, `go test -race -count=2 ./...`, the allocation and memory budgets without `-race`, one pass of every benchmark, and `CGO_ENABLED=0` static builds):

```bash
make check
```

The Redis/Valkey contract runs when `SEAMLINE_TEST_REDIS_URL` is set (add `SEAMLINE_TEST_REDIS_CLUSTER=1` for a cluster seed):

```bash
SEAMLINE_TEST_REDIS_URL=redis://localhost:6379/0 go test -race ./internal/redisstore/ ./internal/e2e/ ./cmd/seamline/
```

Other useful targets: `make run`, `make test`, `make lint`, `make build`, `make help`. See [AGENTS.md](AGENTS.md) for repository agent instructions.

---

## Roadmap

### Long-term goal and scope

Developers should be able to integrate any language, model, or agent framework in three steps over HTTP and SSE.

1. **Start a run.** The worker publishes `run_started` in the target session and identifies the run with a `run_id`.
2. **Report progress and receive input.** The worker publishes application events, renews its lease as needed, and listens for commands. Clients can resume from their last cursor and send cancellation requests, steering instructions, or approval decisions.
3. **Report the outcome.** The worker publishes `run_finished`, `run_failed`, or `run_interrupted`. The application can store the final cursor alongside the result for the next time it loads the session history.

Seamline orders events, retains them for short-term replay, delivers them to multiple clients, and coordinates runs within a session. Workers decide how to execute tasks, respond to commands, and resume execution after a failure. The application owns long-term history.

### Milestones

- **Phase 1 (Done):** Per-session actor broker, atomic catch-up to live handoff, slow-subscriber eviction, idle actor eviction, HTTP/SSE server, `simworker`, `gocognit <= 15` CI gates.
- **Phase 2a (Done — Pure Event Cursor & Pinned Hot Window):** Payload-opaque `<epoch>:<seq>` cursor, per-session epochs + `MetaTTL`, pinned active-run ring buffer, three-tier byte quotas, `idempotency_key`, `event: cursor_reset`.
- **Phase 2b (Done — Stateful Agent Control Plane):** `run_policy` (`reject` / `interrupt` / `enqueue`), `run_id` fencing, run-scoped resumable command stream (`cancel` / `steer`), atomic `interrupt_id` approval gates (`waiting_approval`), and worker heartbeat leases (`worker_lost`).
- **Phase 3 (In progress — Scale-Out):** Nested sub-runs, the shared Redis/Valkey storage backend, and multi-instance failover verification (done); publisher/subscriber token authentication and `/metrics` observability (planned).

### Proposed development sequence

Verify the current protocol and performance before completing Phase 3 authentication and metrics. Each round below is planned. Its results will guide any implementation changes.

| Round | Deliverable | Acceptance criteria |
|---|---|---|
| 1 · Performance baseline | Reuse the publish, SSE replay, and fan-out benchmarks. Add cases for Redis writes with queued runs and protected history, plus idle memory after replay | Record versions, environment, workloads, and commands. Report the median and range of at least five runs in the same environment. Measure allocation per operation and retained idle memory separately |
| 2 · Recovery and interaction | Follow a run through publishing, disconnect, cross-instance resume, approval, cancellation, and completion. Cover expired cursors and worker loss | Valid cursors resume at the next event. Invalid cursors trigger explicit resets. Cancellation requests are distinct from worker outcomes. Workers cannot append deltas to sealed runs. Check the same protocol on both backends and use shared storage for cross-instance tests |
| 3 · Optional authentication | Define endpoint permissions for workers, clients, and operators. Implement session-scoped access and verify native browser EventSource connections and reconnects | Existing clients continue to work with authentication off. With it on, test expired credentials, cross-session access, separate publish and subscribe permissions, command direction, and session listing |
| 4 · Operational metrics | Expose per-instance connections, publishes, replays, cursor resets, and storage latency through `/metrics` | Check counters against known traffic and verify endpoint access. Exclude session IDs, run IDs, and arbitrary event names from labels. Measure overhead against round 1 |
| 5 · Soak and failover tests | Run an isolated one-hour mixed workload before a 24-hour run. Cover reconnect bursts, hot sessions, slow consumers, and Redis failover | Record end-to-end p99 latency, heap usage, goroutine count, and recovery time. Account for resource use after load subsides. Report lost acknowledged writes and duplicate approvals separately. Require zero silent cursor forks |

Verify and commit each round independently. Revisit Redis run storage or queue indexing only when a reproducible workload exposes a bottleneck. Document compatibility impact and rollback options before changing protocols, storage formats, or default behavior.

---

## License

[MIT License](LICENSE) © 2026 muyuzhong
