# Seamline Architecture Specification

**架构设计规范 · Resumable AI Stream Broker · Pure Event Cursor + Pinned-Run Hot Window**

This document specifies the implemented data plane of **Seamline**: the payload-opaque event model, the short hot window with a pinned active run, the commit and failure consistency model, the zero-gap subscription handoff, the concurrency hierarchy, and the W3C Server-Sent Events (SSE) wire protocol. The reasoning behind each decision, the database alignment contract and the roadmap live in [`DESIGN_V2.md`](DESIGN_V2.md).

---

## 1. Overview & Design Goals

An AI agent session produces a single ordered stream of heterogeneous events: user messages, text deltas, interleaved argument fragments of parallel tool calls, status events, and the run boundaries `run_started` / `run_finished`. Seamline does not interpret payloads; it orders, retains and fans out events.

Clients steer the worker of the active run through a second, run-scoped log of the same session: commands such as `cancel` and `steer` (§3.5).

Seamline is a **short hot window**, not a system of record: long-term history belongs to client-local storage or the application's own database, aligned through the `seamline_cursor` watermark (see [`DESIGN_V2.md` §2](DESIGN_V2.md)).

### Design Goals
- **One cursor for everything:** every event of a session gets the next `seq`; a client resumes from `<epoch>:<seq>` and receives exactly the events after it.
- **Payload opacity:** payloads (`json.RawMessage`) are validated as JSON and stored and delivered byte-for-byte; the broker never concatenates or re-encodes them.
- **No truncation of the active run:** between `run_started` and its terminal event nothing of the run is evicted, so a page load in the middle of a long run replays the whole run.
- **Explicit discontinuity:** a cursor that cannot be continued gaplessly receives a `cursor_reset`; history is never skipped silently.
- **One run at a time, fenced workers:** a second `run_started` is rejected, an optional `run_id` keeps a stale worker out of a newer run, and commands reach the worker of the active run on a resumable stream.
- **Bounded memory, idempotent retries, cross-session isolation:** byte quotas per event, per active run and per history; `idempotency_key` deduplication; slow consumers and slow storage on one session never block others.

---

## 2. Event Dataflow

```text
  Producer (AI Worker)                  Seamline Broker (sessionActor)                       Clients (EventSource / SDK)
 ┌──────────────────────┐            ┌─────────────────────────────────────────┐           ┌──────────────────────────────┐
 │ POST /events         │            │ 1. validate type / JSON / MaxEventBytes │           │ id: <epoch>:<seq>            │
 │ {type, run_id,       ├───────────►│ 2. idempotency_key lookup               ├──────────►│ data: {"seq":…,"type":…,     │
 │  payload,            │            │ 3. store.Append: run guard, run_id      │  every    │        "run_id":…,           │
 │  idempotency_key}    │            │    fence, next seq, run state, quota,   │  event    │        "payload":…}          │
 └──────────────────────┘            │    event + state in one commit          │           │                              │
                                     │ 4. mirror seq and run pin, fan out      │           │ Reconnect / F5:              │
          ╳ producer goes silent     ├─────────────────────────────────────────┤           │  [event: cursor_reset]       │
 ───────────────────────────────────►│ sweeper: run_failed {"reason":          ├──────────►│  retained window             │
                                     │          "idle_timeout"}                │           │  live events                 │
 ┌──────────────────────┐            ├─────────────────────────────────────────┤           ├──────────────────────────────┤
 │ GET /commands/stream │◄───────────┤ commands: store.AppendCommand checks    │◄──────────┤ POST /commands               │
 │ (same SSE frames)    │  active    │ the active run / run_id, own seq;       │           │ {type, run_id, payload,      │
 └──────────────────────┘  run's     │ dropped when the run ends               │           │  idempotency_key}            │
                           commands  └────────────────────┬────────────────────┘           └──────────────────────────────┘
                                                          ▼
              hotwindow (per session): epoch, two seq counters, state, active_run_start_seq, active_run_id, events, commands
       evicted history │ history (TTL, MaxHistoryBytes) │ latest finished run (TTL from its end) │ active run (pinned) + its commands
```

### Event Paths

| Event | Run state before | Run state after | Retention of this event |
| :--- | :--- | :--- | :--- |
| any non-run event | no run | no run | history |
| `run_started` | no run | running, `active_run_start_seq = seq`, `active_run_id = run_id` | pinned |
| `run_started` | running | rejected `409 active_run_exists`, nothing committed | — |
| event with a `run_id` | no run | rejected `409 no_active_run` | — |
| event with another `run_id` | running | rejected `409 run_mismatch` | — |
| any non-terminal event | running | running | pinned |
| `run_finished` / `run_failed` / `run_interrupted` | running | completed / failed / interrupted, pin = 0, commands dropped | becomes the latest finished run |
| terminal event | no run | unchanged | history |
| sweeper `run_failed {"reason":"idle_timeout"}` | running, silent for `ActiveRunIdleTimeout` | failed, pin = 0, commands dropped | latest finished run |

---

## 3. Domain Model & Session Lifecycle

### 3.1 Event and Session State
- `model.Event{Seq, Epoch, Type, RunID, Payload, CreatedAt}` is the only stored unit, in both logs of a session (events and commands). Storage stamps `RunID`: the run the event belongs to (empty outside runs and for a run started without `run_id`).
- Session states: `idle` (no run yet), `running` (an active run), `completed` / `failed` / `interrupted` (state of the last run). Events outside a run never change the state.

### 3.2 Session Stream Identity: Epoch & Seq
- **The epoch belongs to the session stream, not to the broker process.** `hotwindow` generates a random 12-hex epoch when it creates a stream (`EnsureStream`). `Broker.InstanceID()` (`/healthz` `instance_id`) only identifies the process.
- Storage owns the seq counters: `Append` gives the next event `LatestSeq + 1` and the stream's epoch; `AppendCommand` gives the next command `CommandLatestSeq + 1` in the same epoch.
- Retention evicts events but **never** resets the epoch or the seq counter; an evicted cursor is reported as `cursor_expired`.
- A stream is dropped only after `MetaTTL` without activity (publishes, subscriptions, and the sweeper's batched `Touch` of all live actors keep it alive). Recreating it yields a **new epoch** and seq restarts at 1. An in-memory restart gives every session a new epoch.

### 3.3 Limits

| Limit | Default | Enforced in | On overflow |
| :--- | :--- | :--- | :--- |
| `MaxEventBytes` (payload of one publish) | 256 KiB | `broker.validatePublishRequest`; body limit = `MaxEventBytes` + 16 KiB | `413 event_too_large` |
| `MaxActiveRunBytes` (retained bytes of the active run: its events and its commands) | 16 MiB | `hotwindow` `Append` / `AppendCommand` | `413 active_run_quota_exceeded`; terminal events and `cancel` exempt |
| `ActiveRunIdleTimeout` | 2m | sweeper `sealIdleRuns` | `run_failed {"reason":"idle_timeout"}` |
| `MaxHistoryBytes` (events outside the active run; `payload + type + run_id + 64B` each) | 8 MiB | `hotwindow` `stream.evict` | oldest history evicted; latest finished run and newest event kept. The window stays contiguous, so history published after the latest finished run is evicted by bytes only once that run expires (`HistoryTTL` from its end); until then retained history can exceed this limit |
| `HistoryTTL` | 15m | `Append` / `Sweep` | history evicted; the latest finished run counts from its end |
| `MetaTTL` | 24h | `MemoryStorage.Sweep` | stream dropped (new epoch on recreation) |
| `IdempotencyWindow` | 5m | `idemIndex` in each feed of the actor | key forgotten (also when the actor is evicted, see §3.4) |

### 3.4 Idempotent Retries
A publish or a command may carry `idempotency_key`. Within `IdempotencyWindow` a repeat returns the original `{epoch, seq, deduplicated: true}` and is not fanned out. The key is recorded only after the commit succeeds. Content is not compared. Events and commands have separate indexes, so producer and client keys never collide. The lookup runs before the run guard and fencing, so a retry of a committed `run_started` or command is deduplicated even though the run state has moved on since. The index lives in the session actor and idle eviction (§6.3) drops it, so keep `IdleSessionTTL` (default 30m) at least `IdempotencyWindow`; otherwise a retry that arrives after the actor was evicted is committed again.

### 3.5 Runs, Fencing & Commands
**Run guard.** At most one run is active per session. `Append` rejects `run_started` while a run is active with `ErrActiveRunExists` (`409 active_run_exists`), so the check, the seq and the run state are one commit. Run policies other than reject (`interrupt`, `enqueue`) are Phase 2b-2.

**Fencing.** `PublishRequest.run_id` is optional; `runState.admit` decides inside `Append`:

| Request | No active run | Active run `R` |
| :--- | :--- | :--- |
| `run_started` (any `run_id`) | opens the run, `active_run_id = run_id` (may be empty) | `409 active_run_exists` |
| other type, no `run_id` | committed as history | committed into `R` (unfenced) |
| other type with `run_id` | `409 no_active_run` | `run_id == R`: committed; otherwise `409 run_mismatch` |

Terminal types are fenced like any other event, so a cancelled or sealed worker that wakes up cannot end a newer run.

**Commands (submission queue).** A session has a second ordered log, written by `POST /v1/sessions/{id}/commands` (`Broker.Submit` → `Storage.AppendCommand`) and read by `GET /v1/sessions/{id}/commands/stream` (`Broker.SubscribeCommands`). A command is a `model.Event` with its own seq counter in the session epoch.
- **Target:** a command needs an active run (`409 no_active_run`); a `run_id`, when given, must name it (`409 run_mismatch`). Storage stamps the active run's id into `RunID`.
- **Run-scoped window:** the log holds exactly the active run's commands. Every run end (a terminal event or idle sealing) drops them and keeps the counter, so a fresh subscription replays every command of the current run (a `cancel` sent before the worker subscribed is not lost) and a new run's worker never sees old commands. `command_earliest_seq` / `command_latest_seq` in `SessionMeta` describe the window.
- **Quota:** commands count against `MaxActiveRunBytes` together with the run's events; `cancel` is exempt, like terminal events, so a run over its quota can still be cancelled.
- **Idle clock:** commands do not change `SessionMeta.UpdatedAt`, which the actor mirrors as the run idle clock, so commands never keep a silent run alive.
- **Vocabulary:** `type` is any non-empty string. `cancel` and `steer` are the standard types (`model.TypeCancel`, `model.TypeSteer`); only `cancel` has server-side meaning (the quota exemption). The worker decides what a command does (§7.5).

---

## 4. Commit & Failure Consistency Model

`Publish` and `Submit` run under `actor.mu`, serializing one session while sessions run in parallel.

### 4.1 Pre-Commit Immutability
Validation, `ctx.Err()` and the idempotency lookup change nothing. The actor (each feed's `head` and `idem`, `runStart`, `runActiveAt`) changes only after the commit succeeded. The run guard and fencing are part of the commit, not of validation: they read the run state that the same commit changes.

### 4.2 One Atomic Append
`store.Append(ctx, sessionID, model.Entry{Type, RunID, Payload})` checks the run guard and the fence (§3.5), assigns the next seq, the stream's epoch and the event's `CreatedAt` from the storage clock (the one clock behind event timestamps, retention and `MetaTTL`), stamps `RunID`, keeps a private copy of the payload, applies the run state machine (§2) and the active-run quota, then writes the event and the session state together (a run end also drops the run's commands), applies retention, and returns the stored event with the session meta. `store.AppendCommand` is the same kind of commit on the command log: target check, stamp, quota, append. The broker builds no commit of its own, so the state machine exists once, there is no second metadata write, and storage can never hold an event without its run bookkeeping; `Inspect`, `ListSessions` and `CreateSession` read storage directly. Stored events are immutable: `ReadAfter` and fan-out share them without copying.

### 4.3 Point of No Return
After a commit returns `nil`, `sessionActor.commitLocked` mirrors the feed's head seq, the run pin and `runActiveAt = SessionMeta.UpdatedAt` (the time of the session's latest event; commands leave it unchanged) and calls the feed's `fanOutLocked`; `publishLocked` then records the `idempotency_key` in the feed's index and returns success. Idle sealing (`sealIfIdleLocked`) uses the same `commitLocked` path on the event feed. An actor hydrated from storage takes `runActiveAt` from the same `SessionMeta.UpdatedAt`, so a run that was already silent keeps its idle deadline.

### 4.4 Failure Matrix

| Failure | Storage | Actor | Subscribers | Retry |
| :--- | :--- | :--- | :--- | :--- |
| validation / quota rejects | unchanged | unchanged | nothing | fix the request or end the run |
| run guard / fencing rejects (`409`) | unchanged | unchanged | nothing | none: another run owns the session, or this worker's run is over (a retry of a committed first attempt is deduplicated before the guard) |
| `Append` fails | unchanged | unchanged (seq not consumed, run pin unchanged, key not recorded) | nothing | commits normally with the same seq |
| `Append` succeeds, client times out | event committed | applied | event delivered | same `idempotency_key` → original seq, no duplicate |
| sealing `Append` fails | unchanged | run still active | nothing | sweeper retries next tick |

---

## 5. Catch-Up to Live Tailing Zero-Gap Proof Sketch

**Theorem:** for one log of a session (events or commands) with epoch $E$, a subscriber that is not evicted (slow consumer or insufficient state) receives (a) with no cursor: no `cursor_reset`, then every retained event and all later events exactly once and in order; (b) when its cursor is `<E>:S_0` with `EarliestSeq - 1 <= S_0 <= LatestSeq`: every event with seq $> S_0$ exactly once and in order; (c) otherwise: one `cursor_reset` followed by every retained event and all later events exactly once and in order.

1. **Linearization point:** `attach` inserts `sub` into the feed and captures the head cursor `(epoch, snapSeq = feed.head)` and `activeRunStartSeq` in one `actor.mu` critical section $T_{sub}$. `Publish`, `Submit` and sealing hold `actor.mu` across the commit and `fanOutLocked`, so every entry with seq $\le$ `snapSeq` is in storage and every later entry goes to `liveCh` in order.
2. **Cursor classification** (`subscriber.replay`): with nothing to replay (`caughtUp`: the cursor equals the snapshot head, or a fresh subscription to an empty stream) the pump skips storage: every later event arrives through `liveCh`, so a caught-up cursor never expires. Otherwise one atomic read of the feed's log (`ReadAfter` / `ReadCommandsAfter`, after `S_0` for a same-epoch cursor not ahead of the snapshot, else after 0) returns the entries and the window (`EarliestSeq` / `CommandEarliestSeq`), and `resetReason` classifies the cursor once against both: `epoch_mismatch`, then `cursor_ahead`, then `cursor_expired` (`S_0 + 1 < EarliestSeq`).
3. **Replay** (`replayEvents`) sends events up to `snapSeq` (later ones arrive through `liveCh`) and requires exactly the seqs `max(readFrom + 1, EarliestSeq) … snapSeq`: `S_0 + 1` onward for a resumable cursor, the start of the window after a reset or on a fresh subscription. A hole ends the subscription with `ErrInsufficientState`.
4. **Live:** every `liveCh` event has seq $>$ `snapSeq` because registration and fan-out share `actor.mu`, so `forward` relays them unfiltered. $\blacksquare$

For the command log the window is the active run's commands: a run end between `attach` and the read empties it, which classifies exactly like an eviction.

Because the active run is pinned, `EarliestSeq <= active_run_start_seq` holds whenever a run is active: a reset client that reloads committed history from its database still receives the whole unfinished run from Seamline.

---

## 6. Concurrency, Lock Hierarchy & Actor Pinning Model

### 6.1 Lock Order

```text
  Broker.mu (b.mu)
         │
         ▼
  sessionActor.mu (actor.mu)
         │
         ▼
  subscriber.errMu (sub.errMu)    MemoryStorage.mu (leaf inside Storage calls)
```

### 6.2 `b.mu` Rules
`b.mu` protects `b.closed` and `b.actors`; it is never held while blocking on `actor.mu` or doing storage I/O.
- **`acquireActor`:** cached lookup (`pinnedActor`) under `b.mu.RLock()` with atomic pinning; on a miss `store.EnsureStream` outside `b.mu`, then double-checked insertion (`registerActor`) under `b.mu.Lock()`.
- **`sealIdleRuns`:** snapshot the actors under `b.mu.RLock()` (no pins), release it, `TryLock` each actor.
- **`evictIdleActors`:** under `b.mu.Lock()`, skip pinned actors, probe others with `actor.evictable` (`actor.mu.TryLock()`), and return the IDs of the actors that stay; one batched `Touch(ctx, live...)` and `Sweep` then run outside `b.mu`.
- **`Inspect` / `ListSessions`:** read storage; `subscriberCount` (event subscribers) looks up the actor under `b.mu.RLock()` and locks it after releasing `b.mu`.

### 6.3 Pinning & Idle Eviction
API calls pin their actor and release it with `defer actor.unpin()` (which refreshes `lastActiveNano`). **The sweeper takes no pins and never refreshes `lastActiveNano`:** sealing works on a snapshot, and eviction runs after it in the same pass and never removes an actor with an active run. An actor is evicted iff, while `actor.mu` is held via `TryLock()`: no pins, no subscribers on either feed, **no active run** (the actor owns the run's idle timer), and idle longer than `IdleSessionTTL`. Evicting an actor only drops the broker-side cache (including its idempotency index, §3.4); the stream stays in storage.

### 6.4 Sweeper Pass (every `SweepInterval`)
1. `sealIdleRuns`: end runs silent for `ActiveRunIdleTimeout`.
2. `evictIdleActors`, which returns the live session IDs.
3. `Touch` the streams of all live actors in one call (subscribers may be attached), then `store.Sweep(ctx)` (history TTL, `MetaTTL`, on the storage clock).

---

## 7. SSE Wire Protocol Specification

`GET /v1/sessions/{id}/stream` (`Content-Type: text/event-stream`, `Cache-Control: no-cache`, `X-Accel-Buffering: no`); `GET /v1/sessions/{id}/commands/stream` speaks the identical protocol for the command log (§7.5). Every frame below is written by `sseWriter` (`internal/server/sse.go`); handlers map errors through one table in `internal/server/errors.go`.

### 7.1 Cursor Resolution
1. `Last-Event-ID: <epoch>:<seq>` (sent by `EventSource` on automatic reconnects).
2. `?after_seq=<epoch>:<seq>` (page load, database watermark, SDKs).
3. Default: fresh subscription (retained window, then live events; no reset).

Both are parsed by `model.ParseCursor`: an empty value or a bare `0` is a fresh subscription, and a cursor with a seq but no epoch cannot be validated and is answered with `cursor_reset` `epoch_mismatch`.

### 7.2 Frame Catalog

| Frame | Wire format | `id:` | Semantics |
| :--- | :--- | :---: | :--- |
| Connected | `: connected epoch=<session epoch>\n\n` | No | First bytes after `200 OK`. |
| Keepalive | `: keepalive\n\n` | No | Every `KeepaliveInterval` (default `15s`). |
| Event | `id: <epoch>:<seq>\ndata: {"seq":…,"epoch":…,"type":…,"run_id":…,"payload":…,"created_at":…}\n\n` (`run_id` and `payload` omitted when empty) | **Yes** | Every business event. No `event:` line: `EventSource` dispatches it as `message`, so producer types never collide with control frame names. |
| Cursor reset | `event: cursor_reset\ndata: {"reason":…,"requested_epoch":…,"requested_seq":…,"current_epoch":…,"earliest_seq":…,"latest_seq":…,"active_run_start_seq":…}\n\n` | No | At most once, first frame only; `reason` is `epoch_mismatch`, `cursor_expired` or `cursor_ahead`. The window and live events follow on the same connection. |
| Stream error | `event: stream_error\ndata: {"error":"slow_subscriber"}\n\n` or `{"error":"insufficient_state"}` | No | Sent right before the server closes the stream. Never named `error`. |

### 7.3 Reference Client
1. Event: if `seq` is the next one, apply it to the client's own model (for example append `assistant_delta` text to the current run bubble, group `tool_call_delta` by `call_id`) and remember `<epoch>:<seq>` as the cursor (native `EventSource` does this automatically).
2. `cursor_reset`: keep the connection and buffer the following events, reload committed history from the application's database (with its `seamline_cursor`), drop buffered events with `seq <=` that watermark in the same epoch, and apply the rest ([`DESIGN_V2.md` §2–§3](DESIGN_V2.md)).
3. `stream_error`: native `EventSource` clients must **not** call `es.close()`; the browser reconnects with `Last-Event-ID`. A new `EventSource` passes `?after_seq=<epoch>:<seq>`.

### 7.4 HTTP Status Codes
Errors are `{"error": "...", "code": "..."}`.

| Status | `code` | Cause |
| :--- | :--- | :--- |
| `400` | `invalid_request` | empty `type` (events and commands), invalid JSON, malformed cursor, `POST /v1/sessions` body over 1 MiB |
| `404` | `not_found` | unknown session on `GET /v1/sessions/{id}` |
| `413` | `event_too_large` | payload over `MaxEventBytes` or publish body over the request limit |
| `409` | `active_run_exists` | `run_started` while a run is active (not deduplicated by `idempotency_key`) |
| `409` | `no_active_run` | event with `run_id`, or any command, while no run is active |
| `409` | `run_mismatch` | `run_id` is not the active run |
| `413` | `active_run_quota_exceeded` | active run (events and commands) over `MaxActiveRunBytes`; never for terminal events or `cancel` |
| `500` | `internal_error` | unexpected storage error |
| `503` | `broker_closed` | broker shutting down |

A request whose client is gone (`context.Canceled`) gets no response.

### 7.5 Command Stream & Reference Worker
`POST /v1/sessions/{id}/commands` takes the publish body `{"type","run_id","payload","idempotency_key"}` with the same limits and answers `{"epoch","seq","deduplicated"}`, where `seq` is the command seq. `GET /v1/sessions/{id}/commands/stream` sends the frames of §7.2 for commands: `id: <epoch>:<seq>` with command seqs, `cursor_reset` (its `earliest_seq` / `latest_seq` are command seqs, `active_run_start_seq` keeps its event-log meaning with `0` for "the run is over"), `stream_error` and keepalives. A fresh subscription replays every command of the active run. Command and event cursors share the epoch, not the seq space.

Reference worker (`cmd/simworker`):
1. Publish `run_started` with a `run_id`; `409 active_run_exists` means another run owns the session. Every later publish carries the `run_id`; any `409` (`no_active_run` / `run_mismatch`) means the worker is fenced: it stops without a terminal event.
2. Open the command stream without a cursor (it replays commands sent before the worker connected), keep the last `<epoch>:<seq>`, reconnect with `Last-Event-ID`, and skip commands already seen and commands of other runs.
3. `cancel`: stop at once (context cancellation) and publish `run_interrupted {"reason":"cancelled"}`. `steer`: publish it as a `user_message` (`{"role":"user","content":…,"steer":true}`) at the next round boundary and keep streaming the same run.

---

## 8. Evolution

- **Phase 2b-1 (implemented):** run guard (reject), `run_id` fencing and the run-scoped command log with its stream (§3.5, §7.5).
- **Phase 2b-2 — Stateful Agent Session Control Plane:** `interrupt` / `enqueue` run policies (one policy field read in `runState.admit`), idempotent `WaitingApproval` gate (an `approval_resolved` command checked by CAS inside `AppendCommand`), worker heartbeat leases (a lease expiry reuses the sealing path with `worker_lost`, which also drops the run's commands).
- **Phase 3 — `RedisStorage`:** the `hotwindow.Storage` interface is shaped for Redis; storage owns the clock (`TIME` inside the script), so instances never stamp events with skewed local clocks:
  ```text
  EnsureStream  HSETNX meta e <epoch>; HGETALL meta; EXPIRE meta <MetaTTL>
  Append        one Lua script: TIME, run guard + run_id fence, next seq, stamp run_id, run state machine,
                active-run quota (events + commands), XADD <seq>-0, HSET seq/pin/run_id/state/last-run,
                on a run end DEL cmd (the counter stays in meta), XTRIM MINID <first evictable seq>, EXPIRE
  AppendCommand one Lua script: TIME, HGET pin/run_id → no_active_run / run_mismatch, quota (cancel exempt),
                HINCRBY cmd_seq, XADD cmd <seq>-0, EXPIRE
  ReadAfter     MULTI: XRANGE (<after>-0 + ; HGETALL meta   (ReadCommandsAfter: the same on the cmd key)
  Touch         one pipeline of EXPIRE for all given sessions
  Sweep         no-op (Redis expires keys; trimming happens inside Append)
  List          SCAN + HGETALL
  ```
  The idempotency indexes and run idle timers live in the owning broker instance, and fan-out of both logs is in-process, so multi-instance deployments need session affinity, or moving them into Redis (keys, plus one PubSub channel per log).
