# Seamline Architecture Specification

**架构设计规范 · Resumable AI Stream Broker · Pure Event Cursor + Pinned-Run Hot Window**

This document specifies the implemented data plane of **Seamline**: the payload-opaque event model, the short hot window with a pinned active run, the commit and failure consistency model, the zero-gap subscription handoff, the concurrency hierarchy, and the W3C Server-Sent Events (SSE) wire protocol. The reasoning behind each decision, the database alignment contract and the roadmap live in [`DESIGN_V2.md`](DESIGN_V2.md).

---

## 1. Overview & Design Goals

An AI agent session produces a single ordered stream of heterogeneous events: user messages, text deltas, interleaved argument fragments of parallel tool calls, status events, and the run boundaries `run_started` / `run_finished`. Seamline does not interpret payloads; it orders, retains and fans out events.

Clients steer the worker of the active run through a second, run-scoped log of the same session: commands such as `cancel`, `steer` and `approval_resolved` (§3.5). A worker that heartbeats holds a lease on its run, so it can wait for a human for as long as it is alive.

Seamline is a **short hot window**, not a system of record: long-term history belongs to client-local storage or the application's own database, aligned through the `seamline_cursor` watermark (see [`DESIGN_V2.md` §2](DESIGN_V2.md)).

### Design Goals
- **One cursor for everything:** every event of a session gets the next `seq`; a client resumes from `<epoch>:<seq>` and receives exactly the events after it.
- **Payload opacity:** payloads (`json.RawMessage`) are validated as JSON and stored and delivered byte-for-byte; the broker never concatenates or re-encodes them.
- **No truncation of the active run:** between `run_started` and its terminal event nothing of the run is evicted, so a page load in the middle of a long run replays the whole run.
- **Explicit discontinuity:** a cursor that cannot be continued gaplessly receives a `cursor_reset`; history is never skipped silently.
- **One run at a time, fenced workers:** a second `run_started` is rejected, queued or preempts the active run, as its `run_policy` says; an optional `run_id` keeps a stale worker out of a newer run, and commands reach the worker of the active run on a resumable stream.
- **Atomic approvals, live workers:** each `interrupt_id` is resolved exactly once, whatever the number of tabs; a leased run lives as long as its worker heartbeats and is sealed soon after it stops.
- **Bounded memory, idempotent retries, cross-session isolation:** byte quotas per event, per active run and per history; `idempotency_key` deduplication; slow consumers and slow storage on one session never block others.

---

## 2. Event Dataflow

```text
  Producer (AI Worker)                  Seamline Broker (sessionActor)                       Clients (EventSource / SDK)
 ┌──────────────────────┐            ┌─────────────────────────────────────────┐           ┌──────────────────────────────┐
 │ POST /events         │            │ 1. validate type / JSON / MaxEventBytes │           │ id: <epoch>:<seq>            │
 │ {type, run_id,       ├───────────►│ 2. idempotency_key lookup               ├──────────►│ data: {"seq":…,"type":…,     │
 │  interrupt_id, …}    │            │ 3. store.Append: run guard, run_id      │  every    │        "run_id":…,           │
 │ POST /heartbeat      │            │    fence, next seq, run state, quota,   │  event    │        "payload":…}          │
 └──────────────────────┘            │    event + state in one commit          │           │                              │
                                     │ 4. mirror SessionMeta, fan out          │           │ Reconnect / F5:              │
   ╳ producer silent / lease lost    ├─────────────────────────────────────────┤           │  [event: cursor_reset]       │
 ───────────────────────────────────►│ sweeper: run_failed {"reason":          ├──────────►│  retained window             │
                                     │   "idle_timeout" | "worker_lost"}       │           │  live events                 │
 ┌──────────────────────┐            ├─────────────────────────────────────────┤           ├──────────────────────────────┤
 │ GET /commands/stream │◄───────────┤ commands: store.AppendCommand checks    │◄──────────┤ POST /commands               │
 │ (same SSE frames)    │  active    │ the run, run_id, pending interrupt_id;  │           │ {type, run_id, interrupt_id, │
 └──────────────────────┘  run's     │ own seq; dropped when the run ends      │           │  payload, idempotency_key}   │
                           commands  └────────────────────┬────────────────────┘           └──────────────────────────────┘
                                                          ▼
              hotwindow (per session): epoch, two seq counters, state, active_run_start_seq, active_run_id, pending approvals, lease, events, commands
       evicted history │ history (TTL, MaxHistoryBytes) │ latest finished run (TTL from its end) │ active run (pinned) + its commands
```

### Event Paths

| Event | Run state before | Run state after | Retention of this event |
| :--- | :--- | :--- | :--- |
| any non-run event | no run | no run | history |
| `run_started` | no run | running, `active_run_start_seq = seq`, `active_run_id = run_id` | pinned |
| `run_started` (`run_policy` `reject`, the default) | running | rejected `409 active_run_exists`, nothing committed | — |
| `run_started` (`run_policy` `interrupt`) | running, fenced by another `run_id` | one commit: `run_interrupted {"reason":"preempted"}` ends the old run (as any run end), then the new run opens | old run: latest finished run; new run: pinned |
| `run_started` (`run_policy` `enqueue`) | running | the call waits; the commit that ends the run opens it at the next seq | pinned |
| event with a `run_id` | no run | rejected `409 no_active_run` | — |
| event with another `run_id` | running | rejected `409 run_mismatch` | — |
| any non-terminal event | running | running | pinned |
| `approval_requested` with `interrupt_id` | running | `waiting_approval`, `interrupt_id` pending (a pending one stays pending) | pinned |
| command `approval_resolved` for a pending `interrupt_id` | `waiting_approval` | `interrupt_id` released; `running` once none is pending | command log |
| command `approval_resolved` for any other `interrupt_id` | running | rejected `409 approval_not_pending`, nothing committed | — |
| `POST /heartbeat` with the active `run_id` | running | leased until now + TTL; no seq, no fan-out | — |
| `run_finished` / `run_failed` / `run_interrupted` | running | completed / failed / interrupted, pin = 0; commands, pending approvals and lease dropped | becomes the latest finished run |
| terminal event | no run | unchanged | history |
| sweeper `run_failed {"reason":"idle_timeout"}` | running without a lease, silent for `ActiveRunIdleTimeout` | failed, as any run end | latest finished run |
| sweeper `run_failed {"reason":"worker_lost"}` | leased, lease expired | failed, as any run end | latest finished run |

"running" in this table means an active run, whose state is `running` or `waiting_approval`.

---

## 3. Domain Model & Session Lifecycle

### 3.1 Event and Session State
- `model.Event{Seq, Epoch, Type, RunID, InterruptID, Payload, CreatedAt}` is the only stored unit, in both logs of a session (events and commands). Storage stamps `RunID`: the run the event belongs to (empty outside runs and for a run started without `run_id`). `InterruptID` is envelope metadata like `RunID`, so approvals never require reading the payload.
- Session states: `idle` (no run yet), `running` (an active run), `waiting_approval` (an active run with at least one pending `interrupt_id`, derived from the pending set), `completed` / `failed` / `interrupted` (state of the last run). Events outside a run never change the state; `active_run_start_seq != 0` is the test for an active run.

### 3.2 Session Stream Identity: Epoch & Seq
- **The epoch belongs to the session stream, not to the broker process.** `hotwindow` generates a random 12-hex epoch when it creates a stream (`EnsureStream`). `Broker.InstanceID()` (`/healthz` `instance_id`) only identifies the process.
- Storage owns the seq counters: `Append` gives the next event `LatestSeq + 1` and the stream's epoch; `AppendCommand` gives the next command `CommandLatestSeq + 1` in the same epoch.
- Retention evicts events but **never** resets the epoch or the seq counter; an evicted cursor is reported as `cursor_expired`.
- A stream is dropped only after `MetaTTL` without activity (publishes, subscriptions, and the sweeper's batched `Touch` of all live actors keep it alive). Recreating it yields a **new epoch** and seq restarts at 1. An in-memory restart gives every session a new epoch.

### 3.3 Limits

| Limit | Default | Enforced in | On overflow |
| :--- | :--- | :--- | :--- |
| `MaxEventBytes` (payload of one publish) | 256 KiB | `broker.validatePublishRequest`; body limit = `MaxEventBytes` + 16 KiB | `413 event_too_large` |
| `MaxActiveRunBytes` (retained bytes of the active run: its events and its commands) | 16 MiB | `hotwindow` `Append` / `AppendCommand` | `413 active_run_quota_exceeded`; terminal events, `cancel` and `approval_resolved` exempt |
| `ActiveRunIdleTimeout` (runs without a lease) | 2m | sweeper `sealExpiredRuns`, every `min(SweepInterval, 1s)` | `run_failed {"reason":"idle_timeout"}` |
| `LeaseTTL` (default TTL of a heartbeat; every TTL is capped at `ActiveRunIdleTimeout`) | 30s | `Broker.Heartbeat`; sweeper `sealExpiredRuns` | `run_failed {"reason":"worker_lost"}` |
| `MaxHistoryBytes` (events outside the active run; `payload + type + run_id + interrupt_id + 64B` each) | 8 MiB | `hotwindow` `stream.evict` | oldest history evicted; latest finished run and newest event kept. The window stays contiguous, so history published after the latest finished run is evicted by bytes only once that run expires (`HistoryTTL` from its end); until then retained history can exceed this limit |
| `HistoryTTL` | 15m | `Append` / `Sweep` | history evicted; the latest finished run counts from its end |
| `MetaTTL` | 24h | `MemoryStorage.Sweep` | stream dropped (new epoch on recreation) |
| `IdempotencyWindow` | 5m | `idemIndex` in each feed of the actor | key forgotten (also when the actor is evicted, see §3.4) |

### 3.4 Idempotent Retries
A publish or a command may carry `idempotency_key`. Within `IdempotencyWindow` a repeat returns the original `{epoch, seq, deduplicated: true}` and is not fanned out. The key is recorded only after the commit succeeds. Content is not compared. Events and commands have separate indexes, so producer and client keys never collide. The lookup runs before the run guard and fencing, so a retry of a committed `run_started` or command is deduplicated even though the run state has moved on since. The index lives in the session actor and idle eviction (§6.3) drops it, so keep `IdleSessionTTL` (default 30m) at least `IdempotencyWindow`; otherwise a retry that arrives after the actor was evicted is committed again.

### 3.5 Runs, Fencing & Commands
**Run guard and run policies.** At most one run is active per session. `PublishRequest.run_policy` (valid only on `run_started`, never on a command: `400` otherwise) decides what a `run_started` does while a run `R` is active; without an active run every policy simply opens the run, and a `run_started` naming `R`'s own `run_id` is always `409 active_run_exists`. `interrupt` and `enqueue` need a `run_id` (`400`).

| `run_policy` | `R` has a `run_id` | `R` has none |
| :--- | :--- | :--- |
| `reject` or empty | `409 active_run_exists` | `409 active_run_exists` |
| `interrupt` | one `Append` commits `run_interrupted {"reason":"preempted"}` (stamped with `R`'s id) and the new `run_started`; the response carries the `run_started` seq | `409 run_not_interruptible` |
| `enqueue` | the call waits in the actor's FIFO queue, then answers like any `run_started` | same |

- **`interrupt` is one commit.** `runState.admit` reads the policy, so the guard, both seqs and both run transitions are one storage commit. `stream.preempt` checks the new run's quota first (a run end cannot be undone), then applies the ordinary run end and run start: `R`'s commands, pending approvals, lease and quota go exactly as at any run end, and `R` becomes the latest finished run. `Append` returns both events and `commitLocked` fans them out in order. `R` must carry a `run_id`, or its worker's events without one would land in the new run. The preempted worker is fenced: its next publish or heartbeat gets `409 run_mismatch`, so a silent leased worker learns within a third of its lease TTL.
- **`enqueue` waits in the actor.** Storage refuses the start as for `reject`; the broker then queues the call (`enqueueLocked`) and blocks it, still pinned, until its turn, its caller leaving, or shutdown (`503 broker_closed`). Every commit that leaves no active run (a terminal event, idle or lease sealing) ends with `startQueuedLocked`: inside the same `actor.mu` section it starts waiters in FIFO order through `publishLocked` with each waiter's own context until one opens a run, so that `run_started` takes the seq right after the run end and no other start can slip in between (while the queue is non-empty a run is active). Each start first checks that the broker is still open (`ErrBrokerClosed` otherwise, so no run starts once `Close` has begun) and that the waiter's context is alive; a waiter whose start fails (for example `413 active_run_quota_exceeded`) gets that error and the next waiter is tried at once. An `interrupt` ends and opens a run in one commit and never hands off: queued runs keep waiting behind the interrupting run.
- **Duplicates in the queue.** A queued `run_started` with the `run_id` of a waiter already queued is `409 active_run_exists`, unless both carry the same non-empty `idempotency_key`: then it is a retry (for example after a proxy gave up on a half-open connection) and takes over the first attempt's slot; the first attempt is answered `409 active_run_exists`, so a client still on that connection gets a real reply. The hand-off runs the idempotency lookup again, so a waiter whose key already committed is deduplicated instead of started twice.
- **Caller liveness.** A waiter lives as long as its request context. `decodeJSON` reads every body to EOF, which starts `net/http`'s background read, so a client that hangs up cancels the context and leaves the queue at once (a half-open connection only once TCP keepalive notices it). The server sets no `WriteTimeout`; a client or proxy timeout shorter than the wait drops the call from the queue.

**Fencing.** `PublishRequest.run_id` is optional; `runState.admit` decides inside `Append`:

| Request | No active run | Active run `R` |
| :--- | :--- | :--- |
| `run_started` (any `run_id`) | opens the run, `active_run_id = run_id` (may be empty) | per `run_policy` (above) |
| other type, no `run_id` | committed as history | committed into `R` (unfenced) |
| other type with `run_id` | `409 no_active_run` | `run_id == R`: committed; otherwise `409 run_mismatch` |

Terminal types are fenced like any other event, so a cancelled or sealed worker that wakes up cannot end a newer run.

**Commands (submission queue).** A session has a second ordered log, written by `POST /v1/sessions/{id}/commands` (`Broker.Submit` → `Storage.AppendCommand`) and read by `GET /v1/sessions/{id}/commands/stream` (`Broker.SubscribeCommands`). A command is a `model.Event` with its own seq counter in the session epoch.
- **Target:** a command needs an active run (`409 no_active_run`); a `run_id`, when given, must name it (`409 run_mismatch`). Storage stamps the active run's id into `RunID`.
- **Run-scoped window:** the log holds exactly the active run's commands. Every run end (a terminal event or idle sealing) drops them and keeps the counter, so a fresh subscription replays every command of the current run (a `cancel` sent before the worker subscribed is not lost) and a new run's worker never sees old commands. `command_earliest_seq` / `command_latest_seq` in `SessionMeta` describe the window.
- **Quota:** commands count against `MaxActiveRunBytes` together with the run's events; `cancel` and `approval_resolved` are exempt, like terminal events, so a run over its quota can still be cancelled and its gates resolved. The `approval_resolved` exemption is bounded: each exempt commit releases one pending `interrupt_id`, and each of those came with a quota-checked `approval_requested`.
- **Idle clock:** commands do not change `SessionMeta.UpdatedAt`, the run idle clock, so commands never keep a silent run alive.
- **Vocabulary:** `type` is any non-empty string. `cancel`, `steer` and `approval_resolved` are the standard types; the server gives meaning only to `cancel` (the quota exemption) and `approval_resolved` (the gate below). The worker decides what a command does (§7.5).

**Approval gate.** An `approval_requested` event with an `interrupt_id` (required, `400` without it) adds the id to the active run's pending set, inside the same `Append` commit; requesting a pending id again changes nothing, and outside a run the event is plain history. Several gates can be pending at once (one per parallel tool call); `SessionMeta.State` is `waiting_approval` while any is, and `pending_interrupt_ids` lists them in request order. An `approval_resolved` command (`interrupt_id` required) is a compare-and-swap in `AppendCommand`: after the target check it commits only if its `interrupt_id` is pending and releases it in the same commit; otherwise `ErrApprovalNotPending` (`409 approval_not_pending`) and nothing is committed. The idempotency lookup runs first, so a retry with the key of the winning click is deduplicated, while a second tab with its own key gets `409`. Clients therefore use one key per click, never the `interrupt_id` itself, and send the `run_id` so a stale tab cannot resolve a newer run's gate with a recurring id such as `call_1`. The resolution stays on the command log; the worker publishes what it does next. Every run end clears the pending set, so a late resolution gets `no_active_run`.

**Worker lease.** `POST /v1/sessions/{id}/heartbeat` (`Broker.Heartbeat` → `Storage.RenewLease`) leases the active run named by `run_id` (required: an unfenced heartbeat of a stale worker would keep a newer run alive) for `lease_ttl_ms`, or `LeaseTTL` when it is `0`, capped at `ActiveRunIdleTimeout` so opting in can only make crash detection faster. It runs the run target check (`no_active_run` / `run_mismatch` tell the worker it is fenced), consumes no seq, fans out nothing and leaves `UpdatedAt` alone; a repeat just renews again, so it needs no idempotency key. Every event that names the leased run's `run_id` renews the lease too; events without `run_id` and commands do not, because only the lease holder proves it is alive. A leased run is never sealed by the idle timeout, only when its lease expires (`worker_lost`); `waiting_approval` changes neither deadline, so a worker that waits for a human must heartbeat. Every run end drops the lease.

---

## 4. Commit & Failure Consistency Model

`Publish` and `Submit` run under `actor.mu`, serializing one session while sessions run in parallel; an enqueued `run_started` releases it while it waits.

### 4.1 Pre-Commit Immutability
Validation, `ctx.Err()` and the idempotency lookup change nothing. The actor (its `meta` mirror and each feed's `idem`) changes only after the commit succeeded. The run guard and fencing are part of the commit, not of validation: they read the run state that the same commit changes.

### 4.2 One Atomic Append
`store.Append(ctx, sessionID, model.Entry{Type, RunID, InterruptID, RunPolicy, Payload})` checks the run guard and the fence (§3.5), assigns the next seq, the stream's epoch and the event's `CreatedAt` from the storage clock (the one clock behind event timestamps, retention and `MetaTTL`), stamps `RunID`, keeps a private copy of the payload, applies the run state machine (§2) and the active-run quota, then writes the event and the session state together (a run end also drops the run's commands), applies retention, and returns the stored events in seq order (two for an `interrupt`: the preempted run's end and the new start) with the session meta. `store.AppendCommand` is the same kind of commit on the command log, returning its one event: target check, the approval CAS, stamp, quota, append and release. `store.RenewLease` is a commit of the lease alone: target check, then the new deadline. The broker builds no commit of its own, so the state machine exists once, there is no second metadata write, and storage can never hold an event without its run bookkeeping; `Inspect`, `ListSessions` and `CreateSession` read storage directly. Stored events are immutable: `ReadAfter` and fan-out share them without copying.

### 4.3 Point of No Return
After a commit returns `nil`, `sessionActor.commitLocked` replaces the actor's `meta` with the `SessionMeta` the commit returned (feed heads via `feed.latest`, the run pin, `UpdatedAt` as the idle clock, the lease) calls the feed's `fanOutLocked` for each event in seq order, and then `startQueuedLocked` (§3.5), which is a no-op unless the commit left no active run and calls are queued; `publishLocked` then records the `idempotency_key` in the feed's index and returns success. A hand-off is itself a `publishLocked`, so a started waiter's key is recorded like any other. `Heartbeat` runs `RenewLease` under the same `actor.mu` and replaces `meta` without a fan-out, so a renewal can never fall between the sealer's decision and its commit. Sealing (`sealIfExpiredLocked`) uses the same `commitLocked` path on the event feed: a run with a lease is sealed with `worker_lost` once `Lease.ExpiresAt` has passed, any other active run with `idle_timeout` once `UpdatedAt + ActiveRunIdleTimeout` has. An actor hydrated from storage starts from the same `SessionMeta`, so a run that was already silent keeps its idle deadline and a leased run its lease.

### 4.4 Failure Matrix

| Failure | Storage | Actor | Subscribers | Retry |
| :--- | :--- | :--- | :--- | :--- |
| validation / quota rejects | unchanged | unchanged | nothing | fix the request or end the run |
| approval CAS rejects (`409 approval_not_pending`) | unchanged | unchanged | nothing | none: another click resolved the gate (read it from the command stream) or the gate never existed |
| run guard / fencing rejects (`409`) | unchanged | unchanged | nothing | none: another run owns the session (`run_not_interruptible`: end it with `cancel` or wait), or this worker's run is over (a retry of a committed first attempt is deduplicated before the guard) |
| enqueued caller leaves before its turn | unchanged | waiter removed | nothing | enqueue again (at the back), or retry with the same key while the first attempt is still queued (keeps its slot) |
| hand-off `Append` fails | unchanged | waiter answered with the error, the next waiter is tried | nothing | retry with the same key |
| `Append` fails | unchanged | unchanged (seq not consumed, run pin unchanged, key not recorded) | nothing | commits normally with the same seq |
| `Append` succeeds, client times out (also an enqueued caller that leaves after its run started) | event committed | applied | event delivered | same `idempotency_key` → original seq, no duplicate; an orphaned run is sealed by the idle timeout |
| sealing `Append` fails | unchanged | run still active | nothing | sweeper retries next tick |
| worker partitioned or crashed while leased | lease runs out | sealed | `run_failed {"reason":"worker_lost"}` | none: the worker's next heartbeat or fenced publish gets `409` and it stops without a terminal event |

---

## 5. Catch-Up to Live Tailing Zero-Gap Proof Sketch

**Theorem:** for one log of a session (events or commands) with epoch $E$, a subscriber that is not evicted (slow consumer or insufficient state) receives (a) with no cursor: no `cursor_reset`, then every retained event and all later events exactly once and in order; (b) when its cursor is `<E>:S_0` with `EarliestSeq - 1 <= S_0 <= LatestSeq`: every event with seq $> S_0$ exactly once and in order; (c) otherwise: one `cursor_reset` followed by every retained event and all later events exactly once and in order.

1. **Linearization point:** `attach` inserts `sub` into the feed and captures the head cursor `(epoch, snapSeq = feed.latest(meta))` and `activeRunStartSeq` from the actor's `meta` in one `actor.mu` critical section $T_{sub}$. `Publish`, `Submit` and sealing hold `actor.mu` across the commit and `fanOutLocked`, so every entry with seq $\le$ `snapSeq` is in storage and every later entry goes to `liveCh` in order.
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
- **`sealExpiredRuns`:** snapshot the actors under `b.mu.RLock()` (no pins), release it, `TryLock` each actor.
- **`evictIdleActors`:** under `b.mu.Lock()`, skip pinned actors, probe others with `actor.evictable` (`actor.mu.TryLock()`), and return the IDs of the actors that stay; one batched `Touch(ctx, live...)` and `Sweep` then run outside `b.mu`.
- **`Inspect` / `ListSessions`:** read storage; `subscriberCount` (event subscribers) looks up the actor under `b.mu.RLock()` and locks it after releasing `b.mu`.

### 6.3 Pinning & Idle Eviction
API calls pin their actor and release it with `defer actor.unpin()` (which refreshes `lastActiveNano`); an enqueued `run_started` holds its pin while it waits. **The sweeper takes no pins and never refreshes `lastActiveNano`:** sealing works on a snapshot, and eviction runs on the same goroutine, never concurrently with it, and never removes an actor with an active run. An actor is evicted iff, while `actor.mu` is held via `TryLock()`: no pins, no subscribers on either feed, **no active run** (the actor owns the run's idle timer), and idle longer than `IdleSessionTTL`. Evicting an actor only drops the broker-side cache (including its idempotency index, §3.4); the stream stays in storage.

### 6.4 Sweeper Passes
One goroutine (`sweepLoop`) runs two tickers:
1. Every `min(SweepInterval, 1s)`: `sealExpiredRuns` ends runs whose lease expired or, without a lease, that were silent for `ActiveRunIdleTimeout`. The short tick keeps `worker_lost` within the lease TTL + 1s.
2. Every `SweepInterval`: `evictIdleActors`, which returns the live session IDs; `Touch` the streams of all live actors in one call (subscribers may be attached), then `store.Sweep(ctx)` (history TTL, `MetaTTL`, on the storage clock).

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
| Event | `id: <epoch>:<seq>\ndata: {"seq":…,"epoch":…,"type":…,"run_id":…,"interrupt_id":…,"payload":…,"created_at":…}\n\n` (`run_id`, `interrupt_id` and `payload` omitted when empty) | **Yes** | Every business event. No `event:` line: `EventSource` dispatches it as `message`, so producer types never collide with control frame names. |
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
| `400` | `invalid_request` | empty `type` (events and commands), an unknown `run_policy`, a `run_policy` on another type or on a command, `interrupt` / `enqueue` without `run_id`, `approval_requested` / `approval_resolved` without `interrupt_id`, a heartbeat without `run_id` or with `lease_ttl_ms < 0`, invalid JSON (also trailing data after the JSON value), malformed cursor, `POST /v1/sessions` body over 1 MiB |
| `404` | `not_found` | unknown session on `GET /v1/sessions/{id}` |
| `413` | `event_too_large` | payload over `MaxEventBytes` or publish body over the request limit |
| `409` | `active_run_exists` | `run_started` while a run is active under `reject`, or naming the active or an already queued `run_id`, or a queued attempt superseded by its retry (not deduplicated by `idempotency_key`) |
| `409` | `run_not_interruptible` | `interrupt` while the active run has no `run_id` |
| `409` | `no_active_run` | event with `run_id`, any command, or a heartbeat while no run is active |
| `409` | `run_mismatch` | `run_id` is not the active run |
| `409` | `approval_not_pending` | `approval_resolved` whose `interrupt_id` is not pending in the active run (already resolved with another key, or never requested) |
| `413` | `active_run_quota_exceeded` | active run (events and commands) over `MaxActiveRunBytes`; never for terminal events, `cancel` or `approval_resolved` |
| `500` | `internal_error` | unexpected storage error |
| `503` | `broker_closed` | broker shutting down (also answers queued `enqueue` calls) |

Only a request whose own context is cancelled (its client is gone) gets no response; any other error, even one wrapping `context.Canceled`, is answered with its status and body, so a live request never ends in an empty `200`.

### 7.5 Command Stream, Heartbeat & Reference Worker
`POST /v1/sessions/{id}/commands` takes the publish body without `run_policy`, `{"type","run_id","interrupt_id","payload","idempotency_key"}`, with the same limits and answers `{"epoch","seq","deduplicated"}`, where `seq` is the command seq. `GET /v1/sessions/{id}/commands/stream` sends the frames of §7.2 for commands: `id: <epoch>:<seq>` with command seqs, `cursor_reset` (its `earliest_seq` / `latest_seq` are command seqs, `active_run_start_seq` keeps its event-log meaning with `0` for "the run is over"), `stream_error` and keepalives. A fresh subscription replays every command of the active run. Command and event cursors share the epoch, not the seq space.

`POST /v1/sessions/{id}/heartbeat` takes `{"run_id","lease_ttl_ms"}` (body limit 16 KiB) and answers `200 {"ttl_ms","expires_at"}`, the lease in effect after the TTL default and cap; `GET /v1/sessions/{id}` shows the same object as `meta.lease`, next to `meta.pending_interrupt_ids`. A heartbeat writes no frame to either stream.

Reference worker (`cmd/simworker`):
1. Publish `run_started` with a `run_id` and the `--run-policy`: under `reject` a `409 active_run_exists` means another run owns the session, `interrupt` preempts it, and under `enqueue` the call (sent without a client timeout) returns once the active run has ended. Every later publish carries the `run_id`; any `409` (`no_active_run` / `run_mismatch`) means the worker is fenced: it stops without a terminal event.
2. Heartbeat from the run's context every third of the returned `ttl_ms`; a `409` fences the worker like a publish, other errors are retried on the next beat.
3. Open the command stream without a cursor (it replays commands sent before the worker connected), keep the last `<epoch>:<seq>`, reconnect with `Last-Event-ID`, and skip commands already seen and commands of other runs.
4. `cancel`: stop at once (context cancellation) and publish `run_interrupted {"reason":"cancelled"}`. `steer`: publish it as a `user_message` (`{"role":"user","content":…,"steer":true}`) at the next round boundary and keep streaming the same run.
5. With `--approval`: after streaming, publish one `approval_requested` per tool call (`interrupt_id = call_N`, payload `{"call_id","name","args"}`), wait until each has an `approval_resolved` (`{"decision":"approve"|"deny"}`, anything else counts as deny), publish a `tool_result {"call_id","decision"}` per resolution in arrival order, then `run_finished`.

---

## 8. Evolution

- **Phase 2b-1 (implemented):** run guard (reject), `run_id` fencing and the run-scoped command log with its stream (§3.5, §7.5).
- **Phase 2b-2 (implemented):** approval gates by `interrupt_id` (CAS inside `AppendCommand`) and worker heartbeat leases sealed with `worker_lost` (§3.5, §7.5).
- **Phase 2b-3 (implemented):** `run_policy` `reject` / `interrupt` / `enqueue` (§3.5): `interrupt` is a two-event `Append` read in `runState.admit`, `enqueue` a FIFO queue in the session actor handed off inside the run-ending critical section; a silent, preempted worker learns of it from its next heartbeat's `409`.
- **Phase 3 — `RedisStorage`:** the `hotwindow.Storage` interface is shaped for Redis; storage owns the clock (`TIME` inside the script), so instances never stamp events with skewed local clocks:
  ```text
  EnsureStream  HSETNX meta e <epoch>; HGETALL meta; EXPIRE meta <MetaTTL>
  Append        one Lua script: TIME, run guard + run_id fence, next seq, stamp run_id, run state machine,
                active-run quota (events + commands), XADD <seq>-0, HSET seq/pin/run_id/state/last-run,
                approval_requested in a run: ZADD pending <seq> <interrupt_id>,
                event naming the leased run: HSET lease_until TIME+lease_ttl, ZADD deadlines lease_until <sid>,
                on a run end DEL cmd pending (the counter stays in meta), HDEL lease_*, ZREM deadlines <sid>,
                run_started with interrupt while a fenced run is active: the run-end branch with a run_interrupted,
                then the run-start branch (two XADDs; every check, the new run's quota included, before any write),
                XTRIM MINID <first evictable seq>, EXPIRE
  AppendCommand one Lua script: TIME, HGET pin/run_id → no_active_run / run_mismatch,
                approval_resolved: ZSCORE pending <id> = nil → approval_not_pending (every check before any write:
                Lua has no rollback), quota (cancel and approval_resolved exempt),
                HINCRBY cmd_seq, XADD cmd <seq>-0, ZREM pending <id>, EXPIRE
  RenewLease    one Lua script: TIME, HGET pin/run_id → no_active_run / run_mismatch, HSET lease_ttl lease_until,
                ZADD deadlines lease_until <sid>, EXPIRE (no seq, no XADD, no PUBLISH)
  ReadAfter     MULTI: XRANGE (<after>-0 + ; HGETALL meta   (ReadCommandsAfter: the same on the cmd key)
  Touch         one pipeline of EXPIRE for all given sessions
  Sweep         no-op (Redis expires keys; trimming happens inside Append)
  List          SCAN + HGETALL
  ```
  The idempotency indexes, the queue of enqueued runs and the run idle timers live in the owning broker instance, and fan-out of both logs is in-process, so multi-instance deployments need session affinity, or moving them into Redis (keys, plus one PubSub channel per log). In Redis the queue becomes a list of tickets that the run-ending script pops into the next `run_started`, kept alive by the instance that holds the blocked request, so the blocking `enqueue` contract stays. The lease is already in storage: `ZRANGEBYSCORE deadlines -inf <TIME>` finds expired leases from any instance without scanning actors, and since the sealer's decision and its commit can then run on different instances, the sealing script re-checks `lease_until < TIME` (a CAS) so a racing renewal wins. Keyspace notifications are not a substitute: they are fire-and-forget and expiry is lazy.
