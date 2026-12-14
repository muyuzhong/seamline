# Seamline

**Seamline 是一个面向长时间运行的 AI 任务的实时事件代理，提供可恢复的事件流、运行状态协调与双向交互能力，使任务执行独立于客户端连接。**

[English](README.md) | 简体中文

[![CI](https://github.com/muyuzhong/seamline/actions/workflows/ci.yml/badge.svg)](https://github.com/muyuzhong/seamline/actions/workflows/ci.yml)
[![Go 1.23+](https://img.shields.io/badge/Go-1.23%2B-00ADD8?logo=go&logoColor=white)](go.mod)
[![依赖](https://img.shields.io/badge/%E4%BE%9D%E8%B5%96-%E6%A0%87%E5%87%86%E5%BA%93%20%2B%20go--redis-2ea44f)](go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-emerald.svg)](LICENSE)

---

## 为什么需要 Seamline？

如果应用只在一轮任务结束后才把结果写入主库，用户中途刷新页面或切换设备时，如何找回已经生成的内容，继续查看进度并介入任务？

后台 Worker 可以在用户离开后继续执行。Seamline 短期保留执行期间的事件，用户回来后可以通过标准 SSE 补看进度、接收实时更新，并向 Worker 发送命令。

Seamline 采用纯 Go 实现，以单个二进制文件运行。会话默认保存在进程内存中，多实例部署可通过 Redis/Valkey 共享会话。

- **全链路统一游标（`<epoch>:<seq>`）：** 所有事件载荷均为透明的 `json.RawMessage`（文本增量、并行工具调用的半截 JSON 参数碎片、思考过程、状态事件等）。每帧业务 SSE 都携带 `id: <epoch>:<seq>`，客户端通过 `Last-Event-ID` 或 `?after_seq=` 重连。游标仍然有效时，从下一条事件开始续传。
- **活跃轮防截断锁定：** 从 `run_started` 到终态事件（`run_finished` / `run_failed` / `run_interrupted`）之间的全部事件免疫 `HistoryTTL` 与 `MaxHistoryBytes` 淘汰，中途刷新总能完整补发尚未落入主库的当前轮。
- **显式断层协议（`cursor_reset`）：** 当游标来自旧纪元、已滑出热窗口或超前于服务端时，首帧显式下发 `event: cursor_reset`，并在同一条连接上紧接着补发保留窗口与实时流，绝不静默丢帧。
- **有状态会话控制面：** 同一会话同时只允许一个根轮运行，通过 `run_policy` 支持 `reject`（默认拒绝）、`interrupt`（单次原子提交顶替当前轮）与 `enqueue`（FIFO 排队并在当前轮结束后无缝接棒）；根轮下可挂多层子 Run（`parent_run_id`），让跨 Pod 的并行子 Worker 各自持有租约、终态与命令目标，父轮结束时在同一次提交里自底向上级联收尾；配合可选 `run_id` 栅栏拦截过期 Worker，并提供可续传的反向命令流（`cancel` / `steer` 或自定义命令）。
- **原子人工审批与 Worker 心跳租约：** 支持按 `interrupt_id` 挂起多个并行审批门禁（`waiting_approval`），多端连点由底层 CAS 保证全局严格放行首次（其余返回 `409 approval_not_pending`）；持心跳租约（`POST /heartbeat`）的 Worker 可无限等待人工审批，一旦崩溃失联则在租约到期后自动封存为 `worker_lost`。
- **生产级防护开箱即用：** 三层字节配额（`MaxEventBytes`、`MaxActiveRunBytes`、`MaxHistoryBytes`）、`idempotency_key` 重试去重、拉取式扇出（每个订阅者按游标读取共享日志，慢客户端既不阻塞写入也不拖累其他订阅者），以及静默僵尸轮自动封存。
- **无状态多实例模式：** 指定 `--redis-url` 后全部会话状态改存 Redis 或 Valkey（每次写入是一段原子 Lua 脚本，唤醒走分片 Pub/Sub），任意实例都能服务任意会话，排队轮也能跨实例接棒。

---

## 系统架构

```text
  AI Worker / Agent                 Seamline（无状态 broker + 热窗口）                           浏览器 / 移动端 / SDK
 ┌────────────────────┐           ┌────────────────────────────────────────────────┐          ┌──────────────────────────────┐
 │ POST /events       │           │ seq 1  user_message           可淘汰历史区     │          │ EventSource / 任意 SSE 客户端│
 │  run_started       ├──────────►│ seq 2  run_started   ◄── active_run_start_seq  ├─────────►│ id: 9f8e7d6c5b4a:57          │
 │  assistant_delta   │  {epoch,  │ seq 3  assistant_delta        锁定活跃区       │  每条    │ data: {"seq":57,…}           │
 │  tool_call_delta   │   seq}    │ …                             （绝不淘汰）     │  事件    │                              │
 │  run_finished      │           │ seq 57 assistant_delta                         │          │ F5 / 断线重连：              │
 └────────────────────┘           └────────────────────────────────────────────────┘          │ Last-Event-ID → seq 58 …     │
        ▲                                                                                     └──────────────┬───────────────┘
        │ GET /commands/stream    ┌────────────────────────────────────────────────┐   POST /commands        │
        └─────────────────────────┤ cmd 1  steer    cmd 2  cancel   （仅限当前轮） │◄────────────────────────┘
          id: 9f8e7d6c5b4a:2      └────────────────────────────────────────────────┘   {"type":"cancel"}
```

### 热窗口分段保留模型

```text
  已淘汰历史  │  可淘汰历史区（HistoryTTL & MaxHistoryBytes） │  最近一轮保护（自结束起计 TTL）  │  锁定活跃轮（免淘汰）+ 当前轮命令
──────────────┴───────────────────────────────────────────────┴──────────────────────────────────┴────────────────────────────────► seq
 1..earliest-1  earliest_seq                                                                       active_run_start_seq .. latest
```

- **定位边界：** Seamline 只负责活跃期与短期热恢复窗口，不做永久主库；长期历史保存在业务主数据库或客户端本地，通过 `run_finished` 返回的最终游标 `seamline_cursor`（`<epoch>:<seq>`）与主库事务因果对齐。
- **每会话独立 `epoch`：** 历史淘汰只清理旧事件，绝不重置会话 `epoch` 或 `seq` 计数器；只有空闲超过 `MetaTTL` 才会回收整个流并在重建时轮换新 `epoch`。

---

## 快速上手

环境要求：**Go 1.23+**。可选的共享存储需要 Redis ≥ 7.0 或 Valkey ≥ 7.2。

### 1. 启动服务

```bash
go run ./cmd/seamline --addr :8080    # 或运行：make run
```

### 2. 订阅并跑通一轮模拟 Agent 任务

在一个终端打开 SSE 订阅流（可在生成中途 `Ctrl+C` 后携带 `-H 'Last-Event-ID: <epoch>:<seq>'` 重连体验断点续播）：

```bash
curl -N http://localhost:8080/v1/sessions/demo-1/stream
```

在另一个终端启动内置的模拟 Worker，发布带并行工具调用的一轮任务：

```bash
go run ./cmd/simworker --server http://localhost:8080 --session demo-1 --delay 30ms --tools 2
```

`simworker` 会依次发布 `run_started`、`user_message`、交错的 `assistant_delta` / `tool_call_delta` 以及 `run_finished`，全程携带 `run_id` 栅栏、逐条 `idempotency_key` 幂等重试、后台心跳续约，并持续监听反向命令流。

### 3. 体验插话、取消、人工审批与并发策略

<details>
<summary><strong>中途插话（steer）与立即停止（cancel）</strong></summary>

把输出节奏调慢（`--delay 300ms`），并在另一个终端发送控制命令：

```bash
go run ./cmd/simworker --session demo-1 --delay 300ms --tools 2

curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands \
  -H 'Content-Type: application/json' -d '{"type":"steer","payload":{"text":"重点讲讲 Redis 方案"}}'

curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands \
  -H 'Content-Type: application/json' -d '{"type":"cancel","payload":{"reason":"user"}}'
```

Seamline 将命令投递给目标 Worker。示例中的 `simworker` 收到 `steer` 后，在下一小段开始时插入 `user_message` 并继续生成。收到 `cancel` 后，它会停止生成并提交 `run_interrupted {"reason":"cancelled"}`。

</details>

<details>
<summary><strong>多工具并行人工审批（--approval）与 Worker 失联封存</strong></summary>

开启 `--approval` 后，`simworker` 会为每个工具调用挂起审批门禁，并依靠心跳租约持续等待人工答复：

```bash
go run ./cmd/simworker --session demo-1 --tools 2 --approval

# 查看待审批门禁（"state":"waiting_approval","pending_interrupt_ids":["call_1","call_2"]）
curl -s http://localhost:8080/v1/sessions/demo-1

# 首次点击放行；另一标签页携带新 idempotency_key 点击同一门禁会收到 409 approval_not_pending
curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands -H 'Content-Type: application/json' \
  -d '{"type":"approval_resolved","interrupt_id":"call_1","payload":{"decision":"approve"},"idempotency_key":"tab-a-1"}'
curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands -H 'Content-Type: application/json' \
  -d '{"type":"approval_resolved","interrupt_id":"call_1","payload":{"decision":"deny"},"idempotency_key":"tab-b-1"}'

# 放行剩余门禁后，Worker 发布 tool_result 并正常结束本轮
curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands -H 'Content-Type: application/json' \
  -d '{"type":"approval_resolved","interrupt_id":"call_2","payload":{"decision":"deny"},"idempotency_key":"tab-a-2"}'
```

若等待期间强杀 Worker（如 `kill -9`），心跳中断后 Seamline 会在租约到期时自动封存该轮为 `run_failed {"reason":"worker_lost"}`。

</details>

<details>
<summary><strong>同会话 Run 并发策略（<code>reject</code> / <code>enqueue</code> / <code>interrupt</code>）</strong></summary>

```bash
go run ./cmd/simworker --session demo-2 --run-id run_a --delay 300ms &
go run ./cmd/simworker --session demo-2 --run-id run_b                         # 409 active_run_exists
go run ./cmd/simworker --session demo-2 --run-id run_b --run-policy enqueue    # 进入 FIFO 队列，run_a 结束后立即接棒
go run ./cmd/simworker --session demo-2 --run-id run_c --run-policy interrupt  # 原子顶替 run_a（reason: preempted）
```

被顶替的 `simworker` 在下一次发布或心跳时会收到 `409 run_mismatch`，随后退出，不再发布终态事件。

排队中的 `enqueue` 调用按顺序列在 `GET /v1/sessions/{id}` 的 `queued_run_ids` 里；调用方断开连接即退出队列。

</details>

<details>
<summary><strong>跨 Pod 子 Worker（子 Run）</strong></summary>

```bash
curl -s -X POST http://localhost:8080/v1/sessions/demo-3/events -H 'Content-Type: application/json' -d '{"type":"run_started","run_id":"root"}'
curl -s -X POST http://localhost:8080/v1/sessions/demo-3/events -H 'Content-Type: application/json' -d '{"type":"run_started","run_id":"search","parent_run_id":"root"}'
curl -s -X POST http://localhost:8080/v1/sessions/demo-3/heartbeat -H 'Content-Type: application/json' -d '{"run_id":"search"}'
curl -s -X POST http://localhost:8080/v1/sessions/demo-3/commands -H 'Content-Type: application/json' -d '{"type":"cancel"}'  # root 与 search 各收到一条 cancel
```

- 子 Run 的 `run_started` 必须带 `run_id`，并用 `parent_run_id` 指向任一活跃轮（可多层），不接受 `run_policy`。父子事件共用同一条事件流与游标，前端一条连接即可按 `parent_run_id` 建树；`GET /v1/sessions/{id}` 的 `sub_runs` 列出活跃子 Run。
- 每个子 Run 独立持有心跳租约与空闲计时，子 Worker 崩溃只封存它自己的子树；父轮等待子 Run 期间自己不发事件时，需持心跳租约保活。
- 任一轮结束（终态、封存或被抢占）时，它的活跃后代在同一次提交里自底向上先各写一条 `run_interrupted {"reason":"parent_ended"}`，最后才是它自己的终态。
- 命令按 `run_id` 投递（空 `run_id` 指向根轮）；`cancel` 会同时为目标轮的每个活跃后代各写一条；未带 `run_id` 的 `approval_resolved` 按 `interrupt_id` 路由到持有该门禁的轮。同一 `interrupt_id` 同一时刻只能挂在一个轮上，其他轮再请求返回 `409 run_mismatch`。

</details>

<details>
<summary><strong>使用 <code>curl</code> 直接调用 HTTP API</strong></summary>

```bash
curl -s http://localhost:8080/healthz

# 开启带栅栏的 Run 并发布幂等增量事件
curl -s -X POST http://localhost:8080/v1/sessions/chat-42/events \
  -H 'Content-Type: application/json' -d '{"type":"run_started","run_id":"run-1"}'
curl -s -X POST http://localhost:8080/v1/sessions/chat-42/events \
  -H 'Content-Type: application/json' \
  -d '{"type":"assistant_delta","run_id":"run-1","payload":{"text":"你好，"},"idempotency_key":"run-1:1"}'

# 向当前活跃轮发送命令并订阅命令流
curl -s -X POST http://localhost:8080/v1/sessions/chat-42/commands \
  -H 'Content-Type: application/json' -d '{"type":"steer","payload":{"text":"简洁一些"},"idempotency_key":"ui-1"}'
curl -N --max-time 2 http://localhost:8080/v1/sessions/chat-42/commands/stream

# 结束当前轮、查询会话元数据，并按游标恢复订阅
curl -s -X POST http://localhost:8080/v1/sessions/chat-42/events \
  -H 'Content-Type: application/json' -d '{"type":"run_finished","run_id":"run-1"}'
curl -s http://localhost:8080/v1/sessions/chat-42
curl -N -H 'Last-Event-ID: <epoch>:2' http://localhost:8080/v1/sessions/chat-42/stream
```

</details>

---

## SSE 传输协议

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

- **业务事件帧**始终携带 `id: <epoch>:<seq>` 且**不写 `event:` 行**（浏览器 `EventSource` 默认作为 `message` 派发），避免生产者自定义 `type` 与控制帧重名。
- **控制帧**（`cursor_reset` 仅作为首帧出现；`stream_error` 在关闭流前发出）**不带 `id:` 行**，且绝不使用 `event: error`（避免与浏览器 `EventSource` 网络异常事件冲突）。
- **订阅落后：** 订阅者尚未读到的已结束历史若先被 `HistoryTTL` / `MaxHistoryBytes` 淘汰，会收到 `stream_error` `insufficient_state`；带最后一个 `id` 重连即可拿到 `cursor_reset`。活跃轮始终锁定，因此只会发生在已结束的历史上。
- **游标解析优先级：** 优先读取 `Last-Event-ID` 请求头，其次读取 `?after_seq=<epoch>:<seq>` 查询参数；均未传时视为全新订阅，直接补发保留窗口且不发 `cursor_reset`。
- **命令流协议一致：** `GET /v1/sessions/{id}/commands/stream` 复用完全相同的 SSE 帧格式与会话 `epoch`，仅使用独立的命令序号空间。

---

## HTTP API 参考

| 方法与路径 | 请求体 / 参数 | 响应与说明 |
| :--- | :--- | :--- |
| `GET /healthz` | — | `200` `{"status":"ok","instance_id":"..."}`。 |
| `POST /v1/sessions` | 可选 `{"session_id":"..."}` | `201` `SessionMeta`（省略时自动生成 ID）。 |
| `GET /v1/sessions` | — | `200` 会话快照列表 `[{meta, subscriber_count}]`。 |
| `GET /v1/sessions/{id}` | — | `200` 单个会话快照，不存在返回 `404 not_found`。 |
| `POST /v1/sessions/{id}/events` | `{"type","run_id?","parent_run_id?","interrupt_id?","run_policy?","payload?","idempotency_key?"}` | `200` `{"epoch","seq","deduplicated?"}`。`run_policy` 仅用于 `run_started`：`reject`（默认）、`interrupt` 或 `enqueue`（后两者必填 `run_id`）；`parent_run_id` 仅用于 `run_started`（必填 `run_id`、不可带 `run_policy`），在该活跃轮下开子 Run；存在活跃轮时事件须携带其中某一轮的 `run_id`（仅无 `run_id` 的匿名根轮可省略），终态事件与 `approval_requested`（必填 `interrupt_id`）要求存在活跃轮。 |
| `GET /v1/sessions/{id}/stream` | `Last-Event-ID` 或 `?after_seq=<epoch>:<seq>` | `200` `text/event-stream` 可续传事件流。 |
| `POST /v1/sessions/{id}/commands` | `{"type","run_id?","interrupt_id?","payload?","idempotency_key?"}` | `200` `{"epoch","seq","deduplicated?"}`（命令序号）。要求存在活跃轮；空 `run_id` 指向根轮，未带 `run_id` 的 `approval_resolved` 按 `interrupt_id` 路由到持有该门禁的轮；`cancel` 会同时为目标轮的每个活跃后代各写一条；`cancel` 与 `approval_resolved` 豁免 `MaxActiveRunBytes` 配额。 |
| `GET /v1/sessions/{id}/commands/stream` | `Last-Event-ID` 或 `?after_seq=<epoch>:<seq>` | `200` `text/event-stream` 当前活跃轮命令流（根轮结束时清空命令，保留序号计数器）。 |
| `POST /v1/sessions/{id}/heartbeat` | `{"run_id","lease_ttl_ms?"}` | `200` `{"ttl_ms","expires_at"}`。不占 `seq`、不发 SSE；TTL 默认 `--lease-ttl`，上限 `--run-idle-timeout`。 |

### 错误码约定

所有错误统一返回 `{"error":"...","code":"..."}`：

| HTTP 状态码 | 错误 `code` | 原因 |
| :---: | :--- | :--- |
| `400` | `invalid_request` | 缺少必填字段（`type`/`run_id`/`interrupt_id`）、非法 JSON 或尾部脏数据、无效或误用 `run_policy` / `parent_run_id`、负 `lease_ttl_ms`、非法游标。 |
| `404` | `not_found` | 会话不存在（`GET /v1/sessions/{id}`）。 |
| `409` | `active_run_exists` / `run_not_interruptible` / `no_active_run` / `run_mismatch` / `approval_not_pending` | Run 互斥、栅栏不匹配、抢占无 `run_id` 的旧轮，或审批门禁已被他人放行。 |
| `413` | `event_too_large` / `active_run_quota_exceeded` | 单事件超过 `--max-event-bytes` 或活跃轮累计超过 `--max-active-run-bytes`。 |
| `503` | `broker_closed` | 服务正在关闭（同时响应排队中的 `enqueue` 请求）。 |

### 服务端启动参数（`cmd/seamline`）

| 参数 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `--addr` | `:8080` | HTTP 监听地址 |
| `--keepalive` | `15s` | SSE `: keepalive` 保活注释间隔 |
| `--max-event-bytes` | `262144`（256 KiB） | 单条发布事件的最大载荷字节数 |
| `--run-idle-timeout` | `2m` | 无租约活跃轮静默超时封存时间（`idle_timeout`） |
| `--lease-ttl` | `30s` | 心跳租约默认 TTL（不超过 `--run-idle-timeout`） |
| `--history-ttl` | `15m` | 已完结历史事件过期时间（最近一轮从结束时刻起算） |
| `--max-history-bytes` | `8388608`（8 MiB） | 单会话已完结历史区字节上限 |
| `--max-active-run-bytes` | `16777216`（16 MiB） | 单会话锁定活跃轮（含全部子 Run）字节上限（含事件与命令） |
| `--meta-ttl` | `24h` | 空闲会话元数据整体回收并轮换 `epoch` 的时间 |
| `--redis-url` | *（空）* | 通过 Redis 或 Valkey 在多实例间共享会话（`redis://` / `rediss://` URL）；为空时保存在进程内存 |
| `--redis-cluster` | `false` | 把 `--redis-url` 视为 Redis Cluster 种子地址（其余节点用 `?addr=host:port` 追加） |

启用 `--redis-url` 时，所有实例须使用相同的保留参数，服务端须配置 `maxmemory-policy noeviction`。会话按 1024 个 hash tag 桶（`{bNNNN}`）分布，每次写入都是单 slot 上的一段原子脚本，所有时间规则统一使用 Redis 服务端时钟。不提供内存降级：Redis 不可用时请求直接报错。`subscriber_count` 只统计本实例。

运维限制（Valkey 9.2 上由 `internal/e2e` 实验实测；Lua 脚本同样可在 Redis 7.4 上运行）：

- **异步复制：** 主节点崩溃时，它已确认但尚未复制的写入会丢失。新主节点上的第一次写入或重连会轮换会话 epoch（只要 `master_replid` 变化就轮换，计划内切换也一样），客户端会收到显式 `cursor_reset` 并重放幸存的窗口，不会静默跳过被复用的 seq：30 轮崩溃实验中静默分叉为零。丢失窗口内已处理的审批仍可能被再次处理。
- **故障恢复：** 主节点崩溃后，第一次网络错误就会让 go-redis 刷新 slot 映射，受影响 slot 上的会话在晋升后约 2 秒恢复服务（实测中位数为强杀后 3.9 秒，晋升本身约 1.8 秒）。计划内的 `CLUSTER FAILOVER` 约 1.4 秒恢复。
- **Redis 开销：** 同一实例上订阅同一会话的在线读者，每个事件共用一次读脚本（约 25 µs），读开销随实例数而非订阅者数增长。每个实例每秒执行 1024 次 tick 脚本（空闲时约占 Redis 单核的 1.3%）。

---

## 目录结构与测试验证

```text
cmd/seamline/         HTTP/SSE 服务入口与优雅关闭
cmd/simworker/        参考 Agent Worker CLI（幂等重试、心跳租约、命令流、审批门禁、并发策略）
internal/model/       领域/传输类型与 <epoch>:<seq> 游标解析
internal/hotwindow/   Storage 接口与 MemoryStorage：按流加锁的预编码事件环形缓冲、变更通知、Run 树、FIFO 排队与超时封存
internal/redisstore/  Redis/Valkey Storage：每个操作一段 Lua 脚本、按桶的到期索引、分片 Pub/Sub 唤醒中心
internal/storagetest/ 两个后端共用的 Storage 契约测试（含双句柄随机状态机测试）
internal/broker/      无状态 broker：请求校验、按游标拉取的订阅流（补发与实时共用一个循环）、后台清扫器
internal/server/      REST + W3C SSE 传输层、缓冲池、CORS 与错误映射
internal/e2e/         多实例端到端测试，以及扇出基准与主从切换实验
invariants_test.go    可执行架构守卫（go 1.23、仅 redisstore 可引入 go-redis、分层包依赖边界、锁顺序与帧安全静态检查）
budgets_test.go       热路径的分配次数、goroutine 数与内存预算（不开 -race 检查）
```

运行完整验证门禁（包含 `gofmt`、`go vet`、`golangci-lint`（`gocognit <= 15`）、`go test -race -count=2 ./...`、不开 `-race` 的分配与内存预算检查、全部基准各跑一次，以及 `CGO_ENABLED=0` 静态编译）：

```bash
make check
```

设置 `SEAMLINE_TEST_REDIS_URL` 后会对 Redis/Valkey 运行同一套契约测试（Cluster 种子地址再加 `SEAMLINE_TEST_REDIS_CLUSTER=1`）：

```bash
SEAMLINE_TEST_REDIS_URL=redis://localhost:6379/0 go test -race ./internal/redisstore/ ./internal/e2e/ ./cmd/seamline/
```

常用命令：`make run`、`make test`、`make lint`、`make build`、`make help`。仓库 Agent 指令见 [AGENTS.md](AGENTS.md)。

---

## 演进路线图

### 长期目标与职责边界

无论使用哪种编程语言、模型或 Agent 框架，开发者都能通过 HTTP 和 SSE 完成三个步骤。

1. **开始任务**。Worker 在目标会话中发布 `run_started`，用 `run_id` 标识本轮任务。
2. **报告进度并接收干预**。Worker 持续发布业务事件，按需续租并监听命令流。客户端可以从上次的游标继续订阅，发送取消请求、调整指令或审批结果。
3. **报告结果**。Worker 发布 `run_finished`、`run_failed` 或 `run_interrupted`。应用可将最终游标与业务结果一同保存，供后续加载历史时使用。

Seamline 负责事件排序、短期保留、断线补发、多端分发和同一会话内的运行协调。Worker 决定如何执行任务、响应命令以及在故障后恢复执行。业务应用负责长期保存历史记录。

### 阶段进展

- **Phase 1（已完成）：** 每会话 Actor 代理、原子追赶切换实时流、慢消费者踢除、空闲 Actor 驱逐、HTTP/SSE 服务、`simworker`、`gocognit <= 15` CI 门禁。
- **Phase 2a（已完成 · 纯事件游标与热窗口）：** 载荷透明 `<epoch>:<seq>` 游标、每会话独立 `epoch` + `MetaTTL`、活跃轮锁定环形缓冲、三层硬字节配额、`idempotency_key`、`event: cursor_reset`。
- **Phase 2b（已完成 · 有状态控制面）：** `run_policy`（`reject` / `interrupt` / `enqueue`）、`run_id` 栅栏、按轮限定的可续传命令流（`cancel` / `steer`）、`interrupt_id` 原子审批门禁（`waiting_approval`）与 Worker 心跳租约（`worker_lost`）。
- **Phase 3（进行中 · 水平扩展）：** 多层子 Run、Redis/Valkey 共享存储后端与多实例容灾验证（已完成）；发布/订阅分离鉴权令牌与 `/metrics` 可观测指标（规划中）。

### 后续开发计划（建议顺序）

先验证现有协议和性能，再完成 Phase 3 的鉴权与指标。以下各轮均为计划，验收结果决定是否需要调整实现。

| 轮次 | 交付内容 | 验收标准 |
|---|---|---|
| 1 · 性能基线 | 复用现有发布、SSE 回放和扇出基准，补齐 Redis 排队写入、受保护历史和回放后空闲内存的基准 | 记录版本、环境、负载和复现命令。同一环境至少跑 5 次，报告中位数与波动范围。区分每次分配量和空闲常驻内存 |
| 2 · 恢复与交互 | 用同一个任务串起发布、断线、跨实例续传、审批、取消和结束，覆盖游标过期与 Worker 失联 | 有效游标从下一条续传，失效游标显式重置。取消命令与 Worker 终态可区分，已封存 Run 的旧 Worker 无法继续用原 run_id 追加增量。内存与共享存储遵守相同协议，跨实例场景使用共享存储 |
| 3 · 可选鉴权 | 先明确 Worker、客户端与运维方在各端点的权限，再实现按会话授权，验证浏览器原生 EventSource 的连接与重连方式 | 关闭鉴权时现有客户端可直接使用。启用后，覆盖过期凭证、跨会话访问、发布与订阅权限分离、命令方向和会话列表访问 |
| 4 · 运行指标 | 通过 `/metrics` 暴露本实例的连接数、发布量、回放量、游标重置次数和存储延迟 | 用已知流量核对计数和访问权限。标签不含会话 ID、Run ID 或任意业务事件名。对照第 1 轮量化开销 |
| 5 · 持续运行与故障验证 | 在隔离环境先做 1 小时混合负载，再做 24 小时验证。覆盖集中重连、热点会话、慢消费者和 Redis 主从切换 | 记录端到端 P99、堆内存、goroutine 数量和恢复时间。解释负载回落后的资源变化。单独报告已确认写入丢失和重复审批，不能出现无提示的游标分叉 |

每轮独立验证和提交。只有可复现的负载暴露出瓶颈时，再评估 Redis Run 存储结构或队列索引。涉及协议、存储格式或默认行为的调整，先说明兼容性影响与回退方案。

---

## 许可证

[MIT License](LICENSE) © 2026 muyuzhong
