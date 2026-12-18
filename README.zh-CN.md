# Seamline

**Seamline 是面向长时间运行的 AI 任务的独立事件代理。Worker 持续执行任务，客户端可以随时重连、补看进度并发送命令。**

[English](README.md) | 简体中文

[![CI](https://github.com/muyuzhong/seamline/actions/workflows/ci.yml/badge.svg)](https://github.com/muyuzhong/seamline/actions/workflows/ci.yml)
[![Go 1.23+](https://img.shields.io/badge/Go-1.23%2B-00ADD8?logo=go&logoColor=white)](go.mod)
[![依赖](https://img.shields.io/badge/%E4%BE%9D%E8%B5%96-%E6%A0%87%E5%87%86%E5%BA%93-2ea44f)](go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-emerald.svg)](LICENSE)

---

## 为什么需要 Seamline？

如果应用只在任务完成时保存结果，刷新页面就可能看不到当前进度。Seamline 保留活跃轮的事件。每个订阅者按自己的游标读取共享日志，补发完成后在同一条 SSE 连接上接收实时更新。

Seamline 以单个 Go 二进制文件运行，无需外部服务。会话保存在进程内存中。客户端断线后可以重连，服务重启后会话、事件和命令都会清空。

### 职责边界

| 组件 | 职责 |
|---|---|
| Seamline | 为会话内的事件排序、短期保留和补发事件、投递命令。每个会话最多有一个活跃轮。 |
| Worker | 执行任务、发布进度、响应命令，并决定故障后如何恢复执行。 |
| 业务应用 | 调度和编排任务、处理审批决策、保存长期历史。 |

任何语言和 Agent 框架都可以通过 HTTP 和 SSE 接入。事件和命令都支持自定义类型，业务数据通过 JSON `payload` 透传。例如，两名用户同时回复同一项工具审批请求时，由业务应用决定哪条回复生效。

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

从 `run_started` 开始，活跃轮的事件受保护，历史淘汰不会截断本轮。最近结束的一轮从结束时刻起再保留 `HistoryTTL`。更早的历史受时间和字节限制。

发布 `run_finished`、`run_failed` 或 `run_interrupted` 后，接口返回 `epoch` 和 `seq`。应用可以将两者拼成 `<epoch>:<seq>`，随业务结果一同保存。示例 Worker 在日志中将该游标记为 `seamline_cursor`。

淘汰历史不会重置会话的 `epoch` 和序号计数器。活跃轮期间，`MetaTTL` 不会回收会话。任务正常结束、被中断或超时封存后，空闲时间从写入终态事件时重新计算。会话过期或服务重启后，同名会话会生成新的 `epoch`。客户端携带旧游标重连时会收到 `cursor_reset`。

---

## 快速上手

从源码构建需要 **Go 1.23+**。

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

### 3. 体验插话、取消与抢占

<details>
<summary><strong>中途插话（steer）与请求取消（cancel）</strong></summary>

启动一个较慢的 Worker，在它运行期间从另一个终端发送命令。

```bash
go run ./cmd/simworker --session demo-1 --delay 300ms --tools 2

curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands \
  -H 'Content-Type: application/json' -d '{"type":"steer","payload":{"text":"重点讲讲断线恢复"}}'

curl -s -X POST http://localhost:8080/v1/sessions/demo-1/commands \
  -H 'Content-Type: application/json' -d '{"type":"cancel","payload":{"reason":"user"}}'
```

Seamline 将命令投递给目标 Worker。示例中的 `simworker` 收到 `steer` 后，在下一小段开始时插入 `user_message` 并继续生成。收到 `cancel` 后，它会停止生成并提交 `run_interrupted {"reason":"cancelled"}`。

</details>

<details>
<summary><strong>同会话并发启动（<code>reject</code> 或 <code>interrupt</code>）</strong></summary>

```bash
go run ./cmd/simworker --session demo-2 --run-id run_a --delay 1s &
# 等 run_a 开始后再执行下面两条命令
go run ./cmd/simworker --session demo-2 --run-id run_b                         # 409 active_run_exists
go run ./cmd/simworker --session demo-2 --run-id run_c --run-policy interrupt  # 原子顶替 run_a（reason: preempted）
```

默认策略 `reject` 保持当前轮不变。使用 `interrupt` 时，Seamline 在同一次提交里写入旧轮的 `run_interrupted {"reason":"preempted"}` 和新轮的 `run_started`。新轮活跃期间，旧 Worker 再次写入或发送心跳会收到 `409 run_mismatch`。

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

以下分别展示连接注释、业务事件和控制帧。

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

- **续传**　通过 `Last-Event-ID` 请求头或 `?after_seq=<epoch>:<seq>` 传入最后收到的事件 ID，请求头优先。有效游标从下一条开始续传。两者都未提供时，补发整个保留窗口。
- **重置**　若 `epoch` 不匹配、下一条事件已淘汰或游标超前，Seamline 先发 `cursor_reset`，再补发保留窗口。已建立的订阅若无法连续读取，服务端会发送带 `insufficient_state` 的 `stream_error` 并关闭连接。客户端可带上最后的 ID 重连，续传或接收重置通知。
- **事件分发**　业务帧携带 `id: <epoch>:<seq>`，浏览器 `EventSource` 按默认 `message` 事件分发。控制帧没有 `id`，`error` 这个事件名留给浏览器网络错误。
- **命令流**　两条流共用帧格式和会话 `epoch`，分别维护序号。

---

## HTTP API 参考

| 方法与路径 | 请求体 / 参数 | 响应与说明 |
| :--- | :--- | :--- |
| `GET /healthz` | — | `200` `{"status":"ok","instance_id":"..."}`。 |
| `POST /v1/sessions` | 可选 `{"session_id":"..."}` | `201` `SessionMeta`（省略时自动生成 ID）。 |
| `GET /v1/sessions` | — | `200` 会话快照列表 `[{meta, subscriber_count}]`。 `subscriber_count` 只统计事件流订阅者。 |
| `GET /v1/sessions/{id}` | — | `200` 单个会话快照，不存在返回 `404 not_found`。 |
| `POST /v1/sessions/{id}/events` | `type`，可选 `run_id`、`run_policy`、`payload`、`idempotency_key` | `200` 返回 `epoch` 和 `seq`，命中去重时还返回 `deduplicated`。 |
| `GET /v1/sessions/{id}/stream` | `Last-Event-ID` 或 `?after_seq=<epoch>:<seq>` | `200` `text/event-stream` 可续传事件流。 |
| `POST /v1/sessions/{id}/commands` | `type`，可选 `run_id`、`payload`、`idempotency_key` | `200` 返回命令的 `epoch` 和 `seq`，命中去重时还返回 `deduplicated`。省略 `run_id` 时指向当前活跃轮。 |
| `GET /v1/sessions/{id}/commands/stream` | `Last-Event-ID` 或 `?after_seq=<epoch>:<seq>` | `200` SSE 命令流。当前轮结束时清空命令，保留序号计数器。 |
| `POST /v1/sessions/{id}/heartbeat` | `run_id`，可选 `lease_ttl_ms` | `200` 返回 `ttl_ms` 和 `expires_at`。不占 `seq`，不发 SSE。TTL 默认 `--lease-ttl`，上限 `--run-idle-timeout`。 |

### 运行生命周期

新会话的 `state` 为 `idle`，开始一轮任务后变为 `running`。任务结束时，状态记录本轮结果，取值为 `completed`、`failed` 或 `interrupted`。

- **开始**　每轮发布 `run_started` 时建议使用新的 `run_id`，后续事件都带上该 ID。仅 `run_started` 接受 `run_policy`，默认值为 `reject`。使用 `interrupt` 必须提供新 ID。匿名轮全程省略 `run_id`，不支持租约或抢占。
- **进度**　Worker 通过 `POST /heartbeat` 续租，获得租约后发布事件也会续租。租约到期或无租约的活跃轮静默超时，服务端都会写入 `run_failed`，原因分别为 `worker_lost` 和 `idle_timeout`。
- **结束**　命令要求存在活跃轮。`cancel` 请求成功表示 Seamline 已记录取消请求，执行结果由 Worker 上报。活跃轮达到字节上限后，仍可写入终态事件和 `cancel` 命令。
- **重试**　同一次写入重试时复用 `idempotency_key`，默认去重窗口为 5 分钟。每个会话的事件和命令分别去重，换轮时保留去重记录。

### 错误码约定

API 错误响应的 JSON 格式为 `{"error":"...","code":"..."}`。

| HTTP 状态码 | 错误 `code` | 原因 |
| :---: | :--- | :--- |
| `400` | `invalid_request` | 缺少必填字段、JSON 或游标格式错误、`run_policy` 无效或 `lease_ttl_ms` 为负数。 |
| `404` | `not_found` | 会话不存在（`GET /v1/sessions/{id}`）。 |
| `409` | `active_run_exists` / `run_not_interruptible` / `no_active_run` / `run_mismatch` | 并发启动冲突、尝试抢占匿名轮、没有活跃轮或 `run_id` 不匹配。 |
| `413` | `event_too_large` / `active_run_quota_exceeded` | 单事件超过 `--max-event-bytes` 或活跃轮累计超过 `--max-active-run-bytes`。 |
| `503` | `broker_closed` | 服务正在关闭。 |

### 服务端启动参数（`cmd/seamline`）

| 参数 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `--addr` | `:8080` | HTTP 监听地址 |
| `--keepalive` | `15s` | SSE `: keepalive` 保活注释间隔 |
| `--max-event-bytes` | `262144`（256 KiB） | 单条事件或命令的最大载荷字节数 |
| `--run-idle-timeout` | `2m` | 无租约活跃轮静默超时封存时间（`idle_timeout`） |
| `--lease-ttl` | `30s` | 心跳租约默认 TTL（不超过 `--run-idle-timeout`） |
| `--history-ttl` | `15m` | 已完结历史事件过期时间（最近一轮从结束时刻起算） |
| `--max-history-bytes` | `8388608`（8 MiB） | 每会话未受保护历史的淘汰阈值 |
| `--max-active-run-bytes` | `16777216`（16 MiB） | 活跃轮事件和命令合计的字节上限 |
| `--meta-ttl` | `24h` | 空闲会话元数据整体回收并轮换 `epoch` 的时间 |

---

## 目录结构与测试验证

```text
cmd/seamline/         HTTP/SSE 服务入口与优雅关闭
cmd/simworker/        示例 Worker，演示幂等重试、心跳租约、命令流与并发策略
internal/model/       领域/传输类型与 <epoch>:<seq> 游标解析
internal/hotwindow/   Storage 接口、内存事件环形缓冲、保留策略、租约与变更通知
internal/storagetest/ Storage 契约测试与随机状态机测试
internal/broker/      无状态 broker：请求校验、按游标拉取的订阅流（补发与实时共用一个循环）、后台清扫器
internal/server/      REST + W3C SSE 传输层、缓冲池、CORS 与错误映射
internal/e2e/         单机 HTTP/SSE 端到端测试，覆盖并发重试、回放和 Worker 命令
invariants_test.go    可执行架构守卫（go 1.23、仅依赖标准库、分层包依赖边界、锁顺序与帧安全静态检查）
budgets_test.go       热路径的分配次数、goroutine 数与内存预算（不开 -race 检查）
```

运行完整验证门禁（包含 `gofmt`、`go vet`、`golangci-lint`（`gocognit <= 15`）、`go test -race -count=2 ./...`、不开 `-race` 的分配与内存预算检查、全部基准各跑一次，以及 `CGO_ENABLED=0` 静态编译）：

```bash
make check
```

常用命令：`make run`、`make test`、`make lint`、`make build`、`make help`。仓库 Agent 指令见 [AGENTS.md](AGENTS.md)。

---

## 演进路线图

| 轮次 | 交付内容 | 验收标准 |
|---|---|---|
| 1 · 性能基线 | 测量发布、SSE 回放、扇出、受保护历史及回放后的空闲内存 | 记录版本、环境、负载和复现命令。同一环境至少跑 5 次，报告中位数与波动范围。区分每次分配量和空闲常驻内存 |
| 2 · 恢复与交互 | 验证发布、断线续传、插话、取消和结束，覆盖游标过期与 Worker 失联 | 服务重启后携带旧游标重连应收到显式重置。取消请求不直接结束任务，已封存轮的旧 Worker 无法继续追加事件 |
| 3 · 可选鉴权 | 先明确 Worker、客户端与运维方在各端点的权限，再实现按会话授权，验证浏览器原生 EventSource 的连接与重连方式 | 关闭鉴权时现有客户端可直接使用。启用后，覆盖过期凭证、跨会话访问、发布与订阅权限分离、命令方向和会话列表访问 |
| 4 · 运行指标 | 通过 `/metrics` 暴露本实例的连接数、发布量、回放量、游标重置次数和存储延迟 | 用已知流量核对计数和访问权限。标签不含会话 ID、Run ID 或任意业务事件名。对照第 1 轮量化开销 |
| 5 · 持续运行与重启验证 | 在隔离环境先做 1 小时混合负载，再做 24 小时验证。覆盖集中重连、热点会话、慢消费者和服务重启 | 记录端到端 P99、堆内存、goroutine 数量和恢复时间。检查负载回落后的资源占用和重启后的游标重置行为 |

每轮独立验证。涉及协议、存储格式或默认行为的调整，先说明兼容性影响与回退方案。

---

## 许可证

[MIT License](LICENSE) © 2026 muyuzhong
