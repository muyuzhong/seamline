# Seamline v2 架构演进与核心边界规范

**纯事件游标（`<epoch>:<seq>`） · 分段水位热窗口 · Agent 有状态会话控制面**

本文档是 Seamline v2（Phase 2 / Phase 3）的权威设计规范，确立四大核心决策：
1. **数据面彻底收敛为载荷透明的“纯单调事件游标（`<epoch>:<seq>`）”**（移除服务端字符串拼接与双游标归并）；
2. **分段水位字节环形缓冲（Pinned-Run Byte RingBuffer）+ 三层硬字节配额**（在不解析业务 Payload 的前提下，保证未落入业务主库的活跃长任务绝不被中途截断）；
3. **业务主库因果水位线（`seamline_cursor`）与显式断层协议（`event: cursor_reset`）**；
4. **聚焦与通用推送网关（如 Centrifugo）的真正分水岭——有状态 Agent 会话控制面**。

---

## 1. 存储边界与纯事件游标数据面

### 1.1 存储职责边界：只管“短期热恢复窗口”，不做永久数据库
在生产级 Agent 系统中，**长期历史持久化（System of Record）归属客户端本地存储（SQLite / IndexedDB / JSONL）或业务后端主数据库（PostgreSQL / MySQL）**。Seamline 不自研本地磁盘 WAL，仅负责活跃运行期及短期恢复窗口：
- **默认内置 `MemoryStorage`**（`internal/hotwindow`）：零外部依赖单二进制启动，按字节配额与 `TTL` 自动淘汰过期历史事件；
- **可选插件 `RedisStorage`（Phase 3）**：基于 Redis 原生 `Streams (XADD)` + `EXPIRE` 承载跨重启热窗口与多实例共享状态，并在驱动层通过 **透明 I/O 微批管道（5~10ms Pipeline 批量刷写）** 吸收高频 Token 事件的网络往返开销，无需破坏上层逐事件游标模型。

### 1.2 统一载荷透明事件模型（Payload-Opaque Event Stream）
放弃 Phase 1 将流拆分为 `Record` 与 `InFlight` 并在 Broker 内做字符串 `+` 拼接的做法，全链路统一为单一不可变结构 **`Event`**：

- **单一事件原语**：无论是用户输入、单步文本 `delta`、多路并行工具调用（Parallel Tool Calls）交错输出的半截 JSON 参数碎片、思维链块，还是 `run_started` / `run_finished` 状态事件，进入会话即分配严格递增的 `seq = 1, 2, 3...`，Broker **不解析、不拼接 `Payload json.RawMessage`**，100% 原样缓存与广播。
- **单一游标格式 `<epoch>:<seq>`**：每一条业务事件帧在 SSE 上均携带 `id: <epoch>:<seq>`，且**不写 `event:` 行**（浏览器 `EventSource` 按默认 `message` 派发，生产者的 `type` 永远不会与控制帧重名）；不带 `id:` 的帧仅限 `cursor_reset` 与 `stream_error` 两类控制帧。发布请求为 `{"type","run_id","interrupt_id","run_policy","payload","idempotency_key"}`（`type` 必填；`run_id` 可选，用于 Run 栅栏（§5.2）；`interrupt_id` 仅审批事件与命令必填（§5.5）；`run_policy` 仅用于事件 `run_started`（§5.1）；`payload` 可选且须为合法 JSON），响应为 `{"epoch","seq","deduplicated"}`。客户端在 `seq = 42` 断线重连时，服务端精确从 `seq = 43` 起补发，零重传浪费，客户端只需维护一套纯粹的增量事件消费逻辑。
- **下游完全中立**：对外仅为标准 HTTP POST + W3C SSE（同时支持 `Last-Event-ID` 请求头与 `?after_seq=<epoch>:<seq>` 查询参数），任何自建后端服务（Go / Python / Rust / Node）、CLI/TUI、桌面/移动端、协作子 Agent 或原生浏览器 `EventSource` 均可直连。

### 1.3 分段水位锁定与三层硬字节配额（解决未落库长任务防截断）
业务主库通常只在**一轮任务（Run）结束时**才执行落库，**正在运行途中的事件尚未写入主库**。若使用无差别 FIFO 环形缓冲，单轮长任务产生数千个 Token 事件时会把本轮前半段挤出窗口，导致中途刷新页面时主库与 Seamline 均无法恢复前半段。

为此，Seamline 采用 **分段水位字节环形缓冲（Pinned-Run Byte RingBuffer）**：

```text
  已淘汰区间              可淘汰历史区 (已落业务主库)           锁定活跃区 (正在生成，尚未落主库，禁止截断！)
 ───────────────┬──────────────────────────────────────────┬──────────────────────────────────────────────► seq
 1 .. earliest-1│ earliest_seq  ...  active_run_start_seq-1│ active_run_start_seq  ...  latest_seq
                └────── 受 HistoryTTL + MaxHistoryBytes ───┘└────────── 受 MaxActiveRunBytes 保护 ─────────┘
```

1. **活跃轮起始水位 `active_run_start_seq`（免淘汰锁定，显式开轮）**：
   - **只有显式 `run_started` 才开新轮**：会话处于非运行态（`idle` / `completed` / `failed` / `interrupted`）且收到 `type == "run_started"` 时，记录 `active_run_start_seq = event.Seq`，会话状态置为 `running`，并开始活跃轮锁定与 `ActiveRunIdleTimeout` 空闲计时。运行中再次收到 `run_started` 时按其 `run_policy` 处理：默认拒绝（`409 active_run_exists`），也可原子顶替当前轮或排队到其结束后（§5.1）。生产者在一轮开始时必须先发 `run_started`。
   - 非运行态下收到的其他事件（包括轮外的终态事件）直接分配 `seq` 进入历史区，不开新轮，也不会触发 `idle_timeout` 封存。
   - 当运行中收到终态事件（`type == "run_finished"` 或 `"run_failed"`，以及 Phase 2 控制面的 `"run_interrupted"`）提交成功时，重置 `active_run_start_seq = 0`，本轮全部事件转入历史区；
   - **淘汰铁律**：`HistoryTTL` 与 `MaxHistoryBytes` **仅允许淘汰 `seq < active_run_start_seq` 的已完结轮次事件**（当 `active_run_start_seq == 0` 时可淘汰全部历史事件）。因此只要当前轮仍在运行，始终满足 **`earliest_seq <= active_run_start_seq`**——中途任意时刻刷新或重连，未落主库的当前轮事件 100% 完整在位。
   - **最近一轮保护**：最近一个已完结轮次（`[last_run_start_seq .. last_run_end_seq]`）**不参与 `MaxHistoryBytes` 字节淘汰**，且它的 `HistoryTTL` **从该轮结束时刻开始计算**；直到下一轮完结、它不再是"最近一轮"后，才按普通历史事件处理。由于保留窗口必须连续，排在最近一轮之后的轮外历史也要等该轮按 `HistoryTTL` 过期后才能按字节淘汰，在此之前保留的历史字节可以超过 `MaxHistoryBytes`（仍受 `HistoryTTL` 约束）。否则一轮超过 `MaxHistoryBytes` 或运行超过 `HistoryTTL` 时，会在 `run_finished` 提交的同一刻被淘汰大半，破坏 §2.3 情形 B（客户端在主库事务提交前读主库，需要从热窗口补发 `(S_prev, S]`）。
2. **静默僵尸轮自动封存（`ActiveRunIdleTimeout`，默认 `2m`）**：
   - 每次成功发布事件均续期活跃轮空闲期限。若未持有租约的生产者崩溃或静默超过 `ActiveRunIdleTimeout` 仍未发终态事件，后台清扫器自动追加一条终态事件（`type: "run_failed"`, `payload: {"reason":"idle_timeout"}`），扇出给订阅者并将 `active_run_start_seq` 归零，防止死流永久锁死内存。
   - 持有心跳租约（§5.6）的轮不再受空闲期限约束，改由租约到期判死（`{"reason":"worker_lost"}`），两者复用同一条封存路径。生产者空闲等待下游慢工具或人工审批时应发送心跳，而不是发布无意义的状态事件。
3. **三层硬字节配额（封死大包与内存膨胀）**：
   - `MaxEventBytes`（默认 `256 KiB`）：限制单次 `PublishRequest` 的载荷字节数，入口处拦截，超限返回 `413`（`ErrEventTooLarge`）；
   - `MaxActiveRunBytes`（默认 `16 MiB` / 会话）：限制当前锁定活跃区（`seq >= active_run_start_seq`，连同本轮待处理的控制命令，§5.3）累计保留字节数（足以容纳 **50,000+ 条**流式 Token / 工具 JSON 碎片事件，同时在异常 Worker 死循环狂吐事件时以 `413 ErrActiveRunQuotaExceeded` 熔断防 OOM）。**终态事件（`run_finished` / `run_failed` / `run_interrupted`）与 `cancel` / `approval_resolved` 命令豁免此配额检查**（自身仍受 `MaxEventBytes` 限制），保证超限后生产者仍能正常结束本轮、用户仍能取消本轮或答复审批；
   - `MaxHistoryBytes`（默认 `8 MiB` / 会话）+ `HistoryTTL`（默认 `15m`）：仅对已完结历史区事件执行 FIFO 淘汰，推进 `earliest_seq`。

### 1.4 每会话独立 `epoch` 与 `MetaTTL`
游标为 `<epoch>:<seq>`。**`epoch` 属于每个会话流自身（由 `Storage` 在会话创建时生成），不属于 Broker 进程**（`/healthz` 返回的是进程 `instance_id`）：
- **淘汰事件不重置身份**：`HistoryTTL` / `MaxHistoryBytes` 只回收旧 `Event`，会话的 `epoch` 与 `latest_seq` 计数器保留。因此持旧游标重连的客户端收到的是明确的 `cursor_expired`，且同一 `epoch` 内 `seq` 绝不回退或从 1 重来。
- **元数据长周期保留（`MetaTTL`，默认 `24h`）**：会话元数据（`epoch`、`latest_seq`、状态）闲置超过 `MetaTTL` 才整体回收（发布、订阅，以及清扫器对内存中每个驻留 Actor 的 `Touch` 均会续期）。回收后若再次创建同名会话，生成**全新 `epoch`** 且 `seq` 从 1 开始；内存版进程重启后所有会话自然均为新 `epoch`。

### 1.5 发布重试幂等（`idempotency_key`）
- `PublishRequest` 提供可选字段 `idempotency_key`（同一会话内保留 `5m` 时间窗，独立于 `HistoryTTL`；索引存放在会话 Actor 中，Actor 被空闲驱逐时随之丢弃，因此 `IdleSessionTTL`（默认 `30m`）不应小于该时间窗）。
- 重复 `idempotency_key` 直接返回首次提交的 `{seq, epoch, deduplicated: true}` 且不再扇出（不比对请求体内容，与 NATS `Nats-Msg-Id` 及 Centrifugo `idempotency_key` 语义一致）。
- **原子性红线**：`idempotency_key` 与 `sessionActor` 内存状态（`latest_seq`、`active_run_start_seq`、会话状态）必须在 `Storage.Append` **成功之后**才更新；存储写入失败时内存零变更，调用方使用相同 `idempotency_key` 重试可正常提交。
- **查重先于 Run 互斥与栅栏**：控制命令（§5.3）使用独立的 `idempotency_key` 索引。查重在 Run 互斥与栅栏检查之前执行，因此首次已提交的 `run_started` 或命令在重试时返回 `deduplicated`，而不是 `409`（例如本轮已被取消结束后，UI 重试同一 `cancel`）。
- **没有独立的元数据写入**：会话状态（`state`、`active_run_start_seq`、最近一轮）由 `Storage.Append` 与事件在同一次提交里原子写入（Redis 中为同一个 Lua 脚本），不再有 best-effort 的 `SaveMeta`；`Inspect` / `ListSessions` 直接读 Storage。

---

## 2. 冷热衔接契约：业务主库快照与 `seamline_cursor` 因果对齐

当客户端首次打开历史会话，或收到断层通知回源业务主库同步历史时，通过因果水位线消除漏读与重复：

### 2.1 写入侧顺序约定（Worker $\rightarrow$ Seamline $\rightarrow$ 业务主库）
0. **一轮开始时先发 `run_started`**：这一轮之后的事件才会进入活跃区锁定（§1.3）。
1. **先发布定稿终态至 Seamline**：一轮 Run 完成时，Worker 发布 `run_finished` 事件至 Seamline，获取返回的会话水位线 `seamline_cursor = "<epoch>:<seq>"`（例如 `"9f8e7d6c5b4a:520"`）。
2. **携带游标同事务落业务主库**：Worker（或业务后端）将该轮完整消息/工具记录写入主数据库时，在**同一数据库事务**中更新会话的 `last_seamline_cursor = "9f8e7d6c5b4a:520"`。

### 2.2 读取与订阅衔接顺序（Client $\rightarrow$ 业务主库 $\rightarrow$ Seamline）
1. 客户端请求业务主库加载历史已完结轮次，响应同时返回 `{ messages: [...], seamline_cursor: "<epoch>:<S_db>" }`（全新会话返回 `""`）。
2. 客户端携带 `?after_seq=<seamline_cursor>`（或 `Last-Event-ID: <seamline_cursor>`）连接 `GET /v1/sessions/{id}/stream`。

### 2.3 并发交错无损证明
假设第 $R$ 轮刚刚在 `seq = S` 处完结：
- **情形 A（客户端读主库发生在主库事务提交之后）**：主库返回包含第 $R$ 轮的快照及 `<epoch>:S`。客户端以 `after_seq=<epoch>:S` 订阅 Seamline，Seamline 精确推送 `seq > S` 的第 $R+1$ 轮实时事件——**零漏读、零重复**。
- **情形 B（客户端读主库发生在 Seamline `run_finished` 之后、主库事务提交之前）**：主库返回截至第 $R-1$ 轮的快照及 `<epoch>:S_{prev}`。客户端以 `after_seq=<epoch>:S_{prev}` 订阅 Seamline，Seamline 从热窗口精确补发 `(S_{prev}, S]` 的第 $R$ 轮事件流——**零漏读、零重复**。

---

## 3. 显式断层控制协议：`event: cursor_reset`

为彻底消除内存版重启或历史淘汰时的静默数据缺口，对所有携带非空游标（`after_epoch != ""` 或 `after_seq > 0`）的续传请求执行严格游标分类：

### 3.1 游标分类与首帧行为
- **全新无游标订阅（`after_epoch == "" && after_seq == 0`）**：不发 `cursor_reset`，直接重放当前热窗口 `[earliest_seq .. snap_seq]` 并无缝切入实时流 `seq > snap_seq`。
- **断层 1 —— 纪元不匹配（`reason: "epoch_mismatch"`）**：
  `after_epoch != session_epoch`（包括内存节点重启、`MetaTTL` 到期重建、或仅传裸 `after_seq > 0` 未传 `epoch`）。即使新纪元当前 `latest_seq == 0`（空缓冲），也**必须在首帧下发 `event: cursor_reset`**。
- **断层 2 —— 游标已滑出热窗口（`reason: "cursor_expired"`）**：
  `after_epoch == session_epoch` 且 `after_seq + 1 < earliest_seq`（请求的旧已完结轮次事件已被淘汰）。首帧下发 `event: cursor_reset`。
- **断层 3 —— 游标超前于服务端（`reason: "cursor_ahead"`）**：
  `after_epoch == session_epoch` 且 `after_seq > latest_seq`（非法或错乱游标）。首帧下发 `event: cursor_reset`。
- **补发中途缺口（`insufficient_state`）**：`cursor_reset` 仅出现在首帧；若重放途中底层记录因并发淘汰产生空洞，发送 `event: stream_error`（`{"error":"insufficient_state"}`）并关闭连接，客户端重连后将在首帧收到 `cursor_reset`。

### 3.2 `cursor_reset` 帧格式与“未入库活跃轮”零缺口恢复
```text
event: cursor_reset
data: {"reason":"cursor_expired","requested_epoch":"9f8e7d6c5b4a","requested_seq":42,"current_epoch":"9f8e7d6c5b4a","earliest_seq":301,"latest_seq":850,"active_run_start_seq":600}
```
`cursor_reset` **不携带 `id:`**，且发完后**不断开连接**，服务端紧接着补发当前热窗口内 `[earliest_seq .. snap_seq]` 的全部事件（每帧带 `id: <epoch>:<seq>`，自动把浏览器 `Last-Event-ID` 推进至最新位置）并转入实时流。

**为什么这能实现 100% 零缺口恢复？**
由 §1.3 的淘汰铁律可知，若当前有未完结长任务正在生成，必有 `earliest_seq <= active_run_start_seq`（上例中 `301 <= 600`）：
1. 客户端收到 `cursor_reset` 后保持连接暂存后续事件，异步向业务主库拉取最新已落库快照（主库已存妥 `< 600` 的所有已完成轮次，返回 `seamline_cursor = "...:599"`）；
2. 客户端丢弃暂存流中 `seq <= 599` 的重叠历史事件，保留 `seq >= 600` 的全部当前活跃轮事件继续渲染——**已入库历史由主库补齐，尚未入库的正在生成内容由 Seamline 锁定区完整补齐，严丝合缝！**

---

## 4. 核心生态位：Seamline 与 Centrifugo 的本质区别

当数据面采用正统的纯事件游标后，Seamline 与通用 Go 实时推送网关 `Centrifugo` 的边界非常清晰：

- **数据平面（同构部分）**：两者均采用 `epoch + seq/offset` 热窗口恢复模型（Seamline 保持纯标准 HTTP POST + 原生 W3C SSE 零私有 SDK 优势，外加针对未落库活跃 Run 的 `active_run_start_seq` 分段锁定保护）。**若仅需单向消息广播，直接使用 Centrifugo 即可。**
- **核心分水岭 —— 有状态 Agent 会话控制面（Stateful Session Control Plane）**：
  Centrifugo 的抽象是**无状态广播频道（Channel）**；Seamline 的抽象是**有生命周期状态的 Agent 任务会话（Session + Run）**，内建生产级 Background Agent 必需的四项分布式协调原语：

| 对比维度 | **Centrifugo（无状态实时广播网关）** | **Seamline（有状态 Agent 会话总线）** |
| :--- | :--- | :--- |
| **1. 后台 Worker 暴毙监管** | ❌ 不感知发布者死活；Worker OOM 崩溃后前端永久卡在“思考中”。 | ✅ **内置 Worker 心跳租约（Lease）**：失联超时自动封存当前活跃轮、置为 `failed (worker_lost)` 并广播终态（Phase 2b-2 已实现，§5.6）。 |
| **2. 人工审批防重门禁** | ❌ 多端同时点“批准”仅被当作两条普通消息转发，业务需自建分布式锁。 | ✅ **一等公民 `WaitingApproval` 原子锁**：按 `interrupt_id` 执行 CAS 幂等解锁，多端连点全局严格仅放行首次（Phase 2b-2 已实现，§5.5）。 |
| **3. 反向运行干预信道** | ❌ 单向下行推送为主，停止与插话需业务后端自建信令队列处理竞态。 | ✅ **双向非对称控制流**：内置面向后台 Worker 的控制订阅信道，原生支持 `Cancel`（立即停机）与 `Steer`（插话排队）（Phase 2b-1 已实现，§5.3）。 |
| **4. 同会话并发防撞** | ❌ 同一频道允许任意多发布者并发混推。 | ✅ **内置 Run 并发策略**：同一 `session_id` 并发触发时按 `run_policy` 原生 `reject`、`interrupt`（单次提交原子顶替）或 `enqueue`（FIFO 排队，轮结束后立即开始），并以可选 `run_id` 栅栏隔离过期 Worker（Phase 2b-1 / 2b-3 已实现，§5.1–§5.2）。 |
| **5. 未落库长任务防截断** | ⚠️ 纯固定大小/TTL 滑窗，单轮海量 Token 易把正在生成的头部挤丢。 | ✅ **分段水位锁定（`active_run_start_seq`）**：滑动淘汰只清已完结轮次，运行中未落库事件全程锁定免截断。 |

---

## 5. 有状态控制面（Phase 2b-1 ~ 2b-3）：Run 并发策略、`run_id` 栅栏、命令信道、审批门禁与心跳租约

借鉴 OpenAI Codex 的 SQ/EQ 双队列：事件流（EQ，Worker → 客户端）即已有的会话事件流；新增的命令流（SQ，客户端 → Worker）是同一会话的第二条有序日志。两条日志共用同一个 `epoch`、同一套游标分类、补发与 SSE 帧格式，只有日志本身不同。

### 5.1 Run 并发策略：`reject` / `interrupt` / `enqueue`
- 同一会话同时只允许一轮运行。`run_started` 可携带 `run_policy`（只对 `run_started` 有效，其它类型或命令携带即 `400`），决定运行中再来一轮时的行为；无活跃轮时三种策略都直接开轮；点名当前轮自身 `run_id` 的 `run_started` 一律 `409 active_run_exists`（过期的重试既不能顶替自己，也不能排在自己后面）。`interrupt` 与 `enqueue` 必须携带 `run_id`（`400`）。
  - `reject`（默认）：`409 active_run_exists`，什么也不提交。
  - `interrupt`：在**同一次 `Storage.Append` 提交**中先以 `run_interrupted {"reason":"preempted"}`（盖旧轮的 `run_id`）结束旧轮，再开新轮：两条事件占连续两个 `seq`，按序扇出，响应为新 `run_started` 的 `seq`。旧轮的命令、待审批集合、租约与配额随这次轮结束照常清空，旧轮成为受保护的"最近一轮"。旧轮必须带 `run_id`，否则 `409 run_not_interruptible`：未带栅栏的旧 Worker 发布的无 `run_id` 事件会混进新轮。被顶替的 Worker 在下一次发布或心跳时收到 `409 run_mismatch` 并停止，静默且持租约的 Worker 最迟在 TTL/3 内得知。
  - `enqueue`：请求在会话 Actor 的 FIFO 队列中阻塞等待（存储层对它与 `reject` 一样拒绝，存储与 Lua 脚本都不感知排队）。结束当前轮的那次提交（终态事件、空闲封存、租约封存）在同一个 `actor.mu` 临界区内按 FIFO 为第一个仍存活的等待者提交 `run_started`，因此新轮恰好位于轮结束的下一个 `seq`，其它 `run_started` 无法插队。响应与普通 `run_started` 相同。
- **判定下沉到 `Storage.Append`**（而不是在 Broker Actor 里镜像运行状态后再判断）：`reject` 与 `interrupt` 在存储层的运行状态机里判定（`runState.admit` 读取策略字段），判定、分配 `seq` 与写入运行状态是同一次提交（Redis 中为同一个 Lua 脚本的一个分支），没有跨层的"先查后写"竞态。若由 Broker 分两次提交来实现 `interrupt`，第二次失败时旧轮已被结束并广播，调用方却收到错误；多实例下两步之间还可能被别的实例插入新轮。
- **`enqueue` 为什么放在 Actor 而不是存储票据**：阻塞调用的契约最简单（Worker 不用改，只是 `run_started` 返回得晚一些），存储不变。排队者的存活就是它的请求上下文：客户端断开即离队（服务端把请求体读到 EOF，`net/http` 才会启动探测断开的后台读）；宿主机崩溃留下的半开连接由 TCP keepalive 发现，最坏情况下轮到它时开出的空轮由空闲超时封存，会话不会卡死。存储票据加租约的方案不依赖连接、可跨实例，留到 Phase 3 去掉会话亲和时再做，届时阻塞契约保持不变。
- **队列中的重复 `run_id`**：同一 `run_id` 已在排队时，再来的请求返回 `409 active_run_exists`；若带着相同的非空 `idempotency_key`，则视为同一请求的重试（例如代理在半开连接上超时后 Worker 重试），原地接管原请求的队列位置，旧请求得到 `409 active_run_exists`（若旧连接仍在，客户端也能收到明确的答复）。
- **与 `interrupt`、关闭的交互**：`interrupt` 只顶替当前轮，排队者保持原顺序，排在顶替者之后；Broker 关闭时排队请求返回 `503 broker_closed`，且关闭开始后不会再为排队者开轮；某个排队者开轮失败（如 `413 active_run_quota_exceeded`）时它得到该错误，队列立即交给下一个排队者。服务端不设 `WriteTimeout`（SSE 与排队请求都可能长时间等待），客户端或代理的超时短于等待时间时请求离队。
- **`idempotency_key` 查重先于判定**：首次已提交的 `run_started` 在重试时返回 `deduplicated`，不会被自己的那一轮拒绝；排队者轮到时也先查重，同一个 key 不会开两轮。

### 5.2 可选 `run_id` 栅栏（Fencing）
- `run_started` 携带的 `run_id` 成为 `active_run_id`；之后携带 `run_id` 的事件只会提交进这一轮：无活跃轮返回 `409 no_active_run`，`run_id` 不符返回 `409 run_mismatch`。**终态事件同样受栅栏约束**，因此被取消或被封存后"醒来"的过期 Worker 无法结束、也无法污染新的一轮。
- 不带 `run_id` 的事件完全保持原有语义（100% 向后兼容）。
- 存储为一轮内的每个事件盖上该轮的 `run_id`（`Event.run_id`），客户端无需解析载荷即可知道事件属于哪一轮、命令应发给哪一轮。

### 5.3 命令信道（SQ）：存储在 `hotwindow`，按轮限定
- **为什么放进 `Storage` 而不是只放在 `sessionActor` 内存里**：命令的目标校验（是否有活跃轮、`run_id` 是否匹配）与运行状态在同一次提交中原子完成；命令序号由存储分配，在会话 `epoch` 内单调、Actor 重建也不回退，`Last-Event-ID` 续传与 §3 游标分类原样复用；Phase 3 的 `RedisStorage` 只需第二个 Stream key 加同一个 meta hash，多实例下 `POST /commands` 与 Worker 的订阅落在不同实例也不会丢失。
- **按轮限定的窗口**：命令日志只保存当前活跃轮的命令；每次结束一轮（Worker 终态事件或空闲封存）都清空这些命令并保留计数器。于是 Worker 无游标的全新订阅会补发本轮全部命令——**Worker 打开命令流之前就已发出的 `cancel` 也不会丢失**；新一轮的 Worker 永远看不到旧命令；命令无需 TTL。
- **配额**：命令与本轮事件共享 `MaxActiveRunBytes`；`cancel` 与 `approval_resolved` 豁免，与终态事件豁免同理。
- **不续期空闲计时**：命令不改变 `updated_at`（活跃轮空闲计时的依据），持续发送 `steer` 也无法让已失联 Worker 的运行永远挂着。
- **开放词汇**：`type` 为任意非空字符串（空 `type` 返回 `400 invalid_request`），`cancel` 与 `steer` 是标准类型；服务端只赋予 `cancel`（配额豁免）与 `approval_resolved`（审批 CAS，§5.5）语义，其余由 Worker 解释。
- 命令流对客户端同样可读：其它设备可以订阅命令流来显示"已请求停止"。

### 5.4 Worker 行为约定（参考实现 `cmd/simworker`）
1. 先携带 `run_id` 与 `--run-policy` 发布 `run_started`（`reject` 下 `409 active_run_exists` 表示已有别的轮在运行；`interrupt` 顶替它；`enqueue` 下该请求不设客户端超时，当前轮结束后才返回），之后每次发布都携带 `run_id`；任何 `409` 都表示自己已被栅栏隔离，直接停止，不再发终态事件。
2. 在本轮的上下文中每 `ttl/3` 发送一次 `POST /v1/sessions/{id}/heartbeat`；心跳收到 `409` 与发布收到 `409` 同样处理，其它错误在下一拍重试。
3. 无游标打开 `GET /v1/sessions/{id}/commands/stream`，断线后以 `Last-Event-ID` 续传，跳过已处理的命令与其它轮的命令。
4. `cancel`：立即停机（取消上下文），发布 `run_interrupted {"reason":"cancelled"}`；`steer`：在下一轮输出边界发布为 `user_message`，继续同一轮，不丢弃活跃轮。
5. 以 `--approval` 运行时：流式输出结束后为每个工具调用发布 `approval_requested`（`interrupt_id = call_N`），等待每个 ID 的 `approval_resolved`（`{"decision":"approve"|"deny"}`），按到达顺序逐个发布 `tool_result`，最后发 `run_finished`；等待期间心跳与 `cancel` 照常生效。

### 5.5 人工审批门禁（`waiting_approval` + `interrupt_id` CAS）
- **`interrupt_id` 是信封字段，不读载荷**：与 `run_id` 一样位于请求与事件的顶层。若从 `payload.interrupt_id` 解析，会打破载荷透明，把服务端绑死在某个 Agent 框架的载荷格式上（LangGraph 的 `interrupt.id`、OpenAI 的 `call_id`……），Redis Lua 中也要 `cjson.decode`；顶层字段只是一个 `ARGV`。
- **一组待审批 ID，而非单个槽位**：并行工具调用常常各自需要审批，每个调用一张卡片、独立答复。带 `interrupt_id` 的 `approval_requested` 把该 ID 加入本轮的待审批集合（重复请求同一 ID 不变，轮外则只是历史事件）；集合非空时会话状态为 `waiting_approval`（由集合推导，不单独存储）。单槽设计要么新增"已有待审批"的冲突错误，要么覆盖丢失前一个；集合让这个错误不复存在。集合无需单独上限：每个 ID 都随一条计入 `MaxActiveRunBytes` 的事件而来。
- **原子 CAS**：`approval_resolved` 命令在 `AppendCommand` 的同一次提交中完成"目标校验 → ID 是否待审批 → 追加命令并释放 ID"；ID 不在集合中（已被另一次点击放行，或从未请求）返回 `409 approval_not_pending`，什么也不提交。
- **重试去重与多端冲突**：`idempotency_key` 查重先于 CAS，所以同一次点击的网络重试返回 `200 deduplicated`，另一个标签页用自己的 key 点击则得到 `409`。因此客户端"每次点击一个 key"，不能拿 `interrupt_id` 当 key（否则 B 标签页的拒绝会被误报为 `200 deduplicated`），并带上 `run_id`，防止过期标签页用 `call_1` 这类跨轮复用的 ID 放行新一轮的门禁（得到 `run_mismatch`）。
- **配额豁免且有界**：`approval_resolved` 与 `cancel` 一样豁免 `MaxActiveRunBytes`，超限的轮仍能被答复；每条豁免提交都会释放一个待审批 ID，失败的 CAS 不提交，所以豁免不会无限增长。
- **随轮结束清空**：待审批集合属于轮状态，任何一次结束（终态事件、空闲封存、租约封存）都会清空它；迟到的答复得到 `409 no_active_run`。
- **答复只在命令日志里**：命令不占用事件 seq；Worker 收到答复后发布它接下来做的事（参考实现发布 `tool_result`）。刷新后的页面通过 `GET /v1/sessions/{id}` 的 `pending_interrupt_ids` 得知仍未答复的门禁，或读命令流获知获胜的答复。服务端不把答复镜像到事件日志：那需要跨两条日志的提交，并破坏"命令不占事件 seq"的约束。

### 5.6 Worker 心跳租约（`POST /heartbeat` + `worker_lost`）
- **租约存放在 Storage，而不是 Actor 计时器**：`run_id` 栅栏在同一次提交里校验，无需在 Actor 中复制 `active_run_id`；`Inspect` 直接读到 `meta.lease`；Actor 重建（Phase 3 重启或切换实例）时随 `SessionMeta` 恢复；多实例下任意实例都能续期。代价是每次心跳一次存储写入（每 `ttl/3` 一次），不分配 seq、不扇出 SSE。心跳也不做成事件类型：那会占用 seq 并向所有订阅者广播噪音。
- **显式加入**：`run_started` 不新增字段；一轮的第一次心跳 `{"run_id","lease_ttl_ms"}` 使其成为持租约的轮。`lease_ttl_ms` 为 `0` 时使用服务端默认 `--lease-ttl`（`30s`），负数返回 `400`，并且一律不超过 `ActiveRunIdleTimeout`：加入租约只会让失联检测更快，也就不需要单独的最大 TTL 配置。响应返回实际生效的 `{"ttl_ms","expires_at"}`。
- **谁能续期**：心跳，以及点名该轮 `run_id` 的事件；不带 `run_id` 的事件与命令不续期——只有租约持有者的写入能证明它还活着。心跳必须带 `run_id`，否则过期 Worker 的心跳会让新一轮一直活着，所以没有 `run_id` 的轮不能持有租约。心跳重复发送无害，无需 `idempotency_key`。
- **唯一的存活规则**：

  | 轮 | 由什么续命 | 何时封存 | 载荷 |
  | :--- | :--- | :--- | :--- |
  | 无租约 | 任意事件 | 静默 `ActiveRunIdleTimeout`（`2m`） | `idle_timeout` |
  | 持租约 | 心跳与点名 `run_id` 的事件 | 两者都停止 TTL 之后 | `worker_lost` |
  | `waiting_approval` | 与存活无关，按上面所属的行 | | |

  等待人工审批 15 分钟、TTL 30 秒的存活 Worker 每 10 秒心跳一次，空闲期限根本不参与判断；崩溃的持租约 Worker 在 TTL + 1 秒内被封存；没有租约却等待审批的 Worker 在 2 分钟后被封存——这是有意为之：等待人工就要持有租约，因此不需要 `ApprovalTimeout` 之类的额外配置。可接受的代价：主循环卡死而心跳协程仍在的 Worker 会一直存活，所以 Worker 应在本轮的上下文中心跳（参考实现即如此）。
- **封存节奏**：清扫器在同一个 goroutine 中以 `min(SweepInterval, 1s)` 的节奏封存过期的轮，Actor 驱逐与存储清扫仍按 `SweepInterval`（`1m`）；否则 30 秒的租约最晚要 90 秒才会被封存。
- **Phase 3（Redis）**：`RenewLease` 是一个 Lua 脚本（`TIME`、`run_id` 校验、`HSET lease_until`、`ZADD deadlines`），全局 ZSET 让任意实例无需扫描即可找到过期租约；封存脚本在提交前再次校验 `lease_until < TIME`（CAS），让并发的续期胜出。详见 [`ARCHITECTURE.md` §8](ARCHITECTURE.md)。

---

## 6. 演进路线图（Phase 2 $\rightarrow$ Phase 3）

### Phase 2a：纯事件游标热窗口底座重构（数据面）
- 将双速字符串归并精简为统一载荷透明 `Event`（`<epoch>:<seq>`，每帧业务事件携带 `id:`）；
- 落地每会话独立 `epoch` + `MetaTTL`、分段水位锁定（`active_run_start_seq` + `ActiveRunIdleTimeout`）、三层硬字节配额（`MaxEventBytes` / `MaxActiveRunBytes` / `MaxHistoryBytes` + `HistoryTTL`）、`idempotency_key` 去重及 `event: cursor_reset` 断层协议。

### Phase 2b-1：Run 互斥、`run_id` 栅栏与命令信道（已实现，§5）
- 同会话 Run 并发互斥（`reject`，`409 active_run_exists`）与可选 `run_id` 栅栏（`no_active_run` / `run_mismatch`）；
- 面向后台 Worker 的可续传命令流（`POST /commands` + `GET /commands/stream`），标准 `cancel` / `steer`，`cmd/simworker` 完整示范。

### Phase 2b-2：人工审批门禁与 Worker 心跳租约（已实现，§5.5–§5.6）
- 命令流上的 `approval_resolved` 与 `waiting_approval` + `interrupt_id` 原子 CAS 审批门禁（并行门禁、`409 approval_not_pending`、配额豁免）；
- Worker 心跳租约（`POST /heartbeat`，TTL 不超过 `ActiveRunIdleTimeout`）取代空闲期限，失联后封存为 `run_failed {"reason":"worker_lost"}`；`cmd/simworker` 后台心跳与 `--approval` 示范。

### Phase 2b-3：Run 并发策略（已实现，§5.1）
- `run_policy`：`reject`、`interrupt`（单次 `Append` 提交顶替当前轮）、`enqueue`（Actor 内 FIFO 排队，在结束当前轮的同一临界区内交接，下一个 `seq` 即新轮）；被顶替且静默的旧 Worker 在下一次心跳的 `409` 中得知；`cmd/simworker` 支持 `--run-policy`。

### Phase 3：可插拔 Redis 热存储后端与生产配套
- `RedisStorage` 驱动（Redis Streams + 原生 `EXPIRE` + 透明 5~10ms Pipeline 微批刷写，支持多实例无状态水平扩展）；
- 分离 Worker 发布令牌与下游订阅/控制令牌，暴露 `/metrics` 核心运行指标。
