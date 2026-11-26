# 系统设计方案：高并发多模态帖子匹配系统

## 1. 问题拆解

一条帖子从发布到产生分身互动，要经过一条**长链路、全是外部 AI 调用、每一步都贵且慢且会失败**的流水线：

```
发布 → 内容审核(多模态) → 语义理解(多模态 VLM + embedding) → 向量召回分身 + 记忆重排 → N 个分身各自调用 LLM 决策(忽略/点赞/评论)
```

本质矛盾不是 CPU，而是：

| 挑战 | 具体表现 | 设计应对 |
|---|---|---|
| 外部依赖慢且不稳定 | LLM 500ms~8s，偶发 5xx / 超时 / 限流 | 每依赖独立 Guard：超时 + 舱壁 + 限流 + 熔断；熔断时降级 |
| 重复任务 | 上游重试、客户端重复提交、worker 重复执行 | 三层唯一键 + Fencing Token，**副作用 at-most-once，处理 at-least-once** |
| 服务重启 / 崩溃 | `kill -9`、发布、OOM | 持久化 Lease 队列 + 阶段 checkpoint + Reaper；**零丢失、断点续传** |
| 成本 | 多模态理解与 LLM 按 token 计费 | 漏斗：审核短路 → 理解只做一次 → Top-K 截断 → 熔断降级不生成评论 |
| 扇出放大 | 1 帖 → K 个 LLM 调用 | 帖子级与分身级任务拆开持久化，独立重试 / 独立 DLQ |

## 2. 总体架构

```mermaid
flowchart LR
  C[Client] -->|POST /v1/posts<br/>idempotency_key| API
  subgraph Server["server (单二进制, 可多实例)"]
    API[HTTP ingress<br/>校验 / 幂等 / 背压 429] -->|tx: post + job| DB[(SQLite WAL<br/>posts / jobs / interactions<br/>comments / memories)]
    API -. wake .-> PP
    PP[Post Pool<br/>32 workers] -->|claim / fence / checkpoint| DB
    IP[Interaction Pool<br/>128 workers] -->|claim / fence / complete| DB
    PP -. wake .-> IP
    R[Reaper + Backlog sampler] -->|回收过期租约| DB
    PP --> G1[Guard: moderation]
    PP --> G2[Guard: understand]
    PP --> VI[Vector Index<br/>sharded top-K]
    IP --> G3[Guard: LLM decide]
  end
  G1 --> M[(mockdeps / 真实厂商)]
  G2 --> M
  G3 --> M
  Server --> P[/metrics · /debug/pprof/]
```

- **单二进制**：HTTP 接入、两个 worker pool、Reaper 同进程；水平扩展时多实例共享同一个 DB 队列（生产换 Postgres，见 §9）。
- **mockdeps 独立进程**：外部依赖与 worker 不同生命周期，崩溃测试时依赖方的调用计数不会随 worker 丢失，能真实证明“断点续传不重复花钱”。

## 3. 状态机

### 3.1 帖子级任务（kind=post）

```mermaid
stateDiagram-v2
  [*] --> moderate: 接入事务内创建 job
  moderate --> understand: 审核通过 (checkpoint)
  moderate --> rejected: 审核拒绝 (终态)
  understand --> match: post_analysis 落库 (checkpoint)
  match --> fanned_out: 同一事务插入 K 个 interaction + K 个 job
  fanned_out --> done: 所有 interaction 终态
  moderate --> failed: 永久错误 / 超过最大尝试
  understand --> failed
```

`jobs.stage` 就是 checkpoint：阶段结果与 `stage` 推进**在同一事务**内提交。崩溃后重新认领，直接从第一个未完成的阶段继续——已完成多模态理解的帖子**永远不会再调用一次理解模型**（崩溃测试中用外部 mock 的逐帖调用计数断言）。

### 3.2 队列状态（jobs.state）

```
ready ──claim(version+1)──▶ leased ──fence+commit──▶ done
  ▲                           │  ├─ retryable ─▶ ready (attempts+1, next_run_at = now + FullJitter)
  │                           │  ├─ breaker open ─▶ ready (不消耗 attempt, 延后)
  │                           │  ├─ shutdown ─▶ ready (立即释放给其他实例)
  └────── reaper(lease 过期, attempts+1) ◀──┘  └─ permanent / attempts 用尽 ─▶ dead (DLQ)
```

## 4. 可靠性设计（核心）

### 4.1 持久化 Lease 队列 + 内存唤醒

- **真相源在 DB**：`jobs(kind, state, next_run_at)` 索引；认领是一条原子语句：
  ```sql
  UPDATE jobs SET state='leased', lease_owner=?, lease_until=?, version=version+1
  WHERE id IN (SELECT id FROM jobs WHERE kind=? AND state='ready' AND next_run_at<=? ORDER BY next_run_at LIMIT ?)
  RETURNING ...
  ```
  Postgres 版本在子查询加 `FOR UPDATE SKIP LOCKED`，多实例无锁竞争。
- **毫秒级触发**：接入成功后 `Notify()` 向容量为 1 的 channel 非阻塞发送（合并突发），dispatcher 立刻认领；轮询（默认 500ms）只做兜底（跨实例、延迟重试）。
- **按空闲槽位批量认领**：dispatcher 先拿到至少一个 worker 槽位才去认领，永远不会租出超过自己能执行的任务——这是天然背压，也避免“抢了任务却没人做导致租约过期”。

### 4.2 心跳 + Reaper + Fencing Token（防脑裂）

- 每个执行中的 job 有一个心跳 goroutine，每 `lease/3` 续租：`UPDATE ... WHERE id=? AND version=?`。
- 进程被 `kill -9`：心跳停止 → 租约过期 → Reaper 把它放回 `ready`（并计一次 attempt，防止毒任务无限崩溃循环）。
- **僵尸 worker**（GC 停顿 / 网络分区后恢复）：新 owner 认领时 `version` 已 +1，僵尸的任何回写都先执行 `fence()`：
  ```sql
  UPDATE jobs SET updated_at=? WHERE id=? AND version=? AND state='leased'  -- 影响 0 行 => ErrLeaseLost
  ```
  影响 0 行即整个事务回滚、结果丢弃；同时心跳发现续租失败会以 `context.WithCancelCause(ErrLeaseLost)` **主动取消**仍在进行的 LLM 调用，不再浪费钱。单测 `TestZombieWorkerIsFenced` 精确复现了该场景。

### 4.3 三层幂等

| 层 | 机制 | 防什么 |
|---|---|---|
| 接入 | `posts.idempotency_key UNIQUE` + `INSERT ... ON CONFLICT DO NOTHING RETURNING id` | 上游 10ms 内重复投递 N 次（测试中 10x 并发） |
| 扇出 | `interactions UNIQUE(post_id, persona_id)`、`jobs UNIQUE(kind, ref_id)` | match 阶段重放 |
| 副作用 | `comments UNIQUE(post_id, persona_id)`、`persona_memories UNIQUE(persona_id, post_id)` | 决策阶段重放 |

内存 map 判重不可靠（多实例 / 重启失效），**数据库唯一约束是最终裁决者**。真实环境里评论是调用外部发布接口，则把 `(post_id, persona_id)` 作为下游幂等键透传。

### 4.4 故障分类与重试

- `domain.Retryable`（超时、5xx、429、传输错误）→ Full Jitter 指数退避（base 200ms, cap 10s），**持久化在 `next_run_at`**，重启不丢、也不占 worker。
- `domain.Permanent`（4xx、维度错误）→ 直接 DLQ，不浪费重试。
- `ErrCircuitOpen` → 释放并延后，**不消耗 attempt**（依赖宕机不是任务的错）。
- 超过 `MaxAttempts`(6) → `state='dead'`，帖子标记 `failed`，可人工重放。
- 所有等待使用 `timer + select ctx.Done()`，SIGTERM 不会被退避卡住。

### 4.5 舱壁、限流、熔断（`resilience.Guard`）

每个外部依赖一个 Guard，按顺序：

1. **熔断快速失败**：Open 时不占槽位、不耗配额；
2. **舱壁**：`semaphore.Weighted`，审核 32 / 理解 32 / LLM 128，互不抢占；
3. **限流**：`rate.Limiter` 模拟厂商 RPM 配额，`Wait(ctx)` 尊重截止时间；
4. **准入 + 单次超时**：审核 2s / 理解 5s / LLM 8s。

熔断器自研（约 200 行）：计数滑动窗口（50 次、最少 20 次、失败率 ≥50% 跳闸）→ Open 5s → Half-Open 放 3 个探针，全成功才闭合，任一失败重新打开。**generation 机制**丢弃旧状态期间发起的慢调用回报，防止它污染半开探测统计（`TestBreakerIgnoresStaleGeneration`）。只把依赖方故障计入失败：`Permanent` 错误与“调用方自己取消”不计。

此外，帖子级任务与分身级任务是**两个独立 worker pool**：LLM 从 500ms 劣化到 8s 时，只有 interaction pool 被占满，审核/理解照常推进（`TestLLMOutageIsolatedAndDegraded` 断言 LLM 100% 宕机时所有帖子仍完成理解）。

### 4.6 降级

LLM 熔断打开、或最后一次尝试仍失败时，分身决策降级为规则：相似度 ≥ 0.45 点赞，否则忽略；**绝不伪造评论**，并打 `degraded=1` 标记以便事后补偿。可通过 `-degrade=false` 关闭（改为排队等待恢复）。

### 4.7 优雅停机

`signal.NotifyContext(SIGINT, SIGTERM)` → 停止 HTTP 接入与认领 → 在 `DrainTimeout` 内等待在途任务完成 → 超时则取消 jobCtx，在途任务通过 `Release` **立即把租约还回队列**（其他实例无需等租约过期）→ 关闭 DB。DB 回写使用 `context.WithoutCancel + 超时`，已经付费拿到的模型结果不会因停机丢弃。

### 4.8 评论外发：二次审核 + Transactional Outbox

- LLM 生成的评论先过一次**文本审核**（复用审核 Guard）；被拦截则改为点赞，审核服务不可用则 **fail closed**（只点赞，不重调付费的 LLM）。
- 评论与互动结果在同一事务写入 `comments` 表（即 outbox），独立的 Publisher 按租约批量认领未投递评论，POST 到下游并带 `Idempotency-Key: comment-<post_id>-<persona_id>`；2xx/409 视为成功，429/5xx 指数退避重试，4xx 或超过 10 次标记失败。
- 语义是**至少一次投递 + 下游幂等 = 恰好一次生效**。真实进程 SIGKILL 测试断言：下游按幂等键去重后的评论数 == 本地评论数。

### 4.9 分身数据与向量空间一致性

- 分身通过 `PUT /v1/personas/{id}` 新增/修改：用当前 embedding 模型向量化画像文本 → upsert 入库（`updated_at` 递增）→ 更新本机索引；其他实例每 10s 按 `updated_at` 水位增量拉取。
- 帖子与分身必须在**同一个向量空间**。`meta.embedding_model` 记录分身向量所用模型；启动时发现模型变化会自动重算全部分身向量（`TestEmbeddingModelChangeReembeds`）。

### 4.10 接入安全

- `/v1/*` 可选 Bearer token；管理接口（混沌注入、pprof、分身写入）设置 token 时校验 token，未设置时**只允许 loopback**——默认安全，本地演示不受影响。
- 按作者的令牌桶限流（内存有上限，空闲 key 淘汰），叠加全局积压 429，防止单用户刷帖放大 LLM 成本。

## 5. 匹配设计

1. **理解**：多模态模型输出 caption、tags、128 维 embedding（mock 用特征哈希模拟：共享主题 → 余弦相似度高；图片 URL 中的主题模拟视觉识别，权重更高）。
2. **召回**：内存分片暴力检索，`GOMAXPROCS` 个分片并发扫描，每片维护定长小顶堆，最后归并；排除作者本人的分身。
3. **记忆重排**：召回 50 个候选，查询这些分身与作者的历史互动次数（`persona_memories`），`score += 0.05 × min(affinity, 3)`，取 Top-5、阈值 0.3。
4. **决策**：LLM 输入 = 人设(风格/兴趣) + 帖子理解 + 相似度 + 最近 5 条记忆 + 作者亲密度；输出 忽略/点赞/评论；互动后写入记忆，形成闭环。

为什么不用 HNSW / 向量数据库：10 万分身 × 128 维暴力扫描实测见压测报告（毫秒级），在这个量级精确检索比近似检索更简单、零召回损失；接口 `pipeline.Searcher` 已抽象，百万级以上换 Qdrant / Milvus / pgvector 即可。

## 6. 技术选型与取舍

| 模块 | Demo 实现 | 生产演进 | 取舍理由 |
|---|---|---|---|
| 语言 | Go 1.26 | — | 本系统是 I/O 编排 + 状态机，goroutine/ctx/race/pprof 工具链完美契合 |
| HTTP | 标准库 `net/http` 1.22 路由 | 网关 + 多实例 | 无框架依赖 |
| 存储/队列 | SQLite WAL，单写连接 + 读池 | Postgres（`SKIP LOCKED`）/ TiDB；热唤醒换 Kafka / Redis Streams | 一条命令可跑，具备真实事务、唯一键、崩溃恢复；SQL 几乎可直接迁移 |
| 向量检索 | 内存分片 top-K | Qdrant / Milvus / pgvector | 10 万级精确检索毫秒级，可 bench |
| 容错 | `x/time/rate` + `x/sync/semaphore` + 自研熔断 | Envoy / Sentinel / Redis 分布式令牌桶 | 自研熔断代码透明、每个状态转换有单测 |
| 观测 | slog JSON + Prometheus + pprof | + OpenTelemetry trace | 标准库优先 |

**为什么不用纯 Kafka**：长链路分阶段重试、单分身粒度的延迟重试在 Kafka 上要么阻塞分区（Head-of-Line），要么需要多级重试 topic；而持久化状态机 + Lease 天然支持“任意 job 任意时间重试”。生产上 Kafka 用于削峰与跨服务解耦，状态机依然落在 DB。

**为什么 SQLite 单写连接**：SQLite 只允许一个写者，多个写连接只会互相 `SQLITE_BUSY` 重试；进程内串行化反而吞吐更高、尾延迟更稳。WAL 下读不阻塞写。

## 7. 数据模型

见 [schema.go](../internal/store/schema.go)。关键索引：`jobs(kind,state,next_run_at)` 用于认领，`jobs(state,lease_until)` 用于回收，`interactions(post_id,status)` 用于判断帖子完成，`persona_memories(author_id,persona_id)` 用于亲密度重排。

## 8. 已验证的不变量（测试即文档）

| 不变量 | 测试 |
|---|---|
| 10x 并发重复投递只产生 1 条帖子 / 1 个 job | `TestInsertPostIdempotentUnderConcurrency`、`TestEndToEndIdempotentConvergence` |
| 僵尸 worker 回写被 fencing 拒绝 | `TestZombieWorkerIsFenced` |
| 崩溃后从 checkpoint 恢复、扇出幂等 | `TestStageCheckpointAndFanOutIdempotent`、`TestRestartResumesFromCheckpoint` |
| LLM 100% 宕机：审核/理解不受影响、降级、无 DLQ | `TestLLMOutageIsolatedAndDegraded` |
| LLM 50% + 理解 30% 失败：全部收敛、无重复评论 | `TestHalfFailingLLMStillConverges` |
| **真实进程 SIGKILL**：0 丢失、0 重复、已理解帖子不再调用理解模型、SIGTERM 干净退出 | `test/chaos/TestSIGKILLMidFlightRecovery` |
| 熔断器全状态转换、过期回报隔离、并发安全 | `internal/resilience` |
| 无 goroutine 泄漏 | `goleak.VerifyTestMain` |
| 评论外发：至少一次 + 下游去重后恰好一次；outbox 租约、退避、失败标记 | `TestOutboxClaimRetryPublish`、`TestEndToEndIdempotentConvergence`、SIGKILL 测试 |
| 分身新增立即可召回；embedding 模型变化自动重算 | `TestPersonaUpsertAPIUpdatesIndex`、`TestEmbeddingModelChangeReembeds` |
| 管理接口默认仅本机；token 常量时间比较；按作者限流内存有界 | `internal/api` |
| 真实模型协议：图片传递、JSON 解析、缺字段不放行、维度校验、HTTP 错误分类 | `internal/provider/openai` |

## 9. 扩展路径

1. **10x**：DB 换 Postgres，多实例部署，认领加 `SKIP LOCKED`；worker 数按厂商配额而非 CPU 调整。
2. **100x**：心跳改批量续租或迁到 Redis；jobs 表按 `post_id` 哈希分区 + 冷数据归档；热唤醒换 Kafka（按 post_id 分区）；向量检索换独立服务。
3. **成本**：语义去重缓存（相似帖子复用理解结果）、小模型粗筛 + 大模型精排、批量 LLM 推理接口。
