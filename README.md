# postmatch — 高并发多模态帖子匹配系统（Go）

用户发布多模态帖子 → **内容审核** → **多模态语义理解** → **向量召回分身 + 历史记忆重排** → 每个分身调用 **LLM 决策忽略 / 点赞 / 生成个性化评论**。
在外部依赖异常、重复任务、服务重启（包括 `kill -9`）下依然**零丢失、零重复、断点续传**。

> 单二进制、纯 Go（SQLite 驱动无需 CGO），**无需安装任何外部依赖，一条命令即可运行**。

## 快速开始

需要 Go ≥ 1.25（开发环境为 1.26）。

```bash
make run          # 启动 server（内嵌带混沌注入的 mock 依赖），首次启动自动生成 1 万个分身
make demo         # 另开终端：投递示例帖子（含重复投递、垃圾帖），打印结果
make test         # go vet + go test -race（含 goleak）
make chaos        # 混沌演示：10x 重复投递 / LLM 100% 和 50% 故障 / 重启续跑 / 真实进程 SIGKILL
make bench        # 微基准：向量检索 vs 朴素基线、熔断器
make loadtest     # 阶梯压测，生成 docs/loadtest-report.md + pprof profile
make run-split    # mock 依赖作为独立进程（:9090），server 通过 HTTP 调用
make docker       # docker compose：mockdeps + server + prometheus
```

### API

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/v1/posts` | `{"idempotency_key","author_id","text","images":[...]}` → 202 新建 / 200 `duplicate:true` / 429 背压 |
| GET | `/v1/posts/{id}` | 帖子状态、理解结果、每个分身的决策与评论 |
| GET | `/v1/stats` | 各状态计数、E2E 延迟分位、熔断器状态、外部调用次数与模拟成本 |
| PUT | `/admin/chaos/{moderation\|understand\|decide}` | 热切换故障注入：`{"error_rate":0.5,"timeout_rate":0,"latency_min_ms":200,"latency_max_ms":600}` |
| GET | `/metrics`、`/debug/pprof/`、`/healthz`、`/readyz` | 可观测性 |

现场演示熔断与降级：
```bash
curl -X PUT localhost:8080/admin/chaos/decide -d '{"error_rate":1,"latency_min_ms":100,"latency_max_ms":200}'
make demo   # 观察 /v1/stats 中 breakers.decide=open, degraded_decisions 增长，审核/理解不受影响
curl -X PUT localhost:8080/admin/chaos/decide -d '{"error_rate":0.02,"latency_min_ms":200,"latency_max_ms":600}'
```

## 交付文档

| 文档 | 内容 |
|---|---|
| [docs/DESIGN.md](docs/DESIGN.md) | **系统设计方案**：架构、状态机、Lease/Fencing/幂等/熔断/降级、匹配算法、选型取舍 |
| [docs/LOADTEST.md](docs/LOADTEST.md) | **压测方案与结果**：方法、阶梯压测数据、瓶颈分析、pprof 调优记录 |
| [docs/CAPACITY_COST.md](docs/CAPACITY_COST.md) | **容量与成本评估** |
| [docs/OPERATIONS.md](docs/OPERATIONS.md) | **部署、监控和故障处理** |
| [docs/AI_COLLAB.md](docs/AI_COLLAB.md) | AI 协作复盘：AI 产出中实际抓到的问题与修正 |
| [AGENTS.md](AGENTS.md) | 给 AI 编程助手的工程规范（并发不变量 + 验收门禁） |

## 目录结构

```
cmd/server        配置 + 信号处理（无业务逻辑）
cmd/mockdeps      外部 AI 依赖的 mock 服务（独立进程，带混沌注入与调用计数）
cmd/loadgen       开环阶梯压测器 + markdown 报告
internal/app      组装 + 优雅停机编排
internal/domain   实体、阶段状态机、错误分类（零依赖）
internal/pipeline 审核 → 理解 → 匹配 → 扇出 → 决策；重试 / DLQ / 降级策略
internal/worker   有界 worker pool、租约心跳、Reaper
internal/resilience 熔断器、Full Jitter 退避、Guard（限流+舱壁+熔断+超时）
internal/store    SQLite WAL 持久化，fenced 回写
internal/vector   特征哈希 embedding + 分片 top-K 余弦检索
internal/provider mock 实现与 HTTP client/server
test/chaos        真实进程 SIGKILL 崩溃恢复测试
```

## 完成情况

- [x] 完整链路：审核 → 多模态理解 → 向量召回 + 记忆重排 → 分身 LLM 决策（忽略/点赞/评论）→ 记忆回写
- [x] 外部依赖异常：每依赖独立超时 + 舱壁 + 限流 + 自研三态熔断；Full Jitter 持久化重试；DLQ；LLM 不可用时规则降级（不伪造评论）
- [x] 重复任务：接入幂等键、扇出唯一键、副作用唯一键、Fencing Token 防僵尸回写
- [x] 服务重启：持久化 Lease 队列 + 阶段 checkpoint + 心跳 + Reaper；优雅停机排空 / 释放租约
- [x] 背压：按空闲槽位认领、积压超阈值 429
- [x] 可观测：slog JSON、Prometheus 指标 + 告警规则、pprof
- [x] 测试：单测 / 集成 / race / goleak / 真实进程 SIGKILL 混沌测试，全部通过
- [x] 压测、pprof 驱动优化（benchstat 量化 -23.7%）、容量与成本模型
- [x] Dockerfile / docker compose / Prometheus 配置

## 已知问题

1. **SQLite 单写者**：单节点写入上限约数千 TPS（每帖约 14 次写事务），且多实例只能共享同一台机器的文件。生产需换 Postgres（SQL 基本兼容，认领需加 `FOR UPDATE SKIP LOCKED`），目前未实现 Postgres 适配器。
2. **外部依赖为 mock**：embedding 用特征哈希模拟，语义能力仅限主题词重合；接真实模型需实现 `pipeline.Moderator/Understander/Decider` 三个接口。
3. **副作用落在本地表**：评论写入 `comments` 表；若改为调用外部发布接口，需要把 `(post_id, persona_id)` 作为下游幂等键（或 outbox 模式）。
4. **限流为单实例**：`rate.Limiter` 按实例模拟配额，多实例需分布式令牌桶。
5. **降级结果不自动补偿**：`degraded=1` 的互动目前不会在 LLM 恢复后重新生成评论。
6. 向量索引在启动时全量加载，分身新增需重启或增加增量写入 API。

## 后续计划

1. Postgres 存储实现 + 多实例部署压测；心跳批量化。
2. 接入真实模型网关（OpenAI 兼容协议），按 token 统计真实成本；Token 级限流（TPM）。
3. 语义去重缓存（相似帖子复用理解结果）、小模型粗筛 + 大模型精排，降低成本。
4. 降级互动的异步补偿；分身动态记忆的向量召回（而非仅作者亲密度）。
5. OpenTelemetry 分布式追踪；Grafana 仪表盘。

## 注意

- `Makefile` 默认使用仓库内 `.cache/go-build` 作为构建缓存（可通过 `GOCACHE` 覆盖）。
- 数据默认在 `data/postmatch.db`，`make clean` 清理。
