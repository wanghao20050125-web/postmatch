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
| GET | `/v1/stats` | 各状态计数、E2E 延迟分位、熔断器状态、评论外发（outbox）状态、外部调用次数与成本 |
| GET / PUT | `/v1/personas/{id}` | 查询 / 新增或修改分身（PUT 需管理权限）：自动向量化、写库、更新索引，其他实例 10s 内同步 |
| PUT | `/admin/chaos/{moderation\|understand\|decide\|publish}` | 热切换故障注入（仅内嵌 mock）：`{"error_rate":0.5,"timeout_rate":0,"latency_min_ms":200,"latency_max_ms":600}` |
| GET | `/metrics`、`/debug/pprof/`、`/healthz`、`/readyz` | 可观测性（pprof 需管理权限） |

鉴权：设置 `PM_API_TOKEN` 后 `/v1/*` 需要 `Authorization: Bearer <token>`；`/admin/*`、`/debug/pprof/*`、分身写接口在设置 `PM_ADMIN_TOKEN` 时需要该 token，**未设置时只允许本机（loopback）访问**。接入默认按作者限流 1 帖/秒（突发 5）。

## 配置与接入真实模型

所有命令行参数都可以用环境变量 `PM_<参数名>` 配置（`-llm-api-key` → `PM_LLM_API_KEY`），命令行优先。完整示例见 [.env.example](.env.example)。

接入任意 **OpenAI 兼容接口**（OpenAI、Azure、豆包/方舟、DeepSeek、通义、vLLM 等）只需：

```bash
export PM_LLM_BASE_URL=https://api.openai.com/v1
export PM_LLM_API_KEY=sk-...
export PM_LLM_CHAT_MODEL=gpt-4o-mini          # 分身决策
export PM_LLM_VISION_MODEL=gpt-4o-mini        # 审核 + 多模态理解（需支持图片）
export PM_LLM_EMBED_MODEL=text-embedding-3-small   # 需支持 dimensions=128
export PM_LLM_RPS=50 PM_LLM_TPM=1000000       # 按厂商配额设置
bin/server -personas 1000
```

- 审核与理解用视觉模型 + JSON 输出实现，不依赖厂商专用审核接口；模型漏字段、输出非 JSON 都按可重试处理，绝不默认放行。
- **切换 embedding 模型时自动重算全部分身向量**（不同模型的向量不可比较），模型名记录在 `meta` 表。
- 生成的评论在外发前会**二次审核**；审核不可用时降级为只点赞（fail closed）。
- 评论通过 **outbox** 投递到 `PM_PUBLISH_URL`（POST JSON，带 `Idempotency-Key: comment-<post>-<persona>`），至少一次投递、指数退避重试，下游按幂等键去重。

> 注意：真实模型接入已用模拟的 OpenAI 服务做了单测（请求格式、图片、错误分类、维度校验），**但还没有对真实厂商跑过端到端**，首次接入请先小流量验证 prompt 效果与 JSON 稳定性。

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
internal/provider mock 实现、HTTP client/server、OpenAI 兼容真实模型实现
internal/publish  评论 outbox 外发（webhook + 幂等键 + 重试）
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
- [x] Dockerfile / docker compose / Prometheus 配置；GitHub Actions CI（gofmt、vet、race、SIGKILL 混沌测试、Docker 镜像构建 + 容器冒烟）
- [x] 真实模型接入：OpenAI 兼容协议（视觉审核、多模态理解、embedding、分身决策），模型切换自动重算向量
- [x] 安全：API token、管理接口 token / 仅本机、按作者限流；配置全部支持环境变量
- [x] 评论二次审核 + outbox 外发（幂等键、重试、失败标记）
- [x] 分身管理接口 + 多实例索引增量同步；已完成任务按保留期自动清理；按 token 限流（TPM）

## 已知问题

1. **SQLite 单写者**：单节点约 1900 写事务/秒（≈137 帖/秒）封顶，多实例只能共享同一台机器上的文件。生产需换 Postgres（SQL 基本兼容，认领需加 `FOR UPDATE SKIP LOCKED`）——**尚未实现**，因为当前环境无法验证。
2. **真实模型未经厂商端到端验证**：协议层有单测，prompt 效果、JSON 稳定性、真实延迟/成本需小流量验证。embedding 维度固定 128，需要模型支持 `dimensions` 参数。
3. **限流为单实例**：请求/token 配额按实例计算，多实例需按实例数切分或改分布式令牌桶。
4. **降级结果不自动补偿**：`degraded=1` 的互动不会在 LLM 恢复后补生成评论。
5. 分身目前只支持新增/修改，不支持删除（会影响历史互动引用，需软删除设计）。
6. `/metrics` 不鉴权（便于集群内 Prometheus 抓取），需在网络层限制访问。

## 后续计划

1. Postgres 存储实现 + 多实例部署压测；心跳批量化、组提交。
2. 小流量接入真实厂商，校准 prompt、成本模型与超时参数。
3. 语义去重缓存、小模型粗筛 + 大模型精排、prompt 前缀缓存，降低成本。
4. 降级互动的异步补偿；分身动态记忆的向量召回；分身软删除。
5. OpenTelemetry 分布式追踪；Grafana 仪表盘；分布式限流。

## 注意

- `Makefile` 默认使用仓库内 `.cache/go-build` 作为构建缓存（可通过 `GOCACHE` 覆盖）。
- 数据默认在 `data/postmatch.db`，`make clean` 清理。
