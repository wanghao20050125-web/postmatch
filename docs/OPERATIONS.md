# 部署、监控与故障处理

## 1. 部署

### 本地（零依赖）
```bash
make run            # 单进程，内嵌 chaos mock，SQLite 落盘 data/postmatch.db
make run-split      # mockdeps 独立进程 + server 通过 HTTP 调用
make docker         # docker compose: mockdeps + server + prometheus(:9091)
```

### 生产拓扑（建议）

```mermaid
flowchart LR
  LB[LB / API Gateway] --> S1[server x N<br/>无状态]
  S1 --> PG[(Postgres 主从<br/>jobs/posts/...)]
  S1 --> V[(向量服务<br/>Qdrant/Milvus)]
  S1 --> AI[模型网关<br/>审核/VLM/LLM 厂商]
  S1 --> PM[Prometheus + Alertmanager + Grafana]
  K[Kafka 可选<br/>热唤醒/削峰] -.-> S1
```

- **server 无状态**，所有状态在 DB；K8s Deployment + HPA（指标用 `pm_queue_backlog` 与 `pm_jobs_in_flight`，而不是 CPU——瓶颈在外部配额）。
- `terminationGracePeriodSeconds` > `-drain-timeout`（默认 10s），保证 SIGTERM 能排空。
- readiness：`/readyz`（DB ping）；liveness：`/healthz`。
- 发布：滚动发布天然安全——旧 Pod 收到 SIGTERM 停止认领、在途任务完成或释放租约，新 Pod 接手。
- 接入 API 与 worker 可以拆成两个 Deployment（同一二进制，加开关），独立扩缩容。

### 配置与密钥

- 所有参数均可通过 `PM_<参数名>` 环境变量设置（命令行优先），密钥（`PM_LLM_API_KEY`、`PM_API_TOKEN`、`PM_ADMIN_TOKEN`、`PM_PUBLISH_TOKEN`）应来自 K8s Secret / 密钥管理服务，不要写在命令行里。
- 示例：[.env.example](../.env.example)。

### 上线安全清单

- [ ] 设置 `PM_API_TOKEN`（或在网关做鉴权）
- [ ] 设置 `PM_ADMIN_TOKEN`；混沌注入接口只在 mock 模式存在，真实模型模式下不会注册
- [ ] `/metrics` 只在集群内暴露
- [ ] `PM_AUTHOR_RPS` 按产品策略设置
- [ ] `PM_LLM_RPS` / `PM_LLM_TPM` = 厂商配额 ÷ 实例数

### 关键配置

| 参数 | 默认 | 调优依据 |
|---|---|---|
| `-interaction-workers` / `-llm-bulkhead` | 128 | Little 定律：所需并发 ≈ 目标决策 QPS × LLM 平均延迟 |
| `-llm-rps` | 1000 | 厂商 RPM/TPM 配额 ÷ 实例数 |
| `-lease` | 15s | > 单阶段 P99 延迟的 2 倍；心跳每 lease/3 续租 |
| `-max-backlog` | 50000 | 超出即 429 load-shedding，保护 DB 与 SLO |
| `-max-attempts` | 6 | 配合 Full Jitter（200ms→10s）约覆盖 30s 级故障 |

## 2. 监控

`/metrics`（Prometheus）关键指标：

| 维度 | 指标 | 看什么 |
|---|---|---|
| 流量 | `pm_ingest_total{result}` | accepted / duplicate / throttled 比例 |
| 积压 | `pm_queue_backlog`、`pm_jobs_in_flight{kind}` | 消费是否跟得上 |
| 延迟 | `pm_post_e2e_seconds`、`pm_stage_duration_seconds{kind,stage}` | SLO 与瓶颈阶段 |
| 依赖 | `pm_provider_calls_total{provider,result}`、`pm_provider_latency_seconds`、`pm_breaker_state` | 外部依赖健康 |
| 可靠性 | `pm_jobs_total{result="retry|dead|lease_lost|breaker_open|released"}`、`pm_leases_reaped_total`、`pm_lease_lost_total` | 重试风暴、毒任务、僵尸 worker |
| 成本 | `pm_tokens_total{provider}`、`pm_decisions_total{action,degraded}` | token 消耗、降级比例 |
| 运行时 | Go collector（goroutines、GC、heap） | 泄漏 |

告警规则见 [deploy/alerts.yml](../deploy/alerts.yml)：熔断打开 >1m、积压持续增长、DLQ 速率、E2E P95 > 30s、频繁 fencing、429 比例。

诊断：`/debug/pprof/*`（`make pprof`）；结构化日志字段 `worker_id / job_id / post_id / stage / attempt / version` 可串起一条帖子的完整生命周期。

## 3. 故障处理手册

| 故障 | 系统自动行为 | 人工动作 |
|---|---|---|
| **LLM 变慢**（500ms→8s） | 单次 8s 超时 → 舱壁限制并发不拖垮审核/理解 → 慢调用计失败，失败率 ≥50% 熔断 → 熔断期间分身决策降级为规则点赞/忽略，任务留在 DB 不 OOM | 看 `pm_provider_latency_seconds`；联系厂商/切备用模型；必要时 `-degrade=false` 让任务排队等恢复后再生成评论 |
| **LLM 完全宕机** | 熔断 Open，快速失败不耗配额；Half-Open 探测自动恢复 | 同上；恢复后对 `degraded=1` 的互动按需补偿 |
| **多模态理解宕机** | 帖子停在 `understand` 阶段，按退避重试 / 熔断延后（不耗 attempt），审核结果已 checkpoint 不重做 | 恢复后自动续跑；超过 attempts 的进 DLQ，可批量重放 |
| **worker 崩溃 / kill -9** | 租约过期 → Reaper 回收 → 其他实例从 checkpoint 继续 | 无需介入（已用真实 SIGKILL 测试验证） |
| **僵尸 worker（长 GC / 分区）** | fencing 拒绝回写，心跳取消其在途调用 | `pm_lease_lost_total` 持续升高时调大 lease 或排查 CPU 饱和 |
| **上游重试风暴** | 唯一键去重，返回 200 duplicate | 无 |
| **流量洪峰** | 积压超过阈值返回 429 + Retry-After；worker 按槽位认领，不会过载 | 扩容 worker / 申请更高配额 |
| **毒任务** | 每次崩溃回收都 attempts+1，最终进 DLQ，不会无限循环 | `SELECT * FROM jobs WHERE state='dead'` 排查；修复后 `UPDATE jobs SET state='ready', attempts=0 WHERE ...` 重放 |
| **下游评论服务故障** | outbox 指数退避重试（1s→5min，最多 10 次），熔断期间不消耗次数；评论已落库不会丢 | 看 `pm_publish_total{result}` 与 `/v1/stats` 的 `outbox.pending`；恢复后自动补发；`publish_failed=1` 的可重置 `UPDATE comments SET publish_failed=0, publish_attempts=0 WHERE publish_failed=1` |
| **生成评论被审核拦截** | 自动改为点赞，`pm_comment_review_total{result="blocked"}` 计数 | 比例异常升高时检查 prompt / 模型版本 |
| **更换 embedding 模型** | 启动时自动重算全部分身向量（耗时与费用 ∝ 分身数） | 先在单实例上完成重算再滚动发布，避免新旧向量混用 |
| **DB 故障** | 接入返回 503；worker 认领失败记录日志并退避；回写失败则租约过期后重做（幂等） | 主从切换；SQLite 单机场景从备份恢复 |

## 4. 数据修复 / 重放

```sql
-- DLQ 列表
SELECT id, kind, ref_id, stage, attempts, last_error FROM jobs WHERE state='dead';
-- 重放（stage 保留，已完成阶段不会重跑）
UPDATE jobs SET state='ready', attempts=0, next_run_at=strftime('%s','now')*1000 WHERE state='dead' AND kind='post';
UPDATE posts SET status='pending' WHERE id IN (SELECT ref_id FROM jobs WHERE kind='post' AND state='ready') AND status='failed';
```
