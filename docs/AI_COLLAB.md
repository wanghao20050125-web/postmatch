# AI 协作复盘

本项目全程使用 AI 编程助手完成编码。工作方式：**人定架构与不变量（`AGENTS.md`）→ AI 按模块生成 → 用测试 / race / chaos / pprof 做客观验收 → 发现问题回灌规则**。下面只记录**真实发生**的问题与修正。

## 1. 开发过程中实际抓到的问题

| # | 问题 | 怎么发现的 | 修正 |
|---|---|---|---|
| 1 | **停机挂死**：`App.Run` 中若 HTTP `Serve` 异常退出（例如端口冲突），worker pool 使用的仍是未取消的父 ctx，dispatcher 永不退出，drain 永远等不到 | 人工 Review 停机路径时逐条推演“哪些 goroutine 靠哪个 ctx 退出” | 新增 `runCtx/stopClaiming`，无论哪种退出原因都先停止认领再 drain |
| 2 | **依赖倒置被破坏**：`pipeline` 为了写 `var _ Store = (*store.Store)(nil)` 直接 import 了 `store` | Review 包依赖方向（违反 AGENTS.md §1） | 编译期断言统一移到组装层 `internal/app` |
| 3 | **Mock 成本模型失真**：首次真实进程 chaos 跑出 comments=465 / likes=5，几乎 100% 生成评论，导致成本估算偏高且不符合产品直觉 | 读 chaos 测试输出的业务分布，而不仅看 PASS | 调整决策阈值，使 忽略/点赞/评论 分布更真实；成本报告随之更新 |
| 4 | **SQLite 语句重复编译**：压测 CPU profile 中 `newStmtContext`（sqlite3_prepare）占 ~9% | `go tool pprof -top` | 热路径 8 条语句预编译（`database/sql` 会按连接自动重新 prepare），`BenchmarkInteractionReads` **-23.7%**（benchstat p=0.002，见 `docs/bench/store_benchstat.txt`） |
| 5 | **环境问题**：本机 `~/Library/Caches/go-build` 是指向未挂载磁盘的断链，`go build` 直接失败 | 首次 `go get` 报错 | Makefile 默认使用仓库内 `.cache/go-build`（可被环境变量覆盖），不修改用户全局环境 |
| 6 | **超时信号丢失语义**：心跳发现租约丢失时，如果只是普通 `cancel()`，pipeline 无法区分“停机”和“被接管”，会错误地尝试 `Release` | 设计 Review | 使用 `context.WithCancelCause(ErrLeaseLost)`，pipeline 用 `context.Cause` 区分 |

## 2. 针对“AI 写 Go 常见 6 个暗坑”的预防落地

| 暗坑 | 本项目中的约束 / 证据 |
|---|---|
| Goroutine 泄漏 | 所有 goroutine 由 `WaitGroup.Go` / `errgroup` 托管；mockdeps 的 `errCh` 缓冲为 1；`goleak.VerifyTestMain` 在 `app`、`resilience` 包强制零残留 |
| 循环里 `time.After` | dispatcher 复用 `time.NewTimer` + `Reset`（Go 1.23+ 语义无需 drain），心跳用 `Ticker`；`grep` 生产代码无 `time.Sleep`、循环内无 `time.After` |
| 持锁做 I/O | 向量索引锁内只做内存扫描；熔断器回调 `OnStateChange` 在**释放锁之后**调用；Mock 计数用原子量 |
| 僵尸 worker 回写 | 每次认领 `version+1`；所有回写事务第一条语句 `fence()`；`TestZombieWorkerIsFenced` 精确复现 |
| 停机被 sleep 卡住 | `resilience.Sleep(ctx)`；chaos 测试断言 SIGTERM 后进程干净退出（实测毫秒级） |
| 数据竞争 | Chaos 配置用 `atomic.Pointer[ChaosConfig]`（Copy-on-Write 热切换）；`go test -race` 全量通过为硬门禁 |

## 3. 经验

- **让 AI 写测试去证明不变量，而不是证明代码能跑**：例如崩溃测试不只断言“最终完成”，还断言“已理解帖子在外部依赖侧的调用计数未增加”，这才证明 checkpoint 是真的。
- **只看 PASS 不够，要读业务输出**：问题 3 是测试全绿时从输出分布里发现的。
- **性能优化必须 profile 驱动并用 benchstat 量化**：问题 4 的收益有统计显著性，而不是“感觉变快”。
