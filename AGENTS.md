# AGENTS.md - Engineering Rules for Go Multimodal Post Matcher

> AI coding agents MUST read this file before changing code. These rules are
> enforced in review; see `docs/AI_COLLAB.md` for the defects they caught.

## 1. Architecture & Layout
- Follow standard Go internal layout:
  - `cmd/server`: flags, config loading, signal handling ONLY (no business logic)
  - `cmd/mockdeps`: fake external AI providers as a separate process (survives worker crashes)
  - `cmd/loadgen`: open-loop staged load generator + markdown report
  - `internal/app`: constructor wiring + graceful shutdown orchestration
  - `internal/domain`: core entities, stage machine, error taxonomy (zero external deps)
  - `internal/pipeline`: orchestration stages (moderate -> understand -> match -> fan-out -> decide), retry / DLQ / degrade policy
  - `internal/worker`: bounded worker pools, lease heartbeat, reaper, backlog sampler
  - `internal/resilience`: circuit breaker, full-jitter backoff, ctx-aware sleep, Guard (rate limit + bulkhead + breaker + timeout)
  - `internal/provider/mock`, `internal/provider/httpapi`: chaos-enabled fakes + HTTP client/server
  - `internal/vector`: embedder + sharded top-K cosine index
  - `internal/store`: persistence (SQLite WAL; Postgres-compatible SQL except `SKIP LOCKED` note)
  - `internal/telemetry`: `log/slog` helpers, Prometheus metrics
- Dependency inversion: define small, focused interfaces at the **consumer** side, not provider side.
- Explicit constructor injection in `internal/app`; do NOT introduce DI frameworks.

## 2. Concurrency & Reliability Invariants (STRICT)
- **No fire-and-forget goroutines**: every goroutine belongs to a bounded worker pool, `sync.WaitGroup.Go`, `errgroup.Group`, or semaphore, and MUST respect `ctx.Done()`.
- **No I/O under locks**: NEVER perform network calls, DB queries, or sleeps while holding a `sync.Mutex`/`sync.RWMutex`.
- **Context propagation**: every I/O and external call accepts `context.Context` with a stage-specific timeout.
- **Retry discipline**: exponential backoff with **Full Jitter**; waits use `resilience.Sleep` (timer + `select` on `ctx.Done()`). NEVER `time.Sleep` in production code, NEVER `time.After` inside loops.
- **Idempotency & Fencing**: every job write-back runs `fence()` first (`WHERE id = ? AND version = ? AND state='leased'`); side effects are guarded by unique keys (`posts.idempotency_key`, `interactions(post_id, persona_id)`, `comments(post_id, persona_id)`).
- **Stage-level isolation (Bulkhead)**: moderation / understanding / LLM decision each have their own semaphore, rate limiter and circuit breaker; post jobs and interaction jobs run in separate worker pools.
- **Checkpoint before advance**: a stage's result is committed together with the stage transition, in one transaction.

## 3. Go Idioms & Anti-Slop Rules
- stdlib `log/slog` JSON logging; attach `job_id`, `post_id`, `stage`, `worker_id` where available.
- Wrap errors with context `fmt.Errorf("stage %s: %w", stage, err)`; classify with `domain.Retryable` / `domain.Permanent` and `errors.Is`.
- NEVER swallow errors (`_ = ...`) without a comment explaining why it is safe.
- No global mutable state (metrics use a per-App registry) so tests run with `t.Parallel()`.
- Keep abstractions thin; no 1-line pass-through wrappers or Java-style factories.

## 4. Verification Gate (Mandatory Before Finishing Any Task)
1. `go vet ./...` and `go vet -tags chaos ./...`
2. `go test -race -count=1 ./...` (goleak is enforced in `TestMain` of concurrent packages)
3. If worker / store / pipeline code changed: `make chaos`
4. If hot-path code changed: `make bench` and compare with `benchstat`.
