// Package app wires the whole system. cmd/server only parses flags and calls
// app.New + Run; integration tests use the same wiring in-process.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"
	"golang.org/x/time/rate"

	"github.com/wanghao20050125-web/postmatch/internal/api"
	"github.com/wanghao20050125-web/postmatch/internal/domain"
	"github.com/wanghao20050125-web/postmatch/internal/pipeline"
	"github.com/wanghao20050125-web/postmatch/internal/provider/httpapi"
	"github.com/wanghao20050125-web/postmatch/internal/provider/mock"
	"github.com/wanghao20050125-web/postmatch/internal/resilience"
	"github.com/wanghao20050125-web/postmatch/internal/seed"
	"github.com/wanghao20050125-web/postmatch/internal/store"
	"github.com/wanghao20050125-web/postmatch/internal/telemetry"
	"github.com/wanghao20050125-web/postmatch/internal/vector"
	"github.com/wanghao20050125-web/postmatch/internal/worker"
)

// Compile-time checks that concrete types satisfy consumer-side interfaces.
var (
	_ pipeline.Store        = (*store.Store)(nil)
	_ api.Store             = (*store.Store)(nil)
	_ worker.Queue          = (*store.Store)(nil)
	_ pipeline.Moderator    = (*httpapi.Client)(nil)
	_ pipeline.Understander = (*httpapi.Client)(nil)
	_ pipeline.Decider      = (*httpapi.Client)(nil)
	_ pipeline.Decider      = (*mock.Suite)(nil)
)

// DepConfig configures the guard around one external dependency.
type DepConfig struct {
	RPS      float64 // vendor quota model (requests/second)
	Burst    int
	Bulkhead int64
	Timeout  time.Duration
}

// Config is the full runtime configuration.
type Config struct {
	Addr               string
	DBPath             string
	ProvidersURL       string // empty => embedded mocks
	WorkerID           string
	PostWorkers        int
	InteractionWorkers int
	Lease              time.Duration
	Poll               time.Duration
	ReapInterval       time.Duration
	DrainTimeout       time.Duration
	MaxBacklog         int64
	SeedPersonas       int

	Moderation DepConfig
	Understand DepConfig
	Decide     DepConfig
	Breaker    resilience.BreakerConfig
	Pipeline   pipeline.Config

	// Embedded mock chaos (ignored when ProvidersURL is set).
	ModerationChaos mock.ChaosConfig
	UnderstandChaos mock.ChaosConfig
	DecideChaos     mock.ChaosConfig
}

// DefaultConfig returns production-like defaults for a laptop.
func DefaultConfig() Config {
	return Config{
		Addr: ":8080", DBPath: "postmatch.db", WorkerID: "worker-1",
		PostWorkers: 32, InteractionWorkers: 128,
		Lease: 15 * time.Second, Poll: 500 * time.Millisecond, ReapInterval: 2 * time.Second,
		DrainTimeout: 10 * time.Second, MaxBacklog: 50_000, SeedPersonas: 10_000,
		Moderation: DepConfig{RPS: 2000, Burst: 200, Bulkhead: 32, Timeout: 2 * time.Second},
		Understand: DepConfig{RPS: 1000, Burst: 100, Bulkhead: 32, Timeout: 5 * time.Second},
		Decide:     DepConfig{RPS: 1000, Burst: 100, Bulkhead: 128, Timeout: 8 * time.Second},
		Breaker: resilience.BreakerConfig{
			WindowSize: 50, MinRequests: 20, FailureRatio: 0.5,
			OpenTimeout: 5 * time.Second, HalfOpenMaxCalls: 3,
		},
		Pipeline: pipeline.Config{
			TopK: 5, CandidatePool: 50, MinScore: 0.3, MemoryLimit: 5, MaxAttempts: 6,
			BackoffBase: 200 * time.Millisecond, BackoffMax: 10 * time.Second,
			OpenRetryDelay: 2 * time.Second, DegradeDecisions: true, PersistTimeout: 5 * time.Second,
		},
		ModerationChaos: mock.ChaosConfig{ErrorRate: 0.01, LatencyMin: 20 * time.Millisecond, LatencyMax: 60 * time.Millisecond},
		UnderstandChaos: mock.ChaosConfig{ErrorRate: 0.02, LatencyMin: 100 * time.Millisecond, LatencyMax: 300 * time.Millisecond},
		DecideChaos:     mock.ChaosConfig{ErrorRate: 0.02, LatencyMin: 200 * time.Millisecond, LatencyMax: 600 * time.Millisecond},
	}
}

// App is the assembled system.
type App struct {
	cfg      Config
	log      *slog.Logger
	Store    *store.Store
	Metrics  *telemetry.Metrics
	Mock     *mock.Suite // nil when using remote providers
	postPool *worker.Pool
	intPool  *worker.Pool
	maint    *worker.Maintainer
	breakers map[string]*resilience.Breaker
	handler  http.Handler
	ln       net.Listener
}

// New builds the App: opens DB, seeds personas, builds the vector index.
func New(ctx context.Context, cfg Config, log *slog.Logger) (*App, error) {
	st, err := store.Open(ctx, cfg.DBPath)
	if err != nil {
		return nil, err
	}
	a := &App{cfg: cfg, log: log, Store: st, Metrics: telemetry.NewMetrics(), breakers: map[string]*resilience.Breaker{}}

	idx, err := a.loadIndex(ctx)
	if err != nil {
		_ = st.Close() // already failing
		return nil, err
	}

	var (
		mod pipeline.Moderator
		und pipeline.Understander
		dec pipeline.Decider
		pv  func(ctx context.Context) (any, error)
	)
	if cfg.ProvidersURL != "" {
		c := httpapi.NewClient(cfg.ProvidersURL)
		mod, und, dec = c, c, c
		pv = func(ctx context.Context) (any, error) { return c.Stats(ctx) }
	} else {
		a.Mock = mock.NewSuite(cfg.ModerationChaos, cfg.UnderstandChaos, cfg.DecideChaos)
		mod, und, dec = a.Mock, a.Mock, a.Mock
		pv = func(context.Context) (any, error) { return a.Mock.Counters.Snapshot(), nil }
	}

	pl := pipeline.New(cfg.Pipeline, pipeline.Deps{
		Store: st, Index: idx, Moderator: mod, Understand: und, Decider: dec,
		ModGuard: a.guard("moderation", cfg.Moderation),
		UndGuard: a.guard("understand", cfg.Understand),
		DecGuard: a.guard("decide", cfg.Decide),
		Metrics:  a.Metrics, Log: log,
		OnFanOut: func() { a.intPool.Notify() },
	})

	a.postPool = worker.NewPool(worker.PoolConfig{
		Kind: domain.KindPost, Owner: cfg.WorkerID, Workers: cfg.PostWorkers, Lease: cfg.Lease, Poll: cfg.Poll,
	}, st, pl.Handle, a.Metrics, log)
	a.intPool = worker.NewPool(worker.PoolConfig{
		Kind: domain.KindInteraction, Owner: cfg.WorkerID, Workers: cfg.InteractionWorkers, Lease: cfg.Lease, Poll: cfg.Poll,
	}, st, pl.Handle, a.Metrics, log)
	a.maint = &worker.Maintainer{
		Reap: st.Reap, Backlog: st.Backlog, Interval: cfg.ReapInterval,
		OnReaped: func() { a.postPool.Notify(); a.intPool.Notify() },
		Metrics:  a.Metrics, Log: log,
	}

	srv := &api.Server{
		Store: st, Metrics: a.Metrics, Log: log, Backlog: a.maint.BacklogValue, MaxBacklog: cfg.MaxBacklog,
		OnIngest: a.postPool.Notify, Mock: a.Mock, Providers: pv, Breakers: a.breakerStates,
	}
	a.handler = srv.Handler()
	return a, nil
}

func (a *App) loadIndex(ctx context.Context) (*vector.Index, error) {
	n, err := a.Store.CountPersonas(ctx)
	if err != nil {
		return nil, fmt.Errorf("count personas: %w", err)
	}
	if n == 0 && a.cfg.SeedPersonas > 0 {
		start := time.Now()
		ps := seed.Personas(a.cfg.SeedPersonas, 42)
		for i := 0; i < len(ps); i += 5000 {
			if err := a.Store.InsertPersonas(ctx, ps[i:min(i+5000, len(ps))]); err != nil {
				return nil, fmt.Errorf("seed personas: %w", err)
			}
		}
		a.log.Info("seeded personas", "count", len(ps), "took", time.Since(start))
	}
	idx := vector.NewIndex(0)
	start := time.Now()
	if err := a.Store.ForEachPersona(ctx, func(p domain.Persona) { idx.Add(p.ID, p.OwnerID, p.Embedding) }); err != nil {
		return nil, err
	}
	a.log.Info("vector index loaded", "personas", idx.Len(), "took", time.Since(start))
	return idx, nil
}

func (a *App) guard(name string, dc DepConfig) *resilience.Guard {
	bc := a.cfg.Breaker
	bc.Name = name
	bc.OnStateChange = func(n string, from, to resilience.State) {
		a.Metrics.BreakerState.WithLabelValues(n).Set(float64(to))
		a.log.Warn("circuit breaker transition", "provider", n, "from", from.String(), "to", to.String())
	}
	b := resilience.NewBreaker(bc)
	a.breakers[name] = b
	a.Metrics.BreakerState.WithLabelValues(name).Set(0)
	g := &resilience.Guard{
		Name: name, Breaker: b, Timeout: dc.Timeout,
		Observe: func(n string, d time.Duration, err error) {
			res := "ok"
			if err != nil {
				res = "error"
			}
			a.Metrics.ProviderCalls.WithLabelValues(n, res).Inc()
			a.Metrics.ProviderLatency.WithLabelValues(n).Observe(d.Seconds())
		},
	}
	if dc.RPS > 0 {
		g.Limiter = rate.NewLimiter(rate.Limit(dc.RPS), max(dc.Burst, 1))
	}
	if dc.Bulkhead > 0 {
		g.Bulkhead = semaphore.NewWeighted(dc.Bulkhead)
	}
	return g
}

func (a *App) breakerStates() map[string]string {
	out := make(map[string]string, len(a.breakers))
	for n, b := range a.breakers {
		out[n] = b.State().String()
	}
	return out
}

// Handler exposes the HTTP handler (tests).
func (a *App) Handler() http.Handler { return a.handler }

// Listen binds the HTTP listener early so callers know the address.
func (a *App) Listen() (net.Addr, error) {
	ln, err := net.Listen("tcp", a.cfg.Addr)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", a.cfg.Addr, err)
	}
	a.ln = ln
	return ln.Addr(), nil
}

// Run serves until ctx is cancelled, then shuts down gracefully:
//  1. stop accepting HTTP and stop claiming jobs,
//  2. let in-flight jobs finish for up to DrainTimeout,
//  3. cancel the rest (they release their leases for peers),
//  4. close the DB.
func (a *App) Run(ctx context.Context) error {
	if a.ln == nil {
		if _, err := a.Listen(); err != nil {
			return err
		}
	}
	httpSrv := &http.Server{Handler: a.handler, ReadHeaderTimeout: 5 * time.Second}
	jobCtx, cancelJobs := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelJobs()

	var wg sync.WaitGroup
	errCh := make(chan error, 1)
	wg.Go(func() {
		if err := httpSrv.Serve(a.ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	})
	maintCtx, cancelMaint := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelMaint()
	wg.Go(func() { a.maint.Run(maintCtx) })

	runCtx, stopClaiming := context.WithCancel(ctx)
	defer stopClaiming()
	var pools sync.WaitGroup
	pools.Go(func() { a.postPool.Run(runCtx, jobCtx) })
	pools.Go(func() { a.intPool.Run(runCtx, jobCtx) })
	a.log.Info("server started", "addr", a.ln.Addr().String(), "worker_id", a.cfg.WorkerID,
		"embedded_mocks", a.Mock != nil)

	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-errCh:
	}
	stopClaiming()
	a.log.Info("shutting down: draining in-flight jobs", "timeout", a.cfg.DrainTimeout,
		"post_active", a.postPool.Active(), "interaction_active", a.intPool.Active())

	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutCtx); err != nil {
		a.log.Warn("http shutdown", "err", err)
	}

	drained := make(chan struct{})
	go func() { // bounded: exits when pools finish, which cancelJobs guarantees
		pools.Wait()
		close(drained)
	}()
	drainTimer := time.NewTimer(a.cfg.DrainTimeout)
	defer drainTimer.Stop()
	select {
	case <-drained:
	case <-drainTimer.C:
		a.log.Warn("drain timeout: cancelling in-flight jobs (leases released)")
		cancelJobs()
		<-drained
	}
	cancelMaint()
	wg.Wait()
	a.log.Info("shutdown complete")
	return errors.Join(runErr, a.Store.Close())
}
