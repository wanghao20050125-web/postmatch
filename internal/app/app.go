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
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/semaphore"
	"golang.org/x/time/rate"

	"github.com/wanghao20050125-web/postmatch/internal/api"
	"github.com/wanghao20050125-web/postmatch/internal/domain"
	"github.com/wanghao20050125-web/postmatch/internal/pipeline"
	"github.com/wanghao20050125-web/postmatch/internal/provider/httpapi"
	"github.com/wanghao20050125-web/postmatch/internal/provider/mock"
	"github.com/wanghao20050125-web/postmatch/internal/provider/openai"
	"github.com/wanghao20050125-web/postmatch/internal/publish"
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
	_ publish.Outbox        = (*store.Store)(nil)
	_ pipeline.Moderator    = (*httpapi.Client)(nil)
	_ pipeline.Understander = (*httpapi.Client)(nil)
	_ pipeline.Decider      = (*httpapi.Client)(nil)
	_ pipeline.Decider      = (*mock.Suite)(nil)
	_ Embedder              = (*mock.Suite)(nil)
	_ Embedder              = (*httpapi.Client)(nil)
	_ Embedder              = (*openai.Client)(nil)
	_ pipeline.Decider      = (*openai.Client)(nil)
	_ api.PersonaService    = (*App)(nil)
)

// Embedder embeds persona profiles into the same space as post understanding.
type Embedder interface {
	EmbedTexts(ctx context.Context, texts []string) ([][]float32, error)
	EmbeddingModel() string
}

// DepConfig configures the guard around one external dependency.
type DepConfig struct {
	RPS      float64 // vendor request quota (requests/second)
	Burst    int
	TPM      float64 // vendor token quota (tokens/minute), 0 = off
	Bulkhead int64
	Timeout  time.Duration
}

// LLMConfig selects a real OpenAI-compatible provider (empty BaseURL = mocks).
type LLMConfig struct {
	BaseURL     string
	APIKey      string
	ChatModel   string
	VisionModel string
	EmbedModel  string
}

// Config is the full runtime configuration.
type Config struct {
	Addr               string
	DBPath             string
	ProvidersURL       string // remote mockdeps; ignored when LLM.BaseURL is set
	LLM                LLMConfig
	WorkerID           string
	PostWorkers        int
	InteractionWorkers int
	Lease              time.Duration
	Poll               time.Duration
	ReapInterval       time.Duration
	DrainTimeout       time.Duration
	MaxBacklog         int64
	SeedPersonas       int
	PersonaRefresh     time.Duration // pick up persona edits made via peers
	JobRetention       time.Duration // delete finished jobs older than this (0 = keep)

	APIToken    string
	AdminToken  string
	AuthorRPS   float64 // per-author ingest rate (0 = off)
	AuthorBurst int

	PublishURL   string // downstream comment service webhook
	PublishToken string

	Moderation DepConfig
	Understand DepConfig
	Decide     DepConfig
	Publish    DepConfig
	Breaker    resilience.BreakerConfig
	Pipeline   pipeline.Config

	// Embedded mock chaos (only when no remote provider is configured).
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
		PersonaRefresh: 10 * time.Second, JobRetention: 7 * 24 * time.Hour,
		AuthorRPS: 1, AuthorBurst: 5,
		Moderation: DepConfig{RPS: 2000, Burst: 200, Bulkhead: 32, Timeout: 2 * time.Second},
		Understand: DepConfig{RPS: 1000, Burst: 100, Bulkhead: 32, Timeout: 5 * time.Second},
		Decide:     DepConfig{RPS: 1000, Burst: 100, TPM: 30_000_000, Bulkhead: 128, Timeout: 8 * time.Second},
		Publish:    DepConfig{RPS: 1000, Burst: 100, Bulkhead: 32, Timeout: 5 * time.Second},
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
	cfg       Config
	log       *slog.Logger
	Store     *store.Store
	Metrics   *telemetry.Metrics
	Mock      *mock.Suite // nil when using remote providers
	embedder  Embedder
	index     *vector.Index
	watermark atomic.Int64 // persona updated_at already applied to the index
	postPool  *worker.Pool
	intPool   *worker.Pool
	maint     *worker.Maintainer
	publisher *publish.Publisher // nil when no sink configured
	breakers  map[string]*resilience.Breaker
	handler   http.Handler
	ln        net.Listener
}

// New builds the App: opens DB, picks providers, seeds/re-embeds personas,
// builds the vector index and wires pools, publisher and HTTP API.
func New(ctx context.Context, cfg Config, log *slog.Logger) (*App, error) {
	st, err := store.Open(ctx, cfg.DBPath)
	if err != nil {
		return nil, err
	}
	a := &App{cfg: cfg, log: log, Store: st, Metrics: telemetry.NewMetrics(), breakers: map[string]*resilience.Breaker{}}

	var (
		mod  pipeline.Moderator
		und  pipeline.Understander
		dec  pipeline.Decider
		pv   func(ctx context.Context) (any, error)
		sink publish.Sink
	)
	webhook := func(url string) publish.Sink {
		return &publish.Webhook{URL: url, Token: cfg.PublishToken, HTTP: &http.Client{}}
	}
	switch {
	case cfg.LLM.BaseURL != "":
		c, err := openai.New(openai.Config{
			BaseURL: cfg.LLM.BaseURL, APIKey: cfg.LLM.APIKey, ChatModel: cfg.LLM.ChatModel,
			VisionModel: cfg.LLM.VisionModel, EmbedModel: cfg.LLM.EmbedModel,
		})
		if err != nil {
			_ = st.Close() // already failing
			return nil, err
		}
		mod, und, dec, a.embedder = c, c, c, c
		log.Info("using OpenAI-compatible provider", "base_url", cfg.LLM.BaseURL, "chat_model", cfg.LLM.ChatModel, "embed_model", c.EmbeddingModel())
	case cfg.ProvidersURL != "":
		c := httpapi.NewClient(cfg.ProvidersURL)
		mod, und, dec, a.embedder = c, c, c, c
		pv = func(ctx context.Context) (any, error) { return c.Stats(ctx) }
		sink = webhook(strings.TrimRight(cfg.ProvidersURL, "/") + "/v1/publish")
	default:
		a.Mock = mock.NewSuite(cfg.ModerationChaos, cfg.UnderstandChaos, cfg.DecideChaos)
		mod, und, dec, a.embedder = a.Mock, a.Mock, a.Mock, a.Mock
		pv = func(context.Context) (any, error) { return a.Mock.Counters.Snapshot(), nil }
		sink = publish.SinkFunc(func(ctx context.Context, c store.OutboxComment) error {
			_, err := a.Mock.Publish(ctx, mock.PublishRequest{
				IdempotencyKey: c.IdempotencyKey(), PostID: c.PostID, PersonaID: c.PersonaID, Content: c.Content,
			})
			return err
		})
	}
	if cfg.PublishURL != "" {
		sink = webhook(cfg.PublishURL)
	}

	if err := a.loadIndex(ctx); err != nil {
		_ = st.Close() // already failing
		return nil, err
	}

	if sink != nil {
		a.publisher = (&publish.Publisher{
			Store: st, Sink: sink, Guard: a.guard("publish", cfg.Publish),
			Batch: 100, Concurrency: 16, Lease: 30 * time.Second, Interval: time.Second, MaxAttempts: 10,
			Metrics: a.Metrics, Log: log,
		}).Init()
	} else {
		log.Warn("no comment sink configured (-publish-url): comments are stored but not delivered")
	}

	pl := pipeline.New(cfg.Pipeline, pipeline.Deps{
		Store: st, Index: a.index, Moderator: mod, Understand: und, Decider: dec,
		ModGuard: a.guard("moderation", cfg.Moderation),
		UndGuard: a.guard("understand", cfg.Understand),
		DecGuard: a.guard("decide", cfg.Decide),
		Metrics:  a.Metrics, Log: log,
		OnFanOut: func() { a.intPool.Notify() },
		OnComment: func() {
			if a.publisher != nil {
				a.publisher.Notify()
			}
		},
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
		OnIngest: a.postPool.Notify, Mock: a.Mock, Providers: pv, Breakers: a.breakerStates, Personas: a,
		APIToken: cfg.APIToken, AdminToken: cfg.AdminToken,
	}
	if cfg.AuthorRPS > 0 {
		srv.AuthorLimit = api.NewKeyedLimiter(cfg.AuthorRPS, cfg.AuthorBurst, 200_000)
	}
	a.handler = srv.Handler()
	return a, nil
}

const metaEmbeddingModel = "embedding_model"

// loadIndex seeds personas on an empty DB, re-embeds every persona if the
// embedding model changed (vectors from different models are not comparable),
// then loads the in-memory index.
func (a *App) loadIndex(ctx context.Context) error {
	n, err := a.Store.CountPersonas(ctx)
	if err != nil {
		return fmt.Errorf("count personas: %w", err)
	}
	model := a.embedder.EmbeddingModel()
	if n == 0 && a.cfg.SeedPersonas > 0 {
		start := time.Now()
		if err := a.embedAndSave(ctx, seed.Personas(a.cfg.SeedPersonas, 42)); err != nil {
			return fmt.Errorf("seed personas: %w", err)
		}
		a.log.Info("seeded personas", "count", a.cfg.SeedPersonas, "model", model, "took", time.Since(start))
	} else if stored, err := a.Store.GetMeta(ctx, metaEmbeddingModel); err != nil {
		return err
	} else if n > 0 && stored != model {
		start := time.Now()
		a.log.Warn("embedding model changed; re-embedding all personas", "from", stored, "to", model, "personas", n)
		var all []domain.Persona
		if err := a.Store.ForEachPersona(ctx, func(p domain.Persona) { all = append(all, p) }); err != nil {
			return err
		}
		if err := a.embedAndSave(ctx, all); err != nil {
			return fmt.Errorf("re-embed personas: %w", err)
		}
		a.log.Info("re-embedded personas", "count", len(all), "took", time.Since(start))
	}
	if err := a.Store.SetMeta(ctx, metaEmbeddingModel, model); err != nil {
		return err
	}

	a.index = vector.NewIndex(0)
	start := time.Now()
	wm, err := a.Store.MaxPersonaUpdate(ctx)
	if err != nil {
		return err
	}
	if err := a.Store.ForEachPersona(ctx, func(p domain.Persona) { a.index.Add(p.ID, p.OwnerID, p.Embedding) }); err != nil {
		return err
	}
	a.watermark.Store(wm)
	a.log.Info("vector index loaded", "personas", a.index.Len(), "took", time.Since(start))
	return nil
}

func (a *App) embedAndSave(ctx context.Context, ps []domain.Persona) error {
	const batch = 256
	for i := 0; i < len(ps); i += batch {
		chunk := ps[i:min(i+batch, len(ps))]
		texts := make([]string, len(chunk))
		for j, p := range chunk {
			texts[j] = p.ProfileText()
		}
		vecs, err := a.embedder.EmbedTexts(ctx, texts)
		if err != nil {
			return err
		}
		if len(vecs) != len(chunk) {
			return fmt.Errorf("embedder returned %d vectors for %d texts", len(vecs), len(chunk))
		}
		for j := range chunk {
			chunk[j].Embedding = vecs[j]
		}
		if err := a.Store.UpsertPersonas(ctx, chunk); err != nil {
			return err
		}
	}
	return nil
}

// UpsertPersona embeds, persists and indexes a persona (PUT /v1/personas/{id}).
// Peer instances pick the change up via refreshPersonas.
func (a *App) UpsertPersona(ctx context.Context, p domain.Persona) (domain.Persona, error) {
	if err := a.embedAndSave(ctx, []domain.Persona{p}); err != nil {
		return p, err
	}
	saved, err := a.Store.GetPersona(ctx, p.ID)
	if err != nil {
		return p, err
	}
	a.index.Add(saved.ID, saved.OwnerID, saved.Embedding)
	return saved, nil
}

func (a *App) refreshPersonas(ctx context.Context) {
	wm, err := a.Store.PersonasUpdatedSince(ctx, a.watermark.Load(), func(p domain.Persona) {
		a.index.Add(p.ID, p.OwnerID, p.Embedding)
	})
	if err != nil {
		if ctx.Err() == nil {
			a.log.Error("persona refresh failed", "err", err)
		}
		return
	}
	a.watermark.Store(wm)
}

func (a *App) purgeJobs(ctx context.Context) {
	n, err := a.Store.PurgeDoneJobs(ctx, a.cfg.JobRetention, 5000)
	if err != nil && ctx.Err() == nil {
		a.log.Error("job retention purge failed", "err", err)
	}
	if n > 0 {
		a.Metrics.Purged.Add(float64(n))
		a.log.Info("purged finished jobs", "count", n, "older_than", a.cfg.JobRetention)
	}
}

// every runs fn immediately and then every d until ctx is done.
func every(ctx context.Context, d time.Duration, fn func(context.Context)) {
	t := time.NewTicker(d)
	defer t.Stop()
	for {
		fn(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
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
	if dc.TPM > 0 {
		perSec := dc.TPM / 60
		g.TokenLimiter = rate.NewLimiter(rate.Limit(perSec), max(int(perSec), 8192))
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
	wg.Go(func() { every(maintCtx, a.cfg.PersonaRefresh, a.refreshPersonas) })
	if a.cfg.JobRetention > 0 {
		wg.Go(func() { every(maintCtx, time.Hour, a.purgeJobs) })
	}
	if a.publisher != nil {
		wg.Go(func() { a.publisher.Run(maintCtx) })
	}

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
