// Package worker runs bounded worker pools over the durable lease queue:
// a dispatcher claims jobs in batches sized to free slots, every job gets a
// heartbeat that extends its lease, and a reaper recycles expired leases.
package worker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wanghao20050125-web/postmatch/internal/domain"
	"github.com/wanghao20050125-web/postmatch/internal/telemetry"
)

// Queue is the lease-queue subset a pool needs.
type Queue interface {
	Claim(ctx context.Context, kind domain.JobKind, owner string, n int, lease time.Duration) ([]domain.Job, error)
	ExtendLease(ctx context.Context, j domain.Job, lease time.Duration) error
}

// HandlerFunc executes one job. The ctx is cancelled with cause
// domain.ErrLeaseLost if the heartbeat discovers the lease was taken over.
type HandlerFunc func(ctx context.Context, j domain.Job)

// PoolConfig configures a Pool.
type PoolConfig struct {
	Kind    domain.JobKind
	Owner   string
	Workers int
	Lease   time.Duration
	// Poll is the fallback polling interval when no wake-up signal arrives
	// (covers jobs enqueued by other instances and delayed retries).
	Poll time.Duration
}

// Pool is a bounded worker pool for one job kind (one bulkhead).
type Pool struct {
	cfg     PoolConfig
	q       Queue
	handle  HandlerFunc
	log     *slog.Logger
	metrics *telemetry.Metrics
	wake    chan struct{}
	active  atomic.Int64
}

// NewPool builds a pool.
func NewPool(cfg PoolConfig, q Queue, h HandlerFunc, m *telemetry.Metrics, log *slog.Logger) *Pool {
	return &Pool{
		cfg: cfg, q: q, handle: h, metrics: m,
		log:  log.With("pool", string(cfg.Kind), "worker_id", cfg.Owner),
		wake: make(chan struct{}, 1),
	}
}

// Notify wakes the dispatcher without blocking (coalesces bursts).
func (p *Pool) Notify() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// Active returns the number of executing jobs.
func (p *Pool) Active() int64 { return p.active.Load() }

// Run dispatches until ctx is cancelled, then waits for in-flight jobs.
// In-flight jobs run under jobCtx (cancelled later, after a drain timeout), so
// a SIGTERM stops claiming immediately but lets running work finish cleanly.
func (p *Pool) Run(ctx, jobCtx context.Context) {
	var wg sync.WaitGroup
	defer wg.Wait()

	slots := make(chan struct{}, p.cfg.Workers)
	timer := time.NewTimer(p.cfg.Poll)
	defer timer.Stop()

	for {
		// Block until at least one worker slot is free: natural backpressure,
		// we never claim (lease) more than we can execute.
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		n := 1
	fill:
		for n < p.cfg.Workers {
			select {
			case slots <- struct{}{}:
				n++
			default:
				break fill
			}
		}

		jobs, err := p.q.Claim(ctx, p.cfg.Kind, p.cfg.Owner, n, p.cfg.Lease)
		if err != nil && ctx.Err() == nil {
			p.log.Error("claim failed", "err", err)
		}
		for range n - len(jobs) {
			<-slots
		}
		for _, j := range jobs {
			wg.Go(func() {
				defer func() { <-slots }()
				p.run(jobCtx, j)
			})
		}
		if err == nil && len(jobs) == n {
			continue // queue likely has more; claim again as slots free up
		}

		timer.Reset(p.cfg.Poll) // Go 1.23+: Reset on an unstopped timer is safe, no drain needed
		select {
		case <-p.wake:
		case <-timer.C:
		case <-ctx.Done():
			return
		}
	}
}

func (p *Pool) run(parent context.Context, j domain.Job) {
	p.active.Add(1)
	p.metrics.InFlight.WithLabelValues(string(p.cfg.Kind)).Inc()
	defer func() {
		p.active.Add(-1)
		p.metrics.InFlight.WithLabelValues(string(p.cfg.Kind)).Dec()
	}()

	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)

	hbDone := make(chan struct{})
	var hb sync.WaitGroup
	hb.Go(func() { p.heartbeat(ctx, cancel, hbDone, j) })

	p.handle(ctx, j)

	close(hbDone)
	hb.Wait()
}

// heartbeat extends the lease every Lease/3. If the lease was lost (a reaper
// recycled it and another worker claimed it), it cancels the job context so
// the handler stops burning money on a result that would be fenced anyway.
func (p *Pool) heartbeat(ctx context.Context, cancel context.CancelCauseFunc, done <-chan struct{}, j domain.Job) {
	t := time.NewTicker(p.cfg.Lease / 3)
	defer t.Stop()
	for {
		select {
		case <-done:
			return
		case <-ctx.Done():
			return
		case <-t.C:
			err := p.q.ExtendLease(ctx, j, p.cfg.Lease)
			switch {
			case err == nil:
			case errors.Is(err, domain.ErrLeaseLost):
				p.log.Warn("heartbeat: lease lost, cancelling job", "job_id", j.ID)
				cancel(domain.ErrLeaseLost)
				return
			case ctx.Err() == nil:
				// Transient DB error: keep trying; worst case the lease
				// expires and the fencing token protects correctness.
				p.log.Warn("heartbeat failed", "job_id", j.ID, "err", err)
			}
		}
	}
}

// Maintainer is the reaper + backlog sampler.
type Maintainer struct {
	Reap     func(ctx context.Context) (int64, error)
	Backlog  func(ctx context.Context) (int64, error)
	Interval time.Duration
	OnReaped func() // wake pools
	Metrics  *telemetry.Metrics
	Log      *slog.Logger
	backlog  atomic.Int64
}

// BacklogValue returns the last sampled backlog (cheap; used per request).
func (m *Maintainer) BacklogValue() int64 { return m.backlog.Load() }

// Run loops until ctx is cancelled.
func (m *Maintainer) Run(ctx context.Context) {
	t := time.NewTicker(m.Interval)
	defer t.Stop()
	for {
		m.tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (m *Maintainer) tick(ctx context.Context) {
	if n, err := m.Reap(ctx); err != nil {
		if ctx.Err() == nil {
			m.Log.Error("reap failed", "err", err)
		}
	} else if n > 0 {
		m.Metrics.Reaped.Add(float64(n))
		m.Log.Warn("reaped expired leases", "count", n)
		if m.OnReaped != nil {
			m.OnReaped()
		}
	}
	if b, err := m.Backlog(ctx); err == nil {
		m.backlog.Store(b)
		m.Metrics.Backlog.Set(float64(b))
	} else if ctx.Err() == nil {
		m.Log.Error("backlog sample failed", "err", err)
	}
}
