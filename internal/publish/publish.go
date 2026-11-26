// Package publish delivers persona comments from the transactional outbox
// (comments table) to the downstream comment service, at-least-once, with a
// stable idempotency key per (post, persona) so the receiver can dedupe.
package publish

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/wanghao20050125-web/postmatch/internal/domain"
	"github.com/wanghao20050125-web/postmatch/internal/resilience"
	"github.com/wanghao20050125-web/postmatch/internal/store"
	"github.com/wanghao20050125-web/postmatch/internal/telemetry"
)

// Sink is the downstream comment service.
type Sink interface {
	Publish(ctx context.Context, c store.OutboxComment) error
}

// Outbox is the persistence the publisher needs.
type Outbox interface {
	ClaimOutbox(ctx context.Context, n int, lease time.Duration) ([]store.OutboxComment, error)
	MarkPublished(ctx context.Context, id int64) error
	MarkPublishRetry(ctx context.Context, id int64, at time.Time, cause string, final bool) error
}

// Webhook POSTs comments as JSON with an Idempotency-Key header.
type Webhook struct {
	URL   string
	Token string // optional bearer token
	HTTP  *http.Client
}

// Publish implements Sink. 2xx and 409 (already exists) count as delivered.
func (w *Webhook) Publish(ctx context.Context, c store.OutboxComment) error {
	body, err := json.Marshal(c)
	if err != nil {
		return domain.Permanent(err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.URL, bytes.NewReader(body))
	if err != nil {
		return domain.Permanent(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", c.IdempotencyKey())
	if w.Token != "" {
		req.Header.Set("Authorization", "Bearer "+w.Token)
	}
	resp, err := w.HTTP.Do(req)
	if err != nil {
		return domain.Retryable(fmt.Errorf("publish transport: %w", err))
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096)) // drain for keep-alive
	switch {
	case resp.StatusCode/100 == 2, resp.StatusCode == http.StatusConflict:
		return nil
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		return domain.Retryable(fmt.Errorf("publish: http %d", resp.StatusCode))
	default:
		return domain.Permanent(fmt.Errorf("publish: http %d", resp.StatusCode))
	}
}

// SinkFunc adapts a function to Sink (embedded mock).
type SinkFunc func(ctx context.Context, c store.OutboxComment) error

// Publish implements Sink.
func (f SinkFunc) Publish(ctx context.Context, c store.OutboxComment) error { return f(ctx, c) }

// Publisher drains the outbox.
type Publisher struct {
	Store       Outbox
	Sink        Sink
	Guard       *resilience.Guard
	Batch       int
	Concurrency int
	Lease       time.Duration
	Interval    time.Duration
	MaxAttempts int
	Metrics     *telemetry.Metrics
	Log         *slog.Logger

	wake chan struct{}
}

// Init must be called before Run/Notify.
func (p *Publisher) Init() *Publisher {
	p.wake = make(chan struct{}, 1)
	return p
}

// Notify wakes the publisher (non-blocking, coalescing).
func (p *Publisher) Notify() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// Run loops until ctx is cancelled.
func (p *Publisher) Run(ctx context.Context) {
	timer := time.NewTimer(p.Interval)
	defer timer.Stop()
	for {
		n, err := p.drainOnce(ctx)
		if err != nil && ctx.Err() == nil {
			p.Log.Error("outbox drain failed", "err", err)
		}
		if err == nil && n == p.Batch {
			continue
		}
		timer.Reset(p.Interval) // Go 1.23+ timer semantics: no drain needed
		select {
		case <-ctx.Done():
			return
		case <-p.wake:
		case <-timer.C:
		}
	}
}

func (p *Publisher) drainOnce(ctx context.Context) (int, error) {
	batch, err := p.Store.ClaimOutbox(ctx, p.Batch, p.Lease)
	if err != nil || len(batch) == 0 {
		return 0, err
	}
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(p.Concurrency)
	for _, c := range batch {
		g.Go(func() error {
			p.deliver(gctx, c)
			return nil
		})
	}
	return len(batch), g.Wait()
}

func (p *Publisher) deliver(ctx context.Context, c store.OutboxComment) {
	_, err := resilience.Call(ctx, p.Guard, func(cctx context.Context) (struct{}, error) {
		return struct{}{}, p.Sink.Publish(cctx, c)
	})
	// Bookkeeping must survive shutdown, otherwise a delivered comment would be re-sent.
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	log := p.Log.With("comment_id", c.ID, "post_id", c.PostID, "persona_id", c.PersonaID)
	switch {
	case err == nil:
		p.Metrics.PublishTotal.WithLabelValues("ok").Inc()
		if err := p.Store.MarkPublished(wctx, c.ID); err != nil {
			log.Error("mark published failed (will be re-sent; receiver dedupes)", "err", err)
		}
	case ctx.Err() != nil:
		// Shutdown: lease expires and the comment is retried by a peer.
	default:
		final := !domain.IsRetryable(err) || c.Attempts+1 >= p.MaxAttempts
		at := time.Now().Add(resilience.FullJitter(c.Attempts, time.Second, 5*time.Minute))
		if errors.Is(err, domain.ErrCircuitOpen) {
			final = false
		}
		result := "retry"
		if final {
			result = "failed"
			log.Error("comment delivery failed permanently", "err", err)
		}
		p.Metrics.PublishTotal.WithLabelValues(result).Inc()
		if err := p.Store.MarkPublishRetry(wctx, c.ID, at, err.Error(), final); err != nil {
			log.Error("mark publish retry failed", "err", err)
		}
	}
}
