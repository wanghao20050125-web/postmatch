package resilience

import (
	"context"
	"errors"
	"fmt"
	"time"

	"golang.org/x/sync/semaphore"
	"golang.org/x/time/rate"

	"github.com/wanghao20050125-web/postmatch/internal/domain"
)

// Guard protects calls to one external dependency with, in order:
//  1. breaker fast-fail (no quota or slot consumed while open),
//  2. bulkhead (bounded concurrency, isolated per dependency),
//  3. rate limiter (models the vendor RPM quota; waits respect ctx deadline),
//  4. breaker admission + per-call timeout.
//
// All fields are optional; a nil field disables that layer.
type Guard struct {
	Name    string
	Limiter *rate.Limiter
	// TokenLimiter models a tokens-per-minute (TPM) vendor quota; each call
	// reserves its estimated token count (see CallN).
	TokenLimiter *rate.Limiter
	Bulkhead     *semaphore.Weighted
	Breaker      *Breaker
	Timeout      time.Duration
	// Observe is called after every attempted call (not for fast-fails).
	Observe func(name string, d time.Duration, err error)
}

// Call runs fn under the guard. It is a function rather than a method because
// Go methods cannot have type parameters.
func Call[T any](ctx context.Context, g *Guard, fn func(ctx context.Context) (T, error)) (T, error) {
	return CallN(ctx, g, 0, fn)
}

// CallN is Call with an estimated token cost charged against TokenLimiter.
func CallN[T any](ctx context.Context, g *Guard, tokens int, fn func(ctx context.Context) (T, error)) (T, error) {
	var zero T
	if g.Breaker != nil && g.Breaker.State() == StateOpen {
		return zero, fmt.Errorf("guard %s: %w", g.Name, domain.ErrCircuitOpen)
	}
	if g.Bulkhead != nil {
		if err := g.Bulkhead.Acquire(ctx, 1); err != nil {
			return zero, domain.Retryable(fmt.Errorf("guard %s bulkhead: %w", g.Name, err))
		}
		defer g.Bulkhead.Release(1)
	}
	if g.Limiter != nil {
		if err := g.Limiter.Wait(ctx); err != nil {
			return zero, domain.Retryable(fmt.Errorf("guard %s rate limit: %w", g.Name, err))
		}
	}
	if g.TokenLimiter != nil && tokens > 0 {
		// A single request larger than the bucket would never be admitted;
		// clamp so oversized prompts still pass (at the full-bucket rate).
		n := min(tokens, g.TokenLimiter.Burst())
		if err := g.TokenLimiter.WaitN(ctx, n); err != nil {
			return zero, domain.Retryable(fmt.Errorf("guard %s token quota: %w", g.Name, err))
		}
	}
	report := func(bool) {}
	if g.Breaker != nil {
		r, err := g.Breaker.Allow()
		if err != nil {
			return zero, err
		}
		report = r
	}

	callCtx, cancel := ctx, context.CancelFunc(func() {})
	if g.Timeout > 0 {
		callCtx, cancel = context.WithTimeout(ctx, g.Timeout)
	}
	defer cancel()

	start := time.Now()
	res, err := fn(callCtx)
	elapsed := time.Since(start)

	// Only dependency faults count against the breaker: permanent (4xx-like)
	// errors and cancellation by our own parent context do not.
	failure := err != nil && !errors.Is(err, domain.ErrPermanent) && ctx.Err() == nil
	report(failure)
	if g.Observe != nil {
		g.Observe(g.Name, elapsed, err)
	}
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			err = domain.Retryable(fmt.Errorf("guard %s: call timeout after %s: %w", g.Name, g.Timeout, err))
		}
		return zero, err
	}
	return res, nil
}
