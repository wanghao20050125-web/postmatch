package resilience

import (
	"context"
	"math/rand/v2"
	"time"
)

// FullJitter returns a random duration in [0, min(cap, base*2^attempt)).
// See "Exponential Backoff And Jitter" (AWS Architecture Blog).
func FullJitter(attempt int, base, maxDelay time.Duration) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	if attempt > 30 {
		attempt = 30
	}
	ceiling := base << attempt
	if ceiling <= 0 || ceiling > maxDelay {
		ceiling = maxDelay
	}
	if ceiling <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(ceiling)))
}

// Sleep waits for d or until ctx is done. It never uses time.Sleep, so
// graceful shutdown is never blocked by a backoff.
func Sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
