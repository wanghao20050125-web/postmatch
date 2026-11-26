package resilience

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"
	"golang.org/x/sync/semaphore"
	"golang.org/x/time/rate"

	"github.com/wanghao20050125-web/postmatch/internal/domain"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time      { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *fakeClock) Add(d time.Duration) { c.mu.Lock(); c.now = c.now.Add(d); c.mu.Unlock() }

func newTestBreaker(clk *fakeClock, transitions *[]string) *Breaker {
	var mu sync.Mutex
	return NewBreaker(BreakerConfig{
		Name: "t", WindowSize: 10, MinRequests: 4, FailureRatio: 0.5,
		OpenTimeout: time.Second, HalfOpenMaxCalls: 2, Now: clk.Now,
		OnStateChange: func(_ string, from, to State) {
			mu.Lock()
			*transitions = append(*transitions, from.String()+"->"+to.String())
			mu.Unlock()
		},
	})
}

func mustAllow(t *testing.T, b *Breaker) func(bool) {
	t.Helper()
	r, err := b.Allow()
	if err != nil {
		t.Fatalf("unexpected reject: %v", err)
	}
	return r
}

func TestBreakerFullCycle(t *testing.T) {
	t.Parallel()
	clk := &fakeClock{now: time.Unix(0, 0)}
	var tr []string
	b := newTestBreaker(clk, &tr)

	// Below MinRequests: never trips even if all fail.
	for range 3 {
		mustAllow(t, b)(true)
	}
	if b.State() != StateClosed {
		t.Fatal("must stay closed below MinRequests")
	}
	mustAllow(t, b)(true) // 4/4 failures -> open
	if b.State() != StateOpen {
		t.Fatalf("want open, got %v", b.State())
	}
	if _, err := b.Allow(); !errors.Is(err, domain.ErrCircuitOpen) {
		t.Fatalf("want ErrCircuitOpen, got %v", err)
	}

	clk.Add(time.Second) // -> half-open
	p1 := mustAllow(t, b)
	p2 := mustAllow(t, b)
	if _, err := b.Allow(); !errors.Is(err, domain.ErrCircuitOpen) {
		t.Fatal("third probe must be rejected")
	}
	p1(false)
	p2(false) // 2 successes -> closed
	if b.State() != StateClosed {
		t.Fatalf("want closed, got %v", b.State())
	}

	want := []string{"closed->open", "open->half_open", "half_open->closed"}
	if len(tr) != len(want) {
		t.Fatalf("transitions %v want %v", tr, want)
	}
	for i := range want {
		if tr[i] != want[i] {
			t.Fatalf("transitions %v want %v", tr, want)
		}
	}
}

func TestBreakerHalfOpenFailureReopens(t *testing.T) {
	t.Parallel()
	clk := &fakeClock{now: time.Unix(0, 0)}
	var tr []string
	b := newTestBreaker(clk, &tr)
	for range 4 {
		mustAllow(t, b)(true)
	}
	clk.Add(time.Second)
	mustAllow(t, b)(true)
	if b.State() != StateOpen {
		t.Fatalf("probe failure must reopen, got %v", b.State())
	}
}

func TestBreakerIgnoresStaleGeneration(t *testing.T) {
	t.Parallel()
	clk := &fakeClock{now: time.Unix(0, 0)}
	var tr []string
	b := newTestBreaker(clk, &tr)
	slow := mustAllow(t, b) // started while closed
	for range 4 {
		mustAllow(t, b)(true)
	}
	clk.Add(time.Second)
	probe := mustAllow(t, b)
	slow(true) // stale: must not reopen half-open breaker
	if b.State() != StateHalfOpen {
		t.Fatalf("stale report changed state to %v", b.State())
	}
	probe(false)
}

func TestBreakerConcurrentRace(t *testing.T) {
	t.Parallel()
	b := NewBreaker(BreakerConfig{Name: "race", OpenTimeout: time.Millisecond})
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Go(func() {
			for j := range 500 {
				if r, err := b.Allow(); err == nil {
					r((i+j)%3 == 0)
				}
			}
		})
	}
	wg.Wait()
}

func TestGuardBulkheadLimitsConcurrency(t *testing.T) {
	t.Parallel()
	g := &Guard{Name: "bh", Bulkhead: semaphore.NewWeighted(3), Timeout: time.Second}
	var cur, peak atomic.Int32
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			_, _ = Call(context.Background(), g, func(ctx context.Context) (int, error) { // result irrelevant
				n := cur.Add(1)
				for {
					p := peak.Load()
					if n <= p || peak.CompareAndSwap(p, n) {
						break
					}
				}
				_ = Sleep(ctx, 5*time.Millisecond) // error irrelevant in test
				cur.Add(-1)
				return 0, nil
			})
		})
	}
	wg.Wait()
	if peak.Load() > 3 {
		t.Fatalf("bulkhead breached: peak=%d", peak.Load())
	}
}

func TestGuardTimeoutIsRetryableAndTripsBreaker(t *testing.T) {
	t.Parallel()
	b := NewBreaker(BreakerConfig{Name: "slow", MinRequests: 2, WindowSize: 2, FailureRatio: 1})
	g := &Guard{Name: "slow", Breaker: b, Timeout: 10 * time.Millisecond}
	hang := func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, ctx.Err() }
	for range 2 {
		_, err := Call(context.Background(), g, hang)
		if !domain.IsRetryable(err) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("want retryable deadline, got %v", err)
		}
	}
	if _, err := Call(context.Background(), g, hang); !errors.Is(err, domain.ErrCircuitOpen) {
		t.Fatalf("want fast-fail open, got %v", err)
	}
}

func TestGuardPermanentDoesNotTrip(t *testing.T) {
	t.Parallel()
	b := NewBreaker(BreakerConfig{Name: "perm", MinRequests: 2, WindowSize: 2, FailureRatio: 1})
	g := &Guard{Name: "perm", Breaker: b}
	for range 5 {
		_, _ = Call(context.Background(), g, func(context.Context) (int, error) { // expected error
			return 0, domain.Permanent(errors.New("bad request"))
		})
	}
	if b.State() != StateClosed {
		t.Fatal("permanent errors must not open the breaker")
	}
}

func TestGuardTokenQuota(t *testing.T) {
	t.Parallel()
	// 1000 tokens/s, burst 1000: the 2nd 1000-token call must wait ~1s, which
	// exceeds the 200ms ctx deadline -> fast retryable rejection.
	g := &Guard{Name: "tpm", TokenLimiter: rate.NewLimiter(1000, 1000)}
	ok := func(context.Context) (int, error) { return 1, nil }
	if _, err := CallN(context.Background(), g, 1000, ok); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if _, err := CallN(ctx, g, 1000, ok); !domain.IsRetryable(err) || err == nil {
		t.Fatalf("want retryable quota error, got %v", err)
	}
	// Oversized request is clamped to burst instead of failing forever.
	if _, err := CallN(context.Background(), &Guard{Name: "big", TokenLimiter: rate.NewLimiter(1e6, 10)}, 50, ok); err != nil {
		t.Fatalf("oversized request must be clamped: %v", err)
	}
}

func TestFullJitterBounds(t *testing.T) {
	t.Parallel()
	for attempt := range 40 {
		d := FullJitter(attempt, 100*time.Millisecond, 5*time.Second)
		if d < 0 || d >= 5*time.Second {
			t.Fatalf("attempt %d: %v out of bounds", attempt, d)
		}
	}
}

func TestSleepHonorsCancel(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	if err := Sleep(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Fatal("Sleep did not return promptly on cancel")
	}
}

func BenchmarkBreakerAllow(b *testing.B) {
	br := NewBreaker(BreakerConfig{Name: "bench"})
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if r, err := br.Allow(); err == nil {
				r(false)
			}
		}
	})
}
