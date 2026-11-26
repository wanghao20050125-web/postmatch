// Package resilience contains fault-tolerance primitives: a three-state
// circuit breaker, full-jitter backoff, context-aware sleep and a Guard that
// composes rate limiting + bulkhead + breaker + timeout around a call.
package resilience

import (
	"fmt"
	"sync"
	"time"

	"github.com/wanghao20050125-web/postmatch/internal/domain"
)

// State is a circuit breaker state.
type State int32

const (
	StateClosed State = iota
	StateOpen
	StateHalfOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half_open"
	default:
		return "unknown"
	}
}

// BreakerConfig configures a Breaker.
type BreakerConfig struct {
	Name string
	// WindowSize is the number of most recent outcomes considered.
	WindowSize int
	// MinRequests is the minimum outcomes in the window before tripping.
	MinRequests int
	// FailureRatio in (0,1]: trip when failures/total >= ratio.
	FailureRatio float64
	// OpenTimeout is how long the breaker stays open before probing.
	OpenTimeout time.Duration
	// HalfOpenMaxCalls is the number of concurrent probes allowed in half-open;
	// that many consecutive successes close the breaker.
	HalfOpenMaxCalls int
	// OnStateChange is invoked (outside the lock) on every transition.
	OnStateChange func(name string, from, to State)
	// Now is injectable for tests.
	Now func() time.Time
}

func (c *BreakerConfig) defaults() {
	if c.WindowSize <= 0 {
		c.WindowSize = 50
	}
	if c.MinRequests <= 0 {
		c.MinRequests = 10
	}
	if c.FailureRatio <= 0 || c.FailureRatio > 1 {
		c.FailureRatio = 0.5
	}
	if c.OpenTimeout <= 0 {
		c.OpenTimeout = 5 * time.Second
	}
	if c.HalfOpenMaxCalls <= 0 {
		c.HalfOpenMaxCalls = 3
	}
	if c.Now == nil {
		c.Now = time.Now
	}
}

// Breaker is a count-based sliding-window circuit breaker.
//
// Each Allow() captures the breaker generation; outcomes reported for an older
// generation are ignored, so a slow call that started while closed cannot
// corrupt the statistics of a later half-open probe phase.
type Breaker struct {
	cfg BreakerConfig

	mu         sync.Mutex
	state      State
	generation uint64
	ring       []bool // true = failure
	ringPos    int
	ringLen    int
	failures   int
	openedAt   time.Time
	probes     int // in-flight half-open probes
	probeOK    int // consecutive half-open successes
}

// NewBreaker builds a Breaker with sane defaults for zero fields.
func NewBreaker(cfg BreakerConfig) *Breaker {
	cfg.defaults()
	return &Breaker{cfg: cfg, ring: make([]bool, cfg.WindowSize)}
}

// State returns the current state (advancing open -> half-open if due).
func (b *Breaker) State() State {
	b.mu.Lock()
	from, to, changed := b.maybeHalfOpenLocked()
	s := b.state
	b.mu.Unlock()
	if changed {
		b.notify(from, to)
	}
	return s
}

// Allow asks permission for one call. On success it returns a report func that
// MUST be called exactly once with the call outcome.
func (b *Breaker) Allow() (report func(failure bool), err error) {
	b.mu.Lock()
	from, to, changed := b.maybeHalfOpenLocked()
	switch b.state {
	case StateOpen:
		b.mu.Unlock()
		if changed {
			b.notify(from, to)
		}
		return nil, fmt.Errorf("breaker %s: %w", b.cfg.Name, domain.ErrCircuitOpen)
	case StateHalfOpen:
		if b.probes >= b.cfg.HalfOpenMaxCalls {
			b.mu.Unlock()
			if changed {
				b.notify(from, to)
			}
			return nil, fmt.Errorf("breaker %s half-open probes exhausted: %w", b.cfg.Name, domain.ErrCircuitOpen)
		}
		b.probes++
	}
	gen := b.generation
	b.mu.Unlock()
	if changed {
		b.notify(from, to)
	}

	var once sync.Once
	return func(failure bool) {
		once.Do(func() { b.record(gen, failure) })
	}, nil
}

func (b *Breaker) record(gen uint64, failure bool) {
	b.mu.Lock()
	if gen != b.generation {
		b.mu.Unlock()
		return
	}
	var (
		from    = b.state
		to      State
		changed bool
	)
	switch b.state {
	case StateClosed:
		b.pushLocked(failure)
		if b.ringLen >= b.cfg.MinRequests &&
			float64(b.failures)/float64(b.ringLen) >= b.cfg.FailureRatio {
			b.toLocked(StateOpen)
			to, changed = StateOpen, true
		}
	case StateHalfOpen:
		b.probes--
		if failure {
			b.toLocked(StateOpen)
			to, changed = StateOpen, true
		} else {
			b.probeOK++
			if b.probeOK >= b.cfg.HalfOpenMaxCalls {
				b.toLocked(StateClosed)
				to, changed = StateClosed, true
			}
		}
	}
	b.mu.Unlock()
	if changed {
		b.notify(from, to)
	}
}

func (b *Breaker) pushLocked(failure bool) {
	if b.ringLen == len(b.ring) {
		if b.ring[b.ringPos] {
			b.failures--
		}
	} else {
		b.ringLen++
	}
	b.ring[b.ringPos] = failure
	if failure {
		b.failures++
	}
	b.ringPos = (b.ringPos + 1) % len(b.ring)
}

func (b *Breaker) maybeHalfOpenLocked() (from, to State, changed bool) {
	if b.state == StateOpen && b.cfg.Now().Sub(b.openedAt) >= b.cfg.OpenTimeout {
		b.toLocked(StateHalfOpen)
		return StateOpen, StateHalfOpen, true
	}
	return 0, 0, false
}

func (b *Breaker) toLocked(s State) {
	b.state = s
	b.generation++
	b.probes, b.probeOK = 0, 0
	switch s {
	case StateOpen:
		b.openedAt = b.cfg.Now()
	case StateClosed:
		clear(b.ring)
		b.ringPos, b.ringLen, b.failures = 0, 0, 0
	}
}

func (b *Breaker) notify(from, to State) {
	if b.cfg.OnStateChange != nil {
		b.cfg.OnStateChange(b.cfg.Name, from, to)
	}
}
