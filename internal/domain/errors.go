package domain

import (
	"context"
	"errors"
	"fmt"
)

// Sentinel errors forming the error taxonomy. Classify with errors.Is.
var (
	// ErrRetryable marks transient failures (timeouts, 5xx, 429, breaker open).
	ErrRetryable = errors.New("retryable")
	// ErrPermanent marks failures that will never succeed on retry (4xx, bad input).
	ErrPermanent = errors.New("permanent")
	// ErrLeaseLost means the job's fencing token is stale: another worker owns it.
	// Results computed under a lost lease MUST be discarded.
	ErrLeaseLost = errors.New("lease lost")
	// ErrCircuitOpen is returned when a circuit breaker rejects a call.
	ErrCircuitOpen = errors.New("circuit open")
	// ErrNotFound is returned when an entity does not exist.
	ErrNotFound = errors.New("not found")
)

type classified struct {
	class error
	err   error
}

func (c *classified) Error() string   { return fmt.Sprintf("%s: %v", c.class, c.err) }
func (c *classified) Unwrap() []error { return []error{c.class, c.err} }

// Retryable wraps err so errors.Is(err, ErrRetryable) is true.
func Retryable(err error) error {
	if err == nil {
		return nil
	}
	return &classified{class: ErrRetryable, err: err}
}

// Permanent wraps err so errors.Is(err, ErrPermanent) is true.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &classified{class: ErrPermanent, err: err}
}

// IsRetryable decides whether a failed job should be rescheduled.
// Unknown errors default to retryable: at-least-once with bounded attempts is
// safer than silently dropping work.
func IsRetryable(err error) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, ErrPermanent):
		return false
	case errors.Is(err, ErrRetryable), errors.Is(err, ErrCircuitOpen),
		errors.Is(err, context.DeadlineExceeded):
		return true
	default:
		return true
	}
}
