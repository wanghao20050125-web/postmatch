package domain

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestErrorTaxonomy(t *testing.T) {
	t.Parallel()
	base := errors.New("boom")
	cases := []struct {
		name      string
		err       error
		retryable bool
	}{
		{"nil", nil, false},
		{"permanent", Permanent(base), false},
		{"wrapped permanent", fmt.Errorf("stage x: %w", Permanent(base)), false},
		{"retryable", Retryable(base), true},
		{"circuit", fmt.Errorf("llm: %w", ErrCircuitOpen), true},
		{"deadline", fmt.Errorf("call: %w", context.DeadlineExceeded), true},
		{"unknown", base, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := IsRetryable(tc.err); got != tc.retryable {
				t.Fatalf("IsRetryable(%v)=%v want %v", tc.err, got, tc.retryable)
			}
		})
	}
	if !errors.Is(Permanent(base), base) {
		t.Fatal("classified error must unwrap to cause")
	}
}

func TestNextPostStage(t *testing.T) {
	t.Parallel()
	s, ok := NextPostStage(StageModerate)
	if !ok || s != StageUnderstand {
		t.Fatalf("got %v %v", s, ok)
	}
	s, ok = NextPostStage(StageUnderstand)
	if !ok || s != StageMatch {
		t.Fatalf("got %v %v", s, ok)
	}
	if _, ok := NextPostStage(StageMatch); ok {
		t.Fatal("match is the last post stage")
	}
}
