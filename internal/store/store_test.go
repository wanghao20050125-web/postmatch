package store

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/wanghao20050125-web/postmatch/internal/domain"
)

func newStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(context.Background(), filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() }) // test cleanup
	return s
}

func TestInsertPostIdempotentUnderConcurrency(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	var wg sync.WaitGroup
	ids := make([]int64, 10)
	dups := make([]bool, 10)
	for i := range 10 {
		wg.Go(func() {
			id, dup, err := s.InsertPost(ctx, domain.Post{IdempotencyKey: "k1", AuthorID: 1, Text: "hi"})
			if err != nil {
				t.Error(err)
			}
			ids[i], dups[i] = id, dup
		})
	}
	wg.Wait()
	fresh := 0
	for i := range ids {
		if ids[i] != ids[0] {
			t.Fatalf("different ids for same key: %v", ids)
		}
		if !dups[i] {
			fresh++
		}
	}
	if fresh != 1 {
		t.Fatalf("exactly one insert must win, got %d", fresh)
	}
	st, err := s.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.Jobs["post"]["ready"] != 1 {
		t.Fatalf("want exactly 1 job, got %v", st.Jobs)
	}
}

func TestZombieWorkerIsFenced(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	now := time.Now()
	s.SetClock(func() time.Time { return now })

	if _, _, err := s.InsertPost(ctx, domain.Post{IdempotencyKey: "z", AuthorID: 1, Text: "x"}); err != nil {
		t.Fatal(err)
	}
	a, err := s.Claim(ctx, domain.KindPost, "A", 1, time.Second)
	if err != nil || len(a) != 1 {
		t.Fatalf("claim A: %v %v", a, err)
	}

	// A stalls past its lease; reaper recycles; B claims and advances.
	now = now.Add(2 * time.Second)
	if n, err := s.Reap(ctx); err != nil || n != 1 {
		t.Fatalf("reap: %d %v", n, err)
	}
	b, err := s.Claim(ctx, domain.KindPost, "B", 1, time.Second)
	if err != nil || len(b) != 1 || b[0].Version <= a[0].Version {
		t.Fatalf("claim B: %v %v", b, err)
	}
	if err := s.SaveModeration(ctx, b[0], domain.ModerationResult{Allowed: true}); err != nil {
		t.Fatal(err)
	}

	// A wakes up and tries to write back a (different) verdict: must be rejected.
	err = s.SaveModeration(ctx, a[0], domain.ModerationResult{Allowed: false})
	if !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("zombie write must be fenced, got %v", err)
	}
	if err := s.ExtendLease(ctx, a[0], time.Second); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("zombie heartbeat must fail, got %v", err)
	}
	p, err := s.GetPost(ctx, a[0].RefID)
	if err != nil {
		t.Fatal(err)
	}
	if p.Status != domain.PostPending {
		t.Fatalf("zombie corrupted post status: %s", p.Status)
	}
}

func TestStageCheckpointAndFanOutIdempotent(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	if err := s.InsertPersonas(ctx, []domain.Persona{
		{ID: 1, OwnerID: 10, Name: "a", Interests: []string{"cat"}, Embedding: make([]float32, 128)},
		{ID: 2, OwnerID: 11, Name: "b", Interests: []string{"dog"}, Embedding: make([]float32, 128)},
	}); err != nil {
		t.Fatal(err)
	}
	pid, _, err := s.InsertPost(ctx, domain.Post{IdempotencyKey: "p", AuthorID: 1, Text: "cat"})
	if err != nil {
		t.Fatal(err)
	}
	claim := func(kind domain.JobKind) domain.Job {
		t.Helper()
		js, err := s.Claim(ctx, kind, "w", 1, time.Minute)
		if err != nil || len(js) != 1 {
			t.Fatalf("claim %s: %v %v", kind, js, err)
		}
		return js[0]
	}
	j := claim(domain.KindPost)
	if err := s.SaveModeration(ctx, j, domain.ModerationResult{Allowed: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveUnderstanding(ctx, j, domain.Understanding{Caption: "c", Tags: []string{"cat"}, Embedding: make([]float32, 128)}); err != nil {
		t.Fatal(err)
	}
	// Simulate crash after understand: release the lease, reclaim, stage must be match.
	if err := s.Release(ctx, j, time.Now(), "crash"); err != nil {
		t.Fatal(err)
	}
	j = claim(domain.KindPost)
	if j.Stage != domain.StageMatch {
		t.Fatalf("resume stage = %s, want match", j.Stage)
	}
	cands := []domain.Candidate{{PersonaID: 1, Score: .9}, {PersonaID: 2, Score: .8}, {PersonaID: 1, Score: .9}}
	n, _, err := s.CompleteMatch(ctx, j, cands)
	if err != nil || n != 2 {
		t.Fatalf("fan-out created %d, err %v", n, err)
	}

	for range 2 {
		ij := claim(domain.KindInteraction)
		in, err := s.GetInteraction(ctx, ij.RefID)
		if err != nil {
			t.Fatal(err)
		}
		d := domain.Decision{Action: domain.ActionComment, Comment: "nice"}
		if _, err := s.CompleteInteraction(ctx, ij, in, 1, d, "m"); err != nil {
			t.Fatal(err)
		}
		// Replaying the same job must be fenced (job already done).
		if _, err := s.CompleteInteraction(ctx, ij, in, 1, d, "m"); !errors.Is(err, domain.ErrLeaseLost) {
			t.Fatalf("replay must be fenced: %v", err)
		}
	}
	p, err := s.GetPost(ctx, pid)
	if err != nil {
		t.Fatal(err)
	}
	if p.Status != domain.PostDone || p.CompletedAt == nil {
		t.Fatalf("post must be done: %+v", p)
	}
	st, err := s.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.Comments != 2 || st.DupComments != 0 {
		t.Fatalf("comments=%d dup=%d", st.Comments, st.DupComments)
	}
	aff, err := s.AuthorAffinity(ctx, 1, []int64{1, 2, 3})
	if err != nil || aff[1] != 1 || aff[2] != 1 || aff[3] != 0 {
		t.Fatalf("affinity %v %v", aff, err)
	}
}

func TestDeadLetterInteractionCompletesPost(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	pid, _, err := s.InsertPost(ctx, domain.Post{IdempotencyKey: "d", AuthorID: 1, Text: "x"})
	if err != nil {
		t.Fatal(err)
	}
	js, _ := s.Claim(ctx, domain.KindPost, "w", 1, time.Minute) // error surfaced by len check
	if len(js) != 1 {
		t.Fatal("no job")
	}
	if _, _, err := s.CompleteMatch(ctx, js[0], []domain.Candidate{{PersonaID: 5, Score: 1}}); err != nil {
		t.Fatal(err)
	}
	ij, _ := s.Claim(ctx, domain.KindInteraction, "w", 1, time.Minute) // error surfaced by len check
	if len(ij) != 1 {
		t.Fatal("no interaction job")
	}
	if err := s.DeadLetter(ctx, ij[0], "boom"); err != nil {
		t.Fatal(err)
	}
	p, _ := s.GetPost(ctx, pid) // error surfaced by status check
	if p.Status != domain.PostDone {
		t.Fatalf("post with only dead interactions must complete, got %s", p.Status)
	}
}
