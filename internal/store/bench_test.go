package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/wanghao20050125-web/postmatch/internal/domain"
)

// BenchmarkInteractionReads measures the read fan-in executed by every persona
// decision job (post + analysis + interaction + persona + memories). It is the
// hottest DB path per pprof (see docs/LOADTEST.md §pprof).
func BenchmarkInteractionReads(b *testing.B) {
	ctx := context.Background()
	s, err := Open(ctx, filepath.Join(b.TempDir(), "b.db"))
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	if err := s.UpsertPersonas(ctx, []domain.Persona{{ID: 1, OwnerID: 9, Name: "p", Interests: []string{"cat"}, Embedding: make([]float32, 128)}}); err != nil {
		b.Fatal(err)
	}
	pid, _, err := s.InsertPost(ctx, domain.Post{IdempotencyKey: "b", AuthorID: 2, Text: "cat", Images: []string{"x"}})
	if err != nil {
		b.Fatal(err)
	}
	js, err := s.Claim(ctx, domain.KindPost, "w", 1, time.Minute)
	if err != nil || len(js) != 1 {
		b.Fatal(err)
	}
	if err := s.SaveUnderstanding(ctx, js[0], domain.Understanding{Caption: "c", Tags: []string{"cat"}, Embedding: make([]float32, 128)}); err != nil {
		b.Fatal(err)
	}
	js[0].Stage = domain.StageMatch
	if _, _, err := s.CompleteMatch(ctx, js[0], []domain.Candidate{{PersonaID: 1, Score: .9}}); err != nil {
		b.Fatal(err)
	}
	ins, err := s.ListInteractions(ctx, pid)
	if err != nil || len(ins) != 1 {
		b.Fatal(err)
	}
	iid := ins[0].ID
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := s.GetInteraction(ctx, iid); err != nil {
				b.Fatal(err)
			}
			if _, err := s.GetPost(ctx, pid); err != nil {
				b.Fatal(err)
			}
			if _, err := s.GetUnderstanding(ctx, pid); err != nil {
				b.Fatal(err)
			}
			if _, err := s.GetPersona(ctx, 1); err != nil {
				b.Fatal(err)
			}
			if _, err := s.RecentMemories(ctx, 1, 5); err != nil {
				b.Fatal(err)
			}
		}
	})
}
