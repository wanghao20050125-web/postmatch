package vector

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
)

func randUnit(r *rand.Rand) []float32 {
	v := make([]float32, Dim)
	for i := range v {
		v[i] = float32(r.NormFloat64())
	}
	Normalize(v)
	return v
}

func buildIndex(n int, seed uint64) *Index {
	r := rand.New(rand.NewPCG(seed, seed))
	idx := NewIndex(0)
	for i := range n {
		idx.Add(int64(i+1), int64(i%1000), randUnit(r))
	}
	return idx
}

func TestSearchMatchesNaive(t *testing.T) {
	t.Parallel()
	idx := buildIndex(5000, 1)
	r := rand.New(rand.NewPCG(9, 9))
	for range 20 {
		q := randUnit(r)
		got, err := idx.Search(context.Background(), q, 10, 7)
		if err != nil {
			t.Fatal(err)
		}
		want := idx.SearchNaive(q, 10, 7)
		if len(got) != len(want) {
			t.Fatalf("len %d vs %d", len(got), len(want))
		}
		for i := range got {
			if got[i].ID != want[i].ID {
				t.Fatalf("rank %d: %v vs %v", i, got[i], want[i])
			}
		}
	}
}

func TestSearchExcludesOwner(t *testing.T) {
	t.Parallel()
	idx := NewIndex(4)
	v := Embed(map[string]float32{"cat": 1})
	idx.Add(1, 42, v)
	idx.Add(2, 43, v)
	hits, err := idx.Search(context.Background(), v, 5, 42)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].ID != 2 {
		t.Fatalf("owner not excluded: %v", hits)
	}
}

func TestUpsertAndRemove(t *testing.T) {
	t.Parallel()
	idx := NewIndex(2)
	cat := Embed(map[string]float32{"cat": 1})
	dog := Embed(map[string]float32{"dog": 1})
	idx.Add(1, 10, cat)
	idx.Add(2, 11, cat)
	idx.Add(3, 12, cat)
	idx.Add(1, 10, dog) // upsert: persona 1 changed interests
	if idx.Len() != 3 {
		t.Fatalf("upsert must not duplicate, len=%d", idx.Len())
	}
	hits, _ := idx.Search(context.Background(), dog, 1, -1) // error impossible with background ctx
	if hits[0].ID != 1 {
		t.Fatalf("upserted vector not used: %v", hits)
	}
	if !idx.Remove(1) || idx.Remove(1) {
		t.Fatal("remove semantics")
	}
	idx.Add(5, 13, dog)                                    // same shard as 1/3: positions must stay consistent after swap-remove
	hits, _ = idx.Search(context.Background(), dog, 1, -1) // error impossible with background ctx
	if idx.Len() != 3 || hits[0].ID != 5 {
		t.Fatalf("after remove: len=%d hits=%v", idx.Len(), hits)
	}
}

func TestEmbedSemanticOverlap(t *testing.T) {
	t.Parallel()
	a := Embed(map[string]float32{"cat": 1, "pet": 1, "cute": 1})
	b := Embed(map[string]float32{"cat": 1, "pet": 1, "travel": 1})
	c := Embed(map[string]float32{"stock": 1, "finance": 1, "market": 1})
	if Dot(a, b) <= Dot(a, c) {
		t.Fatalf("overlap should score higher: ab=%f ac=%f", Dot(a, b), Dot(a, c))
	}
}

func BenchmarkSearch(b *testing.B) {
	for _, n := range []int{10_000, 100_000} {
		idx := buildIndex(n, 2)
		q := randUnit(rand.New(rand.NewPCG(3, 3)))
		b.Run(fmt.Sprintf("heap_sharded/n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := idx.Search(context.Background(), q, 20, -1); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("naive_sort/n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = idx.SearchNaive(q, 20, -1)
			}
		})
	}
}
