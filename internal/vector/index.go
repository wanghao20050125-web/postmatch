package vector

import (
	"context"
	"runtime"
	"slices"
	"sync"

	"golang.org/x/sync/errgroup"
)

// Hit is a search result.
type Hit struct {
	ID    int64
	Score float32
}

type shard struct {
	mu     sync.RWMutex
	ids    []int64
	owners []int64
	vecs   []float32 // flat, len = len(ids)*Dim, for cache locality
	pos    map[int64]int
}

// Index is an in-memory brute-force cosine index split into shards that are
// scanned concurrently. Locks guard only memory reads/appends: no I/O ever
// happens under them.
//
// Production path: swap behind the same Search signature for Qdrant / Milvus /
// pgvector (HNSW/IVF) once personas exceed a few million.
type Index struct {
	shards []*shard
}

// NewIndex creates an index with n shards (defaults to GOMAXPROCS).
func NewIndex(n int) *Index {
	if n <= 0 {
		n = runtime.GOMAXPROCS(0)
	}
	idx := &Index{shards: make([]*shard, n)}
	for i := range idx.shards {
		idx.shards[i] = &shard{pos: map[int64]int{}}
	}
	return idx
}

// Add inserts or replaces (upsert) a unit vector. vec must have length Dim.
func (x *Index) Add(id, owner int64, vec []float32) {
	s := x.shards[uint64(id)%uint64(len(x.shards))]
	s.mu.Lock()
	defer s.mu.Unlock()
	if i, ok := s.pos[id]; ok {
		s.owners[i] = owner
		copy(s.vecs[i*Dim:(i+1)*Dim], vec[:Dim])
		return
	}
	s.pos[id] = len(s.ids)
	s.ids = append(s.ids, id)
	s.owners = append(s.owners, owner)
	s.vecs = append(s.vecs, vec[:Dim]...)
}

// Remove deletes a vector (swap-with-last, O(1)). Returns false if absent.
func (x *Index) Remove(id int64) bool {
	s := x.shards[uint64(id)%uint64(len(x.shards))]
	s.mu.Lock()
	defer s.mu.Unlock()
	i, ok := s.pos[id]
	if !ok {
		return false
	}
	last := len(s.ids) - 1
	if i != last {
		s.ids[i], s.owners[i] = s.ids[last], s.owners[last]
		copy(s.vecs[i*Dim:(i+1)*Dim], s.vecs[last*Dim:(last+1)*Dim])
		s.pos[s.ids[i]] = i
	}
	s.ids, s.owners, s.vecs = s.ids[:last], s.owners[:last], s.vecs[:last*Dim]
	delete(s.pos, id)
	return true
}

// Len returns the number of vectors.
func (x *Index) Len() int {
	n := 0
	for _, s := range x.shards {
		s.mu.RLock()
		n += len(s.ids)
		s.mu.RUnlock()
	}
	return n
}

// Search returns the top-k hits by cosine similarity, skipping vectors owned
// by excludeOwner (a user's own persona must not react to their own post).
func (x *Index) Search(ctx context.Context, q []float32, k int, excludeOwner int64) ([]Hit, error) {
	if k <= 0 {
		return nil, nil
	}
	partial := make([][]Hit, len(x.shards))
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(runtime.GOMAXPROCS(0))
	for i, s := range x.shards {
		g.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			partial[i] = s.topK(q, k, excludeOwner)
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	merged := make([]Hit, 0, k*len(x.shards))
	for _, p := range partial {
		merged = append(merged, p...)
	}
	sortHits(merged)
	if len(merged) > k {
		merged = merged[:k]
	}
	return merged, nil
}

func (s *shard) topK(q []float32, k int, excludeOwner int64) []Hit {
	h := make(minHeap, 0, k)
	s.mu.RLock()
	defer s.mu.RUnlock()
	for i, id := range s.ids {
		if s.owners[i] == excludeOwner {
			continue
		}
		score := Dot(q, s.vecs[i*Dim:(i+1)*Dim])
		if len(h) < k {
			h.push(Hit{ID: id, Score: score})
		} else if score > h[0].Score {
			h[0] = Hit{ID: id, Score: score}
			h.down(0)
		}
	}
	return h
}

// SearchNaive scores everything then fully sorts. Kept only as the benchmark
// baseline for the heap-based Search (see docs/LOADTEST.md).
func (x *Index) SearchNaive(q []float32, k int, excludeOwner int64) []Hit {
	var all []Hit
	for _, s := range x.shards {
		s.mu.RLock()
		for i, id := range s.ids {
			if s.owners[i] == excludeOwner {
				continue
			}
			all = append(all, Hit{ID: id, Score: Dot(q, s.vecs[i*Dim:(i+1)*Dim])})
		}
		s.mu.RUnlock()
	}
	sortHits(all)
	if len(all) > k {
		all = all[:k]
	}
	return all
}

func sortHits(h []Hit) {
	slices.SortFunc(h, func(a, b Hit) int {
		switch {
		case a.Score > b.Score:
			return -1
		case a.Score < b.Score:
			return 1
		case a.ID < b.ID:
			return -1
		case a.ID > b.ID:
			return 1
		}
		return 0
	})
}

// minHeap is a hand-rolled fixed-capacity min-heap on Score; avoids the
// interface boxing of container/heap on the hot path.
type minHeap []Hit

func (h *minHeap) push(x Hit) {
	*h = append(*h, x)
	i := len(*h) - 1
	for i > 0 {
		p := (i - 1) / 2
		if (*h)[p].Score <= (*h)[i].Score {
			break
		}
		(*h)[p], (*h)[i] = (*h)[i], (*h)[p]
		i = p
	}
}

func (h minHeap) down(i int) {
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		m := l
		if r := l + 1; r < n && h[r].Score < h[l].Score {
			m = r
		}
		if h[i].Score <= h[m].Score {
			return
		}
		h[i], h[m] = h[m], h[i]
		i = m
	}
}
