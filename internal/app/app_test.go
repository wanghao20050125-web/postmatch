package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/wanghao20050125-web/postmatch/internal/domain"
	"github.com/wanghao20050125-web/postmatch/internal/provider/mock"
	"github.com/wanghao20050125-web/postmatch/internal/seed"
	"github.com/wanghao20050125-web/postmatch/internal/store"
	"github.com/wanghao20050125-web/postmatch/internal/vector"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func testConfig(t *testing.T) Config {
	cfg := DefaultConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.DBPath = filepath.Join(t.TempDir(), "it.db")
	cfg.SeedPersonas = 500
	cfg.AuthorRPS = 0 // tests deliberately hammer one author with duplicates
	cfg.Lease, cfg.Poll, cfg.ReapInterval, cfg.DrainTimeout = 2*time.Second, 50*time.Millisecond, 200*time.Millisecond, 3*time.Second
	cfg.Breaker.OpenTimeout = 300 * time.Millisecond
	cfg.Pipeline.BackoffBase, cfg.Pipeline.BackoffMax, cfg.Pipeline.OpenRetryDelay = 10*time.Millisecond, 200*time.Millisecond, 100*time.Millisecond
	fast := mock.ChaosConfig{LatencyMin: time.Millisecond, LatencyMax: 5 * time.Millisecond}
	cfg.ModerationChaos, cfg.UnderstandChaos, cfg.DecideChaos = fast, fast, fast
	return cfg
}

type harness struct {
	t    *testing.T
	app  *App
	stop func()
}

func start(t *testing.T, cfg Config) *harness {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	a, err := New(context.Background(), cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Listen(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := a.Run(ctx); err != nil {
			t.Errorf("run: %v", err)
		}
	})
	h := &harness{t: t, app: a, stop: func() { cancel(); wg.Wait() }}
	t.Cleanup(h.stop)
	return h
}

func (h *harness) submit(p domain.Post) (int, int64) {
	body, err := json.Marshal(map[string]any{
		"idempotency_key": p.IdempotencyKey, "author_id": p.AuthorID, "text": p.Text, "images": p.Images,
	})
	if err != nil {
		h.t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	h.app.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/posts", bytes.NewReader(body)))
	var resp struct {
		PostID int64 `json:"post_id"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &resp) // non-2xx bodies have no post_id
	return rec.Code, resp.PostID
}

func (h *harness) waitTerminal(total int64, timeout time.Duration) store.Stats {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		st, err := h.app.Store.Stats(context.Background())
		if err != nil {
			h.t.Fatal(err)
		}
		term := st.Posts["done"] + st.Posts["rejected"] + st.Posts["failed"]
		if term >= total {
			return st
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("timeout: %d/%d terminal, stats=%+v", term, total, st)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestEndToEndIdempotentConvergence(t *testing.T) {
	t.Parallel()
	h := start(t, testConfig(t))
	r := rand.New(rand.NewPCG(1, 2))
	const n = 60
	posts := make([]domain.Post, n)
	for i := range posts {
		posts[i] = seed.Post(r, int64(1+r.IntN(500)), fmt.Sprintf("e2e-%d", i), 0.1)
	}

	// Every post is delivered 10x concurrently (upstream retry storm).
	var wg sync.WaitGroup
	var mu sync.Mutex
	accepted := map[int64]int{}
	for _, p := range posts {
		for range 10 {
			wg.Go(func() {
				code, id := h.submit(p)
				if code == http.StatusAccepted {
					mu.Lock()
					accepted[id]++
					mu.Unlock()
				} else if code != http.StatusOK {
					t.Errorf("unexpected status %d", code)
				}
			})
		}
	}
	wg.Wait()
	if len(accepted) != n {
		t.Fatalf("want %d accepted posts, got %d", n, len(accepted))
	}
	for id, c := range accepted {
		if c != 1 {
			t.Fatalf("post %d accepted %d times", id, c)
		}
	}

	st := h.waitTerminal(n, 20*time.Second)
	if st.DupComments != 0 {
		t.Fatalf("duplicate comments: %d", st.DupComments)
	}
	if st.Posts["rejected"] == 0 {
		t.Fatal("expected some spam posts to be rejected by moderation")
	}
	if st.Comments == 0 || st.Actions["like"] == 0 {
		t.Fatalf("expected likes and comments, got %+v", st.Actions)
	}
	if st.Jobs["post"]["ready"]+st.Jobs["post"]["leased"] != 0 {
		t.Fatalf("post jobs left: %+v", st.Jobs)
	}

	// Outbox: every comment reaches the downstream service exactly once
	// (after receiver-side dedupe), and the outbox fully drains.
	deadline := time.Now().Add(10 * time.Second)
	for {
		ob, err := h.app.Store.Outbox(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if ob.Pending == 0 {
			if ob.Failed != 0 || ob.Published != st.Comments {
				t.Fatalf("outbox %+v, comments %d", ob, st.Comments)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("outbox not drained: %+v", ob)
		}
		time.Sleep(50 * time.Millisecond)
	}
	snap := h.app.Mock.Counters.Snapshot()
	if snap.PublishUnique != st.Comments {
		t.Fatalf("downstream received %d unique comments, want %d", snap.PublishUnique, st.Comments)
	}
}

func TestPersonaUpsertAPIUpdatesIndex(t *testing.T) {
	t.Parallel()
	h := start(t, testConfig(t))
	// A brand-new persona that only likes "baking".
	body := `{"owner_id": 99999, "name": "烘焙达人", "bio": "每天都在 baking", "interests": ["baking"], "style": "热情"}`
	req := httptest.NewRequest(http.MethodPut, "/v1/personas/77777", strings.NewReader(body))
	req.RemoteAddr = "127.0.0.1:5555" // admin routes are loopback-only without a token
	rec := httptest.NewRecorder()
	h.app.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("upsert status %d: %s", rec.Code, rec.Body)
	}
	q, _ := h.app.Mock.EmbedTexts(context.Background(), []string{"baking"}) // mock never errors
	hits, err := h.app.index.Search(context.Background(), q[0], 3, -1)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, hit := range hits {
		found = found || hit.ID == 77777
	}
	if !found {
		t.Fatalf("upserted persona not retrievable: %v", hits)
	}

	// Remote callers are rejected when no admin token is configured.
	req = httptest.NewRequest(http.MethodPut, "/v1/personas/77777", strings.NewReader(body))
	rec = httptest.NewRecorder()
	h.app.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("remote admin call must be forbidden, got %d", rec.Code)
	}
}

func TestEmbeddingModelChangeReembeds(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	h1 := start(t, cfg)
	h1.stop()

	// Simulate personas embedded by a different model: corrupt vectors + meta.
	st, err := store.Open(context.Background(), cfg.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	p, err := st.GetPersona(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	p.Embedding = make([]float32, len(p.Embedding))
	if err := st.UpsertPersonas(context.Background(), []domain.Persona{p}); err != nil {
		t.Fatal(err)
	}
	if err := st.SetMeta(context.Background(), "embedding_model", "old-model@768"); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	h2 := start(t, cfg)
	got, err := h2.app.Store.GetPersona(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := h2.app.Mock.EmbedTexts(context.Background(), []string{got.ProfileText()}) // mock never errors
	if vector.Dot(got.Embedding, want[0]) < 0.999 {
		t.Fatal("persona was not re-embedded after model change")
	}
	if m, _ := h2.app.Store.GetMeta(context.Background(), "embedding_model"); m != h2.app.Mock.EmbeddingModel() { // error surfaced by mismatch
		t.Fatalf("meta not updated: %q", m)
	}
}

func TestLLMOutageIsolatedAndDegraded(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.DecideChaos.ErrorRate = 1.0 // total LLM outage
	h := start(t, cfg)
	r := rand.New(rand.NewPCG(3, 4))
	const n = 30
	for i := range n {
		if code, _ := h.submit(seed.Post(r, int64(1+r.IntN(500)), fmt.Sprintf("out-%d", i), 0)); code != http.StatusAccepted {
			t.Fatalf("status %d", code)
		}
	}
	st := h.waitTerminal(n, 20*time.Second)
	// Bulkhead isolation: moderation + understanding finished for every post
	// even though the LLM is down.
	if st.Analyses != n {
		t.Fatalf("understanding starved by LLM outage: %d/%d", st.Analyses, n)
	}
	if st.Degraded == 0 || st.Comments != 0 {
		t.Fatalf("want degraded decisions and no fabricated comments: degraded=%d comments=%d", st.Degraded, st.Comments)
	}
	if st.Jobs["interaction"]["dead"] != 0 {
		t.Fatalf("degradation should prevent dead letters: %+v", st.Jobs)
	}
}

func TestHalfFailingLLMStillConverges(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.DecideChaos.ErrorRate = 0.5
	cfg.UnderstandChaos.ErrorRate = 0.3
	h := start(t, cfg)
	r := rand.New(rand.NewPCG(5, 6))
	const n = 40
	for i := range n {
		h.submit(seed.Post(r, int64(1+r.IntN(500)), fmt.Sprintf("half-%d", i), 0))
	}
	st := h.waitTerminal(n, 30*time.Second)
	if st.DupComments != 0 {
		t.Fatalf("dup comments %d", st.DupComments)
	}
	if st.Posts["done"] != n {
		t.Fatalf("all posts should complete despite 50%% LLM failure: %+v", st.Posts)
	}
}

func TestRestartResumesFromCheckpoint(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	// Slow LLM so that the first instance is stopped mid-flight.
	cfg.DecideChaos = mock.ChaosConfig{LatencyMin: 300 * time.Millisecond, LatencyMax: 400 * time.Millisecond}
	cfg.DrainTimeout = 50 * time.Millisecond
	h1 := start(t, cfg)
	r := rand.New(rand.NewPCG(7, 8))
	const n = 30
	for i := range n {
		h1.submit(seed.Post(r, int64(1+r.IntN(500)), fmt.Sprintf("rs-%d", i), 0))
	}
	// Wait until all posts are understood, then stop with in-flight LLM calls.
	deadline := time.Now().Add(10 * time.Second)
	for {
		st, err := h1.app.Store.Stats(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if st.Analyses == n {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("understanding did not finish")
		}
		time.Sleep(20 * time.Millisecond)
	}
	h1.stop()
	firstUnderstand := h1.app.Mock.Counters.Understand.Load()

	cfg.DecideChaos = mock.ChaosConfig{LatencyMin: time.Millisecond, LatencyMax: 2 * time.Millisecond}
	h2 := start(t, cfg)
	st := h2.waitTerminal(n, 20*time.Second)
	if got := h2.app.Mock.Counters.Understand.Load(); got != 0 {
		t.Fatalf("restart re-ran multimodal understanding %d times (first run: %d)", got, firstUnderstand)
	}
	if st.DupComments != 0 || st.Posts["done"] != n {
		t.Fatalf("bad convergence after restart: %+v", st)
	}
}
