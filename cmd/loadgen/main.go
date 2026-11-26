// Command loadgen is an open-loop staged load generator. It sends posts at a
// fixed rate per stage (including duplicate re-deliveries), samples server
// stats, waits for the pipeline to drain and writes a markdown report.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/wanghao20050125-web/postmatch/internal/resilience"
	"github.com/wanghao20050125-web/postmatch/internal/seed"
)

type stage struct {
	RPS int
	Dur time.Duration
}

type stageResult struct {
	stage
	Sent, Accepted, Dup, Throttled, Errors, Dropped int64
	Lat                                             []time.Duration
	CompletedStart, CompletedEnd                    int64
	Elapsed                                         time.Duration
}

type serverStats struct {
	Store struct {
		Posts        map[string]int64            `json:"posts"`
		Jobs         map[string]map[string]int64 `json:"jobs"`
		Actions      map[string]int64            `json:"actions"`
		Comments     int64                       `json:"comments"`
		Degraded     int64                       `json:"degraded_decisions"`
		DupComments  int64                       `json:"duplicate_comments"`
		Analyses     int64                       `json:"analyses"`
		E2ELatencyMS map[string]int64            `json:"e2e_latency_ms"`
		Completed    int64                       `json:"completed_posts"`
	} `json:"store"`
	Backlog   int64             `json:"backlog"`
	Breakers  map[string]string `json:"breakers"`
	Providers struct {
		Moderate   int64   `json:"moderate"`
		Understand int64   `json:"understand"`
		Decide     int64   `json:"decide"`
		CostUSD    float64 `json:"cost_usd"`
	} `json:"providers"`
}

func main() {
	target := flag.String("target", "http://localhost:8080", "server base URL")
	stagesFlag := flag.String("stages", "20:20s,50:20s,100:20s", "rps:duration,...")
	dup := flag.Float64("dup", 0.1, "fraction of requests that re-send an earlier key")
	spam := flag.Float64("spam", 0.05, "fraction of spam posts")
	users := flag.Int("users", 10000, "author id range")
	conc := flag.Int("concurrency", 512, "max in-flight requests")
	drain := flag.Duration("drain-timeout", 3*time.Minute, "max wait for pipeline drain")
	report := flag.String("report", "", "write markdown report to this file")
	token := flag.String("token", os.Getenv("PM_API_TOKEN"), "bearer token for /v1/* (default $PM_API_TOKEN)")
	runID := flag.String("run-id", strconv.FormatInt(time.Now().Unix(), 36), "idempotency key prefix")
	flag.Parse()

	stages, err := parseStages(*stagesFlag)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = *conc
	client := &http.Client{Transport: authTransport{base: tr, token: *token}, Timeout: 10 * time.Second}

	before, err := fetchStats(ctx, client, *target)
	if err != nil {
		fmt.Fprintln(os.Stderr, "server not reachable:", err)
		os.Exit(1)
	}

	r := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 7))
	var seq atomic.Int64
	sem := make(chan struct{}, *conc)
	var wg sync.WaitGroup
	results := make([]*stageResult, len(stages))
	testStart := time.Now()

	for si, st := range stages {
		res := &stageResult{stage: st}
		results[si] = res
		if s, err := fetchStats(ctx, client, *target); err == nil {
			res.CompletedStart = s.Store.Completed
		}
		var mu sync.Mutex
		interval := time.Second / time.Duration(st.RPS)
		ticker := time.NewTicker(interval)
		stageEnd := time.Now().Add(st.Dur)
		stageStart := time.Now()
		fmt.Printf("stage %d: %d rps for %s\n", si+1, st.RPS, st.Dur)
	loop:
		for time.Now().Before(stageEnd) {
			select {
			case <-ctx.Done():
				break loop
			case <-ticker.C:
			}
			var key string
			if n := seq.Load(); n > 0 && r.Float64() < *dup {
				key = fmt.Sprintf("%s-%d", *runID, r.Int64N(n))
			} else {
				key = fmt.Sprintf("%s-%d", *runID, seq.Add(1)-1)
			}
			p := seed.Post(r, int64(1+r.IntN(*users)), key, *spam)
			select {
			case sem <- struct{}{}:
			default:
				atomic.AddInt64(&res.Dropped, 1) // client saturated: record, never block the open loop
				continue
			}
			atomic.AddInt64(&res.Sent, 1)
			wg.Go(func() {
				defer func() { <-sem }()
				code, lat := send(ctx, client, *target, p.IdempotencyKey, p.AuthorID, p.Text, p.Images)
				switch code {
				case http.StatusAccepted:
					atomic.AddInt64(&res.Accepted, 1)
				case http.StatusOK:
					atomic.AddInt64(&res.Dup, 1)
				case http.StatusTooManyRequests:
					atomic.AddInt64(&res.Throttled, 1)
				default:
					atomic.AddInt64(&res.Errors, 1)
				}
				mu.Lock()
				res.Lat = append(res.Lat, lat)
				mu.Unlock()
			})
		}
		ticker.Stop()
		res.Elapsed = time.Since(stageStart)
		if s, err := fetchStats(ctx, client, *target); err == nil {
			res.CompletedEnd = s.Store.Completed
		}
	}
	wg.Wait()
	sendDone := time.Since(testStart)

	fmt.Println("waiting for pipeline to drain...")
	deadline := time.Now().Add(*drain)
	var after serverStats
	for {
		after, err = fetchStats(ctx, client, *target)
		if err == nil && after.Backlog == 0 && after.Store.Posts["pending"] == 0 && after.Store.Posts["fanned_out"] == 0 {
			break
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			fmt.Println("drain timeout")
			break
		}
		_ = resilience.Sleep(ctx, time.Second) // ctx cancellation is checked at loop top
	}
	total := time.Since(testStart)

	md := render(results, before, after, sendDone, total, *dup, *spam)
	fmt.Println(md)
	if *report != "" {
		if err := os.WriteFile(*report, []byte(md), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "write report:", err)
		}
	}
}

type authTransport struct {
	base  http.RoundTripper
	token string
}

func (a authTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if a.token != "" {
		r = r.Clone(r.Context())
		r.Header.Set("Authorization", "Bearer "+a.token)
	}
	return a.base.RoundTrip(r)
}

func parseStages(s string) ([]stage, error) {
	var out []stage
	for _, part := range strings.Split(s, ",") {
		rps, dur, ok := strings.Cut(strings.TrimSpace(part), ":")
		if !ok {
			return nil, fmt.Errorf("bad stage %q", part)
		}
		n, err := strconv.Atoi(rps)
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("bad rps in %q", part)
		}
		d, err := time.ParseDuration(dur)
		if err != nil {
			return nil, fmt.Errorf("bad duration in %q: %w", part, err)
		}
		out = append(out, stage{RPS: n, Dur: d})
	}
	return out, nil
}

func send(ctx context.Context, c *http.Client, base, key string, author int64, text string, images []string) (int, time.Duration) {
	body, err := json.Marshal(map[string]any{"idempotency_key": key, "author_id": author, "text": text, "images": images})
	if err != nil {
		return 0, 0
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/posts", bytes.NewReader(body))
	if err != nil {
		return 0, 0
	}
	req.Header.Set("Content-Type", "application/json")
	start := time.Now()
	resp, err := c.Do(req)
	lat := time.Since(start)
	if err != nil {
		return 0, lat
	}
	_, _ = io.Copy(io.Discard, resp.Body) // drain for connection reuse
	resp.Body.Close()
	return resp.StatusCode, lat
}

func fetchStats(ctx context.Context, c *http.Client, base string) (serverStats, error) {
	var s serverStats
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/v1/stats", nil)
	if err != nil {
		return s, err
	}
	resp, err := c.Do(req)
	if err != nil {
		return s, err
	}
	defer resp.Body.Close()
	return s, json.NewDecoder(resp.Body).Decode(&s)
}

func pct(l []time.Duration, p float64) time.Duration {
	if len(l) == 0 {
		return 0
	}
	return l[min(len(l)-1, int(float64(len(l))*p))]
}

func render(rs []*stageResult, before, after serverStats, sendDur, total time.Duration, dup, spam float64) string {
	var b strings.Builder
	fmt.Fprintf(&b, "## Load test report (%s)\n\n", time.Now().Format(time.RFC3339))
	fmt.Fprintf(&b, "dup re-delivery rate=%.0f%%, spam rate=%.0f%%, send phase=%s, total incl. drain=%s\n\n", dup*100, spam*100, sendDur.Round(time.Second), total.Round(time.Second))
	b.WriteString("### Ingestion (per stage)\n\n| target rps | achieved rps | sent | 202 new | 200 dup | 429 | err | client-dropped | P50 | P95 | P99 | posts completed/s during stage |\n|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, r := range rs {
		slices.Sort(r.Lat)
		secs := r.Elapsed.Seconds()
		fmt.Fprintf(&b, "| %d | %.1f | %d | %d | %d | %d | %d | %d | %s | %s | %s | %.1f |\n",
			r.RPS, float64(r.Sent)/secs, r.Sent, r.Accepted, r.Dup, r.Throttled, r.Errors, r.Dropped,
			pct(r.Lat, .5).Round(time.Microsecond*10), pct(r.Lat, .95).Round(time.Microsecond*10), pct(r.Lat, .99).Round(time.Microsecond*10),
			float64(r.CompletedEnd-r.CompletedStart)/secs)
	}
	s := after.Store
	newPosts := s.Completed - before.Store.Completed
	fmt.Fprintf(&b, "\n### Pipeline outcome\n\n")
	fmt.Fprintf(&b, "- posts by status: `%v`\n- jobs: `%v`\n- actions: `%v`, comments=%d, degraded=%d, **duplicate comments=%d**\n",
		s.Posts, s.Jobs, s.Actions, s.Comments, s.Degraded, s.DupComments)
	fmt.Fprintf(&b, "- end-to-end latency (ingest → last persona decision, all completed posts in DB): P50=%dms P95=%dms P99=%dms max=%dms\n",
		s.E2ELatencyMS["p50"], s.E2ELatencyMS["p95"], s.E2ELatencyMS["p99"], s.E2ELatencyMS["max"])
	fmt.Fprintf(&b, "- breakers at end: `%v`\n", after.Breakers)
	calls := after.Providers
	cost := calls.CostUSD - before.Providers.CostUSD
	fmt.Fprintf(&b, "\n### Cost (simulated vendor prices)\n\n- provider calls this run: moderation=%d understand=%d llm=%d\n",
		calls.Moderate-before.Providers.Moderate, calls.Understand-before.Providers.Understand, calls.Decide-before.Providers.Decide)
	if newPosts > 0 {
		fmt.Fprintf(&b, "- total=$%.4f over %d completed posts → **$%.6f / post**, $%.2f per 1M posts\n", cost, newPosts, cost/float64(newPosts), cost/float64(newPosts)*1e6)
	}
	return b.String()
}
