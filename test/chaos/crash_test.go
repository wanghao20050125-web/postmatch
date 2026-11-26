//go:build chaos

// Package chaos contains the real-process crash test: it builds the actual
// binaries, SIGKILLs a worker mid-flight, starts a fresh one on the same DB
// and asserts zero loss, zero duplicates and true checkpoint resume.
//
// Run: make chaos   (or: go test -tags chaos -v -count=1 ./test/chaos/)
package chaos

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/wanghao20050125-web/postmatch/internal/provider/httpapi"
	"github.com/wanghao20050125-web/postmatch/internal/seed"
)

const numPosts = 100

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func build(t *testing.T, dir, pkg string) string {
	t.Helper()
	out := filepath.Join(dir, filepath.Base(pkg))
	cmd := exec.Command("go", "build", "-o", out, pkg)
	cmd.Dir = "../.."
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v\n%s", pkg, err, b)
	}
	return out
}

func startProc(t *testing.T, logPath, bin string, args ...string) *exec.Cmd {
	t.Helper()
	f, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	cmd := exec.Command(bin, args...)
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill() // test teardown
			_ = cmd.Wait()         // reap zombie
		}
	})
	return cmd
}

func waitHTTP(t *testing.T, url string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if resp, err := http.Get(url); err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("%s never became ready", url)
}

type dbView struct{ db *sql.DB }

func (v dbView) count(t *testing.T, q string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := v.db.QueryRow(q, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return n
}

func (v dbView) understoodPosts(t *testing.T) map[int64]bool {
	t.Helper()
	rows, err := v.db.Query(`SELECT post_id FROM post_analysis`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[int64]bool{}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		out[id] = true
	}
	return out
}

func serverArgs(addr, db, providers, id string) []string {
	return []string{
		"-addr", addr, "-db", db, "-providers", providers, "-worker-id", id,
		"-lease", "3s", "-reap-interval", "500ms", "-poll", "100ms", "-personas", "2000",
		"-interaction-workers", "32", "-drain-timeout", "5s", "-author-rps", "0",
	}
}

func TestSIGKILLMidFlightRecovery(t *testing.T) {
	dir := t.TempDir()
	serverBin := build(t, dir, "./cmd/server")
	mockBin := build(t, dir, "./cmd/mockdeps")
	dbPath := filepath.Join(dir, "chaos.db")

	mockAddr := freeAddr(t)
	startProc(t, filepath.Join(dir, "mock.log"), mockBin, "-addr", mockAddr,
		"-llm-latency-min", "400ms", "-llm-latency-max", "900ms")
	mockURL := "http://" + mockAddr
	waitHTTP(t, mockURL+"/healthz")
	mockClient := httpapi.NewClient(mockURL)

	addrA := freeAddr(t)
	baseA := "http://" + addrA
	a := startProc(t, filepath.Join(dir, "worker-a.log"), serverBin, serverArgs(addrA, dbPath, mockURL, "worker-A")...)
	waitHTTP(t, baseA+"/readyz")
	t.Logf("worker-A up (pid %d), submitting %d posts x3 concurrent duplicates", a.Process.Pid, numPosts)

	r := rand.New(rand.NewPCG(11, 12))
	var wg sync.WaitGroup
	for i := range numPosts {
		p := seed.Post(r, int64(1+r.IntN(2000)), fmt.Sprintf("chaos-%d", i), 0.05)
		body, _ := json.Marshal(map[string]any{"idempotency_key": p.IdempotencyKey, "author_id": p.AuthorID, "text": p.Text, "images": p.Images}) // map of basic types cannot fail
		for range 3 {
			wg.Go(func() {
				resp, err := http.Post(baseA+"/v1/posts", "application/json", bytes.NewReader(body))
				if err != nil {
					t.Errorf("submit: %v", err)
					return
				}
				resp.Body.Close()
			})
		}
	}
	wg.Wait()

	db, err := sql.Open("sqlite", "file:"+dbPath+"?_pragma=busy_timeout(10000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	v := dbView{db}

	// Wait for the interesting moment: many posts understood, many persona
	// decisions in flight (slow LLM), and the pipeline far from finished.
	deadline := time.Now().Add(30 * time.Second)
	for {
		understood := v.count(t, `SELECT COUNT(*) FROM post_analysis`)
		pendingInts := v.count(t, `SELECT COUNT(*) FROM interactions WHERE status='pending'`)
		if understood >= 40 && pendingInts >= 20 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("never reached mid-flight state (understood=%d pending=%d)", understood, pendingInts)
		}
		time.Sleep(50 * time.Millisecond)
	}

	if err := a.Process.Kill(); err != nil { // SIGKILL: no defer, no drain, no lease release
		t.Fatal(err)
	}
	_ = a.Wait() // expected "signal: killed"

	snap := v.understoodPosts(t)
	mock0, err := mockClient.Stats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	leased := v.count(t, `SELECT COUNT(*) FROM jobs WHERE state='leased'`)
	doneAtKill := v.count(t, `SELECT COUNT(*) FROM posts WHERE status IN ('done','rejected')`)
	t.Logf("SIGKILL sent to worker-A: %d posts understood, %d/%d posts finished, %d jobs orphaned with live leases",
		len(snap), doneAtKill, numPosts, leased)
	if leased == 0 {
		t.Fatal("test is meaningless: no jobs were in flight at kill time")
	}

	addrB := freeAddr(t)
	baseB := "http://" + addrB
	b := startProc(t, filepath.Join(dir, "worker-b.log"), serverBin, serverArgs(addrB, dbPath, mockURL, "worker-B")...)
	waitHTTP(t, baseB+"/readyz")
	t.Log("worker-B started on the same DB; waiting for lease expiry + reaper + convergence")

	start := time.Now()
	deadline = time.Now().Add(120 * time.Second)
	for {
		term := v.count(t, `SELECT COUNT(*) FROM posts WHERE status IN ('done','rejected','failed')`)
		if term == numPosts {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not converged: %d/%d terminal", term, numPosts)
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Logf("converged in %s after restart", time.Since(start).Round(time.Millisecond))

	// 1. Zero loss.
	if n := v.count(t, `SELECT COUNT(*) FROM posts`); n != numPosts {
		t.Fatalf("want %d posts (idempotent ingest), got %d", numPosts, n)
	}
	if n := v.count(t, `SELECT COUNT(*) FROM posts WHERE status='failed'`); n != 0 {
		t.Fatalf("%d posts dead-lettered", n)
	}
	if n := v.count(t, `SELECT COUNT(*) FROM jobs WHERE state IN ('ready','leased')`); n != 0 {
		t.Fatalf("%d jobs left unfinished", n)
	}
	if n := v.count(t, `SELECT COUNT(*) FROM interactions WHERE status='pending'`); n != 0 {
		t.Fatalf("%d interactions left pending", n)
	}
	// 2. Zero duplicates.
	dups := v.count(t, `SELECT COUNT(*) FROM (SELECT 1 FROM comments GROUP BY post_id, persona_id HAVING COUNT(*) > 1)`)
	if dups != 0 {
		t.Fatalf("%d duplicate comments", dups)
	}
	// 3. True checkpoint resume: posts understood before the crash were never
	//    sent to the multimodal model again.
	mock1, err := mockClient.Stats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for pid := range snap {
		if mock1.UnderstandPerPost[pid] != mock0.UnderstandPerPost[pid] {
			t.Fatalf("post %d re-understood after restart: %d -> %d calls",
				pid, mock0.UnderstandPerPost[pid], mock1.UnderstandPerPost[pid])
		}
	}
	// 4. Outbox: every comment delivered downstream; at-least-once delivery
	//    plus receiver-side idempotency => unique deliveries == comments.
	deadline = time.Now().Add(30 * time.Second)
	for v.count(t, `SELECT COUNT(*) FROM comments WHERE published_at IS NULL AND publish_failed=0`) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("outbox not drained")
		}
		time.Sleep(200 * time.Millisecond)
	}
	if n := v.count(t, `SELECT COUNT(*) FROM comments WHERE publish_failed=1`); n != 0 {
		t.Fatalf("%d comments failed delivery", n)
	}
	mock2, err := mockClient.Stats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	comments := v.count(t, `SELECT COUNT(*) FROM comments`)
	if mock2.PublishUnique != comments {
		t.Fatalf("downstream unique comments %d != %d", mock2.PublishUnique, comments)
	}
	t.Logf("outbox: %d comments delivered, %d delivery attempts received downstream (dupes deduped by Idempotency-Key)",
		mock2.PublishUnique, mock2.PublishReceived)

	reaped := scrapeMetric(t, baseB+"/metrics", "pm_leases_reaped_total")
	t.Logf("PASS: 0 lost, 0 duplicate comments, %d checkpointed posts not re-understood, %s leases reaped by worker-B",
		len(snap), reaped)
	t.Logf("comments=%d likes=%d llm_calls=%d understand_calls=%d",
		v.count(t, `SELECT COUNT(*) FROM comments`),
		v.count(t, `SELECT COUNT(*) FROM interactions WHERE action='like'`), mock1.Decide, mock1.Understand)

	// 5. Graceful shutdown of worker-B on SIGTERM.
	stopAt := time.Now()
	if err := b.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := b.Wait(); err != nil {
		t.Fatalf("worker-B did not exit cleanly on SIGTERM: %v", err)
	}
	t.Logf("worker-B exited cleanly on SIGTERM in %s", time.Since(stopAt).Round(time.Millisecond))
}

func scrapeMetric(t *testing.T, url, name string) string {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		return "?"
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body) // best effort, informational only
	for _, line := range strings.Split(buf.String(), "\n") {
		if strings.HasPrefix(line, name+" ") {
			return strings.TrimPrefix(line, name+" ")
		}
	}
	return "?"
}
