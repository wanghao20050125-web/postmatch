// Command server runs the post matcher: HTTP ingress + worker pools + reaper.
// It only does config, wiring and graceful shutdown; logic lives in internal/.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/wanghao20050125-web/postmatch/internal/app"
	"github.com/wanghao20050125-web/postmatch/internal/telemetry"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := app.DefaultConfig()
	host, _ := os.Hostname() // empty hostname is acceptable in worker id
	cfg.WorkerID = fmt.Sprintf("%s-%d", host, os.Getpid())

	flag.StringVar(&cfg.Addr, "addr", cfg.Addr, "HTTP listen address")
	flag.StringVar(&cfg.DBPath, "db", cfg.DBPath, "SQLite database path")
	flag.StringVar(&cfg.ProvidersURL, "providers", cfg.ProvidersURL, "external providers base URL (empty = embedded mocks)")
	flag.StringVar(&cfg.WorkerID, "worker-id", cfg.WorkerID, "lease owner id")
	flag.IntVar(&cfg.PostWorkers, "post-workers", cfg.PostWorkers, "post pipeline workers")
	flag.IntVar(&cfg.InteractionWorkers, "interaction-workers", cfg.InteractionWorkers, "persona decision workers")
	flag.DurationVar(&cfg.Lease, "lease", cfg.Lease, "job lease duration")
	flag.DurationVar(&cfg.Poll, "poll", cfg.Poll, "fallback queue poll interval")
	flag.DurationVar(&cfg.ReapInterval, "reap-interval", cfg.ReapInterval, "expired lease scan interval")
	flag.DurationVar(&cfg.DrainTimeout, "drain-timeout", cfg.DrainTimeout, "graceful shutdown drain timeout")
	flag.Int64Var(&cfg.MaxBacklog, "max-backlog", cfg.MaxBacklog, "ingest 429 threshold on queue backlog (0 = off)")
	flag.IntVar(&cfg.SeedPersonas, "personas", cfg.SeedPersonas, "personas to seed on empty DB")
	flag.IntVar(&cfg.Pipeline.TopK, "topk", cfg.Pipeline.TopK, "max personas per post")
	flag.Float64Var(&cfg.Pipeline.MinScore, "min-score", cfg.Pipeline.MinScore, "min cosine similarity")
	flag.IntVar(&cfg.Pipeline.MaxAttempts, "max-attempts", cfg.Pipeline.MaxAttempts, "attempts before dead-letter")
	flag.BoolVar(&cfg.Pipeline.DegradeDecisions, "degrade", cfg.Pipeline.DegradeDecisions, "rule-based fallback when LLM unavailable")
	flag.Int64Var(&cfg.Decide.Bulkhead, "llm-bulkhead", cfg.Decide.Bulkhead, "max concurrent LLM calls")
	flag.Float64Var(&cfg.Decide.RPS, "llm-rps", cfg.Decide.RPS, "simulated LLM vendor quota (req/s)")
	flag.Float64Var(&cfg.DecideChaos.ErrorRate, "llm-error-rate", cfg.DecideChaos.ErrorRate, "embedded mock LLM error rate")
	flag.Float64Var(&cfg.UnderstandChaos.ErrorRate, "understand-error-rate", cfg.UnderstandChaos.ErrorRate, "embedded mock understanding error rate")
	logLevel := flag.String("log-level", "info", "debug|info|warn|error")
	flag.Parse()

	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(*logLevel)); err != nil {
		return fmt.Errorf("log level: %w", err)
	}
	log := telemetry.NewLogger(os.Stdout, lvl).With("worker_id", cfg.WorkerID)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	a, err := app.New(ctx, cfg, log)
	if err != nil {
		return err
	}
	return a.Run(ctx)
}
