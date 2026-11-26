// Command server runs the post matcher: HTTP ingress + worker pools + reaper
// + outbox publisher. It only does config, wiring and signal handling; logic
// lives in internal/.
//
// Every flag can also be set via environment variable PM_<FLAG_NAME> with
// dashes as underscores (e.g. -llm-api-key => PM_LLM_API_KEY). Explicit flags
// win over env. Prefer env for secrets so they don't show up in `ps`.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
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

	// core
	flag.StringVar(&cfg.Addr, "addr", cfg.Addr, "HTTP listen address")
	flag.StringVar(&cfg.DBPath, "db", cfg.DBPath, "SQLite database path")
	flag.StringVar(&cfg.WorkerID, "worker-id", cfg.WorkerID, "lease owner id")
	flag.IntVar(&cfg.PostWorkers, "post-workers", cfg.PostWorkers, "post pipeline workers")
	flag.IntVar(&cfg.InteractionWorkers, "interaction-workers", cfg.InteractionWorkers, "persona decision workers")
	flag.DurationVar(&cfg.Lease, "lease", cfg.Lease, "job lease duration")
	flag.DurationVar(&cfg.Poll, "poll", cfg.Poll, "fallback queue poll interval")
	flag.DurationVar(&cfg.ReapInterval, "reap-interval", cfg.ReapInterval, "expired lease scan interval")
	flag.DurationVar(&cfg.DrainTimeout, "drain-timeout", cfg.DrainTimeout, "graceful shutdown drain timeout")
	flag.Int64Var(&cfg.MaxBacklog, "max-backlog", cfg.MaxBacklog, "ingest 429 threshold on queue backlog (0 = off)")
	flag.IntVar(&cfg.SeedPersonas, "personas", cfg.SeedPersonas, "demo personas to seed on empty DB (0 = none)")
	flag.DurationVar(&cfg.PersonaRefresh, "persona-refresh", cfg.PersonaRefresh, "interval to pull persona edits into the index")
	flag.DurationVar(&cfg.JobRetention, "job-retention", cfg.JobRetention, "delete finished jobs older than this (0 = keep forever)")

	// matching / failure policy
	flag.IntVar(&cfg.Pipeline.TopK, "topk", cfg.Pipeline.TopK, "max personas per post")
	flag.Float64Var(&cfg.Pipeline.MinScore, "min-score", cfg.Pipeline.MinScore, "min cosine similarity")
	flag.IntVar(&cfg.Pipeline.MaxAttempts, "max-attempts", cfg.Pipeline.MaxAttempts, "attempts before dead-letter")
	flag.BoolVar(&cfg.Pipeline.DegradeDecisions, "degrade", cfg.Pipeline.DegradeDecisions, "rule-based fallback when LLM unavailable")

	// providers
	flag.StringVar(&cfg.ProvidersURL, "providers", cfg.ProvidersURL, "remote mockdeps base URL (empty = embedded mocks)")
	flag.StringVar(&cfg.LLM.BaseURL, "llm-base-url", cfg.LLM.BaseURL, "OpenAI-compatible API base URL, e.g. https://api.openai.com/v1 (enables real models)")
	flag.StringVar(&cfg.LLM.APIKey, "llm-api-key", cfg.LLM.APIKey, "API key (prefer env PM_LLM_API_KEY)")
	flag.StringVar(&cfg.LLM.ChatModel, "llm-chat-model", cfg.LLM.ChatModel, "chat model for persona decisions")
	flag.StringVar(&cfg.LLM.VisionModel, "llm-vision-model", cfg.LLM.VisionModel, "vision model for moderation/understanding (default: chat model)")
	flag.StringVar(&cfg.LLM.EmbedModel, "llm-embed-model", cfg.LLM.EmbedModel, "embedding model (must support 128 'dimensions')")
	flag.Int64Var(&cfg.Decide.Bulkhead, "llm-bulkhead", cfg.Decide.Bulkhead, "max concurrent LLM calls")
	flag.Float64Var(&cfg.Decide.RPS, "llm-rps", cfg.Decide.RPS, "LLM request quota (req/s)")
	flag.Float64Var(&cfg.Decide.TPM, "llm-tpm", cfg.Decide.TPM, "LLM token quota (tokens/min, 0 = off)")
	flag.Float64Var(&cfg.Understand.RPS, "vision-rps", cfg.Understand.RPS, "understanding request quota (req/s)")
	flag.Float64Var(&cfg.DecideChaos.ErrorRate, "llm-error-rate", cfg.DecideChaos.ErrorRate, "embedded mock LLM error rate")
	flag.Float64Var(&cfg.UnderstandChaos.ErrorRate, "understand-error-rate", cfg.UnderstandChaos.ErrorRate, "embedded mock understanding error rate")

	// delivery
	flag.StringVar(&cfg.PublishURL, "publish-url", cfg.PublishURL, "downstream comment service webhook (Idempotency-Key header)")
	flag.StringVar(&cfg.PublishToken, "publish-token", cfg.PublishToken, "bearer token for the webhook (prefer env)")

	// security
	flag.StringVar(&cfg.APIToken, "api-token", cfg.APIToken, "require this bearer token on /v1/* (prefer env PM_API_TOKEN)")
	flag.StringVar(&cfg.AdminToken, "admin-token", cfg.AdminToken, "bearer token for /admin, /debug/pprof, persona writes; empty = loopback only")
	flag.Float64Var(&cfg.AuthorRPS, "author-rps", cfg.AuthorRPS, "per-author ingest rate limit (0 = off)")
	flag.IntVar(&cfg.AuthorBurst, "author-burst", cfg.AuthorBurst, "per-author ingest burst")

	logLevel := flag.String("log-level", "info", "debug|info|warn|error")
	flag.Parse()
	if err := applyEnv(flag.CommandLine, os.LookupEnv); err != nil {
		return err
	}
	if cfg.LLM.BaseURL != "" && (cfg.LLM.APIKey == "" || cfg.LLM.ChatModel == "" || cfg.LLM.EmbedModel == "") {
		return errors.New("-llm-base-url requires -llm-api-key, -llm-chat-model and -llm-embed-model (or PM_LLM_* env)")
	}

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

// applyEnv fills flags not set on the command line from PM_* env vars.
func applyEnv(fs *flag.FlagSet, lookup func(string) (string, bool)) error {
	explicit := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	var errs []error
	fs.VisitAll(func(f *flag.Flag) {
		if explicit[f.Name] {
			return
		}
		key := "PM_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		if v, ok := lookup(key); ok {
			if err := f.Value.Set(v); err != nil {
				errs = append(errs, fmt.Errorf("env %s: %w", key, err))
			}
		}
	})
	return errors.Join(errs...)
}
