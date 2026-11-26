// Command mockdeps runs the fake external AI providers (moderation,
// multimodal understanding, persona LLM) as a separate process with chaos
// controls, so worker crashes can be tested against a dependency that keeps
// its own call counters.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/wanghao20050125-web/postmatch/internal/app"
	"github.com/wanghao20050125-web/postmatch/internal/provider/httpapi"
	"github.com/wanghao20050125-web/postmatch/internal/provider/mock"
)

func main() {
	addr := flag.String("addr", ":9090", "listen address")
	decMin := flag.Duration("llm-latency-min", 0, "override LLM min latency")
	decMax := flag.Duration("llm-latency-max", 0, "override LLM max latency")
	flag.Parse()

	d := app.DefaultConfig()
	if *decMin > 0 {
		d.DecideChaos.LatencyMin = *decMin
	}
	if *decMax > 0 {
		d.DecideChaos.LatencyMax = *decMax
	}
	suite := mock.NewSuite(d.ModerationChaos, d.UnderstandChaos, d.DecideChaos)
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	srv := &http.Server{Addr: *addr, Handler: httpapi.NewServer(suite), ReadHeaderTimeout: 5 * time.Second}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }() // exits on Shutdown below
	log.Info("mockdeps listening", "addr", *addr)

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			fmt.Fprintln(os.Stderr, "fatal:", err)
			os.Exit(1)
		}
	}
	shut, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = srv.Shutdown(shut) // best effort on exit
}
