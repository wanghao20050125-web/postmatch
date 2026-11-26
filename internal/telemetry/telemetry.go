// Package telemetry wires structured logging and Prometheus metrics.
package telemetry

import (
	"io"
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// NewLogger returns a JSON slog logger.
func NewLogger(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level}))
}

// Metrics holds all Prometheus collectors. Constructed per-registry (no
// globals) so tests can run in parallel.
type Metrics struct {
	Registry *prometheus.Registry

	IngestTotal     *prometheus.CounterVec   // result=accepted|duplicate|throttled|invalid|error
	JobsTotal       *prometheus.CounterVec   // kind, stage, result
	StageDuration   *prometheus.HistogramVec // kind, stage
	ProviderCalls   *prometheus.CounterVec   // provider, result
	ProviderLatency *prometheus.HistogramVec // provider
	BreakerState    *prometheus.GaugeVec     // provider (0 closed,1 open,2 half-open)
	InFlight        *prometheus.GaugeVec     // kind
	Backlog         prometheus.Gauge
	Reaped          prometheus.Counter
	LeaseLost       prometheus.Counter
	E2ELatency      prometheus.Histogram
	Tokens          *prometheus.CounterVec // provider
	Decisions       *prometheus.CounterVec // action, degraded
	CommentReview   *prometheus.CounterVec // result=allowed|blocked|error
	PublishTotal    *prometheus.CounterVec // result=ok|retry|failed
	Purged          prometheus.Counter
}

// NewMetrics registers all collectors on a fresh registry.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	lat := []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}
	m := &Metrics{
		Registry: reg,
		IngestTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pm_ingest_total", Help: "Post ingestion requests by result."}, []string{"result"}),
		JobsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pm_jobs_total", Help: "Job stage executions by result."}, []string{"kind", "stage", "result"}),
		StageDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "pm_stage_duration_seconds", Help: "Stage execution latency.", Buckets: lat}, []string{"kind", "stage"}),
		ProviderCalls: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pm_provider_calls_total", Help: "External provider calls."}, []string{"provider", "result"}),
		ProviderLatency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "pm_provider_latency_seconds", Help: "External provider latency.", Buckets: lat}, []string{"provider"}),
		BreakerState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "pm_breaker_state", Help: "0=closed 1=open 2=half_open"}, []string{"provider"}),
		InFlight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "pm_jobs_in_flight", Help: "Jobs currently executing."}, []string{"kind"}),
		Backlog: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "pm_queue_backlog", Help: "Ready+leased jobs."}),
		Reaped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pm_leases_reaped_total", Help: "Expired leases recycled by the reaper."}),
		LeaseLost: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pm_lease_lost_total", Help: "Write-backs rejected by fencing (zombie workers)."}),
		E2ELatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "pm_post_e2e_seconds", Help: "Post ingestion to final decision.",
			Buckets: []float64{.1, .25, .5, 1, 2, 5, 10, 30, 60, 120}}),
		Tokens: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pm_tokens_total", Help: "Model tokens consumed."}, []string{"provider"}),
		Decisions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pm_decisions_total", Help: "Persona decisions."}, []string{"action", "degraded"}),
		CommentReview: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pm_comment_review_total", Help: "Second-pass moderation of generated comments."}, []string{"result"}),
		PublishTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pm_publish_total", Help: "Outbox comment deliveries."}, []string{"result"}),
		Purged: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pm_jobs_purged_total", Help: "Finished jobs deleted by retention."}),
	}
	reg.MustRegister(m.CommentReview, m.PublishTotal, m.Purged)
	reg.MustRegister(m.IngestTotal, m.JobsTotal, m.StageDuration, m.ProviderCalls, m.ProviderLatency,
		m.BreakerState, m.InFlight, m.Backlog, m.Reaped, m.LeaseLost, m.E2ELatency, m.Tokens, m.Decisions)
	return m
}
