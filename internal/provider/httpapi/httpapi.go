// Package httpapi exposes the mock provider suite over HTTP (cmd/mockdeps) and
// provides the matching client, so the pipeline can talk to "external"
// dependencies living in a separate process that survives worker crashes.
package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/wanghao20050125-web/postmatch/internal/domain"
	"github.com/wanghao20050125-web/postmatch/internal/provider/mock"
)

// ChaosDTO is the wire format for chaos configuration.
type ChaosDTO struct {
	ErrorRate    float64 `json:"error_rate"`
	TimeoutRate  float64 `json:"timeout_rate"`
	LatencyMinMS int64   `json:"latency_min_ms"`
	LatencyMaxMS int64   `json:"latency_max_ms"`
}

// ToConfig converts the DTO.
func (d ChaosDTO) ToConfig() mock.ChaosConfig {
	return mock.ChaosConfig{
		ErrorRate: d.ErrorRate, TimeoutRate: d.TimeoutRate,
		LatencyMin: time.Duration(d.LatencyMinMS) * time.Millisecond,
		LatencyMax: time.Duration(d.LatencyMaxMS) * time.Millisecond,
	}
}

// FromConfig converts a config to the DTO.
func FromConfig(c mock.ChaosConfig) ChaosDTO {
	return ChaosDTO{
		ErrorRate: c.ErrorRate, TimeoutRate: c.TimeoutRate,
		LatencyMinMS: c.LatencyMin.Milliseconds(), LatencyMaxMS: c.LatencyMax.Milliseconds(),
	}
}

// ChaosHandler serves GET/PUT /…/chaos/{provider}. Shared by mockdeps and the
// server's embedded-mock admin API.
func ChaosHandler(s *mock.Suite) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		c, ok := s.ChaosFor(r.PathValue("provider"))
		if !ok {
			http.Error(w, "unknown provider", http.StatusNotFound)
			return
		}
		if r.Method == http.MethodPut || r.Method == http.MethodPost {
			var dto ChaosDTO
			if err := json.NewDecoder(r.Body).Decode(&dto); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			c.Set(dto.ToConfig())
		}
		writeJSON(w, http.StatusOK, FromConfig(c.Get()))
	}
}

// NewServer returns the mockdeps HTTP handler.
func NewServer(s *mock.Suite) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/moderate", serve(s.Moderate))
	mux.HandleFunc("POST /v1/understand", serve(s.Understand))
	mux.HandleFunc("POST /v1/decide", serve(s.Decide))
	mux.HandleFunc("POST /v1/embed", serve(func(ctx context.Context, in embedReq) (embedResp, error) {
		v, err := s.EmbedTexts(ctx, in.Texts)
		return embedResp{Vectors: v}, err
	}))
	mux.HandleFunc("POST /v1/publish", func(w http.ResponseWriter, r *http.Request) {
		var in mock.PublishRequest
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		in.IdempotencyKey = r.Header.Get("Idempotency-Key")
		out, err := s.Publish(r.Context(), in)
		writeResult(w, r, out, err)
	})
	mux.HandleFunc("GET /v1/stats", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, s.Counters.Snapshot())
	})
	mux.HandleFunc("/v1/chaos/{provider}", ChaosHandler(s))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	return mux
}

func serve[In, Out any](fn func(context.Context, In) (Out, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var in In
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		out, err := fn(r.Context(), in)
		writeResult(w, r, out, err)
	}
}

func writeResult(w http.ResponseWriter, r *http.Request, out any, err error) {
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, out)
	case errors.Is(err, domain.ErrPermanent):
		http.Error(w, err.Error(), http.StatusBadRequest)
	case r.Context().Err() != nil:
		// client gave up (timeout); nothing useful to write
	default:
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v) // headers already sent; nothing to recover
}

type embedReq struct {
	Texts []string `json:"texts"`
}

type embedResp struct {
	Vectors [][]float32 `json:"vectors"`
}

// Client implements the pipeline provider interfaces over HTTP.
type Client struct {
	Base string
	HTTP *http.Client
}

// NewClient builds a client with a pooled transport sized for high fan-out.
func NewClient(base string) *Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 512
	tr.MaxIdleConnsPerHost = 256
	return &Client{Base: base, HTTP: &http.Client{Transport: tr}}
}

// Moderate calls the moderation endpoint.
func (c *Client) Moderate(ctx context.Context, p domain.Post) (domain.ModerationResult, error) {
	var out domain.ModerationResult
	return out, c.call(ctx, "/v1/moderate", p, &out)
}

// Understand calls the multimodal understanding endpoint.
func (c *Client) Understand(ctx context.Context, p domain.Post) (domain.Understanding, error) {
	var out domain.Understanding
	return out, c.call(ctx, "/v1/understand", p, &out)
}

// Decide calls the persona LLM endpoint.
func (c *Client) Decide(ctx context.Context, in domain.DecideRequest) (domain.Decision, error) {
	var out domain.Decision
	return out, c.call(ctx, "/v1/decide", in, &out)
}

// EmbedTexts embeds persona profile texts remotely.
func (c *Client) EmbedTexts(ctx context.Context, texts []string) ([][]float32, error) {
	var out embedResp
	if err := c.call(ctx, "/v1/embed", embedReq{Texts: texts}, &out); err != nil {
		return nil, err
	}
	return out.Vectors, nil
}

// EmbeddingModel is the mock server's embedding space.
func (c *Client) EmbeddingModel() string { return (&mock.Suite{}).EmbeddingModel() }

// Stats fetches provider call counters.
func (c *Client) Stats(ctx context.Context) (mock.Snapshot, error) {
	var out mock.Snapshot
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.Base+"/v1/stats", nil)
	if err != nil {
		return out, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	return out, json.NewDecoder(resp.Body).Decode(&out)
}

func (c *Client) call(ctx context.Context, path string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return domain.Permanent(fmt.Errorf("marshal %s: %w", path, err))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Base+path, bytes.NewReader(body))
	if err != nil {
		return domain.Permanent(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("%s: %w", path, ctx.Err())
		}
		return domain.Retryable(fmt.Errorf("%s transport: %w", path, err))
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512)) // best-effort error detail
		err := fmt.Errorf("%s: http %d: %s", path, resp.StatusCode, bytes.TrimSpace(msg))
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			return domain.Retryable(err)
		}
		return domain.Permanent(err)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return domain.Retryable(fmt.Errorf("%s decode: %w", path, err))
	}
	return nil
}
