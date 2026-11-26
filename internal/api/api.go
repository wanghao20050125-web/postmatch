// Package api is the HTTP ingress: post ingestion with idempotency and
// backpressure, query endpoints, admin chaos controls, metrics and pprof.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/wanghao20050125-web/postmatch/internal/domain"
	"github.com/wanghao20050125-web/postmatch/internal/provider/httpapi"
	"github.com/wanghao20050125-web/postmatch/internal/provider/mock"
	"github.com/wanghao20050125-web/postmatch/internal/store"
	"github.com/wanghao20050125-web/postmatch/internal/telemetry"
)

// Store is what the API needs from persistence.
type Store interface {
	InsertPost(ctx context.Context, p domain.Post) (int64, bool, error)
	GetPost(ctx context.Context, id int64) (domain.Post, error)
	GetUnderstanding(ctx context.Context, postID int64) (domain.Understanding, error)
	ListInteractions(ctx context.Context, postID int64) ([]domain.Interaction, error)
	Stats(ctx context.Context) (store.Stats, error)
	Ping(ctx context.Context) error
}

// Server holds handler dependencies.
type Server struct {
	Store      Store
	Metrics    *telemetry.Metrics
	Log        *slog.Logger
	Backlog    func() int64
	MaxBacklog int64
	OnIngest   func()      // wakes the post pool
	Mock       *mock.Suite // non-nil when running embedded mocks
	Providers  func(ctx context.Context) (any, error)
	Breakers   func() map[string]string
}

// Handler builds the HTTP mux.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/posts", s.createPost)
	mux.HandleFunc("GET /v1/posts/{id}", s.getPost)
	mux.HandleFunc("GET /v1/stats", s.stats)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", s.ready)
	mux.Handle("GET /metrics", promhttp.HandlerFor(s.Metrics.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	if s.Mock != nil {
		mux.HandleFunc("/admin/chaos/{provider}", httpapi.ChaosHandler(s.Mock))
	}
	return mux
}

type createPostReq struct {
	IdempotencyKey string   `json:"idempotency_key"`
	AuthorID       int64    `json:"author_id"`
	Text           string   `json:"text"`
	Images         []string `json:"images"`
}

type createPostResp struct {
	PostID    int64 `json:"post_id"`
	Duplicate bool  `json:"duplicate"`
}

const (
	maxTextLen = 5000
	maxImages  = 9
)

func (s *Server) createPost(w http.ResponseWriter, r *http.Request) {
	// Load shedding before doing any work: if the durable backlog exceeds the
	// budget, tell clients to back off instead of queueing unboundedly.
	if s.MaxBacklog > 0 && s.Backlog() > s.MaxBacklog {
		s.Metrics.IngestTotal.WithLabelValues("throttled").Inc()
		w.Header().Set("Retry-After", "2")
		writeErr(w, http.StatusTooManyRequests, "backlog full, retry later")
		return
	}
	var req createPostReq
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		s.Metrics.IngestTotal.WithLabelValues("invalid").Inc()
		writeErr(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = r.Header.Get("Idempotency-Key")
	}
	switch {
	case req.IdempotencyKey == "":
		writeErr(w, http.StatusBadRequest, "idempotency_key (or Idempotency-Key header) required")
	case req.AuthorID <= 0:
		writeErr(w, http.StatusBadRequest, "author_id must be > 0")
	case req.Text == "" && len(req.Images) == 0:
		writeErr(w, http.StatusBadRequest, "text or images required")
	case len(req.Text) > maxTextLen || len(req.Images) > maxImages:
		writeErr(w, http.StatusBadRequest, "post too large")
	default:
		id, dup, err := s.Store.InsertPost(r.Context(), domain.Post{
			IdempotencyKey: req.IdempotencyKey, AuthorID: req.AuthorID, Text: req.Text, Images: req.Images,
		})
		if err != nil {
			s.Metrics.IngestTotal.WithLabelValues("error").Inc()
			s.Log.Error("insert post", "err", err)
			writeErr(w, http.StatusServiceUnavailable, "storage unavailable")
			return
		}
		if dup {
			s.Metrics.IngestTotal.WithLabelValues("duplicate").Inc()
			writeJSON(w, http.StatusOK, createPostResp{PostID: id, Duplicate: true})
			return
		}
		s.Metrics.IngestTotal.WithLabelValues("accepted").Inc()
		s.OnIngest()
		writeJSON(w, http.StatusAccepted, createPostResp{PostID: id})
		return
	}
	s.Metrics.IngestTotal.WithLabelValues("invalid").Inc()
}

type postDetail struct {
	domain.Post
	Caption      string               `json:"caption,omitempty"`
	Tags         []string             `json:"tags,omitempty"`
	Interactions []domain.Interaction `json:"interactions"`
}

func (s *Server) getPost(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "bad id")
		return
	}
	p, err := s.Store.GetPost(r.Context(), id)
	if errors.Is(err, domain.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	d := postDetail{Post: p}
	if u, err := s.Store.GetUnderstanding(r.Context(), id); err == nil {
		d.Caption, d.Tags = u.Caption, u.Tags
	}
	if d.Interactions, err = s.Store.ListInteractions(r.Context(), id); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, d)
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	st, err := s.Store.Stats(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	out := map[string]any{"store": st, "backlog": s.Backlog()}
	if s.Breakers != nil {
		out["breakers"] = s.Breakers()
	}
	if s.Providers != nil {
		if pv, err := s.Providers(r.Context()); err == nil {
			out["providers"] = pv
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if err := s.Store.Ping(ctx); err != nil {
		writeErr(w, http.StatusServiceUnavailable, "db: "+err.Error())
		return
	}
	w.WriteHeader(http.StatusOK)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v) // headers already sent; nothing to recover
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
