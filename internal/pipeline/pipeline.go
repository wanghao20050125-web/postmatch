// Package pipeline orchestrates the post stages
// (moderate -> understand -> match -> fan-out) and the per-persona decision
// stage, including retry / dead-letter / degrade policy.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/wanghao20050125-web/postmatch/internal/domain"
	"github.com/wanghao20050125-web/postmatch/internal/resilience"
	"github.com/wanghao20050125-web/postmatch/internal/telemetry"
	"github.com/wanghao20050125-web/postmatch/internal/vector"
)

// Store is the persistence the pipeline needs (consumer-side interface).
type Store interface {
	GetPost(ctx context.Context, id int64) (domain.Post, error)
	GetUnderstanding(ctx context.Context, postID int64) (domain.Understanding, error)
	GetInteraction(ctx context.Context, id int64) (domain.Interaction, error)
	GetPersona(ctx context.Context, id int64) (domain.Persona, error)
	RecentMemories(ctx context.Context, personaID int64, limit int) ([]domain.Memory, error)
	AuthorAffinity(ctx context.Context, authorID int64, personaIDs []int64) (map[int64]int, error)

	SaveModeration(ctx context.Context, j domain.Job, res domain.ModerationResult) error
	SaveUnderstanding(ctx context.Context, j domain.Job, u domain.Understanding) error
	CompleteMatch(ctx context.Context, j domain.Job, cands []domain.Candidate) (int, bool, error)
	CompleteInteraction(ctx context.Context, j domain.Job, in domain.Interaction, authorID int64, d domain.Decision, memory string) (bool, error)

	Reschedule(ctx context.Context, j domain.Job, at time.Time, cause string) error
	Release(ctx context.Context, j domain.Job, at time.Time, cause string) error
	DeadLetter(ctx context.Context, j domain.Job, cause string) error
}

// Moderator is the content moderation dependency.
type Moderator interface {
	Moderate(ctx context.Context, p domain.Post) (domain.ModerationResult, error)
}

// Understander is the multimodal understanding dependency.
type Understander interface {
	Understand(ctx context.Context, p domain.Post) (domain.Understanding, error)
}

// Decider is the persona LLM dependency.
type Decider interface {
	Decide(ctx context.Context, in domain.DecideRequest) (domain.Decision, error)
}

// Searcher is the vector index.
type Searcher interface {
	Search(ctx context.Context, q []float32, k int, excludeOwner int64) ([]vector.Hit, error)
}

// Config tunes matching and failure policy.
type Config struct {
	TopK          int     // max personas per post
	CandidatePool int     // ANN candidates fetched before memory re-rank
	MinScore      float64 // similarity floor
	MemoryLimit   int     // memories passed to the LLM
	MaxAttempts   int     // before dead-letter
	BackoffBase   time.Duration
	BackoffMax    time.Duration
	// OpenRetryDelay is how far a job is pushed back when its breaker is open
	// (attempt is NOT consumed: dependency outage is not the job's fault).
	OpenRetryDelay time.Duration
	// DegradeDecisions: when the LLM is unavailable (breaker open or last
	// attempt) fall back to a rule-based like/ignore instead of waiting.
	DegradeDecisions bool
	// PersistTimeout bounds DB write-backs, which run detached from the job
	// context so a finished provider call is not wasted on shutdown.
	PersistTimeout time.Duration
}

// Deps groups dependencies for New.
type Deps struct {
	Store      Store
	Index      Searcher
	Moderator  Moderator
	Understand Understander
	Decider    Decider
	ModGuard   *resilience.Guard
	UndGuard   *resilience.Guard
	DecGuard   *resilience.Guard
	Metrics    *telemetry.Metrics
	Log        *slog.Logger
	OnFanOut   func() // wakes the interaction pool after fan-out
	OnComment  func() // wakes the outbox publisher
}

// Pipeline executes jobs.
type Pipeline struct {
	Deps
	cfg Config
}

// New builds a Pipeline.
func New(cfg Config, d Deps) *Pipeline {
	if d.OnFanOut == nil {
		d.OnFanOut = func() {}
	}
	if d.OnComment == nil {
		d.OnComment = func() {}
	}
	return &Pipeline{Deps: d, cfg: cfg}
}

// Handle executes one leased job to its next durable state. It owns the full
// outcome policy (advance / retry / release / dead-letter) and never panics
// the worker on job errors.
func (p *Pipeline) Handle(ctx context.Context, j domain.Job) {
	log := p.Log.With("job_id", j.ID, "kind", j.Kind, "ref_id", j.RefID, "attempt", j.Attempts, "version", j.Version)
	if j.Attempts >= p.cfg.MaxAttempts {
		p.persist(ctx, log, j, "dead_letter", func(c context.Context) error {
			return p.Store.DeadLetter(c, j, "max attempts exceeded")
		})
		return
	}
	var err error
	switch j.Kind {
	case domain.KindPost:
		err = p.runPost(ctx, log, &j)
	case domain.KindInteraction:
		err = p.runInteraction(ctx, log, j)
	default:
		err = domain.Permanent(fmt.Errorf("unknown job kind %q", j.Kind))
	}
	if err != nil {
		p.onError(ctx, log, j, err)
	}
}

func (p *Pipeline) persistCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), p.cfg.PersistTimeout)
}

func (p *Pipeline) persist(ctx context.Context, log *slog.Logger, j domain.Job, what string, fn func(context.Context) error) {
	c, cancel := p.persistCtx(ctx)
	defer cancel()
	if err := fn(c); err != nil {
		if errors.Is(err, domain.ErrLeaseLost) {
			p.Metrics.LeaseLost.Inc()
			log.Warn("write-back fenced: lease lost", "op", what)
			return
		}
		log.Error("persist failed; lease will expire and reaper will retry", "op", what, "err", err)
	}
}

func (p *Pipeline) onError(ctx context.Context, log *slog.Logger, j domain.Job, err error) {
	stage := string(j.Stage)
	switch {
	case errors.Is(err, domain.ErrLeaseLost) || errors.Is(context.Cause(ctx), domain.ErrLeaseLost):
		p.Metrics.LeaseLost.Inc()
		p.Metrics.JobsTotal.WithLabelValues(string(j.Kind), stage, "lease_lost").Inc()
		log.Warn("lease lost; discarding result", "stage", stage, "err", err)
	case ctx.Err() != nil:
		// Shutdown: hand the job back immediately so a peer can take it.
		p.Metrics.JobsTotal.WithLabelValues(string(j.Kind), stage, "released").Inc()
		p.persist(ctx, log, j, "release", func(c context.Context) error {
			return p.Store.Release(c, j, time.Now(), "released on shutdown")
		})
	case errors.Is(err, domain.ErrCircuitOpen):
		p.Metrics.JobsTotal.WithLabelValues(string(j.Kind), stage, "breaker_open").Inc()
		delay := p.cfg.OpenRetryDelay + resilience.FullJitter(0, p.cfg.OpenRetryDelay, p.cfg.OpenRetryDelay)
		p.persist(ctx, log, j, "release", func(c context.Context) error {
			return p.Store.Release(c, j, time.Now().Add(delay), err.Error())
		})
	case !domain.IsRetryable(err) || j.Attempts+1 >= p.cfg.MaxAttempts:
		p.Metrics.JobsTotal.WithLabelValues(string(j.Kind), stage, "dead").Inc()
		log.Error("dead-lettering job", "stage", stage, "err", err)
		p.persist(ctx, log, j, "dead_letter", func(c context.Context) error {
			return p.Store.DeadLetter(c, j, err.Error())
		})
	default:
		p.Metrics.JobsTotal.WithLabelValues(string(j.Kind), stage, "retry").Inc()
		delay := resilience.FullJitter(j.Attempts, p.cfg.BackoffBase, p.cfg.BackoffMax)
		log.Warn("stage failed; rescheduling", "stage", stage, "delay", delay, "err", err)
		p.persist(ctx, log, j, "reschedule", func(c context.Context) error {
			return p.Store.Reschedule(c, j, time.Now().Add(delay), err.Error())
		})
	}
}

// runPost walks the post stages from the persisted checkpoint. Each stage's
// result is committed (fenced) before moving on, so a crash resumes exactly
// at the first unfinished stage.
func (p *Pipeline) runPost(ctx context.Context, log *slog.Logger, j *domain.Job) error {
	post, err := p.Store.GetPost(ctx, j.RefID)
	if err != nil {
		return fmt.Errorf("load post: %w", err)
	}
	log = log.With("post_id", post.ID)
	for {
		start := time.Now()
		var (
			done bool
			err  error
		)
		switch j.Stage {
		case domain.StageModerate:
			done, err = p.moderate(ctx, *j, post)
		case domain.StageUnderstand:
			err = p.understand(ctx, *j, post)
		case domain.StageMatch:
			done, err = p.match(ctx, log, *j, post)
		default:
			return domain.Permanent(fmt.Errorf("unknown post stage %q", j.Stage))
		}
		p.Metrics.StageDuration.WithLabelValues(string(j.Kind), string(j.Stage)).Observe(time.Since(start).Seconds())
		if err != nil {
			return fmt.Errorf("stage %s: %w", j.Stage, err)
		}
		p.Metrics.JobsTotal.WithLabelValues(string(j.Kind), string(j.Stage), "ok").Inc()
		if done {
			return nil
		}
		next, ok := domain.NextPostStage(j.Stage)
		if !ok {
			return nil
		}
		j.Stage = next
	}
}

func (p *Pipeline) moderate(ctx context.Context, j domain.Job, post domain.Post) (terminal bool, err error) {
	res, err := resilience.CallN(ctx, p.ModGuard, estimatePostTokens(post), func(c context.Context) (domain.ModerationResult, error) {
		return p.Moderator.Moderate(c, post)
	})
	if err != nil {
		return false, err
	}
	c, cancel := p.persistCtx(ctx)
	defer cancel()
	if err := p.Store.SaveModeration(c, j, res); err != nil {
		return false, err
	}
	if !res.Allowed {
		p.Metrics.E2ELatency.Observe(time.Since(post.CreatedAt).Seconds())
		p.Log.Info("post rejected by moderation", "post_id", post.ID, "labels", res.Labels)
	}
	return !res.Allowed, nil
}

func (p *Pipeline) understand(ctx context.Context, j domain.Job, post domain.Post) error {
	u, err := resilience.CallN(ctx, p.UndGuard, estimatePostTokens(post), func(c context.Context) (domain.Understanding, error) {
		return p.Understand.Understand(c, post)
	})
	if err != nil {
		return err
	}
	if len(u.Embedding) != vector.Dim {
		return domain.Permanent(fmt.Errorf("embedding dim %d != %d", len(u.Embedding), vector.Dim))
	}
	p.Metrics.Tokens.WithLabelValues("understand").Add(float64(u.Tokens))
	c, cancel := p.persistCtx(ctx)
	defer cancel()
	return p.Store.SaveUnderstanding(c, j, u)
}

// match = vector recall (persona profile) + memory re-rank (author affinity).
func (p *Pipeline) match(ctx context.Context, log *slog.Logger, j domain.Job, post domain.Post) (bool, error) {
	u, err := p.Store.GetUnderstanding(ctx, post.ID)
	if err != nil {
		return false, err
	}
	hits, err := p.Index.Search(ctx, u.Embedding, p.cfg.CandidatePool, post.AuthorID)
	if err != nil {
		return false, err
	}
	ids := make([]int64, 0, len(hits))
	for _, h := range hits {
		if float64(h.Score) >= p.cfg.MinScore {
			ids = append(ids, h.ID)
		}
	}
	aff, err := p.Store.AuthorAffinity(ctx, post.AuthorID, ids)
	if err != nil {
		return false, err
	}
	cands := make([]domain.Candidate, 0, len(ids))
	for _, h := range hits {
		if float64(h.Score) < p.cfg.MinScore {
			continue
		}
		cands = append(cands, domain.Candidate{
			PersonaID: h.ID,
			Score:     float64(h.Score) + 0.05*float64(min(aff[h.ID], 3)),
		})
	}
	slices.SortFunc(cands, func(a, b domain.Candidate) int {
		switch {
		case a.Score > b.Score:
			return -1
		case a.Score < b.Score:
			return 1
		}
		return 0
	})
	if len(cands) > p.cfg.TopK {
		cands = cands[:p.cfg.TopK]
	}
	c, cancel := p.persistCtx(ctx)
	defer cancel()
	created, postDone, err := p.Store.CompleteMatch(c, j, cands)
	if err != nil {
		return false, err
	}
	log.Info("post fanned out", "candidates", len(cands), "created", created, "tags", u.Tags)
	if created > 0 {
		p.OnFanOut()
	}
	if postDone {
		p.Metrics.E2ELatency.Observe(time.Since(post.CreatedAt).Seconds())
	}
	return true, nil
}

func (p *Pipeline) runInteraction(ctx context.Context, log *slog.Logger, j domain.Job) error {
	start := time.Now()
	defer func() {
		p.Metrics.StageDuration.WithLabelValues(string(j.Kind), string(j.Stage)).Observe(time.Since(start).Seconds())
	}()
	in, err := p.Store.GetInteraction(ctx, j.RefID)
	if err != nil {
		return err
	}
	post, err := p.Store.GetPost(ctx, in.PostID)
	if err != nil {
		return err
	}
	u, err := p.Store.GetUnderstanding(ctx, in.PostID)
	if err != nil {
		return err
	}
	persona, err := p.Store.GetPersona(ctx, in.PersonaID)
	if err != nil {
		return err
	}
	mems, err := p.Store.RecentMemories(ctx, persona.ID, p.cfg.MemoryLimit)
	if err != nil {
		return err
	}
	aff, err := p.Store.AuthorAffinity(ctx, post.AuthorID, []int64{persona.ID})
	if err != nil {
		return err
	}
	req := domain.DecideRequest{
		PostID: post.ID, AuthorID: post.AuthorID, Persona: persona, PostText: post.Text,
		Caption: u.Caption, Tags: u.Tags, Score: in.Score, Memories: mems, AuthorAffinity: aff[persona.ID],
	}

	d, err := resilience.CallN(ctx, p.DecGuard, estimateDecideTokens(req), func(c context.Context) (domain.Decision, error) {
		return p.Decider.Decide(c, req)
	})
	if err != nil {
		lastAttempt := domain.IsRetryable(err) && j.Attempts+1 >= p.cfg.MaxAttempts
		if !p.cfg.DegradeDecisions || ctx.Err() != nil ||
			!(errors.Is(err, domain.ErrCircuitOpen) || lastAttempt) {
			return fmt.Errorf("stage decide: %w", err)
		}
		log.Warn("LLM unavailable; degrading to rule-based decision", "err", err)
		d = degrade(req)
	}
	p.Metrics.Tokens.WithLabelValues("llm").Add(float64(d.Tokens))
	if d.Action == domain.ActionComment {
		d = p.reviewComment(ctx, log, post, persona, d)
	}
	memory := fmt.Sprintf("对用户%d关于[%s]的帖子选择了%s", post.AuthorID, strings.Join(u.Tags, ","), d.Action)

	c, cancel := p.persistCtx(ctx)
	defer cancel()
	postDone, err := p.Store.CompleteInteraction(c, j, in, post.AuthorID, d, memory)
	if err != nil {
		return err
	}
	p.Metrics.JobsTotal.WithLabelValues(string(j.Kind), string(j.Stage), "ok").Inc()
	p.Metrics.Decisions.WithLabelValues(string(d.Action), fmt.Sprint(d.Degraded)).Inc()
	if postDone {
		p.Metrics.E2ELatency.Observe(time.Since(post.CreatedAt).Seconds())
	}
	if d.Action == domain.ActionComment {
		p.OnComment()
	}
	return nil
}

// reviewComment runs generated text through moderation before it can be
// published. Fail closed: if moderation is unavailable the persona only likes
// (the paid LLM call is not retried just to recover the comment).
func (p *Pipeline) reviewComment(ctx context.Context, log *slog.Logger, post domain.Post, persona domain.Persona, d domain.Decision) domain.Decision {
	res, err := resilience.Call(ctx, p.ModGuard, func(c context.Context) (domain.ModerationResult, error) {
		return p.Moderator.Moderate(c, domain.Post{ID: post.ID, AuthorID: persona.OwnerID, Text: d.Comment})
	})
	switch {
	case err != nil:
		p.Metrics.CommentReview.WithLabelValues("error").Inc()
		log.Warn("comment review unavailable; downgrading to like", "err", err)
		return domain.Decision{Action: domain.ActionLike, Tokens: d.Tokens, Degraded: true}
	case !res.Allowed:
		p.Metrics.CommentReview.WithLabelValues("blocked").Inc()
		log.Warn("generated comment blocked by moderation", "labels", res.Labels)
		return domain.Decision{Action: domain.ActionLike, Tokens: d.Tokens, Degraded: d.Degraded}
	}
	p.Metrics.CommentReview.WithLabelValues("allowed").Inc()
	return d
}

// estimatePostTokens approximates multimodal input size for TPM quotas.
func estimatePostTokens(p domain.Post) int {
	return len(p.Text)/3 + 258*len(p.Images) + 300
}

// estimateDecideTokens approximates prompt + completion size for TPM quotas.
func estimateDecideTokens(r domain.DecideRequest) int {
	n := 400 + (len(r.Persona.Bio)+len(r.PostText)+len(r.Caption))/3
	for _, m := range r.Memories {
		n += len(m.Summary) / 3
	}
	return n
}

// degrade is the no-LLM fallback: never fabricates a comment, only likes
// strongly matched posts. Cheap, safe, and keeps the funnel flowing.
func degrade(req domain.DecideRequest) domain.Decision {
	if req.Score >= 0.45 {
		return domain.Decision{Action: domain.ActionLike, Degraded: true}
	}
	return domain.Decision{Action: domain.ActionIgnore, Degraded: true}
}
