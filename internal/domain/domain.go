// Package domain holds core entities, the job state machine and the error
// taxonomy. It has zero external dependencies on purpose.
package domain

import (
	"strings"
	"time"
)

// JobKind distinguishes post-level pipeline jobs from per-persona fan-out jobs.
type JobKind string

const (
	KindPost        JobKind = "post"
	KindInteraction JobKind = "interaction"
)

// Stage is the checkpoint of a job. A job resumes from its persisted stage
// after a crash, so completed (expensive) stages are never re-executed.
type Stage string

const (
	StageModerate   Stage = "moderate"
	StageUnderstand Stage = "understand"
	StageMatch      Stage = "match"
	StageDecide     Stage = "decide" // interaction jobs only
)

// NextPostStage returns the post-pipeline stage after s.
func NextPostStage(s Stage) (Stage, bool) {
	switch s {
	case StageModerate:
		return StageUnderstand, true
	case StageUnderstand:
		return StageMatch, true
	default:
		return "", false
	}
}

// JobState is the queue-level state of a job.
type JobState string

const (
	JobReady  JobState = "ready"
	JobLeased JobState = "leased"
	JobDone   JobState = "done"
	JobDead   JobState = "dead" // dead-letter: exhausted retries or permanent error
)

// PostStatus is the business-visible status of a post.
type PostStatus string

const (
	PostPending   PostStatus = "pending"
	PostRejected  PostStatus = "rejected"   // moderation blocked it (terminal)
	PostFannedOut PostStatus = "fanned_out" // matched; waiting persona decisions
	PostDone      PostStatus = "done"       // all persona interactions terminal
	PostFailed    PostStatus = "failed"     // post job dead-lettered
)

// InteractionStatus is the status of a (post, persona) fan-out unit.
type InteractionStatus string

const (
	InteractionPending InteractionStatus = "pending"
	InteractionDone    InteractionStatus = "done"
	InteractionDead    InteractionStatus = "dead"
)

// Action is what a persona decides to do with a post.
type Action string

const (
	ActionIgnore  Action = "ignore"
	ActionLike    Action = "like"
	ActionComment Action = "comment"
)

// Job is a leased unit of work. Version is the fencing token: it is bumped on
// every claim and every write-back must present it.
type Job struct {
	ID         int64
	Kind       JobKind
	RefID      int64
	Stage      Stage
	State      JobState
	Attempts   int
	Version    int64
	LeaseOwner string
	LeaseUntil time.Time
	NextRunAt  time.Time
	LastError  string
}

// Post is a user's multimodal post.
type Post struct {
	ID             int64      `json:"id"`
	IdempotencyKey string     `json:"idempotency_key"`
	AuthorID       int64      `json:"author_id"`
	Text           string     `json:"text"`
	Images         []string   `json:"images"`
	Status         PostStatus `json:"status"`
	CreatedAt      time.Time  `json:"created_at"`
	CompletedAt    *time.Time `json:"completed_at,omitempty"`
}

// Persona is a user's AI avatar ("分身").
type Persona struct {
	ID        int64     `json:"id"`
	OwnerID   int64     `json:"owner_id"`
	Name      string    `json:"name"`
	Bio       string    `json:"bio"`
	Interests []string  `json:"interests"`
	Style     string    `json:"style"`
	Embedding []float32 `json:"-"`
}

// ProfileText is the text embedded to place a persona in the vector space.
// Interests are repeated first because they carry most of the signal.
func (p Persona) ProfileText() string {
	return strings.Join(p.Interests, " ") + " " + strings.Join(p.Interests, " ") + " " + p.Style + " " + p.Bio
}

// Memory is a persona's historical interaction memory.
type Memory struct {
	PersonaID int64     `json:"persona_id"`
	PostID    int64     `json:"post_id"`
	AuthorID  int64     `json:"author_id"`
	Summary   string    `json:"summary"`
	CreatedAt time.Time `json:"created_at"`
}

// ModerationResult is the output of content moderation.
type ModerationResult struct {
	Allowed bool     `json:"allowed"`
	Labels  []string `json:"labels,omitempty"`
	Reason  string   `json:"reason,omitempty"`
}

// Understanding is the multimodal semantic understanding of a post.
type Understanding struct {
	Caption   string    `json:"caption"`
	Tags      []string  `json:"tags"`
	Embedding []float32 `json:"embedding"`
	Tokens    int       `json:"tokens"`
}

// Candidate is a matched persona for a post.
type Candidate struct {
	PersonaID int64   `json:"persona_id"`
	Score     float64 `json:"score"`
}

// Decision is a persona's decision about a post.
type Decision struct {
	Action   Action `json:"action"`
	Comment  string `json:"comment,omitempty"`
	Tokens   int    `json:"tokens"`
	Degraded bool   `json:"degraded"`
}

// DecideRequest is the context handed to the persona LLM: persona profile,
// post understanding, retrieval score and historical memories.
type DecideRequest struct {
	PostID         int64    `json:"post_id"`
	AuthorID       int64    `json:"author_id"`
	Persona        Persona  `json:"persona"`
	PostText       string   `json:"post_text"`
	Caption        string   `json:"caption"`
	Tags           []string `json:"tags"`
	Score          float64  `json:"score"`
	Memories       []Memory `json:"memories"`
	AuthorAffinity int      `json:"author_affinity"`
}

// Interaction is a persisted (post, persona) unit.
type Interaction struct {
	ID        int64             `json:"id"`
	PostID    int64             `json:"post_id"`
	PersonaID int64             `json:"persona_id"`
	Score     float64           `json:"score"`
	Status    InteractionStatus `json:"status"`
	Action    Action            `json:"action,omitempty"`
	Comment   string            `json:"comment,omitempty"`
	Degraded  bool              `json:"degraded"`
}
