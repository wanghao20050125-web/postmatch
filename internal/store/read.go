package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/wanghao20050125-web/postmatch/internal/domain"
)

// GetPost loads a post.
func (s *Store) GetPost(ctx context.Context, id int64) (domain.Post, error) {
	var (
		p         domain.Post
		images    string
		created   int64
		completed sql.NullInt64
	)
	err := s.st.getPost.QueryRowContext(ctx, id).
		Scan(&p.ID, &p.IdempotencyKey, &p.AuthorID, &p.Text, &images, &p.Status, &created, &completed)
	if errors.Is(err, sql.ErrNoRows) {
		return p, fmt.Errorf("post %d: %w", id, domain.ErrNotFound)
	}
	if err != nil {
		return p, fmt.Errorf("get post %d: %w", id, err)
	}
	if err := json.Unmarshal([]byte(images), &p.Images); err != nil {
		return p, fmt.Errorf("decode images: %w", err)
	}
	p.CreatedAt = fromMS(created)
	if completed.Valid {
		t := fromMS(completed.Int64)
		p.CompletedAt = &t
	}
	return p, nil
}

// GetUnderstanding loads the checkpointed multimodal understanding.
func (s *Store) GetUnderstanding(ctx context.Context, postID int64) (domain.Understanding, error) {
	var (
		u    domain.Understanding
		tags string
		emb  []byte
	)
	err := s.st.getAnalysis.QueryRowContext(ctx, postID).
		Scan(&u.Caption, &tags, &emb, &u.Tokens)
	if errors.Is(err, sql.ErrNoRows) {
		return u, fmt.Errorf("analysis %d: %w", postID, domain.ErrNotFound)
	}
	if err != nil {
		return u, fmt.Errorf("get analysis %d: %w", postID, err)
	}
	if err := json.Unmarshal([]byte(tags), &u.Tags); err != nil {
		return u, fmt.Errorf("decode tags: %w", err)
	}
	u.Embedding = decodeVec(emb)
	return u, nil
}

// GetInteraction loads one fan-out unit.
func (s *Store) GetInteraction(ctx context.Context, id int64) (domain.Interaction, error) {
	var (
		in      domain.Interaction
		action  sql.NullString
		comment sql.NullString
	)
	err := s.st.getInteraction.QueryRowContext(ctx, id).
		Scan(&in.ID, &in.PostID, &in.PersonaID, &in.Score, &in.Status, &action, &comment, &in.Degraded)
	if errors.Is(err, sql.ErrNoRows) {
		return in, fmt.Errorf("interaction %d: %w", id, domain.ErrNotFound)
	}
	if err != nil {
		return in, fmt.Errorf("get interaction %d: %w", id, err)
	}
	in.Action, in.Comment = domain.Action(action.String), comment.String
	return in, nil
}

// ListInteractions returns all fan-out units of a post.
func (s *Store) ListInteractions(ctx context.Context, postID int64) ([]domain.Interaction, error) {
	rows, err := s.r.QueryContext(ctx, `
		SELECT id, post_id, persona_id, score, status, action, comment, degraded
		FROM interactions WHERE post_id=? ORDER BY score DESC`, postID)
	if err != nil {
		return nil, fmt.Errorf("list interactions: %w", err)
	}
	defer rows.Close()
	var out []domain.Interaction
	for rows.Next() {
		var (
			in              domain.Interaction
			action, comment sql.NullString
		)
		if err := rows.Scan(&in.ID, &in.PostID, &in.PersonaID, &in.Score, &in.Status, &action, &comment, &in.Degraded); err != nil {
			return nil, fmt.Errorf("scan interaction: %w", err)
		}
		in.Action, in.Comment = domain.Action(action.String), comment.String
		out = append(out, in)
	}
	return out, rows.Err()
}

func scanPersona(sc interface{ Scan(...any) error }) (domain.Persona, error) {
	var (
		p         domain.Persona
		interests string
		emb       []byte
	)
	if err := sc.Scan(&p.ID, &p.OwnerID, &p.Name, &p.Bio, &interests, &p.Style, &emb); err != nil {
		return p, err
	}
	if err := json.Unmarshal([]byte(interests), &p.Interests); err != nil {
		return p, fmt.Errorf("decode interests: %w", err)
	}
	p.Embedding = decodeVec(emb)
	return p, nil
}

// GetPersona loads a persona.
func (s *Store) GetPersona(ctx context.Context, id int64) (domain.Persona, error) {
	p, err := scanPersona(s.st.getPersona.QueryRowContext(ctx, id))
	if errors.Is(err, sql.ErrNoRows) {
		return p, fmt.Errorf("persona %d: %w", id, domain.ErrNotFound)
	}
	if err != nil {
		return p, fmt.Errorf("get persona %d: %w", id, err)
	}
	return p, nil
}

// ForEachPersona streams all personas (used to build the vector index).
func (s *Store) ForEachPersona(ctx context.Context, fn func(domain.Persona)) error {
	rows, err := s.r.QueryContext(ctx,
		`SELECT id, owner_id, name, bio, interests, style, embedding FROM personas`)
	if err != nil {
		return fmt.Errorf("list personas: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		p, err := scanPersona(rows)
		if err != nil {
			return fmt.Errorf("scan persona: %w", err)
		}
		fn(p)
	}
	return rows.Err()
}

// CountPersonas returns the number of personas.
func (s *Store) CountPersonas(ctx context.Context) (int, error) {
	var n int
	err := s.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM personas`).Scan(&n)
	return n, err
}

// UpsertPersonas bulk-inserts or updates personas in one transaction and
// bumps updated_at so peer instances pick the change up on index refresh.
func (s *Store) UpsertPersonas(ctx context.Context, ps []domain.Persona) error {
	now := ms(s.now())
	return s.withTx(ctx, func(tx *sql.Tx) error {
		stmt, err := tx.PrepareContext(ctx, `
			INSERT INTO personas(id, owner_id, name, bio, interests, style, embedding, updated_at)
			VALUES(?,?,?,?,?,?,?,?)
			ON CONFLICT(id) DO UPDATE SET owner_id=excluded.owner_id, name=excluded.name, bio=excluded.bio,
				interests=excluded.interests, style=excluded.style, embedding=excluded.embedding,
				updated_at=excluded.updated_at`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, p := range ps {
			interests, err := json.Marshal(p.Interests)
			if err != nil {
				return err
			}
			if _, err := stmt.ExecContext(ctx, p.ID, p.OwnerID, p.Name, p.Bio, string(interests), p.Style, encodeVec(p.Embedding), now); err != nil {
				return fmt.Errorf("insert persona %d: %w", p.ID, err)
			}
		}
		return nil
	})
}

// RecentMemories returns the persona's latest memories, newest first.
func (s *Store) RecentMemories(ctx context.Context, personaID int64, limit int) ([]domain.Memory, error) {
	rows, err := s.st.recentMemories.QueryContext(ctx, personaID, limit)
	if err != nil {
		return nil, fmt.Errorf("memories: %w", err)
	}
	defer rows.Close()
	var out []domain.Memory
	for rows.Next() {
		var m domain.Memory
		var c int64
		if err := rows.Scan(&m.PersonaID, &m.PostID, &m.AuthorID, &m.Summary, &c); err != nil {
			return nil, err
		}
		m.CreatedAt = fromMS(c)
		out = append(out, m)
	}
	return out, rows.Err()
}

// AuthorAffinity counts past interactions of each persona with the author.
func (s *Store) AuthorAffinity(ctx context.Context, authorID int64, personaIDs []int64) (map[int64]int, error) {
	out := make(map[int64]int, len(personaIDs))
	if len(personaIDs) == 0 {
		return out, nil
	}
	args := make([]any, 0, len(personaIDs)+1)
	args = append(args, authorID)
	for _, id := range personaIDs {
		args = append(args, id)
	}
	ph := strings.TrimSuffix(strings.Repeat("?,", len(personaIDs)), ",")
	rows, err := s.r.QueryContext(ctx, `
		SELECT persona_id, COUNT(*) FROM persona_memories
		WHERE author_id=? AND persona_id IN (`+ph+`) GROUP BY persona_id`, args...)
	if err != nil {
		return nil, fmt.Errorf("affinity: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var n int
		if err := rows.Scan(&id, &n); err != nil {
			return nil, err
		}
		out[id] = n
	}
	return out, rows.Err()
}

// Backlog returns the number of ready+leased jobs (for ingestion backpressure).
func (s *Store) Backlog(ctx context.Context) (int64, error) {
	var n int64
	err := s.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM jobs WHERE state IN ('ready','leased')`).Scan(&n)
	return n, err
}

// Stats is an operational snapshot.
type Stats struct {
	Posts        map[string]int64            `json:"posts"`
	Jobs         map[string]map[string]int64 `json:"jobs"`
	Actions      map[string]int64            `json:"actions"`
	Comments     int64                       `json:"comments"`
	Degraded     int64                       `json:"degraded_decisions"`
	DupComments  int64                       `json:"duplicate_comments"`
	Analyses     int64                       `json:"analyses"`
	E2ELatencyMS map[string]int64            `json:"e2e_latency_ms"`
	Completed    int64                       `json:"completed_posts"`
}

// Stats aggregates counts and end-to-end latency percentiles.
func (s *Store) Stats(ctx context.Context) (Stats, error) {
	st := Stats{
		Posts: map[string]int64{}, Jobs: map[string]map[string]int64{},
		Actions: map[string]int64{}, E2ELatencyMS: map[string]int64{},
	}
	if err := s.groupCount(ctx, `SELECT status, COUNT(*) FROM posts GROUP BY status`, func(k string, n int64) { st.Posts[k] = n }); err != nil {
		return st, err
	}
	if err := s.groupCount(ctx, `SELECT action, COUNT(*) FROM interactions WHERE action IS NOT NULL GROUP BY action`, func(k string, n int64) { st.Actions[k] = n }); err != nil {
		return st, err
	}
	rows, err := s.r.QueryContext(ctx, `SELECT kind, state, COUNT(*) FROM jobs GROUP BY kind, state`)
	if err != nil {
		return st, err
	}
	for rows.Next() {
		var k, state string
		var n int64
		if err := rows.Scan(&k, &state, &n); err != nil {
			rows.Close()
			return st, err
		}
		if st.Jobs[k] == nil {
			st.Jobs[k] = map[string]int64{}
		}
		st.Jobs[k][state] = n
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return st, err
	}
	for q, dst := range map[string]*int64{
		`SELECT COUNT(*) FROM comments`:                                                                &st.Comments,
		`SELECT COUNT(*) FROM interactions WHERE degraded=1`:                                           &st.Degraded,
		`SELECT COUNT(*) FROM post_analysis`:                                                           &st.Analyses,
		`SELECT COUNT(*) FROM (SELECT 1 FROM comments GROUP BY post_id, persona_id HAVING COUNT(*)>1)`: &st.DupComments,
	} {
		if err := s.r.QueryRowContext(ctx, q).Scan(dst); err != nil {
			return st, err
		}
	}

	lat, err := s.latencies(ctx)
	if err != nil {
		return st, err
	}
	st.Completed = int64(len(lat))
	if len(lat) > 0 {
		slices.Sort(lat)
		for name, p := range map[string]float64{"p50": .50, "p95": .95, "p99": .99, "max": 1} {
			st.E2ELatencyMS[name] = lat[min(len(lat)-1, int(float64(len(lat))*p))]
		}
	}
	return st, nil
}

func (s *Store) latencies(ctx context.Context) ([]int64, error) {
	rows, err := s.r.QueryContext(ctx, `
		SELECT completed_at - created_at FROM posts
		WHERE completed_at IS NOT NULL AND status IN ('done','rejected')
		ORDER BY id DESC LIMIT 100000`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func (s *Store) groupCount(ctx context.Context, q string, fn func(string, int64)) error {
	rows, err := s.r.QueryContext(ctx, q)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var k string
		var n int64
		if err := rows.Scan(&k, &n); err != nil {
			return err
		}
		fn(k, n)
	}
	return rows.Err()
}

// SetClock overrides the clock (tests only).
func (s *Store) SetClock(now func() time.Time) { s.now = now }
