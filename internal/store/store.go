// Package store persists posts, the job state machine and fan-out results in
// SQLite (WAL). All job write-backs are fenced by (id, version).
//
// Concurrency model: one dedicated write connection (SQLite allows a single
// writer; serialising in-process avoids SQLITE_BUSY storms) plus a pool of
// read connections that WAL lets run concurrently with the writer.
package store

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strings"
	"time"

	_ "modernc.org/sqlite" // database/sql driver registration

	"github.com/wanghao20050125-web/postmatch/internal/domain"
)

// Store is the SQLite-backed persistence layer.
type Store struct {
	w   *sql.DB
	r   *sql.DB
	now func() time.Time
	st  stmts
}

// stmts are prepared once per connection pool. pprof showed statement
// preparation (sqlite3_prepare via newStmtContext) at ~9% of CPU under load;
// database/sql transparently re-prepares a *sql.Stmt per pooled connection.
type stmts struct {
	getPost, getAnalysis, getInteraction, getPersona, recentMemories *sql.Stmt // reader pool
	claim, extendLease, fence                                        *sql.Stmt // writer
}

const (
	qGetPost = `SELECT id, idempotency_key, author_id, text, images, status, created_at, completed_at
		FROM posts WHERE id=?`
	qGetAnalysis    = `SELECT caption, tags, embedding, tokens FROM post_analysis WHERE post_id=?`
	qGetInteraction = `SELECT id, post_id, persona_id, score, status, action, comment, degraded
		FROM interactions WHERE id=?`
	qGetPersona     = `SELECT id, owner_id, name, bio, interests, style, embedding FROM personas WHERE id=?`
	qRecentMemories = `SELECT persona_id, post_id, author_id, summary, created_at FROM persona_memories
		WHERE persona_id=? ORDER BY created_at DESC, id DESC LIMIT ?`
	qClaim = `UPDATE jobs SET state='leased', lease_owner=?, lease_until=?, version=version+1, updated_at=?
		WHERE id IN (
			SELECT id FROM jobs
			WHERE kind=? AND state='ready' AND next_run_at<=?
			ORDER BY next_run_at, id LIMIT ?)
		RETURNING id, kind, ref_id, stage, attempts, version, next_run_at`
	qExtendLease = `UPDATE jobs SET lease_until=?, updated_at=? WHERE id=? AND version=? AND state='leased'`
	qFence       = `UPDATE jobs SET updated_at=? WHERE id=? AND version=? AND state='leased'`
)

func (s *Store) prepare(ctx context.Context) error {
	var err error
	prep := func(db *sql.DB, q string) *sql.Stmt {
		if err != nil {
			return nil
		}
		var st *sql.Stmt
		st, err = db.PrepareContext(ctx, q)
		return st
	}
	s.st = stmts{
		getPost: prep(s.r, qGetPost), getAnalysis: prep(s.r, qGetAnalysis),
		getInteraction: prep(s.r, qGetInteraction), getPersona: prep(s.r, qGetPersona),
		recentMemories: prep(s.r, qRecentMemories),
		claim:          prep(s.w, qClaim), extendLease: prep(s.w, qExtendLease), fence: prep(s.w, qFence),
	}
	if err != nil {
		return fmt.Errorf("prepare: %w", err)
	}
	return nil
}

// Open opens (and migrates) the database at path.
func Open(ctx context.Context, path string) (*Store, error) {
	q := url.Values{}
	for _, p := range []string{"journal_mode(WAL)", "busy_timeout(10000)", "synchronous(NORMAL)", "foreign_keys(ON)"} {
		q.Add("_pragma", p)
	}
	wq := url.Values{}
	for k, v := range q {
		wq[k] = v
	}
	wq.Set("_txlock", "immediate")

	w, err := sql.Open("sqlite", "file:"+path+"?"+wq.Encode())
	if err != nil {
		return nil, fmt.Errorf("open writer: %w", err)
	}
	w.SetMaxOpenConns(1)
	w.SetMaxIdleConns(1)
	w.SetConnMaxLifetime(0)

	r, err := sql.Open("sqlite", "file:"+path+"?"+q.Encode())
	if err != nil {
		_ = w.Close() // already failing; close error adds nothing
		return nil, fmt.Errorf("open reader: %w", err)
	}
	r.SetMaxOpenConns(8)

	s := &Store{w: w, r: r, now: time.Now}
	if _, err := w.ExecContext(ctx, schema); err != nil {
		_ = s.Close() // already failing
		return nil, fmt.Errorf("migrate: %w", err)
	}
	for _, m := range migrations {
		if _, err := w.ExecContext(ctx, m); err != nil && !strings.Contains(err.Error(), "duplicate column") {
			_ = s.Close() // already failing
			return nil, fmt.Errorf("migrate %q: %w", m, err)
		}
	}
	if _, err := w.ExecContext(ctx, postMigrationSchema); err != nil {
		_ = s.Close() // already failing
		return nil, fmt.Errorf("migrate indexes: %w", err)
	}
	if err := s.prepare(ctx); err != nil {
		_ = s.Close() // already failing
		return nil, err
	}
	return s, nil
}

// Close closes both pools.
func (s *Store) Close() error {
	var errs []error
	for _, st := range []*sql.Stmt{s.st.getPost, s.st.getAnalysis, s.st.getInteraction, s.st.getPersona,
		s.st.recentMemories, s.st.claim, s.st.extendLease, s.st.fence} {
		if st != nil {
			errs = append(errs, st.Close())
		}
	}
	return errors.Join(append(errs, s.w.Close(), s.r.Close())...)
}

// Ping checks DB health (used by /readyz).
func (s *Store) Ping(ctx context.Context) error { return s.r.PingContext(ctx) }

func ms(t time.Time) int64 { return t.UnixMilli() }

func fromMS(v int64) time.Time { return time.UnixMilli(v) }

func encodeVec(v []float32) []byte {
	b := make([]byte, 4*len(v))
	for i, f := range v {
		binary.LittleEndian.PutUint32(b[i*4:], math.Float32bits(f))
	}
	return b
}

func decodeVec(b []byte) []float32 {
	v := make([]float32, len(b)/4)
	for i := range v {
		v[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[i*4:]))
	}
	return v
}

// withTx runs fn in a write transaction.
func (s *Store) withTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback() // the original error is what matters
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

// fence asserts the caller still owns the job. Must be the first statement of
// every write-back transaction: a zombie worker whose lease was reclaimed
// (version bumped by the new owner) gets ErrLeaseLost and its result is dropped.
func (s *Store) fence(ctx context.Context, tx *sql.Tx, j domain.Job, now int64) error {
	res, err := tx.StmtContext(ctx, s.st.fence).ExecContext(ctx, now, j.ID, j.Version)
	if err != nil {
		return fmt.Errorf("fence job %d: %w", j.ID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("fence rows: %w", err)
	}
	if n == 0 {
		return fmt.Errorf("job %d version %d: %w", j.ID, j.Version, domain.ErrLeaseLost)
	}
	return nil
}

// ---------------------------------------------------------------- ingestion

// InsertPost atomically inserts the post and its pipeline job. A repeated
// idempotency key returns the existing post id with dup=true; the UNIQUE
// constraint is the final arbiter even across processes and restarts.
func (s *Store) InsertPost(ctx context.Context, p domain.Post) (id int64, dup bool, err error) {
	images, err := json.Marshal(p.Images)
	if err != nil {
		return 0, false, fmt.Errorf("marshal images: %w", err)
	}
	now := ms(s.now())
	err = s.withTx(ctx, func(tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx, `
			INSERT INTO posts(idempotency_key, author_id, text, images, status, created_at)
			VALUES(?,?,?,?,?,?)
			ON CONFLICT(idempotency_key) DO NOTHING
			RETURNING id`,
			p.IdempotencyKey, p.AuthorID, p.Text, string(images), domain.PostPending, now).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			dup = true
			return tx.QueryRowContext(ctx, `SELECT id FROM posts WHERE idempotency_key=?`, p.IdempotencyKey).Scan(&id)
		}
		if err != nil {
			return fmt.Errorf("insert post: %w", err)
		}
		_, err = tx.ExecContext(ctx, `
			INSERT INTO jobs(kind, ref_id, stage, state, next_run_at, created_at, updated_at)
			VALUES(?,?,?,?,?,?,?)`,
			domain.KindPost, id, domain.StageModerate, domain.JobReady, now, now, now)
		if err != nil {
			return fmt.Errorf("insert job: %w", err)
		}
		return nil
	})
	return id, dup, err
}

// ---------------------------------------------------------------- queue

// Claim leases up to n ready jobs of kind, bumping each job's version.
// Postgres equivalent: SELECT ... FOR UPDATE SKIP LOCKED in the subquery.
func (s *Store) Claim(ctx context.Context, kind domain.JobKind, owner string, n int, lease time.Duration) ([]domain.Job, error) {
	if n <= 0 {
		return nil, nil
	}
	now := s.now()
	until := now.Add(lease)
	rows, err := s.st.claim.QueryContext(ctx, owner, ms(until), ms(now), kind, ms(now), n)
	if err != nil {
		return nil, fmt.Errorf("claim %s: %w", kind, err)
	}
	defer rows.Close()
	var jobs []domain.Job
	for rows.Next() {
		var j domain.Job
		var next int64
		if err := rows.Scan(&j.ID, &j.Kind, &j.RefID, &j.Stage, &j.Attempts, &j.Version, &next); err != nil {
			return nil, fmt.Errorf("scan claim: %w", err)
		}
		j.State, j.LeaseOwner, j.LeaseUntil, j.NextRunAt = domain.JobLeased, owner, until, fromMS(next)
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

// ExtendLease is the heartbeat. ErrLeaseLost means stop working on the job.
func (s *Store) ExtendLease(ctx context.Context, j domain.Job, lease time.Duration) error {
	now := s.now()
	res, err := s.st.extendLease.ExecContext(ctx, ms(now.Add(lease)), ms(now), j.ID, j.Version)
	if err != nil {
		return fmt.Errorf("extend lease: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 { // sqlite always supports RowsAffected
		return domain.ErrLeaseLost
	}
	return nil
}

// Reap returns expired leases to the ready state. Reaping counts as an attempt
// so a poison job that crashes workers is eventually dead-lettered.
func (s *Store) Reap(ctx context.Context) (int64, error) {
	now := ms(s.now())
	res, err := s.w.ExecContext(ctx, `
		UPDATE jobs SET state='ready', lease_owner=NULL, attempts=attempts+1,
			next_run_at=?, last_error='lease expired', updated_at=?
		WHERE state='leased' AND lease_until < ?`, now, now, now)
	if err != nil {
		return 0, fmt.Errorf("reap: %w", err)
	}
	return res.RowsAffected()
}

// Reschedule releases the job for a later retry (attempts+1).
func (s *Store) Reschedule(ctx context.Context, j domain.Job, at time.Time, cause string) error {
	return s.release(ctx, j, at, cause, 1)
}

// Release hands the job back immediately without consuming an attempt
// (graceful shutdown, breaker-open backpressure).
func (s *Store) Release(ctx context.Context, j domain.Job, at time.Time, cause string) error {
	return s.release(ctx, j, at, cause, 0)
}

func (s *Store) release(ctx context.Context, j domain.Job, at time.Time, cause string, inc int) error {
	res, err := s.w.ExecContext(ctx, `
		UPDATE jobs SET state='ready', lease_owner=NULL, attempts=attempts+?, next_run_at=?,
			last_error=?, updated_at=?
		WHERE id=? AND version=? AND state='leased'`,
		inc, ms(at), cause, ms(s.now()), j.ID, j.Version)
	if err != nil {
		return fmt.Errorf("release job %d: %w", j.ID, err)
	}
	if n, _ := res.RowsAffected(); n == 0 { // sqlite always supports RowsAffected
		return fmt.Errorf("release job %d: %w", j.ID, domain.ErrLeaseLost)
	}
	return nil
}

// DeadLetter moves the job to the DLQ and marks the business entity failed.
func (s *Store) DeadLetter(ctx context.Context, j domain.Job, cause string) error {
	now := ms(s.now())
	return s.withTx(ctx, func(tx *sql.Tx) error {
		if err := s.fence(ctx, tx, j, now); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE jobs SET state='dead', last_error=?, lease_owner=NULL WHERE id=?`, cause, j.ID); err != nil {
			return fmt.Errorf("dead job: %w", err)
		}
		switch j.Kind {
		case domain.KindPost:
			_, err := tx.ExecContext(ctx,
				`UPDATE posts SET status=?, completed_at=? WHERE id=?`, domain.PostFailed, now, j.RefID)
			return err
		case domain.KindInteraction:
			var postID int64
			if err := tx.QueryRowContext(ctx,
				`UPDATE interactions SET status=?, decided_at=? WHERE id=? RETURNING post_id`,
				domain.InteractionDead, now, j.RefID).Scan(&postID); err != nil {
				return fmt.Errorf("dead interaction: %w", err)
			}
			_, err := completePostIfDone(ctx, tx, postID, now)
			return err
		}
		return nil
	})
}

// ---------------------------------------------------------------- stage checkpoints

// SaveModeration persists the moderation verdict and advances the stage, or
// terminates the post if it was rejected.
func (s *Store) SaveModeration(ctx context.Context, j domain.Job, res domain.ModerationResult) error {
	raw, err := json.Marshal(res)
	if err != nil {
		return fmt.Errorf("marshal moderation: %w", err)
	}
	now := ms(s.now())
	return s.withTx(ctx, func(tx *sql.Tx) error {
		if err := s.fence(ctx, tx, j, now); err != nil {
			return err
		}
		if res.Allowed {
			if _, err := tx.ExecContext(ctx, `UPDATE posts SET moderation=? WHERE id=?`, string(raw), j.RefID); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx, `UPDATE jobs SET stage=? WHERE id=?`, domain.StageUnderstand, j.ID)
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE posts SET moderation=?, status=?, completed_at=? WHERE id=?`,
			string(raw), domain.PostRejected, now, j.RefID); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `UPDATE jobs SET state='done', lease_owner=NULL WHERE id=?`, j.ID)
		return err
	})
}

// SaveUnderstanding checkpoints the multimodal understanding and advances to match.
func (s *Store) SaveUnderstanding(ctx context.Context, j domain.Job, u domain.Understanding) error {
	tags, err := json.Marshal(u.Tags)
	if err != nil {
		return fmt.Errorf("marshal tags: %w", err)
	}
	now := ms(s.now())
	return s.withTx(ctx, func(tx *sql.Tx) error {
		if err := s.fence(ctx, tx, j, now); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO post_analysis(post_id, caption, tags, embedding, tokens, created_at)
			VALUES(?,?,?,?,?,?)
			ON CONFLICT(post_id) DO NOTHING`,
			j.RefID, u.Caption, string(tags), encodeVec(u.Embedding), u.Tokens, now); err != nil {
			return fmt.Errorf("insert analysis: %w", err)
		}
		_, err := tx.ExecContext(ctx, `UPDATE jobs SET stage=? WHERE id=?`, domain.StageMatch, j.ID)
		return err
	})
}

// CompleteMatch fans out one interaction + job per candidate and finishes the
// post job, all in one transaction (transactional outbox style).
func (s *Store) CompleteMatch(ctx context.Context, j domain.Job, cands []domain.Candidate) (created int, postDone bool, err error) {
	now := ms(s.now())
	err = s.withTx(ctx, func(tx *sql.Tx) error {
		if err := s.fence(ctx, tx, j, now); err != nil {
			return err
		}
		for _, c := range cands {
			var iid int64
			err := tx.QueryRowContext(ctx, `
				INSERT INTO interactions(post_id, persona_id, score, status, created_at)
				VALUES(?,?,?,?,?)
				ON CONFLICT(post_id, persona_id) DO NOTHING RETURNING id`,
				j.RefID, c.PersonaID, c.Score, domain.InteractionPending, now).Scan(&iid)
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return fmt.Errorf("insert interaction: %w", err)
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO jobs(kind, ref_id, stage, state, next_run_at, created_at, updated_at)
				VALUES(?,?,?,?,?,?,?) ON CONFLICT(kind, ref_id) DO NOTHING`,
				domain.KindInteraction, iid, domain.StageDecide, domain.JobReady, now, now, now); err != nil {
				return fmt.Errorf("insert interaction job: %w", err)
			}
			created++
		}
		if _, err := tx.ExecContext(ctx, `UPDATE posts SET status=? WHERE id=?`, domain.PostFannedOut, j.RefID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE jobs SET state='done', lease_owner=NULL WHERE id=?`, j.ID); err != nil {
			return err
		}
		postDone, err = completePostIfDone(ctx, tx, j.RefID, now)
		return err
	})
	return created, postDone, err
}

// CompleteInteraction persists a persona decision and its side effects
// (comment, memory) exactly once.
func (s *Store) CompleteInteraction(ctx context.Context, j domain.Job, in domain.Interaction, authorID int64, d domain.Decision, memory string) (postDone bool, err error) {
	now := ms(s.now())
	err = s.withTx(ctx, func(tx *sql.Tx) error {
		if err := s.fence(ctx, tx, j, now); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE interactions SET status=?, action=?, comment=?, degraded=?, decided_at=? WHERE id=?`,
			domain.InteractionDone, d.Action, d.Comment, d.Degraded, now, in.ID); err != nil {
			return fmt.Errorf("update interaction: %w", err)
		}
		if d.Action == domain.ActionComment && d.Comment != "" {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO comments(post_id, persona_id, content, created_at) VALUES(?,?,?,?)
				ON CONFLICT(post_id, persona_id) DO NOTHING`,
				in.PostID, in.PersonaID, d.Comment, now); err != nil {
				return fmt.Errorf("insert comment: %w", err)
			}
		}
		if d.Action != domain.ActionIgnore {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO persona_memories(persona_id, post_id, author_id, summary, created_at)
				VALUES(?,?,?,?,?) ON CONFLICT(persona_id, post_id) DO NOTHING`,
				in.PersonaID, in.PostID, authorID, memory, now); err != nil {
				return fmt.Errorf("insert memory: %w", err)
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE jobs SET state='done', lease_owner=NULL WHERE id=?`, j.ID); err != nil {
			return err
		}
		postDone, err = completePostIfDone(ctx, tx, in.PostID, now)
		return err
	})
	return postDone, err
}

func completePostIfDone(ctx context.Context, tx *sql.Tx, postID, now int64) (bool, error) {
	res, err := tx.ExecContext(ctx, `
		UPDATE posts SET status=?, completed_at=?
		WHERE id=? AND status=? AND NOT EXISTS (
			SELECT 1 FROM interactions WHERE post_id=? AND status=?)`,
		domain.PostDone, now, postID, domain.PostFannedOut, postID, domain.InteractionPending)
	if err != nil {
		return false, fmt.Errorf("complete post %d: %w", postID, err)
	}
	n, err := res.RowsAffected()
	return n == 1, err
}
