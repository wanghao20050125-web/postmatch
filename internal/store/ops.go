package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/wanghao20050125-web/postmatch/internal/domain"
)

// GetMeta reads a metadata value ("" if absent).
func (s *Store) GetMeta(ctx context.Context, key string) (string, error) {
	var v string
	err := s.r.QueryRowContext(ctx, `SELECT value FROM meta WHERE key=?`, key).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return v, err
}

// SetMeta writes a metadata value.
func (s *Store) SetMeta(ctx context.Context, key, value string) error {
	_, err := s.w.ExecContext(ctx,
		`INSERT INTO meta(key, value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, key, value)
	return err
}

// PersonasUpdatedSince streams personas changed after t (index refresh).
// Returns the max updated_at seen so callers can advance their watermark.
func (s *Store) PersonasUpdatedSince(ctx context.Context, t int64, fn func(domain.Persona)) (int64, error) {
	rows, err := s.r.QueryContext(ctx, `
		SELECT id, owner_id, name, bio, interests, style, embedding, updated_at
		FROM personas WHERE updated_at > ? ORDER BY updated_at`, t)
	if err != nil {
		return t, fmt.Errorf("personas since: %w", err)
	}
	defer rows.Close()
	maxTS := t
	for rows.Next() {
		var ts int64
		p, err := scanPersona(scanFunc(func(dst ...any) error { return rows.Scan(append(dst, &ts)...) }))
		if err != nil {
			return maxTS, err
		}
		fn(p)
		maxTS = max(maxTS, ts)
	}
	return maxTS, rows.Err()
}

type scanFunc func(dst ...any) error

func (f scanFunc) Scan(dst ...any) error { return f(dst...) }

// MaxPersonaUpdate returns the newest persona updated_at watermark.
func (s *Store) MaxPersonaUpdate(ctx context.Context) (int64, error) {
	var v sql.NullInt64
	err := s.r.QueryRowContext(ctx, `SELECT MAX(updated_at) FROM personas`).Scan(&v)
	return v.Int64, err
}

// ---------------------------------------------------------------- outbox

// OutboxComment is a comment awaiting delivery to the downstream service.
type OutboxComment struct {
	ID        int64     `json:"id"`
	PostID    int64     `json:"post_id"`
	PersonaID int64     `json:"persona_id"`
	Content   string    `json:"content"`
	Attempts  int       `json:"-"`
	CreatedAt time.Time `json:"created_at"`
}

// IdempotencyKey is stable per (post, persona) so the downstream service can
// dedupe at-least-once deliveries.
func (c OutboxComment) IdempotencyKey() string {
	return fmt.Sprintf("comment-%d-%d", c.PostID, c.PersonaID)
}

// ClaimOutbox leases up to n undelivered comments for lease.
func (s *Store) ClaimOutbox(ctx context.Context, n int, lease time.Duration) ([]OutboxComment, error) {
	now := s.now()
	rows, err := s.w.QueryContext(ctx, `
		UPDATE comments SET publish_lease_until=?
		WHERE id IN (
			SELECT id FROM comments
			WHERE published_at IS NULL AND publish_failed=0 AND next_publish_at<=? AND publish_lease_until<?
			ORDER BY id LIMIT ?)
		RETURNING id, post_id, persona_id, content, publish_attempts, created_at`,
		ms(now.Add(lease)), ms(now), ms(now), n)
	if err != nil {
		return nil, fmt.Errorf("claim outbox: %w", err)
	}
	defer rows.Close()
	var out []OutboxComment
	for rows.Next() {
		var c OutboxComment
		var created int64
		if err := rows.Scan(&c.ID, &c.PostID, &c.PersonaID, &c.Content, &c.Attempts, &created); err != nil {
			return nil, err
		}
		c.CreatedAt = fromMS(created)
		out = append(out, c)
	}
	return out, rows.Err()
}

// MarkPublished records successful delivery.
func (s *Store) MarkPublished(ctx context.Context, id int64) error {
	_, err := s.w.ExecContext(ctx, `UPDATE comments SET published_at=?, publish_error=NULL WHERE id=?`, ms(s.now()), id)
	return err
}

// MarkPublishRetry schedules another delivery attempt (or gives up if final).
func (s *Store) MarkPublishRetry(ctx context.Context, id int64, at time.Time, cause string, final bool) error {
	_, err := s.w.ExecContext(ctx, `
		UPDATE comments SET publish_attempts=publish_attempts+1, next_publish_at=?, publish_lease_until=0,
			publish_error=?, publish_failed=? WHERE id=?`, ms(at), cause, final, id)
	return err
}

// OutboxStats counts delivery states.
type OutboxStats struct {
	Published int64 `json:"published"`
	Pending   int64 `json:"pending"`
	Failed    int64 `json:"failed"`
}

// Outbox returns delivery counters.
func (s *Store) Outbox(ctx context.Context) (OutboxStats, error) {
	var o OutboxStats
	err := s.r.QueryRowContext(ctx, `
		SELECT
			COALESCE(SUM(published_at IS NOT NULL), 0),
			COALESCE(SUM(published_at IS NULL AND publish_failed=0), 0),
			COALESCE(SUM(publish_failed=1), 0)
		FROM comments`).Scan(&o.Published, &o.Pending, &o.Failed)
	return o, err
}

// ---------------------------------------------------------------- retention

// PurgeDoneJobs deletes finished queue rows older than cutoff in batches so the
// single writer is never blocked for long. Business tables are kept.
func (s *Store) PurgeDoneJobs(ctx context.Context, olderThan time.Duration, batch int) (int64, error) {
	cutoff := ms(s.now().Add(-olderThan))
	var total int64
	for {
		res, err := s.w.ExecContext(ctx, `
			DELETE FROM jobs WHERE id IN (
				SELECT id FROM jobs WHERE state='done' AND updated_at < ? LIMIT ?)`, cutoff, batch)
		if err != nil {
			return total, fmt.Errorf("purge jobs: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return total, err
		}
		total += n
		if n < int64(batch) || ctx.Err() != nil {
			return total, ctx.Err()
		}
	}
}
