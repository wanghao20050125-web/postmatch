package store

const schema = `
CREATE TABLE IF NOT EXISTS posts (
	id              INTEGER PRIMARY KEY AUTOINCREMENT,
	idempotency_key TEXT    NOT NULL UNIQUE,
	author_id       INTEGER NOT NULL,
	text            TEXT    NOT NULL,
	images          TEXT    NOT NULL DEFAULT '[]',
	status          TEXT    NOT NULL,
	moderation      TEXT,
	created_at      INTEGER NOT NULL,
	completed_at    INTEGER
);
CREATE INDEX IF NOT EXISTS posts_status ON posts(status);

-- Checkpoint of the expensive multimodal stage: once a row exists the
-- understanding model is never called again for that post.
CREATE TABLE IF NOT EXISTS post_analysis (
	post_id    INTEGER PRIMARY KEY REFERENCES posts(id),
	caption    TEXT    NOT NULL,
	tags       TEXT    NOT NULL,
	embedding  BLOB    NOT NULL,
	tokens     INTEGER NOT NULL,
	created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS personas (
	id        INTEGER PRIMARY KEY,
	owner_id  INTEGER NOT NULL,
	name      TEXT    NOT NULL,
	bio       TEXT    NOT NULL,
	interests TEXT    NOT NULL,
	style      TEXT    NOT NULL,
	embedding  BLOB    NOT NULL,
	updated_at INTEGER NOT NULL DEFAULT 0
);

-- One fan-out unit per (post, persona): the unique key is the idempotency
-- guarantee for persona interactions.
CREATE TABLE IF NOT EXISTS interactions (
	id         INTEGER PRIMARY KEY AUTOINCREMENT,
	post_id    INTEGER NOT NULL REFERENCES posts(id),
	persona_id INTEGER NOT NULL,
	score      REAL    NOT NULL,
	status     TEXT    NOT NULL,
	action     TEXT,
	comment    TEXT,
	degraded   INTEGER NOT NULL DEFAULT 0,
	created_at INTEGER NOT NULL,
	decided_at INTEGER,
	UNIQUE(post_id, persona_id)
);
CREATE INDEX IF NOT EXISTS interactions_post_status ON interactions(post_id, status);

-- The externally visible side effect. UNIQUE makes publishing at-most-once
-- even if a decision job is executed twice.
CREATE TABLE IF NOT EXISTS comments (
	id         INTEGER PRIMARY KEY AUTOINCREMENT,
	post_id    INTEGER NOT NULL,
	persona_id INTEGER NOT NULL,
	content    TEXT    NOT NULL,
	created_at INTEGER NOT NULL,
	-- transactional outbox: delivery to the downstream comment service
	published_at        INTEGER,
	publish_attempts    INTEGER NOT NULL DEFAULT 0,
	next_publish_at     INTEGER NOT NULL DEFAULT 0,
	publish_lease_until INTEGER NOT NULL DEFAULT 0,
	publish_failed      INTEGER NOT NULL DEFAULT 0,
	publish_error       TEXT,
	UNIQUE(post_id, persona_id)
);

CREATE TABLE IF NOT EXISTS persona_memories (
	id         INTEGER PRIMARY KEY AUTOINCREMENT,
	persona_id INTEGER NOT NULL,
	post_id    INTEGER NOT NULL,
	author_id  INTEGER NOT NULL,
	summary    TEXT    NOT NULL,
	created_at INTEGER NOT NULL,
	UNIQUE(persona_id, post_id)
);
CREATE INDEX IF NOT EXISTS memories_persona ON persona_memories(persona_id, created_at DESC);
CREATE INDEX IF NOT EXISTS memories_author ON persona_memories(author_id, persona_id);

CREATE TABLE IF NOT EXISTS meta (
	key   TEXT PRIMARY KEY,
	value TEXT NOT NULL
);

-- Durable lease queue. version is the fencing token, bumped on every claim.
CREATE TABLE IF NOT EXISTS jobs (
	id          INTEGER PRIMARY KEY AUTOINCREMENT,
	kind        TEXT    NOT NULL,
	ref_id      INTEGER NOT NULL,
	stage       TEXT    NOT NULL,
	state       TEXT    NOT NULL,
	attempts    INTEGER NOT NULL DEFAULT 0,
	version     INTEGER NOT NULL DEFAULT 0,
	lease_owner TEXT,
	lease_until INTEGER,
	next_run_at INTEGER NOT NULL,
	last_error  TEXT,
	created_at  INTEGER NOT NULL,
	updated_at  INTEGER NOT NULL,
	UNIQUE(kind, ref_id)
);
CREATE INDEX IF NOT EXISTS jobs_claim ON jobs(kind, state, next_run_at);
CREATE INDEX IF NOT EXISTS jobs_lease ON jobs(state, lease_until);
`

// migrations upgrade databases created by earlier versions. "duplicate
// column" errors are expected on fresh databases and ignored.
var migrations = []string{
	`ALTER TABLE personas ADD COLUMN updated_at INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE comments ADD COLUMN published_at INTEGER`,
	`ALTER TABLE comments ADD COLUMN publish_attempts INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE comments ADD COLUMN next_publish_at INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE comments ADD COLUMN publish_lease_until INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE comments ADD COLUMN publish_failed INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE comments ADD COLUMN publish_error TEXT`,
}

// indexes that depend on migrated columns.
const postMigrationSchema = `
CREATE INDEX IF NOT EXISTS personas_updated ON personas(updated_at);
CREATE INDEX IF NOT EXISTS comments_outbox ON comments(published_at, publish_failed, next_publish_at);
`
