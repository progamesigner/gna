-- Gmail push notification watch state per Google connector.
CREATE TABLE gmail_watch (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	connector_id INTEGER NOT NULL REFERENCES connector (id) ON DELETE CASCADE,
	topic TEXT NOT NULL CHECK (length(topic) BETWEEN 1 AND 512),
	label_ids TEXT NOT NULL CHECK (json_valid(label_ids) AND json_type(label_ids) = 'array'),
	history_id TEXT NOT NULL DEFAULT '',
	expires_at TEXT CHECK (expires_at IS NULL OR expires_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	renewed_at TEXT CHECK (renewed_at IS NULL OR renewed_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	last_error TEXT NOT NULL DEFAULT '' CHECK (length(last_error) <= 500),
	last_error_at TEXT CHECK (last_error_at IS NULL OR last_error_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	warned_at TEXT CHECK (warned_at IS NULL OR warned_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	expired_notified_at TEXT CHECK (expired_notified_at IS NULL OR expired_notified_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	push_failed_at TEXT CHECK (push_failed_at IS NULL OR push_failed_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (created_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (updated_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	CONSTRAINT gmail_watch_connector_id_key UNIQUE (connector_id),
	CONSTRAINT gmail_watch_active_check CHECK ((expires_at IS NULL) = (renewed_at IS NULL))
) STRICT;

-- Newly recorded items caught by fallback polling when push hints did not deliver them.
CREATE TABLE reconcile_catchup (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	subscription_id INTEGER NOT NULL REFERENCES subscription (id) ON DELETE CASCADE,
	items INTEGER NOT NULL CHECK (items > 0),
	recorded_at TEXT NOT NULL CHECK (recorded_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (created_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z')
) STRICT;
CREATE INDEX reconcile_catchup_subscription_id_recorded_at_idx ON reconcile_catchup (subscription_id, recorded_at);

-- Allow connector-scoped notices for Gmail watches and for failing Pub/Sub pulls.
CREATE TABLE notice_new (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	kind TEXT NOT NULL CHECK (kind IN ('subscription_paused', 'cursor_expired', 'connector_revoked', 'watch_expiring', 'watch_expired', 'watch_failed', 'push_failed')),
	subscription_id INTEGER REFERENCES subscription (id) ON DELETE RESTRICT,
	connector_id INTEGER REFERENCES connector (id) ON DELETE RESTRICT,
	detail TEXT NOT NULL CHECK (length(detail) BETWEEN 1 AND 2000),
	created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (created_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	CONSTRAINT notice_subject_check CHECK (
		(kind IN ('connector_revoked', 'watch_expiring', 'watch_expired', 'watch_failed', 'push_failed') AND connector_id IS NOT NULL AND subscription_id IS NULL) OR
		(kind IN ('subscription_paused', 'cursor_expired') AND subscription_id IS NOT NULL AND connector_id IS NULL))
) STRICT;
INSERT INTO notice_new (id, kind, subscription_id, connector_id, detail, created_at)
	SELECT id, kind, subscription_id, connector_id, detail, created_at FROM notice;
DROP TABLE notice;
ALTER TABLE notice_new RENAME TO notice;
CREATE INDEX notice_subscription_id_idx ON notice (subscription_id);
CREATE INDEX notice_connector_id_idx ON notice (connector_id);
