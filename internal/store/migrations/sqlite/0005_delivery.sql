-- See PostgreSQL migration 5 for the meaning of NULL in each column.
-- Keep the old parent and its children together until both copies are complete.
ALTER TABLE event RENAME TO event_old;
ALTER TABLE reported_item RENAME TO reported_item_old;
DROP INDEX event_subscription_id_status_idx;
DROP INDEX reported_item_event_id_idx;

CREATE TABLE event (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	subscription_id INTEGER NOT NULL REFERENCES subscription (id) ON DELETE RESTRICT,
	trigger_name TEXT NOT NULL CHECK (length(trigger_name) BETWEEN 1 AND 64 AND trigger_name GLOB '[a-z0-9]*' AND trigger_name NOT GLOB '*[^a-z0-9_-]*'),
	account TEXT NOT NULL CHECK (account <> ''),
	object_id TEXT NOT NULL CHECK (object_id <> ''),
	item_ids TEXT NOT NULL CHECK (json_valid(item_ids) AND json_type(item_ids) = 'array' AND json_array_length(item_ids) > 0),
	position TEXT NOT NULL CHECK (position <> ''),
	idempotency_key TEXT NOT NULL CHECK (idempotency_key <> ''),
	status TEXT NOT NULL CHECK (status IN ('shadow', 'pending', 'delivered', 'failed')),
	attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
	last_error TEXT NOT NULL DEFAULT '' CHECK (length(last_error) <= 500),
	delivered_at TEXT CHECK (delivered_at IS NULL OR delivered_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (created_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (updated_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	sender TEXT NOT NULL DEFAULT '' CHECK (length(sender) <= 500),
	subject TEXT NOT NULL DEFAULT '' CHECK (length(subject) <= 500),
	auto_reply TEXT NOT NULL DEFAULT 'unknown' CHECK (auto_reply IN ('yes', 'no', 'unknown')),
	received_at TEXT CHECK (received_at IS NULL OR received_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	next_attempt_at TEXT CHECK (next_attempt_at IS NULL OR next_attempt_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	permanent_failures INTEGER NOT NULL DEFAULT 0 CHECK (permanent_failures >= 0),
	CONSTRAINT event_idempotency_key_key UNIQUE (idempotency_key),
	CONSTRAINT event_id_subscription_id_key UNIQUE (id, subscription_id),
	CONSTRAINT event_delivered_check CHECK ((status = 'delivered') = (delivered_at IS NOT NULL))
) STRICT;
CREATE INDEX event_subscription_id_status_idx ON event (subscription_id, status);

CREATE TABLE reported_item (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	subscription_id INTEGER NOT NULL,
	event_id INTEGER NOT NULL,
	item_id TEXT NOT NULL CHECK (item_id <> ''),
	created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (created_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	CONSTRAINT reported_item_subscription_id_item_id_key UNIQUE (subscription_id, item_id),
	CONSTRAINT reported_item_event_id_subscription_id_fkey FOREIGN KEY (event_id, subscription_id)
		REFERENCES event (id, subscription_id) ON DELETE CASCADE
) STRICT;
CREATE INDEX reported_item_event_id_idx ON reported_item (event_id, subscription_id);

INSERT INTO event (id, subscription_id, trigger_name, account, object_id, item_ids, position,
	idempotency_key, status, attempts, last_error, delivered_at, created_at, updated_at,
	sender, subject, auto_reply, received_at)
	SELECT * FROM event_old;
INSERT INTO reported_item SELECT * FROM reported_item_old;
DROP TABLE reported_item_old;
DROP TABLE event_old;

CREATE TABLE notice_new (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	kind TEXT NOT NULL CHECK (kind IN ('subscription_paused', 'cursor_expired', 'delivery_failed', 'connector_revoked', 'watch_expiring', 'watch_expired', 'watch_failed', 'push_failed')),
	subscription_id INTEGER REFERENCES subscription (id) ON DELETE RESTRICT,
	connector_id INTEGER REFERENCES connector (id) ON DELETE RESTRICT,
	detail TEXT NOT NULL CHECK (length(detail) BETWEEN 1 AND 2000),
	created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (created_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	CONSTRAINT notice_subject_check CHECK (
		(kind IN ('connector_revoked', 'watch_expiring', 'watch_expired', 'watch_failed', 'push_failed') AND connector_id IS NOT NULL AND subscription_id IS NULL) OR
		(kind IN ('subscription_paused', 'cursor_expired', 'delivery_failed') AND subscription_id IS NOT NULL AND connector_id IS NULL))
) STRICT;
INSERT INTO notice_new (id, kind, subscription_id, connector_id, detail, created_at)
	SELECT id, kind, subscription_id, connector_id, detail, created_at FROM notice;
DROP TABLE notice;
ALTER TABLE notice_new RENAME TO notice;
CREATE INDEX notice_subscription_id_idx ON notice (subscription_id);
CREATE INDEX notice_connector_id_idx ON notice (connector_id);
