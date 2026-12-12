-- {{id}} is the dialect's auto-increment primary key.
CREATE TABLE cursors (
	subscription_id TEXT NOT NULL,
	identity TEXT NOT NULL,
	source TEXT NOT NULL,
	account TEXT NOT NULL,
	filter TEXT NOT NULL,
	version TEXT NOT NULL,
	synced_at_ms BIGINT NOT NULL,
	PRIMARY KEY (identity, subscription_id)
);
CREATE TABLE events (
	id {{id}},
	identity TEXT NOT NULL,
	subscription_id TEXT NOT NULL,
	source TEXT NOT NULL,
	account TEXT NOT NULL,
	trigger_name TEXT NOT NULL,
	object_id TEXT NOT NULL,
	item_ids TEXT NOT NULL,
	version TEXT NOT NULL,
	idempotency_key TEXT NOT NULL UNIQUE,
	status TEXT NOT NULL,
	attempts INTEGER NOT NULL DEFAULT 0,
	last_error TEXT NOT NULL DEFAULT '',
	created_at_ms BIGINT NOT NULL
);
CREATE INDEX events_pending ON events (identity, subscription_id, status);
CREATE TABLE reported_items (
	identity TEXT NOT NULL,
	subscription_id TEXT NOT NULL,
	item_id TEXT NOT NULL,
	object_id TEXT NOT NULL,
	event_id BIGINT NOT NULL REFERENCES events (id),
	PRIMARY KEY (identity, subscription_id, item_id)
);
CREATE TABLE notices (
	id {{id}},
	identity TEXT NOT NULL,
	kind TEXT NOT NULL,
	subject TEXT NOT NULL,
	detail TEXT NOT NULL,
	created_at_ms BIGINT NOT NULL
);
CREATE TABLE credentials (
	name TEXT PRIMARY KEY,
	sealed TEXT NOT NULL,
	updated_at_ms BIGINT NOT NULL
);
CREATE TABLE connectors (
	id TEXT PRIMARY KEY,
	identity TEXT NOT NULL,
	kind TEXT NOT NULL,
	account TEXT NOT NULL,
	scopes TEXT NOT NULL,
	sealed TEXT NOT NULL,
	status TEXT NOT NULL,
	verified_at_ms BIGINT NOT NULL,
	created_at_ms BIGINT NOT NULL,
	updated_at_ms BIGINT NOT NULL,
	UNIQUE (kind, account)
);
