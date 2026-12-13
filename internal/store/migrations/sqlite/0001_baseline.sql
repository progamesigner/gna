-- Gná's baseline schema for SQLite, aligned with migrations/postgres/0001_baseline.sql:
-- the same tables, columns, keys, constraint names and indexes. SQLite has no
-- timestamptz, jsonb or regular expressions, so in STRICT tables:
--   timestamptz -> TEXT, UTC as 2006-01-02T15:04:05.000Z, checked by shape
--   jsonb       -> TEXT, checked with json_valid and json_type
--   slug regex  -> length plus GLOB character classes

CREATE TABLE credential (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	name TEXT NOT NULL CHECK (length(name) BETWEEN 1 AND 200),
	sealed TEXT NOT NULL CHECK (sealed <> ''),
	created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (created_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (updated_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	CONSTRAINT credential_name_key UNIQUE (name)
) STRICT;

CREATE TABLE connector (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	identity TEXT NOT NULL CHECK (length(identity) BETWEEN 1 AND 64 AND identity GLOB '[a-z0-9]*' AND identity NOT GLOB '*[^a-z0-9_-]*'),
	kind TEXT NOT NULL CHECK (kind IN ('google')),
	account TEXT NOT NULL CHECK (account = lower(account) AND length(account) BETWEEN 3 AND 320),
	scopes TEXT NOT NULL CHECK (json_valid(scopes) AND json_type(scopes) = 'array'),
	sealed_token TEXT NOT NULL,
	status TEXT NOT NULL CHECK (status IN ('active', 'revoked', 'removed')),
	verified_at TEXT NOT NULL CHECK (verified_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (created_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (updated_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	CONSTRAINT connector_kind_account_key UNIQUE (kind, account),
	CONSTRAINT connector_id_identity_key UNIQUE (id, identity),
	CONSTRAINT connector_token_status_check CHECK ((status = 'removed') = (sealed_token = ''))
) STRICT;

CREATE TABLE subscription (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	identity TEXT NOT NULL CHECK (length(identity) BETWEEN 1 AND 64 AND identity GLOB '[a-z0-9]*' AND identity NOT GLOB '*[^a-z0-9_-]*'),
	slug TEXT NOT NULL CHECK (length(slug) BETWEEN 1 AND 64 AND slug GLOB '[a-z0-9]*' AND slug NOT GLOB '*[^a-z0-9_-]*'),
	connector_id INTEGER NOT NULL,
	source TEXT NOT NULL CHECK (source IN ('gmail')),
	spec TEXT NOT NULL CHECK (json_valid(spec) AND json_type(spec) = 'object'),
	spec_version INTEGER NOT NULL CHECK (spec_version >= 1),
	route_config TEXT NOT NULL CHECK (json_valid(route_config) AND json_type(route_config) = 'object'),
	status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disabled', 'archived')),
	managed_by TEXT NOT NULL DEFAULT 'cli' CHECK (managed_by IN ('cli', 'mcp', 'sync')),
	source_ref TEXT CHECK (source_ref IS NULL OR length(source_ref) BETWEEN 1 AND 1024),
	version INTEGER NOT NULL DEFAULT 1 CHECK (version >= 1),
	archived_at TEXT CHECK (archived_at IS NULL OR archived_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (created_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (updated_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	CONSTRAINT subscription_connector_id_identity_fkey FOREIGN KEY (connector_id, identity)
		REFERENCES connector (id, identity) ON DELETE RESTRICT,
	CONSTRAINT subscription_archived_check CHECK ((status = 'archived') = (archived_at IS NOT NULL)),
	CONSTRAINT subscription_sync_ref_check CHECK (managed_by <> 'sync' OR source_ref IS NOT NULL)
) STRICT;
CREATE UNIQUE INDEX subscription_identity_slug_key ON subscription (identity, slug) WHERE status <> 'archived';
CREATE INDEX subscription_connector_id_idx ON subscription (connector_id, identity);

CREATE TABLE subscription_cursor (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	subscription_id INTEGER NOT NULL REFERENCES subscription (id) ON DELETE CASCADE,
	spec_hash TEXT NOT NULL CHECK (length(spec_hash) = 64),
	position TEXT NOT NULL CHECK (position <> ''),
	synced_at TEXT NOT NULL CHECK (synced_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (created_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (updated_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	CONSTRAINT subscription_cursor_subscription_id_key UNIQUE (subscription_id)
) STRICT;

CREATE TABLE event (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	subscription_id INTEGER NOT NULL REFERENCES subscription (id) ON DELETE RESTRICT,
	trigger_name TEXT NOT NULL CHECK (length(trigger_name) BETWEEN 1 AND 64 AND trigger_name GLOB '[a-z0-9]*' AND trigger_name NOT GLOB '*[^a-z0-9_-]*'),
	account TEXT NOT NULL CHECK (account <> ''),
	object_id TEXT NOT NULL CHECK (object_id <> ''),
	item_ids TEXT NOT NULL CHECK (json_valid(item_ids) AND json_type(item_ids) = 'array' AND json_array_length(item_ids) > 0),
	position TEXT NOT NULL CHECK (position <> ''),
	idempotency_key TEXT NOT NULL CHECK (idempotency_key <> ''),
	status TEXT NOT NULL CHECK (status IN ('shadow', 'pending', 'delivered')),
	attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
	last_error TEXT NOT NULL DEFAULT '' CHECK (length(last_error) <= 500),
	delivered_at TEXT CHECK (delivered_at IS NULL OR delivered_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (created_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (updated_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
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

CREATE TABLE notice (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	kind TEXT NOT NULL CHECK (kind IN ('subscription_paused', 'cursor_expired', 'connector_revoked')),
	subscription_id INTEGER REFERENCES subscription (id) ON DELETE RESTRICT,
	connector_id INTEGER REFERENCES connector (id) ON DELETE RESTRICT,
	detail TEXT NOT NULL CHECK (length(detail) BETWEEN 1 AND 2000),
	created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (created_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	CONSTRAINT notice_subject_check CHECK (
		(kind = 'connector_revoked' AND connector_id IS NOT NULL AND subscription_id IS NULL) OR
		(kind <> 'connector_revoked' AND subscription_id IS NOT NULL AND connector_id IS NULL))
) STRICT;
CREATE INDEX notice_subscription_id_idx ON notice (subscription_id);
CREATE INDEX notice_connector_id_idx ON notice (connector_id);

CREATE TABLE sink (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	identity TEXT NOT NULL CHECK (length(identity) BETWEEN 1 AND 64 AND identity GLOB '[a-z0-9]*' AND identity NOT GLOB '*[^a-z0-9_-]*'),
	trigger_name TEXT NOT NULL CHECK (length(trigger_name) BETWEEN 1 AND 64 AND trigger_name GLOB '[a-z0-9]*' AND trigger_name NOT GLOB '*[^a-z0-9_-]*'),
	kind TEXT NOT NULL CHECK (kind IN ('huginn')),
	base_url TEXT NOT NULL CHECK ((base_url GLOB 'http://?*' OR base_url GLOB 'https://?*') AND length(base_url) <= 2048),
	sealed_token TEXT NOT NULL CHECK (sealed_token <> ''),
	created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (created_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (updated_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	CONSTRAINT sink_identity_trigger_name_key UNIQUE (identity, trigger_name)
) STRICT;
