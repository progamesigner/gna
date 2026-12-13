-- Gná's baseline schema for PostgreSQL. migrations/sqlite/0001_baseline.sql is the same
-- schema in SQLite terms: keep the two aligned, table by table and constraint by constraint.

-- Encrypted deployment secrets, e.g. the Google OAuth client.
CREATE TABLE credential (
	id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	name text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 200),
	sealed text NOT NULL CHECK (sealed <> ''),
	created_at timestamptz NOT NULL DEFAULT now(),
	updated_at timestamptz NOT NULL DEFAULT now(),
	CONSTRAINT credential_name_key UNIQUE (name)
);

-- One authorized account. A removed connector keeps its row, without a token, while
-- subscriptions or notices still refer to it.
CREATE TABLE connector (
	id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	identity text NOT NULL CHECK (identity ~ '^[a-z0-9][a-z0-9_-]{0,63}$'),
	kind text NOT NULL CHECK (kind IN ('google')),
	account text NOT NULL CHECK (account = lower(account) AND char_length(account) BETWEEN 3 AND 320),
	scopes jsonb NOT NULL CHECK (jsonb_typeof(scopes) = 'array'),
	sealed_token text NOT NULL,
	status text NOT NULL CHECK (status IN ('active', 'revoked', 'removed')),
	verified_at timestamptz NOT NULL,
	created_at timestamptz NOT NULL DEFAULT now(),
	updated_at timestamptz NOT NULL DEFAULT now(),
	CONSTRAINT connector_kind_account_key UNIQUE (kind, account),
	-- The target of subscription's composite FK: a subscription reads only its own identity's connectors.
	CONSTRAINT connector_id_identity_key UNIQUE (id, identity),
	CONSTRAINT connector_token_status_check CHECK ((status = 'removed') = (sealed_token = ''))
);

-- What Gná watches. Archived rows keep their events, and their slug can be reused.
CREATE TABLE subscription (
	id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	identity text NOT NULL CHECK (identity ~ '^[a-z0-9][a-z0-9_-]{0,63}$'),
	slug text NOT NULL CHECK (slug ~ '^[a-z0-9][a-z0-9_-]{0,63}$'),
	connector_id bigint NOT NULL,
	source text NOT NULL CHECK (source IN ('gmail')),
	spec jsonb NOT NULL CHECK (jsonb_typeof(spec) = 'object'),
	spec_version integer NOT NULL CHECK (spec_version >= 1),
	route_config jsonb NOT NULL CHECK (jsonb_typeof(route_config) = 'object'),
	status text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'disabled', 'archived')),
	managed_by text NOT NULL DEFAULT 'cli' CHECK (managed_by IN ('cli', 'mcp', 'sync')),
	-- The record's address in the system that manages it, e.g. a note path for a sync.
	source_ref text CHECK (source_ref IS NULL OR char_length(source_ref) BETWEEN 1 AND 1024),
	-- Optimistic lock: every update checks and bumps it.
	version integer NOT NULL DEFAULT 1 CHECK (version >= 1),
	archived_at timestamptz,
	created_at timestamptz NOT NULL DEFAULT now(),
	updated_at timestamptz NOT NULL DEFAULT now(),
	CONSTRAINT subscription_connector_id_identity_fkey FOREIGN KEY (connector_id, identity)
		REFERENCES connector (id, identity) ON DELETE RESTRICT,
	CONSTRAINT subscription_archived_check CHECK ((status = 'archived') = (archived_at IS NOT NULL)),
	CONSTRAINT subscription_sync_ref_check CHECK (managed_by <> 'sync' OR source_ref IS NOT NULL)
);
CREATE UNIQUE INDEX subscription_identity_slug_key ON subscription (identity, slug) WHERE status <> 'archived';
CREATE INDEX subscription_connector_id_idx ON subscription (connector_id, identity);

-- How far a subscription has read its source, and under which spec.
CREATE TABLE subscription_cursor (
	id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	subscription_id bigint NOT NULL REFERENCES subscription (id) ON DELETE CASCADE,
	spec_hash text NOT NULL CHECK (char_length(spec_hash) = 64),
	position text NOT NULL CHECK (position <> ''),
	synced_at timestamptz NOT NULL,
	created_at timestamptz NOT NULL DEFAULT now(),
	updated_at timestamptz NOT NULL DEFAULT now(),
	CONSTRAINT subscription_cursor_subscription_id_key UNIQUE (subscription_id)
);

-- The outbox: new items in one object at one source position.
CREATE TABLE event (
	id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	subscription_id bigint NOT NULL REFERENCES subscription (id) ON DELETE RESTRICT,
	-- Snapshots taken when the event was recorded.
	trigger_name text NOT NULL CHECK (trigger_name ~ '^[a-z0-9][a-z0-9_-]{0,63}$'),
	account text NOT NULL CHECK (account <> ''),
	object_id text NOT NULL CHECK (object_id <> ''),
	item_ids jsonb NOT NULL CHECK (jsonb_typeof(item_ids) = 'array' AND jsonb_array_length(item_ids) > 0),
	position text NOT NULL CHECK (position <> ''),
	idempotency_key text NOT NULL CHECK (idempotency_key <> ''),
	status text NOT NULL CHECK (status IN ('shadow', 'pending', 'delivered')),
	attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
	last_error text NOT NULL DEFAULT '' CHECK (char_length(last_error) <= 500),
	delivered_at timestamptz,
	created_at timestamptz NOT NULL DEFAULT now(),
	updated_at timestamptz NOT NULL DEFAULT now(),
	CONSTRAINT event_idempotency_key_key UNIQUE (idempotency_key),
	-- The target of reported_item's composite FK.
	CONSTRAINT event_id_subscription_id_key UNIQUE (id, subscription_id),
	CONSTRAINT event_delivered_check CHECK ((status = 'delivered') = (delivered_at IS NOT NULL))
);
CREATE INDEX event_subscription_id_status_idx ON event (subscription_id, status);

-- Items already part of an event, so a replayed range reports nothing twice.
CREATE TABLE reported_item (
	id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	subscription_id bigint NOT NULL,
	event_id bigint NOT NULL,
	item_id text NOT NULL CHECK (item_id <> ''),
	created_at timestamptz NOT NULL DEFAULT now(),
	CONSTRAINT reported_item_subscription_id_item_id_key UNIQUE (subscription_id, item_id),
	CONSTRAINT reported_item_event_id_subscription_id_fkey FOREIGN KEY (event_id, subscription_id)
		REFERENCES event (id, subscription_id) ON DELETE CASCADE
);
CREATE INDEX reported_item_event_id_idx ON reported_item (event_id, subscription_id);

-- Things a person should hear about. The identity comes from the referenced row.
CREATE TABLE notice (
	id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	kind text NOT NULL CHECK (kind IN ('subscription_paused', 'cursor_expired', 'connector_revoked')),
	subscription_id bigint REFERENCES subscription (id) ON DELETE RESTRICT,
	connector_id bigint REFERENCES connector (id) ON DELETE RESTRICT,
	detail text NOT NULL CHECK (char_length(detail) BETWEEN 1 AND 2000),
	created_at timestamptz NOT NULL DEFAULT now(),
	CONSTRAINT notice_subject_check CHECK (
		(kind = 'connector_revoked' AND connector_id IS NOT NULL AND subscription_id IS NULL) OR
		(kind <> 'connector_revoked' AND subscription_id IS NOT NULL AND connector_id IS NULL))
);
CREATE INDEX notice_subscription_id_idx ON notice (subscription_id);
CREATE INDEX notice_connector_id_idx ON notice (connector_id);

-- Where an identity's events for one trigger go. Without a row they stay in Shadow mode.
CREATE TABLE sink (
	id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	identity text NOT NULL CHECK (identity ~ '^[a-z0-9][a-z0-9_-]{0,63}$'),
	trigger_name text NOT NULL CHECK (trigger_name ~ '^[a-z0-9][a-z0-9_-]{0,63}$'),
	kind text NOT NULL CHECK (kind IN ('huginn')),
	base_url text NOT NULL CHECK (base_url ~ '^https?://.+' AND char_length(base_url) <= 2048),
	sealed_token text NOT NULL CHECK (sealed_token <> ''),
	created_at timestamptz NOT NULL DEFAULT now(),
	updated_at timestamptz NOT NULL DEFAULT now(),
	CONSTRAINT sink_identity_trigger_name_key UNIQUE (identity, trigger_name)
);
