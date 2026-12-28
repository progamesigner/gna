-- Gmail push notification watch state per Google connector.
CREATE TABLE gmail_watch (
	id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	connector_id bigint NOT NULL REFERENCES connector (id) ON DELETE CASCADE,
	topic text NOT NULL CHECK (char_length(topic) BETWEEN 1 AND 512),
	label_ids jsonb NOT NULL CHECK (jsonb_typeof(label_ids) = 'array'),
	history_id text NOT NULL DEFAULT '',
	expires_at timestamptz,
	renewed_at timestamptz,
	last_error text NOT NULL DEFAULT '' CHECK (char_length(last_error) <= 500),
	last_error_at timestamptz,
	warned_at timestamptz,
	expired_notified_at timestamptz,
	push_failed_at timestamptz,
	created_at timestamptz NOT NULL DEFAULT now(),
	updated_at timestamptz NOT NULL DEFAULT now(),
	CONSTRAINT gmail_watch_connector_id_key UNIQUE (connector_id),
	CONSTRAINT gmail_watch_active_check CHECK ((expires_at IS NULL) = (renewed_at IS NULL))
);

-- Newly recorded items caught by fallback polling when push hints did not deliver them.
CREATE TABLE reconcile_catchup (
	id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	subscription_id bigint NOT NULL REFERENCES subscription (id) ON DELETE CASCADE,
	items integer NOT NULL CHECK (items > 0),
	recorded_at timestamptz NOT NULL,
	created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX reconcile_catchup_subscription_id_recorded_at_idx ON reconcile_catchup (subscription_id, recorded_at);

-- Allow connector-scoped notices for Gmail watches and for failing Pub/Sub pulls.
ALTER TABLE notice DROP CONSTRAINT notice_kind_check;
ALTER TABLE notice DROP CONSTRAINT notice_subject_check;
ALTER TABLE notice ADD CONSTRAINT notice_kind_check CHECK (
	kind IN ('subscription_paused', 'cursor_expired', 'connector_revoked', 'watch_expiring', 'watch_expired', 'watch_failed', 'push_failed')
);
ALTER TABLE notice ADD CONSTRAINT notice_subject_check CHECK (
	(kind IN ('connector_revoked', 'watch_expiring', 'watch_expired', 'watch_failed', 'push_failed') AND connector_id IS NOT NULL AND subscription_id IS NULL) OR
	(kind IN ('subscription_paused', 'cursor_expired') AND subscription_id IS NOT NULL AND connector_id IS NULL)
);
