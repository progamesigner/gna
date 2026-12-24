-- When a subscription first synced. What happened before is not known.
ALTER TABLE subscription ADD COLUMN tracked_since timestamptz;
UPDATE subscription SET tracked_since = c.synced_at
	FROM subscription_cursor c WHERE c.subscription_id = subscription.id;

-- A stretch without a successful poll, from the last one before it to the first one after.
CREATE TABLE sync_outage (
	id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	subscription_id bigint NOT NULL REFERENCES subscription (id) ON DELETE CASCADE,
	started_at timestamptz NOT NULL,
	ended_at timestamptz,
	-- In the order they were seen, so the first is what began it.
	causes jsonb NOT NULL CHECK (jsonb_typeof(causes) = 'array' AND jsonb_array_length(causes) > 0),
	detail text NOT NULL DEFAULT '' CHECK (char_length(detail) <= 500),
	-- What the sync that ended it caught up on: every change, only mail that arrived since, or nothing.
	recovered text CHECK (recovered IN ('all', 'new_mail', 'none')),
	created_at timestamptz NOT NULL DEFAULT now(),
	updated_at timestamptz NOT NULL DEFAULT now(),
	CONSTRAINT sync_outage_order_check CHECK (ended_at IS NULL OR ended_at >= started_at),
	CONSTRAINT sync_outage_ended_recovered_check CHECK ((ended_at IS NULL) = (recovered IS NULL))
);
CREATE UNIQUE INDEX sync_outage_open_key ON sync_outage (subscription_id) WHERE ended_at IS NULL;
CREATE INDEX sync_outage_subscription_id_started_at_idx ON sync_outage (subscription_id, started_at);

-- Untrusted text from the mail's headers, decoded and bounded.
ALTER TABLE event ADD COLUMN sender text NOT NULL DEFAULT '' CHECK (char_length(sender) <= 500);
ALTER TABLE event ADD COLUMN subject text NOT NULL DEFAULT '' CHECK (char_length(subject) <= 500);
ALTER TABLE event ADD COLUMN auto_reply text NOT NULL DEFAULT 'unknown' CHECK (auto_reply IN ('yes', 'no', 'unknown'));
ALTER TABLE event ADD COLUMN received_at timestamptz;
