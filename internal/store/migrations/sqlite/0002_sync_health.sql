-- When a subscription first synced. What happened before is not known.
ALTER TABLE subscription ADD COLUMN tracked_since TEXT CHECK (tracked_since IS NULL OR tracked_since GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z');
UPDATE subscription SET tracked_since =
	(SELECT c.synced_at FROM subscription_cursor c WHERE c.subscription_id = subscription.id);

-- A stretch without a successful poll, from the last one before it to the first one after.
CREATE TABLE sync_outage (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	subscription_id INTEGER NOT NULL REFERENCES subscription (id) ON DELETE CASCADE,
	started_at TEXT NOT NULL CHECK (started_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	ended_at TEXT CHECK (ended_at IS NULL OR ended_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	-- In the order they were seen, so the first is what began it.
	causes TEXT NOT NULL CHECK (json_valid(causes) AND json_type(causes) = 'array' AND json_array_length(causes) > 0),
	detail TEXT NOT NULL DEFAULT '' CHECK (length(detail) <= 500),
	-- What the sync that ended it caught up on: every change, only mail that arrived since, or nothing.
	recovered TEXT CHECK (recovered IN ('all', 'new_mail', 'none')),
	created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (created_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')) CHECK (updated_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z'),
	CONSTRAINT sync_outage_order_check CHECK (ended_at IS NULL OR ended_at >= started_at),
	CONSTRAINT sync_outage_ended_recovered_check CHECK ((ended_at IS NULL) = (recovered IS NULL))
) STRICT;
CREATE UNIQUE INDEX sync_outage_open_key ON sync_outage (subscription_id) WHERE ended_at IS NULL;
CREATE INDEX sync_outage_subscription_id_started_at_idx ON sync_outage (subscription_id, started_at);

-- Untrusted text from the mail's headers, decoded and bounded.
ALTER TABLE event ADD COLUMN sender TEXT NOT NULL DEFAULT '' CHECK (length(sender) <= 500);
ALTER TABLE event ADD COLUMN subject TEXT NOT NULL DEFAULT '' CHECK (length(subject) <= 500);
ALTER TABLE event ADD COLUMN auto_reply TEXT NOT NULL DEFAULT 'unknown' CHECK (auto_reply IN ('yes', 'no', 'unknown'));
ALTER TABLE event ADD COLUMN received_at TEXT CHECK (received_at IS NULL OR received_at GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*Z');
