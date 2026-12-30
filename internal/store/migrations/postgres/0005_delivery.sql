ALTER TABLE event
	DROP CONSTRAINT event_status_check,
	ADD CONSTRAINT event_status_check CHECK (status IN ('shadow', 'pending', 'delivered', 'failed')),
	ADD COLUMN next_attempt_at timestamptz,
	ADD COLUMN permanent_failures integer NOT NULL DEFAULT 0 CHECK (permanent_failures >= 0);

ALTER TABLE notice DROP CONSTRAINT notice_kind_check;
ALTER TABLE notice DROP CONSTRAINT notice_subject_check;
ALTER TABLE notice ADD CONSTRAINT notice_kind_check CHECK (
	kind IN ('subscription_paused', 'cursor_expired', 'delivery_failed', 'connector_revoked', 'watch_expiring', 'watch_expired', 'watch_failed', 'push_failed')
);
ALTER TABLE notice ADD CONSTRAINT notice_subject_check CHECK (
	(kind IN ('connector_revoked', 'watch_expiring', 'watch_expired', 'watch_failed', 'push_failed') AND connector_id IS NOT NULL AND subscription_id IS NULL) OR
	(kind IN ('subscription_paused', 'cursor_expired', 'delivery_failed') AND subscription_id IS NOT NULL AND connector_id IS NULL)
);

COMMENT ON COLUMN subscription.source_ref IS 'NULL means no external reference.';
COMMENT ON COLUMN subscription.archived_at IS 'NULL means subscription has not been archived.';
COMMENT ON COLUMN subscription.tracked_since IS 'NULL means no recorded start of sync coverage.';
COMMENT ON COLUMN event.delivered_at IS 'NULL means no recorded acceptance by Huginn.';
COMMENT ON COLUMN event.received_at IS 'NULL means Gmail date unavailable or event predates header collection.';
COMMENT ON COLUMN event.next_attempt_at IS 'NULL means no scheduled delay.';
COMMENT ON COLUMN notice.connector_id IS 'NULL means notice concerns a subscription.';
COMMENT ON COLUMN notice.subscription_id IS 'NULL means notice concerns a connector.';
COMMENT ON COLUMN sync_outage.ended_at IS 'NULL means outage is still open.';
COMMENT ON COLUMN sync_outage.recovered IS 'NULL means recovery is not yet known.';
COMMENT ON COLUMN sync_outage.recovered_items IS 'NULL means item count was not recorded.';
COMMENT ON COLUMN gmail_watch.expires_at IS 'NULL means no registered expiration.';
COMMENT ON COLUMN gmail_watch.renewed_at IS 'NULL means no recorded registration or renewal.';
COMMENT ON COLUMN gmail_watch.last_error_at IS 'NULL means no outstanding watch error.';
COMMENT ON COLUMN gmail_watch.warned_at IS 'NULL means no current expiration warning.';
COMMENT ON COLUMN gmail_watch.expired_notified_at IS 'NULL means no current expiration notice.';
COMMENT ON COLUMN gmail_watch.push_failed_at IS 'NULL means no outstanding push failure notice.';
