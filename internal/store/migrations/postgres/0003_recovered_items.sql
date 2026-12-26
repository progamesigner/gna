ALTER TABLE sync_outage ADD COLUMN recovered_items integer CHECK (recovered_items >= 0);
