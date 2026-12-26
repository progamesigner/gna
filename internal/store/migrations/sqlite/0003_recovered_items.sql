ALTER TABLE sync_outage ADD COLUMN recovered_items INTEGER CHECK (recovered_items >= 0);
