-- Burning moved to Iceberg for good in the binary before this one, and nothing
-- reads or writes these tables any more.
--
-- That binary still starts without them: its one read of them, copying any
-- burn events left behind at startup, does nothing once they are gone. So this
-- migration can be rolled back past.
--
-- files_processed and event_ids are still in use. hotspot_bans is no longer
-- read, since bans come from Trino, and is left to be dropped on its own.
DROP TABLE IF EXISTS
    data_transfer_sessions,
    pending_data_transfer_sessions,
    pending_txns,
    data_transfer_multipliers,
    burn_events,
    sessions;
