-- The burn event log, and the sessions it is keyed on.
--
-- Both mirror an Iceberg table column for column: data_transfer.burn_events
-- and data_transfer.sessions. The burn can then be worked out the same way
-- from either store, and the two compared, before burning moves to Iceberg.
--
-- Both tables are new, so the binary before this one is unaffected by them.

-- One row per burn event. A burn is `submitted` before its transaction is
-- sent, then `burned` or `failed` once the chain settles it. Every row carries
-- the whole burn.
CREATE TABLE burn_events (
    event TEXT NOT NULL,
    signature TEXT NOT NULL,
    -- Which burn path owns writing the burned sessions: `pending_txns` or
    -- `event_log`.
    source TEXT NOT NULL,
    payer TEXT NOT NULL,
    dc_amount BIGINT NOT NULL,
    -- The rewardable bytes `dc_amount` prices, before any multiplier.
    rewardable_bytes BIGINT NOT NULL,
    last_valid_block_height BIGINT NOT NULL,
    -- The ingest files the burn pays for, as epoch milliseconds.
    file_ts BIGINT[] NOT NULL,
    at TIMESTAMPTZ NOT NULL,
    -- Rows are written here first and then copied to Iceberg. This marks the
    -- ones that have been copied.
    iceberg_synced BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (event, signature)
);

CREATE INDEX burn_events_unsynced ON burn_events (at) WHERE NOT iceberg_synced;

-- Every valid data transfer session report, one row each, as written to
-- data_transfer.sessions. Rows are not deleted when they are burned: the burn
-- event log decides which are claimed. Old burned rows are purged.
CREATE TABLE sessions (
    file_ts BIGINT NOT NULL,
    record_index BIGINT NOT NULL,
    report_received_timestamp TIMESTAMPTZ NOT NULL,
    request_pub_key TEXT NOT NULL,
    rewardable_bytes BIGINT NOT NULL,
    carrier_id TEXT NOT NULL,
    sampling BOOLEAN NOT NULL,
    data_transfer_event_pub_key TEXT NOT NULL,
    upload_bytes BIGINT NOT NULL,
    download_bytes BIGINT NOT NULL,
    radio_access_technology TEXT NOT NULL,
    event_id TEXT NOT NULL,
    payer TEXT NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (file_ts, record_index)
);

CREATE INDEX sessions_payer_file_ts ON sessions (payer, file_ts);
