//! Startup check that `burn_events_floor` is late enough.
//!
//! From the floor on, every session has to carry the `file_ts` a burn claims it
//! by, and every burn has to be in the burn event log. A binary from before
//! session keys breaks both: it writes `data_transfer.sessions` rows without
//! `file_ts`, and it does not log its burns. Those rows are the trace it
//! leaves, so one from a file at or after the floor means it ran after the
//! floor.

use chrono::{DateTime, DurationRound, FixedOffset, SecondsFormat, TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use trino_rust_client::Trino;

use crate::iceberg::{session, NAMESPACE};

/// How long before its ingest file's timestamp a report can be received.
///
/// Ingest names each file with the time it opens it, and writes a report only
/// to a file that is already open. A report received just before a new file
/// opens can still land in it, so a report is received at most moments before
/// its file's timestamp. Five minutes covers that with room to spare.
const RECEIVED_BEFORE_FILE: TimeDelta = TimeDelta::minutes(5);

#[derive(Debug, Deserialize, Serialize, Trino)]
struct KeylessRows {
    keyless_rows: u64,
    newest_received: Option<DateTime<FixedOffset>>,
}

/// Run [`require_session_keys_from`] through the configured Trino.
pub async fn check(trino: &trino_client::Settings, floor: DateTime<Utc>) -> anyhow::Result<()> {
    anyhow::ensure!(
        trino.catalog.is_some(),
        "burn_events_floor is set, but [trino] catalog is not. Startup checks the \
         floor against {NAMESPACE}.{table}, which Trino reads through the catalog \
         backed by the Iceberg REST catalog. Set [trino] catalog to that catalog \
         and restart.",
        table = session::TABLE_NAME,
    );
    require_session_keys_from(&trino_client::Client::from_settings(trino)?, floor).await
}

/// Refuse a floor that a binary from before session keys ran after.
///
/// The floor is compared to `file_ts`, which these rows don't have, so they
/// are found by when they were received instead. Every row from a file at or
/// after the floor was received no earlier than [`RECEIVED_BEFORE_FILE`]
/// before it.
pub async fn require_session_keys_from(
    trino: &trino_client::Client,
    floor: DateTime<Utc>,
) -> anyhow::Result<()> {
    let since = floor - RECEIVED_BEFORE_FILE;
    let stmt = trino_client::Statement::new(format!(
        r#"
        SELECT
            count(*) AS keyless_rows,
            max(report_received_timestamp) AS newest_received
        FROM {NAMESPACE}.{table}
        WHERE file_ts IS NULL AND report_received_timestamp >= :since
        "#,
        table = session::TABLE_NAME,
    ))
    .bind("since", since)
    .typed::<KeylessRows>();

    let Some(KeylessRows {
        keyless_rows,
        newest_received: Some(newest),
    }) = trino.get_all(stmt).await?.into_iter().next()
    else {
        return Ok(());
    };

    let newest = newest.with_timezone(&Utc);
    // At least an hour after the newest row, on the hour.
    let suggested = (newest + TimeDelta::hours(2)).duration_trunc(TimeDelta::hours(1))?;

    anyhow::bail!(
        "burn_events_floor is {floor}, but {NAMESPACE}.{table} has rows without \
         file_ts received since {since}: {keyless_rows} of them, the newest at {newest}.\n\
         \n\
         Only a binary from before session keys writes rows without file_ts, and it \
         does not log its burns. So one ran after the floor: the burn event log is \
         missing its burns, and no burn can claim its sessions by file. From the floor \
         on, what the event log says is left to burn would be wrong, so this binary \
         will not start.\n\
         \n\
         Set burn_events_floor to {suggested} or later, an hour or more after the \
         newest of these rows, and restart.",
        floor = rfc3339(floor),
        table = session::TABLE_NAME,
        since = rfc3339(since),
        newest = rfc3339(newest),
        suggested = rfc3339(suggested),
    )
}

fn rfc3339(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(SecondsFormat::Secs, true)
}
