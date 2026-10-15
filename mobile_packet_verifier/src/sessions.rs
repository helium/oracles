//! The Postgres copy of `data_transfer.sessions`.
//!
//! Ingest writes the same rows here as to Iceberg, one per valid report keyed
//! by `(file_ts, record_index)`, in the transaction that records the file as
//! processed. Burns are worked out from these rows and the burn event log, the
//! same way they will be from Iceberg, so the two can be compared before
//! burning moves there.
//!
//! Rows are not deleted when they burn; the event log says which are
//! claimed. [`purge`] drops rows that can no longer matter.

use chrono::{DateTime, Utc};
use sqlx::{PgPool, Postgres, Transaction};

use crate::iceberg::IcebergDataTransferSession;

/// Save one file's sessions. Saving a file again is a no-op, so a reprocessed
/// file adds nothing.
pub async fn save(
    txn: &mut Transaction<'_, Postgres>,
    sessions: &[IcebergDataTransferSession],
) -> anyhow::Result<()> {
    if sessions.is_empty() {
        return Ok(());
    }

    fn column<T>(
        sessions: &[IcebergDataTransferSession],
        field: impl Fn(&IcebergDataTransferSession) -> T,
    ) -> Vec<T> {
        sessions.iter().map(field).collect()
    }

    sqlx::query(
        r#"
        INSERT INTO sessions (
            file_ts, record_index, report_received_timestamp, request_pub_key,
            rewardable_bytes, carrier_id, sampling, data_transfer_event_pub_key,
            upload_bytes, download_bytes, radio_access_technology, event_id, payer,
            timestamp
        )
        SELECT * FROM UNNEST(
            $1::bigint[], $2::bigint[], $3::timestamptz[], $4::text[],
            $5::bigint[], $6::text[], $7::boolean[], $8::text[],
            $9::bigint[], $10::bigint[], $11::text[], $12::text[], $13::text[],
            $14::timestamptz[]
        )
        ON CONFLICT (file_ts, record_index) DO NOTHING
        "#,
    )
    .bind(column(sessions, |s| s.file_ts as i64))
    .bind(column(sessions, |s| s.record_index as i64))
    .bind(column(sessions, |s| s.report_received_timestamp))
    .bind(column(sessions, |s| s.request_pub_key.clone()))
    .bind(column(sessions, |s| s.rewardable_bytes as i64))
    .bind(column(sessions, |s| s.carrier_id.clone()))
    .bind(column(sessions, |s| s.sampling))
    .bind(column(sessions, |s| s.data_transfer_event_pub_key.clone()))
    .bind(column(sessions, |s| s.upload_bytes as i64))
    .bind(column(sessions, |s| s.download_bytes as i64))
    .bind(column(sessions, |s| s.radio_access_technology.clone()))
    .bind(column(sessions, |s| s.event_id.clone()))
    .bind(column(sessions, |s| s.payer.clone()))
    .bind(column(sessions, |s| s.timestamp))
    .execute(&mut **txn)
    .await?;

    Ok(())
}

/// Drop rows from files older than `before` that no burn will ever read:
/// rows with nothing to burn, and rows a burn that landed paid for.
///
/// A row still waiting to be burned is kept however old it is.
pub async fn purge(pool: &PgPool, before: DateTime<Utc>) -> anyhow::Result<u64> {
    let purged = sqlx::query(
        r#"
        DELETE FROM sessions s
        WHERE s.file_ts < $1
          AND (
              s.rewardable_bytes = 0
              OR EXISTS (
                  SELECT 1 FROM burn_events e
                  WHERE e.event = 'burned'
                    AND e.payer = s.payer
                    AND s.file_ts = ANY(e.file_ts)
              )
          )
        "#,
    )
    .bind(before.timestamp_millis())
    .execute(pool)
    .await?
    .rows_affected();

    Ok(purged)
}
