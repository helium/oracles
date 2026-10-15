//! What is left to burn, worked out from the burn event log.
//!
//! The rule is the same in every store: take the session rows, drop the files
//! a payer's burns have claimed, and apply the multipliers to what is left. A
//! payer's file is claimed once a `submitted` event names it, unless that burn
//! `failed`. A burn that landed keeps its files even if a `failed` event
//! somehow follows.
//!
//! Each row gets the multiplier in force for its file: the newest granted at
//! or before the file's timestamp. Rows are then billed per payer exactly as
//! the `pending_txns` burn bills them, by [`pending_burns::payer_burns`].

use std::collections::{BTreeSet, HashMap};

use chrono::{DateTime, Utc};
use helium_crypto::PublicKeyBinary;
use sqlx::PgPool;

use crate::pending_burns::{self, DataTransferSession, PendingPayerBurn};

/// Rows from `sessions` matching `filter`, summed per hotspot and file, each
/// with the multiplier in force for its file. `filter` is a condition on `s`,
/// the `sessions` row.
fn postgres_rows_with_multipliers(filter: &str) -> String {
    format!(
        r#"
        WITH claimed AS (
            SELECT DISTINCT submitted.payer, file.file_ts
            FROM burn_events submitted
            CROSS JOIN LATERAL unnest(submitted.file_ts) AS file(file_ts)
            WHERE submitted.event = 'submitted'
              AND (
                  EXISTS (
                      SELECT 1 FROM burn_events outcome
                      WHERE outcome.signature = submitted.signature AND outcome.event = 'burned'
                  )
                  OR NOT EXISTS (
                      SELECT 1 FROM burn_events outcome
                      WHERE outcome.signature = submitted.signature AND outcome.event = 'failed'
                  )
              )
        ),
        rows AS (
            SELECT
                s.payer,
                s.data_transfer_event_pub_key AS pub_key,
                TIMESTAMPTZ 'epoch' + s.file_ts * INTERVAL '1 millisecond' AS file_time,
                SUM(s.upload_bytes)::bigint AS uploaded_bytes,
                SUM(s.download_bytes)::bigint AS downloaded_bytes,
                SUM(s.rewardable_bytes)::bigint AS rewardable_bytes
            FROM sessions s
            WHERE s.rewardable_bytes > 0 AND ({filter})
            GROUP BY s.payer, s.data_transfer_event_pub_key, s.file_ts
        )
        SELECT
            rows.pub_key,
            rows.payer,
            rows.uploaded_bytes,
            rows.downloaded_bytes,
            rows.rewardable_bytes,
            COALESCE(m.multiplier, 1) AS multiplier,
            rows.file_time AS first_timestamp,
            rows.file_time AS last_timestamp
        FROM rows
        LEFT JOIN LATERAL (
            SELECT dtm.multiplier
            FROM data_transfer_multipliers dtm
            WHERE dtm.hotspot_pubkey = rows.pub_key
              AND dtm.effective_timestamp <= rows.file_time
            ORDER BY dtm.effective_timestamp DESC
            LIMIT 1
        ) m ON TRUE
        "#
    )
}

/// Everything left to burn from files at or after `floor`, per payer.
pub async fn postgres(
    pool: &PgPool,
    floor: DateTime<Utc>,
) -> anyhow::Result<Vec<PendingPayerBurn>> {
    let rows: Vec<DataTransferSession> = sqlx::query_as(&postgres_rows_with_multipliers(
        r#"
        s.file_ts >= $1
        AND NOT EXISTS (
            SELECT 1 FROM claimed
            WHERE claimed.payer = s.payer AND claimed.file_ts = s.file_ts
        )
        "#,
    ))
    .bind(floor.timestamp_millis())
    .fetch_all(pool)
    .await?;

    pending_burns::payer_burns(rows)
}

/// The rows one burn paid for, with their multipliers: a payer's sessions in
/// the given files.
///
/// This ignores the event log, since the burn's own event claims these
/// files. Recovering a burn that landed uses it to write its burned sessions.
pub async fn postgres_burn(
    pool: &PgPool,
    payer: &PublicKeyBinary,
    file_ts: &[u64],
) -> anyhow::Result<Vec<DataTransferSession>> {
    Ok(sqlx::query_as(&postgres_rows_with_multipliers(
        "s.payer = $1 AND s.file_ts = ANY($2)",
    ))
    .bind(payer)
    .bind(file_ts.iter().map(|&ms| ms as i64).collect::<Vec<_>>())
    .fetch_all(pool)
    .await?)
}

/// What the `pending_txns` burn has left to burn from files at or after
/// `floor`, per payer.
pub async fn legacy_pending_txn_burns(
    pool: &PgPool,
    floor: DateTime<Utc>,
) -> anyhow::Result<Vec<PendingPayerBurn>> {
    let rows = pending_burns::get_all(pool)
        .await?
        .into_iter()
        .filter(|row| row.last_timestamp() >= floor);
    pending_burns::payer_burns(rows)
}

/// Rows the `pending_txns` burn holds from files before `floor`, either
/// waiting or in flight. The event-log burn reads nothing before `floor`, so
/// these must be burned before it takes over.
pub async fn legacy_pending_txns_rows_before(
    pool: &PgPool,
    floor: DateTime<Utc>,
) -> anyhow::Result<u64> {
    let count: i64 = sqlx::query_scalar(
        r#"
        SELECT
            (SELECT COUNT(*) FROM data_transfer_sessions WHERE last_timestamp < $1)
            + (SELECT COUNT(*) FROM pending_data_transfer_sessions WHERE last_timestamp < $1)
        "#,
    )
    .bind(floor)
    .fetch_one(pool)
    .await?;
    Ok(count as u64)
}

/// Where two rollups disagree about one payer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mismatch {
    pub payer: PublicKeyBinary,
    /// Files only the first rollup would burn, as epoch milliseconds.
    pub files_only_in_first: Vec<i64>,
    /// Files only the second rollup would burn, as epoch milliseconds.
    pub files_only_in_second: Vec<i64>,
    /// Hotspot rows, keyed by hotspot and file, that both have but with
    /// different bytes or multipliers.
    pub differing_rows: usize,
    pub first_dc: u64,
    pub second_dc: u64,
}

/// Compare two rollups payer by payer: the files, every hotspot row in them,
/// and the DC owed. Payers that agree are left out.
pub fn compare(first: &[PendingPayerBurn], second: &[PendingPayerBurn]) -> Vec<Mismatch> {
    fn by_payer(burns: &[PendingPayerBurn]) -> HashMap<&PublicKeyBinary, &PendingPayerBurn> {
        burns.iter().map(|burn| (&burn.payer, burn)).collect()
    }

    fn rows(burn: Option<&PendingPayerBurn>) -> HashMap<(String, i64), &DataTransferSession> {
        burn.map(|burn| {
            burn.rows
                .iter()
                .map(|row| {
                    let key = (
                        row.pub_key().to_string(),
                        row.last_timestamp().timestamp_millis(),
                    );
                    (key, row)
                })
                .collect()
        })
        .unwrap_or_default()
    }

    let first_by_payer = by_payer(first);
    let second_by_payer = by_payer(second);
    let payers: BTreeSet<&PublicKeyBinary> = first_by_payer
        .keys()
        .chain(second_by_payer.keys())
        .copied()
        .collect();

    let mut mismatches = vec![];
    for payer in payers {
        let first_burn = first_by_payer.get(payer).copied();
        let second_burn = second_by_payer.get(payer).copied();
        let first_rows = rows(first_burn);
        let second_rows = rows(second_burn);

        let first_files: BTreeSet<i64> = first_rows.keys().map(|(_, file)| *file).collect();
        let second_files: BTreeSet<i64> = second_rows.keys().map(|(_, file)| *file).collect();
        let differing_rows = first_rows
            .iter()
            .filter(|(key, row)| second_rows.get(*key).is_some_and(|other| other != *row))
            .count();
        let first_dc = first_burn.map_or(0, |burn| burn.total_dcs);
        let second_dc = second_burn.map_or(0, |burn| burn.total_dcs);

        let mismatch = Mismatch {
            payer: payer.clone(),
            files_only_in_first: first_files.difference(&second_files).copied().collect(),
            files_only_in_second: second_files.difference(&first_files).copied().collect(),
            differing_rows,
            first_dc,
            second_dc,
        };
        let agrees = mismatch.files_only_in_first.is_empty()
            && mismatch.files_only_in_second.is_empty()
            && first_rows.len() == second_rows.len()
            && differing_rows == 0
            && first_dc == second_dc;
        if !agrees {
            mismatches.push(mismatch);
        }
    }

    mismatches
}
