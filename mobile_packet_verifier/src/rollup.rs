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

use std::{
    collections::{BTreeSet, HashMap},
    str::FromStr,
};

use anyhow::Context;
use chrono::{DateTime, Utc};
use file_store_oracles::mobile::data_transfer_multiplier::DataTransferMultiplier;
use helium_crypto::PublicKeyBinary;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use trino_rust_client::Trino;

use crate::{
    burn_events::{Burn, Source, POSTGRES_RETIRED},
    iceberg::{burn_event, multiplier_ticket_history, session, NAMESPACE},
    pending_burns::{self, DataTransferSession, PendingPayerBurn},
};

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

/// The same rollup, read from the Iceberg tables through Trino.
#[derive(Clone)]
pub struct IcebergBurnReader {
    trino: trino_client::Client,
    catalog: helium_iceberg::Catalog,
}

#[derive(Debug, Deserialize, Serialize, Trino)]
struct IcebergRow {
    pub_key: String,
    payer: String,
    uploaded_bytes: u64,
    downloaded_bytes: u64,
    rewardable_bytes: u64,
    file_ts: u64,
    /// The newest grant's multiplier as text, or `None` for no grant.
    multiplier: Option<String>,
}

impl IcebergBurnReader {
    pub fn new(trino: trino_client::Client, catalog: helium_iceberg::Catalog) -> Self {
        Self { trino, catalog }
    }

    /// Everything left to burn from files at or after `floor`, per payer.
    pub async fn rollup(&self, floor: DateTime<Utc>) -> anyhow::Result<Vec<PendingPayerBurn>> {
        let rows = self
            .rows(&format!(
                r#"
                s.file_ts >= {floor}
                AND NOT EXISTS (
                    SELECT 1 FROM claimed
                    WHERE claimed.payer = s.payer AND claimed.file_ts = s.file_ts
                )
                "#,
                floor = floor.timestamp_millis(),
            ))
            .await?;
        pending_burns::payer_burns(rows)
    }

    /// The rows one burn paid for, with their multipliers: a payer's sessions
    /// in the given files. See [`postgres_burn`].
    pub async fn burn(
        &self,
        payer: &PublicKeyBinary,
        file_ts: &[u64],
    ) -> anyhow::Result<Vec<DataTransferSession>> {
        if file_ts.is_empty() {
            return Ok(vec![]);
        }
        let files = file_ts
            .iter()
            .map(|ms| ms.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        // A payer is a base58 key, so it holds nothing to escape.
        self.rows(&format!("s.payer = '{payer}' AND s.file_ts IN ({files})"))
            .await
    }

    /// The burn event log's current snapshot. This binary is its only writer,
    /// so that is the snapshot of its last commit. Reading the log at it means
    /// a burn this binary logged can't be missed by a Trino that is behind.
    async fn burn_events_snapshot(&self) -> anyhow::Result<Option<i64>> {
        let table = self
            .catalog
            .load_table(NAMESPACE, burn_event::TABLE_NAME)
            .await?;
        Ok(table.metadata().current_snapshot_id())
    }

    /// The burn event log as of this binary's last commit to it.
    async fn events(&self) -> anyhow::Result<String> {
        Ok(match self.burn_events_snapshot().await? {
            Some(snapshot) => format!(
                "SELECT * FROM {NAMESPACE}.{events} FOR VERSION AS OF {snapshot}",
                events = burn_event::TABLE_NAME
            ),
            None => format!(
                "SELECT * FROM {NAMESPACE}.{events} WHERE false",
                events = burn_event::TABLE_NAME
            ),
        })
    }

    /// Burns that were submitted and have no outcome yet. See
    /// [`burn_events::unresolved`].
    pub async fn unresolved(&self) -> anyhow::Result<Vec<Burn>> {
        #[derive(Debug, Deserialize, Serialize, Trino)]
        struct Submitted {
            signature: String,
            source: String,
            payer: String,
            dc_amount: u64,
            rewardable_bytes: u64,
            last_valid_block_height: u64,
            file_ts: Vec<u64>,
        }

        let events = self.events().await?;
        let rows: Vec<Submitted> = self
            .trino
            .get_all_raw(format!(
                r#"
                WITH events AS ({events})
                SELECT
                    submitted.signature, submitted.source, submitted.payer, submitted.dc_amount,
                    submitted.rewardable_bytes, submitted.last_valid_block_height,
                    submitted.file_ts
                FROM events submitted
                WHERE submitted.event = 'submitted'
                  AND NOT EXISTS (
                      SELECT 1 FROM events outcome
                      WHERE outcome.signature = submitted.signature
                        AND outcome.event IN ('burned', 'failed')
                  )
                ORDER BY submitted.at
                "#
            ))
            .await
            .context("reading unresolved burns from iceberg")?;

        rows.into_iter()
            .map(|row| {
                Ok(Burn {
                    signature: row.signature.parse()?,
                    source: Source::parse(&row.source)?,
                    payer: row.payer.parse()?,
                    dc_amount: row.dc_amount,
                    rewardable_bytes: row.rewardable_bytes,
                    last_valid_block_height: row.last_valid_block_height,
                    file_ts: row.file_ts,
                })
            })
            .collect()
    }

    /// Whether the burn event log has marked Postgres retired: burning moved
    /// off Postgres for good, so Postgres can no longer be burned from.
    pub async fn postgres_retired(&self) -> anyhow::Result<bool> {
        #[derive(Debug, Deserialize, Serialize, Trino)]
        struct Count {
            n: u64,
        }

        let events = self.events().await?;
        let rows: Vec<Count> = self
            .trino
            .get_all_raw(format!(
                "WITH events AS ({events}) SELECT COUNT(*) AS n FROM events WHERE event = '{POSTGRES_RETIRED}'"
            ))
            .await
            .context("reading the postgres-retired marker from iceberg")?;
        Ok(rows.first().is_some_and(|row| row.n > 0))
    }

    /// Rows from `sessions` matching `filter`, summed per hotspot and file,
    /// each with the multiplier in force for its file. `filter` is a
    /// condition on `s`, the `sessions` row.
    async fn rows(&self, filter: &str) -> anyhow::Result<Vec<DataTransferSession>> {
        let events = self.events().await?;

        let sql = format!(
            r#"
            WITH events AS ({events}),
            claimed AS (
                SELECT DISTINCT submitted.payer, file.file_ts
                FROM events submitted
                CROSS JOIN UNNEST(submitted.file_ts) AS file(file_ts)
                WHERE submitted.event = 'submitted'
                  AND (
                      EXISTS (
                          SELECT 1 FROM events outcome
                          WHERE outcome.signature = submitted.signature AND outcome.event = 'burned'
                      )
                      OR NOT EXISTS (
                          SELECT 1 FROM events outcome
                          WHERE outcome.signature = submitted.signature AND outcome.event = 'failed'
                      )
                  )
            ),
            -- What Postgres keeps in data_transfer_multipliers: every valid
            -- grant, one per hotspot and signing time, the latest received.
            grants AS (
                SELECT hotspot_pubkey, signed_timestamp, multiplier
                FROM (
                    SELECT
                        hotspot_pubkey,
                        signed_timestamp,
                        multiplier,
                        row_number() OVER (
                            PARTITION BY hotspot_pubkey, signed_timestamp
                            ORDER BY received_timestamp DESC
                        ) AS newest
                    FROM {NAMESPACE}.{tickets}
                    WHERE status = 'valid' AND multiplier IS NOT NULL
                )
                WHERE newest = 1
            ),
            rows AS (
                SELECT
                    s.payer,
                    s.data_transfer_event_pub_key AS pub_key,
                    s.file_ts,
                    from_unixtime_nanos(s.file_ts * 1000000) AS file_time,
                    SUM(s.upload_bytes) AS uploaded_bytes,
                    SUM(s.download_bytes) AS downloaded_bytes,
                    SUM(s.rewardable_bytes) AS rewardable_bytes
                FROM {NAMESPACE}.{sessions} s
                WHERE s.rewardable_bytes > 0 AND ({filter})
                GROUP BY s.payer, s.data_transfer_event_pub_key, s.file_ts
            )
            SELECT
                rows.pub_key,
                rows.payer,
                rows.uploaded_bytes,
                rows.downloaded_bytes,
                rows.rewardable_bytes,
                rows.file_ts,
                CAST(max_by(grants.multiplier, grants.signed_timestamp) AS VARCHAR) AS multiplier
            FROM rows
            LEFT JOIN grants
              ON grants.hotspot_pubkey = rows.pub_key
             AND grants.signed_timestamp <= rows.file_time
            GROUP BY
                rows.pub_key, rows.payer, rows.uploaded_bytes, rows.downloaded_bytes,
                rows.rewardable_bytes, rows.file_ts
            "#,
            tickets = multiplier_ticket_history::TABLE_NAME,
            sessions = session::TABLE_NAME,
        );

        let rows: Vec<IcebergRow> = self
            .trino
            .get_all_raw(sql)
            .await
            .context("reading the burn rollup from iceberg")?;

        rows.into_iter()
            .map(|row| {
                let multiplier = match row.multiplier {
                    Some(multiplier) => Decimal::from_str(&multiplier)?,
                    None => DataTransferMultiplier::DEFAULT.as_decimal(),
                };
                let file_time = DateTime::from_timestamp_millis(row.file_ts as i64)
                    .context("file timestamp out of range")?;
                Ok(DataTransferSession::new(
                    row.pub_key.parse()?,
                    row.payer.parse()?,
                    row.uploaded_bytes,
                    row.downloaded_bytes,
                    row.rewardable_bytes,
                    multiplier,
                    file_time,
                ))
            })
            .collect()
    }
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
