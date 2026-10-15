//! What is left to burn, worked out from the burn event log.
//!
//! Take the session rows, drop the files a payer's burns have claimed, and
//! apply the multipliers to what is left. A payer's file is claimed once a
//! `submitted` event names it, unless that burn `failed`. A burn that landed
//! keeps its files even if a `failed` event somehow follows.
//!
//! Each row gets the multiplier in force for its file: the newest granted at
//! or before the file's timestamp. Rows are then billed per payer by
//! [`pending_burns::payer_burns`].

use std::str::FromStr;

use anyhow::Context;
use chrono::{DateTime, Utc};
use file_store_oracles::mobile::data_transfer_multiplier::DataTransferMultiplier;
use helium_crypto::PublicKeyBinary;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use solana::Signature;
use trino_rust_client::Trino;

use crate::{
    burn_events::{Burn, Event, Source},
    iceberg::{burn_event, multiplier_ticket_history, session, NAMESPACE},
    pending_burns::{self, DataTransferSession, PendingPayerBurn},
};

/// Reads the burn from the Iceberg tables through Trino.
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
    /// in the given files.
    ///
    /// This ignores the event log, since the burn's own event claims these
    /// files. Recovering a burn that landed uses it to write its burned
    /// sessions.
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

    /// Burns that were submitted and have no outcome yet, oldest first.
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

    /// Whether the log already holds `event` for `signature`.
    pub async fn has_event(&self, event: Event, signature: &Signature) -> anyhow::Result<bool> {
        #[derive(Debug, Deserialize, Serialize, Trino)]
        struct Count {
            n: u64,
        }

        let events = self.events().await?;
        let rows: Vec<Count> = self
            .trino
            .get_all_raw(format!(
                "WITH events AS ({events}) SELECT COUNT(*) AS n FROM events WHERE event = '{event}' AND signature = '{signature}'",
                event = event.as_str(),
            ))
            .await
            .context("reading a burn event from iceberg")?;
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
            -- Every valid grant, one per hotspot and signing time. A resent
            -- ticket is the same grant; the latest received wins a tie.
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
