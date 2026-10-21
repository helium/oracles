//! The burn event log.
//!
//! Every burn transaction gets a `submitted` event before it is sent, then a
//! `burned` or `failed` event once the chain settles it. The `submitted` event
//! names the ingest files (by `file_ts`) the burn pays for, so the log alone
//! says which sessions are claimed: those in a burn that landed or is still
//! in flight.
//!
//! Events are written to Postgres first, inside the same transaction as the
//! burn state they describe, and then copied to Iceberg's
//! `data_transfer.burn_events`. A row stays marked unsynced until its copy
//! lands, so a failed copy is retried by the next [`sync_to_iceberg`]. A burn is
//! never sent until its `submitted` event is in both stores.

use std::fmt;

use anyhow::Context;
use chrono::{DateTime, Utc};
use helium_crypto::PublicKeyBinary;
use solana::Signature;
use sqlx::{postgres::PgRow, FromRow, PgPool, Postgres, Row, Transaction};

use crate::iceberg::{BurnEventWriter, IcebergBurnEvent};

/// The event that marks Postgres as retired: burning has moved off Postgres
/// for good, and Postgres is no longer kept up to date to burn from.
pub const POSTGRES_RETIRED: &str = "postgres_retired";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Submitted,
    Burned,
    Failed,
}

impl Event {
    pub fn as_str(&self) -> &'static str {
        match self {
            Event::Submitted => "submitted",
            Event::Burned => "burned",
            Event::Failed => "failed",
        }
    }
}

/// Which burn path wrote the `submitted` event.
///
/// That path also writes the burned sessions once the burn lands, so this is
/// what decides whether recovering a burn that landed writes them or not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// The burn moved its sessions into `pending_data_transfer_sessions`, and
    /// writes the burned sessions from there.
    PendingTxns,
    /// The burn names its files in the event log and nothing else, and writes
    /// the burned sessions from the session rows of those files.
    EventLog,
}

impl Source {
    pub fn as_str(&self) -> &'static str {
        match self {
            Source::PendingTxns => "pending_txns",
            Source::EventLog => "event_log",
        }
    }

    pub fn parse(source: &str) -> anyhow::Result<Self> {
        match source {
            "pending_txns" => Ok(Source::PendingTxns),
            "event_log" => Ok(Source::EventLog),
            other => anyhow::bail!("unknown burn source {other}"),
        }
    }
}

/// One burn, as its `submitted` event records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Burn {
    pub signature: Signature,
    pub source: Source,
    pub payer: PublicKeyBinary,
    /// DC charged.
    pub dc_amount: u64,
    /// The rewardable bytes `dc_amount` prices, before any multiplier.
    ///
    /// Recovering a burn recomputes it from the session rows of its files.
    /// The bytes match when the rows are the same ones, whatever those rows
    /// price at by then.
    pub rewardable_bytes: u64,
    pub last_valid_block_height: u64,
    /// The ingest files the burn pays for, as epoch milliseconds, ascending.
    pub file_ts: Vec<u64>,
}

impl Burn {
    pub fn new(
        signature: Signature,
        source: Source,
        payer: PublicKeyBinary,
        dc_amount: u64,
        rewardable_bytes: u64,
        last_valid_block_height: u64,
        files: impl IntoIterator<Item = DateTime<Utc>>,
    ) -> Self {
        let mut file_ts: Vec<u64> = files
            .into_iter()
            .map(|ts| ts.timestamp_millis() as u64)
            .collect();
        file_ts.sort_unstable();
        file_ts.dedup();

        Self {
            signature,
            source,
            payer,
            dc_amount,
            rewardable_bytes,
            last_valid_block_height,
            file_ts,
        }
    }

    pub fn files(&self) -> Vec<DateTime<Utc>> {
        self.file_ts
            .iter()
            .map(|&ms| DateTime::from_timestamp_millis(ms as i64).unwrap_or_default())
            .collect()
    }
}

impl fmt::Display for Burn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} for {}", self.signature, self.payer)
    }
}

impl FromRow<'_, PgRow> for Burn {
    fn from_row(row: &PgRow) -> sqlx::Result<Self> {
        let decode = |index: &str, err: Box<dyn std::error::Error + Send + Sync>| {
            sqlx::Error::ColumnDecode {
                index: index.to_string(),
                source: err,
            }
        };

        Ok(Self {
            signature: row
                .try_get::<String, _>("signature")?
                .parse()
                .map_err(|err| decode("signature", Box::new(err)))?,
            source: Source::parse(&row.try_get::<String, _>("source")?)
                .map_err(|err| decode("source", err.into()))?,
            payer: row.try_get("payer")?,
            dc_amount: row.try_get::<i64, _>("dc_amount")? as u64,
            rewardable_bytes: row.try_get::<i64, _>("rewardable_bytes")? as u64,
            last_valid_block_height: row.try_get::<i64, _>("last_valid_block_height")? as u64,
            file_ts: row
                .try_get::<Vec<i64>, _>("file_ts")?
                .into_iter()
                .map(|ms| ms as u64)
                .collect(),
        })
    }
}

/// Record `event` for `burn`.
///
/// Recording the same event twice is a no-op, so a retried step can record
/// it again. A burn that already has the opposite outcome is an error: a
/// signature cannot both land and fail.
pub async fn record(
    txn: &mut Transaction<'_, Postgres>,
    event: Event,
    burn: &Burn,
) -> anyhow::Result<()> {
    let opposite = match event {
        Event::Submitted => None,
        Event::Burned => Some(Event::Failed),
        Event::Failed => Some(Event::Burned),
    };
    if let Some(opposite) = opposite {
        let conflicting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM burn_events WHERE event = $1 AND signature = $2)",
        )
        .bind(opposite.as_str())
        .bind(burn.signature.to_string())
        .fetch_one(&mut **txn)
        .await?;
        anyhow::ensure!(
            !conflicting,
            "burn {burn} is already {}, cannot record it {}",
            opposite.as_str(),
            event.as_str()
        );
    }

    sqlx::query(
        r#"
        INSERT INTO burn_events
            (event, signature, source, payer, dc_amount, rewardable_bytes,
             last_valid_block_height, file_ts, at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        ON CONFLICT (event, signature) DO NOTHING
        "#,
    )
    .bind(event.as_str())
    .bind(burn.signature.to_string())
    .bind(burn.source.as_str())
    .bind(&burn.payer)
    .bind(burn.dc_amount as i64)
    .bind(burn.rewardable_bytes as i64)
    .bind(burn.last_valid_block_height as i64)
    .bind(burn.file_ts.iter().map(|&ms| ms as i64).collect::<Vec<_>>())
    .bind(Utc::now())
    .execute(&mut **txn)
    .await?;

    Ok(())
}

/// The `submitted` event for `signature`, if there is one.
pub async fn submitted(pool: &PgPool, signature: &Signature) -> anyhow::Result<Option<Burn>> {
    Ok(
        sqlx::query_as("SELECT * FROM burn_events WHERE event = 'submitted' AND signature = $1")
            .bind(signature.to_string())
            .fetch_optional(pool)
            .await?,
    )
}

/// Burns that were submitted and have no outcome yet.
pub async fn unresolved(pool: &PgPool) -> anyhow::Result<Vec<Burn>> {
    Ok(sqlx::query_as(
        r#"
        SELECT * FROM burn_events submitted
        WHERE submitted.event = 'submitted'
          AND NOT EXISTS (
              SELECT 1 FROM burn_events outcome
              WHERE outcome.signature = submitted.signature
                AND outcome.event IN ('burned', 'failed')
          )
        ORDER BY submitted.at
        "#,
    )
    .fetch_all(pool)
    .await?)
}

/// Copy every event not yet in Iceberg there, oldest first.
///
/// Each copy is keyed `{event}:{signature}`, so one that landed before its row
/// was marked synced is skipped rather than written twice.
pub async fn sync_to_iceberg(pool: &PgPool, writer: &BurnEventWriter) -> anyhow::Result<()> {
    let unsynced: Vec<(String, Burn, DateTime<Utc>)> = sqlx::query(
        r#"
        SELECT * FROM burn_events
        WHERE NOT iceberg_synced
        ORDER BY at, event
        "#,
    )
    .fetch_all(pool)
    .await?
    .iter()
    .map(|row| -> sqlx::Result<_> {
        Ok((
            row.try_get("event")?,
            Burn::from_row(row)?,
            row.try_get("at")?,
        ))
    })
    .collect::<sqlx::Result<_>>()?;

    for (event, burn, at) in unsynced {
        let copy = IcebergBurnEvent {
            event: event.clone(),
            signature: burn.signature.to_string(),
            source: burn.source.as_str().to_string(),
            payer: burn.payer.to_string(),
            dc_amount: burn.dc_amount,
            rewardable_bytes: burn.rewardable_bytes,
            last_valid_block_height: burn.last_valid_block_height,
            file_ts: burn.file_ts.clone(),
            at: at.into(),
        };
        writer
            .write_idempotent(&format!("{event}:{}", burn.signature), vec![copy])
            .await
            .with_context(|| format!("copying {event} event for burn {burn} to iceberg"))?;

        sqlx::query(
            "UPDATE burn_events SET iceberg_synced = TRUE WHERE event = $1 AND signature = $2",
        )
        .bind(&event)
        .bind(burn.signature.to_string())
        .execute(pool)
        .await?;
    }

    Ok(())
}
