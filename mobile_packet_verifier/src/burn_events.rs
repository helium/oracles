//! The burn event log, `data_transfer.burn_events` in Iceberg.
//!
//! Every burn transaction gets a `submitted` event before it is sent, then a
//! `burned` or `failed` event once the chain settles it. The `submitted` event
//! names the ingest files (by `file_ts`) the burn pays for, so the log alone
//! says which sessions are claimed: those in a burn that landed or is still
//! in flight.
//!
//! Each event is written keyed `{event}:{signature}`, so writing one again is
//! a no-op. A burn is never sent until its `submitted` event is written.

use std::fmt;

use anyhow::Context;
use chrono::{DateTime, Utc};
use helium_crypto::PublicKeyBinary;
use solana::Signature;

use crate::{
    iceberg::{BurnEventWriter, IcebergBurnEvent},
    rollup,
};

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

/// Record `event` for `burn`.
///
/// Recording the same event twice is a no-op, so a retried step can record
/// it again. A burn that already has the opposite outcome is an error: a
/// signature cannot both land and fail.
pub async fn record(
    writer: &BurnEventWriter,
    burn_events_log: &rollup::IcebergBurnReader,
    event: Event,
    burn: &Burn,
) -> anyhow::Result<()> {
    let opposite = match event {
        Event::Submitted => None,
        Event::Burned => Some(Event::Failed),
        Event::Failed => Some(Event::Burned),
    };
    if let Some(opposite) = opposite {
        anyhow::ensure!(
            !burn_events_log.has_event(opposite, &burn.signature).await?,
            "burn {burn} is already {}, cannot record it {}",
            opposite.as_str(),
            event.as_str()
        );
    }

    write(writer, event.as_str(), burn, Utc::now()).await
}

/// Mark Postgres retired in the log: burning has moved off it for good.
/// Binaries that can still burn from Postgres refuse to once they see this.
pub async fn mark_postgres_retired(writer: &BurnEventWriter) -> anyhow::Result<()> {
    let marker = IcebergBurnEvent {
        event: POSTGRES_RETIRED.to_string(),
        signature: POSTGRES_RETIRED.to_string(),
        source: Source::EventLog.as_str().to_string(),
        payer: String::new(),
        dc_amount: 0,
        rewardable_bytes: 0,
        last_valid_block_height: 0,
        file_ts: vec![],
        at: Utc::now().into(),
    };
    writer
        .write_idempotent(POSTGRES_RETIRED, vec![marker])
        .await
        .context("marking postgres retired in the burn event log")
}

async fn write(
    writer: &BurnEventWriter,
    event: &str,
    burn: &Burn,
    at: DateTime<Utc>,
) -> anyhow::Result<()> {
    let row = IcebergBurnEvent {
        event: event.to_string(),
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
        .write_idempotent(&format!("{event}:{}", burn.signature), vec![row])
        .await
        .with_context(|| format!("writing {event} event for burn {burn}"))
}
