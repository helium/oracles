//! `data_transfer.burn_events` — the append-only log of DC burns.
//!
//! A `submitted` row is written before a burn transaction is sent. It names the
//! payer, the DC amount, the rewardable bytes that amount prices, when the
//! transaction's blockhash expires, and the ingest files (by `file_ts`) whose
//! sessions it pays for. A `burned` or `failed` row
//! with the same signature follows once the chain settles it. Every row carries
//! the full burn, so any one of them can be read on its own.
//!
//! A payer's sessions in a file are claimed while a `submitted` row names
//! that file and its signature has a `burned` row, or no outcome yet. Everything
//! else is still to be burned.

use chrono::{DateTime, FixedOffset};
use helium_iceberg::{
    iceberg::spec::PrimitiveType, FieldDefinition, PartitionDefinition, TableDefinition,
};
use serde::{Deserialize, Serialize};
use trino_rust_client::Trino;

pub use super::NAMESPACE;
pub const TABLE_NAME: &str = "burn_events";

#[derive(Debug, Clone, Trino, Serialize, Deserialize, PartialEq)]
pub struct IcebergBurnEvent {
    /// `submitted`, `burned` or `failed`.
    pub event: String,
    pub signature: String,
    /// Which burn path wrote the `submitted` row, and so which one writes the
    /// burned sessions once it lands: `pending_txns` or `event_log`.
    pub source: String,
    pub payer: String,
    /// DC charged.
    pub dc_amount: u64,
    /// The rewardable bytes `dc_amount` prices, before any multiplier.
    pub rewardable_bytes: u64,
    /// The block height the transaction's blockhash expires at.
    pub last_valid_block_height: u64,
    /// The ingest files the burn pays for, as epoch milliseconds.
    pub file_ts: Vec<u64>,
    pub at: DateTime<FixedOffset>,
}

pub fn table_definition() -> helium_iceberg::Result<TableDefinition> {
    TableDefinition::builder(NAMESPACE, TABLE_NAME)
        .with_fields([
            FieldDefinition::required_string("event"),
            FieldDefinition::required_string("signature"),
            FieldDefinition::required_string("source"),
            FieldDefinition::required_string("payer"),
            FieldDefinition::required_long("dc_amount"),
            FieldDefinition::required_long("rewardable_bytes"),
            FieldDefinition::required_long("last_valid_block_height"),
            FieldDefinition::required_list("file_ts", PrimitiveType::Long),
            FieldDefinition::required_timestamptz("at"),
        ])
        .with_partition(PartitionDefinition::day("at", "at_day"))
        .build()
}

pub async fn get_all(trino: &trino_rust_client::Client) -> anyhow::Result<Vec<IcebergBurnEvent>> {
    Ok(trino
        .get_all(format!("SELECT * from {NAMESPACE}.{TABLE_NAME}"))
        .await?
        .into_vec())
}
