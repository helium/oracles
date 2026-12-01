//! The usage-stats route: `radio_usage_stats_ingest_report_v2` files from the
//! mobile ingest bucket become rows of `hotspots.usage_stats`.
//!
//! ```text
//! FileStoreInput ──RadioUsageStatsReport──▶ UsageStatsMiddleware ──UsageStats──▶ IcebergOutput
//!  (input.rs)                                (middleware.rs)                      (output.rs)
//! ```
//!
//! - [`input::UsageStatsInput`] makes no decisions: each message is handed on
//!   untouched, with its file time and position.
//! - [`middleware::UsageStatsMiddleware`] makes all of them: it rejects a
//!   report it can't use and converts the rest field for field as `glacon-rs`
//!   did for `hotspots.usage_stats`. There is no filtering and no dedup --
//!   `glacon-rs`'s `RadioUsageStats` implements neither `should_ingest` nor
//!   `dedup_column` -- so every report that converts is written.
//! - [`output::UsageStatsTable`] writes one row per accepted report, keeping
//!   the two carrier breakdowns as nested lists rather than exploding them.
//!
//! Polling, batching, the ledger, replay and supervision all belong to glacon.

pub mod input;
pub mod middleware;
pub mod output;
pub mod settings;

pub use input::UsageStatsInput;
pub use middleware::{Rejected, UsageStatsMiddleware};
pub use output::UsageStatsTable;
pub use settings::Settings;

use chrono::{DateTime, FixedOffset};
use glacon_helium::{FileStoreInput, IcebergOutput, Result, Route};
use helium_proto::services::poc_mobile::RadioUsageStatsIngestReportV2;
use serde::Serialize;

/// Name of the route. Appears in every metric and names the ledger's
/// directory, so it is as good as a schema version: do not change it.
pub const ROUTE: &str = "usage_stats";

/// Name of the single Iceberg output.
pub const OUTPUT: &str = "usage_stats";

/// Prefix of the files the mobile ingest service writes, without the trailing
/// dot. Note that it is not the route's name: the files are named after the
/// oracle's own `FileType`.
pub const FILE_PREFIX: &str = "radio_usage_stats_ingest_report_v2";

/// The input name this service is deployed with. It is the ledger's primary
/// key: renaming it orphans the ledger's rows and replays the whole bucket
/// from `start_after`. Pinned, and tested, for that reason.
pub const INPUT: &str = "ingest";

pub const DEFAULT_NAMESPACE: &str = "hotspots";
pub const DEFAULT_TABLE_NAME: &str = "usage_stats";

pub type UsageStatsRoute = Route<RadioUsageStatsReport, UsageStats, Rejected>;

// -------------------------------------------------------------- the records

/// One message of a `radio_usage_stats_ingest_report_v2` file, as read: the
/// report untouched, plus where it came from. What the input produces and the
/// middleware consumes.
#[derive(Clone, Debug, PartialEq)]
pub struct RadioUsageStatsReport {
    /// Epoch-**milliseconds** encoded in the source file's name.
    pub file_ts: u64,
    /// Position of this message within its file, starting at 0.
    pub record_index: u64,
    pub report: RadioUsageStatsIngestReportV2,
}

/// Per-carrier breakdown of non-sampling (rewarded + unrewarded) usage.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct CarrierTransferInfo {
    pub carrier_id: String,
    pub user_count: u64,
    pub rewarded_bytes_transferred: u64,
    pub unrewarded_bytes_transferred: u64,
}

/// Per-carrier breakdown of demand-sampling usage. Sampling bytes are distinct
/// from the rewarded/unrewarded bytes above, not a subset of them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct SamplingCarrierTransferInfo {
    pub carrier_id: String,
    pub user_count: u64,
    pub bytes_transferred: u64,
}

/// One radio's usage over one epoch: a row of `hotspots.usage_stats`. What the
/// middleware produces and the output writes.
///
/// Serialized to Arrow by name, so field names are the table's columns. The
/// field set is what `glacon-rs` wrote; do not add to it without migrating the
/// table.
///
/// Every timestamp here came off the wire in **milliseconds**.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct UsageStats {
    /// Epoch-**milliseconds** encoded in the source file's name.
    pub file_ts: u64,
    /// Position of the report within its file, starting at 0.
    pub record_index: u64,
    /// When ingest received the report.
    pub received_timestamp: DateTime<FixedOffset>,
    pub hotspot_pubkey: String,
    /// Start of the usage epoch, and the table's partition key.
    pub epoch_start_timestamp: DateTime<FixedOffset>,
    pub epoch_end_timestamp: DateTime<FixedOffset>,
    /// Clock supplied by the reporting radio.
    pub timestamp: DateTime<FixedOffset>,
    pub user_count_total: u64,
    pub rewarded_bytes_transferred_total: u64,
    pub unrewarded_bytes_transferred_total: u64,
    pub sampling_user_count_total: u64,
    pub sampling_bytes_transferred_total: u64,
    pub carrier_transfer_info: Vec<CarrierTransferInfo>,
    pub sampling_carrier_transfer_info: Vec<SamplingCarrierTransferInfo>,
}

// ---------------------------------------------------------------- the route

/// Builds the route: the ingest bucket -> [`UsageStatsMiddleware`] -> the
/// table.
pub fn route(settings: &Settings) -> Result<UsageStatsRoute> {
    let mut builder = Route::builder(ROUTE, settings.route.clone());

    for (name, input) in &settings.inputs {
        builder = builder.input(name, FileStoreInput::new(UsageStatsInput, input.clone()));
    }

    let table = UsageStatsTable::from(&settings.table);

    builder
        .fresh_state(settings.fresh_state)
        .middleware(UsageStatsMiddleware)
        .output(OUTPUT, IcebergOutput::new(table, settings.output.clone()))
        .build()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `build()` does no I/O -- it validates that there is at least one input
    /// and one output and that every name is usable -- so the shipped
    /// configuration can be proved to produce a working route without any
    /// services.
    #[test]
    fn the_shipped_settings_build_a_route() {
        let template = concat!(env!("CARGO_MANIFEST_DIR"), "/pkg/settings-template.toml");
        let settings = crate::Settings::new(Some(template)).expect("template must load");
        let usage_stats = settings
            .usage_stats
            .expect("the template configures this route");

        route(&usage_stats).expect("the shipped settings must build a route");
    }

    /// The ledger is keyed on this string. Renaming it replays a whole
    /// backlog, so changing this test should be a deliberate act.
    #[test]
    fn the_input_name_is_pinned() {
        assert_eq!(INPUT, "ingest");
        assert!(
            INPUT
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_'),
            "{INPUT} is not a valid route component name"
        );
    }

    /// The table this route writes is addressed by two constants that are read
    /// apart nowhere else. `hotspots`, not `mobile`: production's
    /// `mobile.hotspots.usage_stats` is catalog, then namespace, then table.
    #[test]
    fn the_default_table_is_the_one_glacon_rs_writes() {
        assert_eq!(DEFAULT_NAMESPACE, "hotspots");
        assert_eq!(DEFAULT_TABLE_NAME, "usage_stats");
    }
}
