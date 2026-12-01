//! The enabled-carriers route: `enabled_carriers_report` files from the mobile
//! ingest bucket become rows of `hotspots.enabled_carriers_history`.
//!
//! ```text
//! FileStoreInput ──EnabledCarriersReport──▶ EnabledCarriersMiddleware ──EnabledCarriers──▶ IcebergOutput
//!  (input.rs)                                (middleware.rs)                                (output.rs)
//! ```
//!
//! - [`input::EnabledCarriersInput`] makes no decisions: each message is
//!   handed on untouched, with its file time and position.
//! - [`middleware::EnabledCarriersMiddleware`] makes all of them: it rejects a
//!   report it can't use and converts the rest field for field as `glacon-rs`
//!   did for this table. There is no filtering and no dedup --
//!   `glacon-rs`'s `EnabledCarriersInfo` implements neither `should_ingest`
//!   nor `dedup_column` -- so every report that converts is written.
//! - [`output::EnabledCarriersTable`] writes one row per accepted report.
//!
//! This table is LIVE: `glacon-rs-enabled-carriers-info` writes it today, and
//! glacon's `create_table_if_not_exists` does not migrate an existing schema.
//! The definition in `output.rs` must keep matching the production DDL, which
//! the repo mirrors in `dbt/scripts/external_sources.sql`.
//!
//! Polling, batching, the ledger, replay and supervision all belong to glacon.

pub mod input;
pub mod middleware;
pub mod output;
pub mod settings;

pub use input::EnabledCarriersInput;
pub use middleware::{EnabledCarriersMiddleware, Rejected};
pub use output::EnabledCarriersTable;
pub use settings::Settings;

use chrono::{DateTime, FixedOffset};
use glacon_helium::{FileStoreInput, IcebergOutput, Result, Route};
use helium_proto::services::poc_mobile::EnabledCarriersInfoReportV1;
use serde::Serialize;

/// Name of the route. Appears in every metric and names the ledger's
/// directory, so it is as good as a schema version: do not change it.
pub const ROUTE: &str = "enabled_carriers";

/// Name of the single Iceberg output.
pub const OUTPUT: &str = "enabled_carriers";

/// Prefix of the files the mobile ingest service writes, without the trailing
/// dot. Note that it is not the route's name.
pub const FILE_PREFIX: &str = "enabled_carriers_report";

/// The input name this service is deployed with. It is the ledger's primary
/// key: renaming it orphans the ledger's rows and replays the whole bucket
/// from `start_after`. Pinned, and tested, for that reason.
pub const INPUT: &str = "ingest";

pub const DEFAULT_NAMESPACE: &str = "hotspots";
pub const DEFAULT_TABLE_NAME: &str = "enabled_carriers_history";

pub type EnabledCarriersRoute = Route<EnabledCarriersReport, EnabledCarriers, Rejected>;

// -------------------------------------------------------------- the records

/// One message of an `enabled_carriers_report` file, as read: the report
/// untouched, plus where it came from. What the input produces and the
/// middleware consumes.
#[derive(Clone, Debug, PartialEq)]
pub struct EnabledCarriersReport {
    /// Epoch-**milliseconds** encoded in the source file's name.
    pub file_ts: u64,
    /// Position of this message within its file, starting at 0.
    pub record_index: u64,
    pub report: EnabledCarriersInfoReportV1,
}

/// One carrier-enablement report: a row of `hotspots.enabled_carriers_history`.
/// What the middleware produces and the output writes.
///
/// Serialized to Arrow by name, so field names are the table's columns. The
/// field set and its order are what `glacon-rs` wrote into the live table; do
/// not add to it without migrating the table.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct EnabledCarriers {
    /// Epoch-**milliseconds** encoded in the source file's name.
    pub file_ts: u64,
    /// Position of the report within its file, starting at 0.
    pub record_index: u64,
    /// When ingest received the report. The table's partition key.
    pub received_timestamp: DateTime<FixedOffset>,
    pub hotspot_pubkey: String,
    /// Carriers enabled for data offload, by
    /// [`crate::data::carrier_id_v2_name`]. An empty list is not the same as
    /// an absent one, and the column keeps the difference.
    pub enabled_carriers: Vec<String>,
    /// Carriers in a demand-sampling window, same spelling.
    pub sampling_enabled_carriers: Vec<String>,
    /// Absent when the report carried an empty string.
    pub firmware_version: Option<String>,
    /// Clock supplied by the reporting device. Not the partition key.
    pub timestamp: DateTime<FixedOffset>,
    /// Key that signed the report.
    pub signer: String,
}

// ---------------------------------------------------------------- the route

/// Builds the route: the ingest bucket -> [`EnabledCarriersMiddleware`] -> the
/// table.
pub fn route(settings: &Settings) -> Result<EnabledCarriersRoute> {
    let mut builder = Route::builder(ROUTE, settings.route.clone());

    for (name, input) in &settings.inputs {
        builder = builder.input(
            name,
            FileStoreInput::new(EnabledCarriersInput, input.clone()),
        );
    }

    let table = EnabledCarriersTable::from(&settings.table);

    builder
        .fresh_state(settings.fresh_state)
        .middleware(EnabledCarriersMiddleware)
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
        let enabled_carriers = settings
            .enabled_carriers
            .expect("the template configures this route");

        route(&enabled_carriers).expect("the shipped settings must build a route");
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

    /// The live table is `mobile.hotspots.enabled_carriers_history`: catalog,
    /// then namespace, then table. `glacon-rs`'s source defaults the namespace
    /// to `mobile` and production overrides it, so writing `mobile` here would
    /// quietly create a second table instead of appending to the real one.
    #[test]
    fn the_default_table_is_the_live_one() {
        assert_eq!(DEFAULT_NAMESPACE, "hotspots");
        assert_eq!(DEFAULT_TABLE_NAME, "enabled_carriers_history");
    }
}
