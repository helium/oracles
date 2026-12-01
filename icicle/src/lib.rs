//! `icicle` routes protobuf files from the ingest buckets into Iceberg, using
//! the `glacon` route runtime.
//!
//! Three routes, each optional and independent, so a process runs whichever
//! its settings name:
//!
//! - `mobile_hotspot_history`: every `mobile_hotspot_change_report` the ingest
//!   service writes becomes one row of `chain.mobile_hotspot_history`, with
//!   the asserted H3 cell's center added as `asserted_lat` and `asserted_lon`.
//! - `usage_stats`: `radio_usage_stats_ingest_report_v2` files become rows of
//!   `hotspots.usage_stats`, a port of the `glacon-rs` data type.
//! - `enabled_carriers`: `enabled_carriers_report` files become rows of the
//!   live `hotspots.enabled_carriers_history`, likewise a port.
//!
//! See the crate README for the data flow.

extern crate tls_init;

pub mod cli;
pub mod data;
pub mod metrics;
pub mod settings;

pub use cli::Cli;
pub use settings::Settings;

#[cfg(test)]
tls_init::include_tls_tests!();
