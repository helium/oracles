//! The Iceberg table [`UsageStats`] rows are written to.

use super::{Rejected, UsageStats, DEFAULT_NAMESPACE, DEFAULT_TABLE_NAME};
use glacon_helium::{
    helium_iceberg::{
        self, FieldDefinition, FieldKind, PartitionDefinition, SortFieldDefinition, TableDefinition,
    },
    GlaconOutput,
};

/// The table the route writes to. Defaults to `hotspots.usage_stats` in
/// whichever catalog the output's settings name.
#[derive(Clone, Debug)]
pub struct UsageStatsTable {
    namespace: String,
    table_name: String,
}

impl UsageStatsTable {
    pub fn new(namespace: impl Into<String>, table_name: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            table_name: table_name.into(),
        }
    }
}

impl Default for UsageStatsTable {
    fn default() -> Self {
        Self::new(DEFAULT_NAMESPACE, DEFAULT_TABLE_NAME)
    }
}

impl GlaconOutput<UsageStats, Rejected> for UsageStatsTable {
    type Row = UsageStats;

    /// The columns `glacon-rs` creates for `hotspots.usage_stats`, field for
    /// field, partition for partition and sort field for sort field. glacon
    /// calls `create_table_if_not_exists`, so this only takes effect on a new
    /// catalog: changes to an existing table are not handled.
    ///
    /// Note the partition: `epoch_start_timestamp`, not the file's timestamp
    /// or the receipt time. A query that bounds only `file_ts` scans every
    /// partition.
    fn table(&self) -> helium_iceberg::Result<TableDefinition> {
        TableDefinition::builder(&self.namespace, &self.table_name)
            .with_fields([
                FieldDefinition::required_long("file_ts"),
                FieldDefinition::required_long("record_index"),
                FieldDefinition::required_timestamptz("received_timestamp"),
                FieldDefinition::required_string("hotspot_pubkey"),
                FieldDefinition::required_timestamptz("epoch_start_timestamp"),
                FieldDefinition::required_timestamptz("epoch_end_timestamp"),
                FieldDefinition::required_timestamptz("timestamp"),
                FieldDefinition::required_long("user_count_total"),
                FieldDefinition::required_long("rewarded_bytes_transferred_total"),
                FieldDefinition::required_long("unrewarded_bytes_transferred_total"),
                FieldDefinition::required_long("sampling_user_count_total"),
                FieldDefinition::required_long("sampling_bytes_transferred_total"),
                FieldDefinition::optional_list(
                    "carrier_transfer_info",
                    FieldKind::struct_type([
                        FieldDefinition::required_string("carrier_id"),
                        FieldDefinition::required_long("user_count"),
                        FieldDefinition::required_long("rewarded_bytes_transferred"),
                        FieldDefinition::required_long("unrewarded_bytes_transferred"),
                    ]),
                ),
                FieldDefinition::optional_list(
                    "sampling_carrier_transfer_info",
                    FieldKind::struct_type([
                        FieldDefinition::required_string("carrier_id"),
                        FieldDefinition::required_long("user_count"),
                        FieldDefinition::required_long("bytes_transferred"),
                    ]),
                ),
            ])
            .with_partition(PartitionDefinition::day(
                "epoch_start_timestamp",
                "epoch_start_timestamp_day",
            ))
            .with_sort_fields([
                SortFieldDefinition::ascending("hotspot_pubkey"),
                SortFieldDefinition::ascending("epoch_start_timestamp"),
            ])
            .build()
    }

    /// One row per accepted report: the table keeps everything that converted,
    /// with both carrier breakdowns left as nested lists rather than exploded
    /// into rows of their own. Rejected reports write nothing (the default
    /// `to_error_rows`); glacon counts them in
    /// `glacon_middleware_errors_total`.
    fn to_rows(&self, record: &UsageStats, rows: &mut Vec<UsageStats>) {
        rows.push(record.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::usage_stats::settings::TableSettings;

    /// `TableDefinition` exposes no accessor for its fields, so the column
    /// list is asserted against the real table in the integration test, which
    /// reads the schema back out of Trino. Here we only prove the definition
    /// builds and is addressed where production writes.
    #[test]
    fn the_definition_builds_and_is_addressed_by_settings() {
        let live = UsageStatsTable::default().table().expect("valid");
        assert_eq!(live.namespace(), DEFAULT_NAMESPACE);
        assert_eq!(live.name(), DEFAULT_TABLE_NAME);

        let shadow = UsageStatsTable::from(&TableSettings {
            namespace: "other".to_string(),
            name: "usage_stats_shadow".to_string(),
        })
        .table()
        .expect("valid");
        assert_eq!(shadow.namespace(), "other");
        assert_eq!(shadow.name(), "usage_stats_shadow");
    }
}
