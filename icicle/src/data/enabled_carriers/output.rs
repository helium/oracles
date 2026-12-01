//! The Iceberg table [`EnabledCarriers`] rows are written to.

use super::{EnabledCarriers, Rejected, DEFAULT_NAMESPACE, DEFAULT_TABLE_NAME};
use glacon_helium::{
    helium_iceberg::{
        self, iceberg::spec::PrimitiveType, FieldDefinition, PartitionDefinition,
        SortFieldDefinition, TableDefinition,
    },
    GlaconOutput,
};

/// The table the route writes to. Defaults to
/// `hotspots.enabled_carriers_history` in whichever catalog the output's
/// settings name -- `mobile` in production.
#[derive(Clone, Debug)]
pub struct EnabledCarriersTable {
    namespace: String,
    table_name: String,
}

impl EnabledCarriersTable {
    pub fn new(namespace: impl Into<String>, table_name: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            table_name: table_name.into(),
        }
    }
}

impl Default for EnabledCarriersTable {
    fn default() -> Self {
        Self::new(DEFAULT_NAMESPACE, DEFAULT_TABLE_NAME)
    }
}

impl GlaconOutput<EnabledCarriers, Rejected> for EnabledCarriersTable {
    type Row = EnabledCarriers;

    /// The columns of the LIVE `mobile.hotspots.enabled_carriers_history`,
    /// field for field, partition for partition and sort field for sort field.
    /// glacon calls `create_table_if_not_exists`, which is a no-op against the
    /// existing table and does not migrate it -- so this definition has to
    /// match what is already there, not merely be reasonable.
    ///
    /// The production DDL is mirrored in `dbt/scripts/external_sources.sql`;
    /// the integration test reads this schema back out of Trino and asserts
    /// the same nine columns and types.
    fn table(&self) -> helium_iceberg::Result<TableDefinition> {
        TableDefinition::builder(&self.namespace, &self.table_name)
            .with_fields([
                FieldDefinition::required_long("file_ts"),
                FieldDefinition::required_long("record_index"),
                FieldDefinition::required_timestamptz("received_timestamp"),
                FieldDefinition::required_string("hotspot_pubkey"),
                FieldDefinition::optional_list("enabled_carriers", PrimitiveType::String),
                FieldDefinition::optional_list("sampling_enabled_carriers", PrimitiveType::String),
                FieldDefinition::optional_string("firmware_version"),
                FieldDefinition::required_timestamptz("timestamp"),
                FieldDefinition::required_string("signer"),
            ])
            .with_partition(PartitionDefinition::day(
                "received_timestamp",
                "received_timestamp_day",
            ))
            .with_sort_fields([
                SortFieldDefinition::ascending("hotspot_pubkey"),
                SortFieldDefinition::ascending("received_timestamp"),
            ])
            .build()
    }

    /// One row per accepted report: this is a history table, one row per
    /// report, and picking the latest per hotspot is the consumer's job.
    /// Rejected reports write nothing (the default `to_error_rows`); glacon
    /// counts them in `glacon_middleware_errors_total`.
    fn to_rows(&self, record: &EnabledCarriers, rows: &mut Vec<EnabledCarriers>) {
        rows.push(record.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::enabled_carriers::settings::TableSettings;

    /// `TableDefinition` exposes no accessor for its fields, so the column
    /// list is asserted against the real table in the integration test, which
    /// reads the schema back out of Trino. Here we only prove the definition
    /// builds and is addressed where production writes.
    #[test]
    fn the_definition_builds_and_is_addressed_by_settings() {
        let live = EnabledCarriersTable::default().table().expect("valid");
        assert_eq!(live.namespace(), DEFAULT_NAMESPACE);
        assert_eq!(live.name(), DEFAULT_TABLE_NAME);

        let shadow = EnabledCarriersTable::from(&TableSettings {
            namespace: "other".to_string(),
            name: "enabled_carriers_shadow".to_string(),
        })
        .table()
        .expect("valid");
        assert_eq!(shadow.namespace(), "other");
        assert_eq!(shadow.name(), "enabled_carriers_shadow");
    }
}
