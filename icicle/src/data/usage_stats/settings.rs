//! Settings of the usage-stats route: its bucket, its ledger, its table. The
//! process-wide settings live in [`crate::settings`], which holds this as one
//! optional section.

use super::{UsageStatsTable, DEFAULT_NAMESPACE, DEFAULT_TABLE_NAME};
use glacon_helium::{FileStoreInputSettings, FreshState, IcebergOutputSettings, RouteSettings};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, time::Duration};

/// `file_store`'s own default when an input does not set `offset`.
const DEFAULT_POLLER_OFFSET: Duration = Duration::from_secs(10 * 60);

#[derive(Debug, Deserialize, Serialize)]
pub struct Settings {
    /// `state_dir` (the ledger) and `processed_retention`. `state_dir` MUST be
    /// on a durable volume, and MUST NOT be shared with another route: the
    /// ledger is per route, and two routes writing one directory corrupt each
    /// other's record of what was delivered.
    pub route: RouteSettings,

    /// One entry per bucket, keyed by input name: in practice one, named
    /// [`super::INPUT`]. In environment form:
    /// `ICICLE__USAGE_STATS__INPUTS__INGEST__BUCKET__BUCKET=...`.
    pub inputs: BTreeMap<String, FileStoreInputSettings>,

    /// The table written to. Defaults to `hotspots.usage_stats`.
    #[serde(default)]
    pub table: TableSettings,

    /// The catalog, the spool directory and the commit batching. `spool_dir`
    /// MUST also be on a durable volume -- rows live there between a durable
    /// write and the Iceberg commit -- but unlike `state_dir` it MAY be
    /// shared with another route: each output spools to
    /// `<spool_dir>/<route>/<output>`.
    pub output: IcebergOutputSettings,

    /// What to do when the ledger is empty but the table already holds rows.
    #[serde(default)]
    pub fresh_state: FreshState,
}

/// Which table the route writes to; the configured half of
/// [`UsageStatsTable`].
#[derive(Debug, Deserialize, Serialize)]
pub struct TableSettings {
    #[serde(default = "default_namespace")]
    pub namespace: String,
    #[serde(default = "default_name")]
    pub name: String,
}

impl Default for TableSettings {
    fn default() -> Self {
        Self {
            namespace: default_namespace(),
            name: default_name(),
        }
    }
}

/// Settings in, output out. The pair of fields is only ever read together, and
/// reading them apart is how a namespace and a table name drift onto two
/// different destinations.
impl From<&TableSettings> for UsageStatsTable {
    fn from(settings: &TableSettings) -> Self {
        Self::new(&settings.namespace, &settings.name)
    }
}

fn default_namespace() -> String {
    DEFAULT_NAMESPACE.to_string()
}

fn default_name() -> String {
    DEFAULT_TABLE_NAME.to_string()
}

impl Settings {
    /// Catches the misconfigurations that are silent at runtime and expensive
    /// afterwards.
    pub fn validate(&self) -> anyhow::Result<()> {
        if self.inputs.is_empty() {
            anyhow::bail!("usage_stats: no inputs configured, the route needs at least one bucket");
        }

        // A done batch that is forgotten and then listed again is delivered
        // again. `processed_retention` must outlive every poller's lookback.
        for (name, input) in &self.inputs {
            let offset = input.offset.unwrap_or(DEFAULT_POLLER_OFFSET);
            if self.route.processed_retention <= offset {
                anyhow::bail!(
                    "usage_stats input {name}: processed_retention ({:?}) must be greater than \
                     the poller offset ({offset:?}), or re-listed files are delivered twice",
                    self.route.processed_retention,
                );
            }
        }

        Ok(())
    }
}
