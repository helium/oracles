//! Process-wide configuration: an optional TOML file overlaid with `ICICLE__*`
//! environment variables.
//!
//! Only what is true of the whole process lives here. Everything about a data
//! type -- its bucket, its ledger, its table -- lives with that data type, in
//! `data::<type>::Settings`, and appears here as one optional section.
//!
//! Every route is optional and independent: omit a section and that route is
//! left out of this process, so one deployment can run all three and another
//! just one. A configuration naming no route at all is refused rather than
//! left to idle.

use crate::data::{enabled_carriers, mobile_hotspot_history, usage_stats};
use config::{Config, Environment, File};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::Path};

#[derive(Debug, Deserialize, Serialize)]
pub struct Settings {
    /// `RUST_LOG`-compatible log filter.
    #[serde(default = "default_log")]
    pub log: String,

    #[serde(default)]
    pub custom_tracing: custom_tracing::Settings,

    #[serde(default)]
    pub metrics: crate::metrics::Settings,

    /// The mobile hotspot history route. Omit the section to leave it out of
    /// this process.
    #[serde(default)]
    pub mobile_hotspot_history: Option<mobile_hotspot_history::Settings>,

    /// The usage-stats route. Omit the section to leave it out of this
    /// process.
    #[serde(default)]
    pub usage_stats: Option<usage_stats::Settings>,

    /// The enabled-carriers route. Omit the section to leave it out of this
    /// process.
    #[serde(default)]
    pub enabled_carriers: Option<enabled_carriers::Settings>,
}

fn default_log() -> String {
    "icicle=info".to_string()
}

impl Settings {
    pub fn new<P: AsRef<Path>>(path: Option<P>) -> anyhow::Result<Self> {
        let mut builder = Config::builder();

        if let Some(file) = path {
            builder = builder
                .add_source(File::with_name(&file.as_ref().to_string_lossy()).required(false));
        }

        let settings: Self = builder
            .add_source(Environment::with_prefix("ICICLE").separator("__"))
            .build()?
            .try_deserialize()?;

        settings.validate()?;
        Ok(settings)
    }

    /// Names of the routes this process is configured to run, in the order
    /// `cli::server` adds them.
    pub fn configured(&self) -> Vec<&'static str> {
        let mut names = Vec::new();
        if self.mobile_hotspot_history.is_some() {
            names.push(mobile_hotspot_history::ROUTE);
        }
        if self.usage_stats.is_some() {
            names.push(usage_stats::ROUTE);
        }
        if self.enabled_carriers.is_some() {
            names.push(enabled_carriers::ROUTE);
        }
        names
    }

    /// Each configured route's name and `state_dir`, in the order
    /// `cli::server` adds them.
    fn state_dirs(&self) -> Vec<(&'static str, &Path)> {
        let mut dirs: Vec<(&'static str, &Path)> = Vec::new();
        if let Some(s) = &self.mobile_hotspot_history {
            dirs.push((mobile_hotspot_history::ROUTE, &s.route.state_dir));
        }
        if let Some(s) = &self.usage_stats {
            dirs.push((usage_stats::ROUTE, &s.route.state_dir));
        }
        if let Some(s) = &self.enabled_carriers {
            dirs.push((enabled_carriers::ROUTE, &s.route.state_dir));
        }
        dirs
    }

    fn validate(&self) -> anyhow::Result<()> {
        if let Some(history) = &self.mobile_hotspot_history {
            history.validate()?;
        }
        if let Some(usage_stats) = &self.usage_stats {
            usage_stats.validate()?;
        }
        if let Some(enabled_carriers) = &self.enabled_carriers {
            enabled_carriers.validate()?;
        }

        if self.configured().is_empty() {
            anyhow::bail!("no data types configured: nothing to run");
        }

        // The ledger is `<state_dir>/state.db` with no route component in the
        // path, and its rows are keyed by INPUT NAME, not by route. Both new
        // routes name their input `ingest` and read the same bucket, so a
        // shared `state_dir` makes `resume_point("ingest")` the maximum
        // across both: each route then skips the files the other has already
        // read, and nothing fails while it happens.
        //
        // `spool_dir` is deliberately not checked: each output spools to
        // `<spool_dir>/<route>/<output>`, so sharing one is safe.
        //
        // Compared as written. These directories need not exist yet, so there
        // is nothing to canonicalize against.
        let mut seen: BTreeMap<&Path, &'static str> = BTreeMap::new();
        for (route, dir) in self.state_dirs() {
            if let Some(first) = seen.insert(dir, route) {
                anyhow::bail!(
                    "routes `{first}` and `{route}` both use state_dir {}: \
                     the ledger is one SQLite file per directory, keyed by \
                     input name, so sharing it loses files",
                    dir.display()
                );
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn write_settings(body: &str) -> tempfile::NamedTempFile {
        let mut f = tempfile::Builder::new()
            .suffix(".toml")
            .tempfile()
            .expect("temp file");
        f.write_all(body.as_bytes()).expect("write");
        f.flush().expect("flush");
        f
    }

    const HISTORY: &str = r#"
[mobile_hotspot_history.route]
state_dir = "/var/lib/icicle/mobile_hotspot_history/state"

[mobile_hotspot_history.output]
spool_dir = "/var/lib/icicle/mobile_hotspot_history/spool"

[mobile_hotspot_history.output.catalog]
catalog_uri = "http://polaris:8181/api/catalog"
catalog_name = "mobile"

[mobile_hotspot_history.inputs.chain]
start_after = "1970-01-01T00:00:00Z"
[mobile_hotspot_history.inputs.chain.bucket]
bucket = "ingest-chain"
"#;

    const USAGE_STATS: &str = r#"
[usage_stats.route]
state_dir = "/var/lib/icicle/usage_stats/state"

[usage_stats.output]
spool_dir = "/var/lib/icicle/usage_stats/spool"

[usage_stats.output.catalog]
catalog_uri = "http://polaris:8181/api/catalog"
catalog_name = "mobile"

[usage_stats.inputs.ingest]
start_after = "1970-01-01T00:00:00Z"
[usage_stats.inputs.ingest.bucket]
bucket = "ingest-mobile"
"#;

    const ENABLED_CARRIERS: &str = r#"
[enabled_carriers.route]
state_dir = "/var/lib/icicle/enabled_carriers/state"

[enabled_carriers.output]
spool_dir = "/var/lib/icicle/enabled_carriers/spool"

[enabled_carriers.output.catalog]
catalog_uri = "http://polaris:8181/api/catalog"
catalog_name = "mobile"

[enabled_carriers.inputs.ingest]
start_after = "1970-01-01T00:00:00Z"
[enabled_carriers.inputs.ingest.bucket]
bucket = "ingest-mobile"
"#;

    /// A process with no route configured has nothing to do, and should say so
    /// rather than idle.
    #[test]
    fn a_process_with_no_route_section_is_refused() {
        let f = write_settings("log = \"icicle=debug\"\n");
        let err = Settings::new(Some(f.path())).expect_err("must be refused");
        assert!(
            err.to_string().contains("no data types configured"),
            "unexpected error: {err}"
        );
    }

    /// The chain deployment's existing configuration names one section and
    /// must keep working untouched now that all three are optional.
    #[test]
    fn the_existing_chain_configuration_still_loads_alone() {
        let f = write_settings(HISTORY);
        let settings = Settings::new(Some(f.path())).expect("valid settings");

        assert_eq!(settings.configured(), [mobile_hotspot_history::ROUTE]);
        assert!(settings.usage_stats.is_none());
        assert!(settings.enabled_carriers.is_none());
    }

    /// All three in one file, each with its own everything: the shape one pod
    /// runs.
    #[test]
    fn all_three_routes_can_be_configured_at_once() {
        let f = write_settings(&format!("{HISTORY}{USAGE_STATS}{ENABLED_CARRIERS}"));
        let settings = Settings::new(Some(f.path())).expect("valid settings");

        assert_eq!(
            settings.configured(),
            [
                mobile_hotspot_history::ROUTE,
                usage_stats::ROUTE,
                enabled_carriers::ROUTE,
            ]
        );

        // Each route keeps its own ledger. `validate` enforces that -- see
        // `two_routes_sharing_a_state_dir_are_refused` -- so here we only
        // check the shipped fixture is the shape a deployment would copy.
        let dirs: Vec<_> = settings.state_dirs().into_iter().map(|(_, d)| d).collect();
        let unique: std::collections::BTreeSet<_> = dirs.iter().collect();
        assert_eq!(unique.len(), dirs.len(), "two routes share a state_dir");
    }

    /// Two routes in one `state_dir` share one `state.db`, whose rows are
    /// keyed by input name -- and both new routes name their input `ingest`.
    /// Each would then resume from the other's files and silently skip its
    /// own, so this has to fail at startup rather than at runtime.
    #[test]
    fn two_routes_sharing_a_state_dir_are_refused() {
        let shared = USAGE_STATS.replace(
            "/var/lib/icicle/usage_stats/state",
            "/var/lib/icicle/mobile_hotspot_history/state",
        );
        let f = write_settings(&format!("{HISTORY}{shared}"));

        let err = Settings::new(Some(f.path())).expect_err("must be refused");
        let msg = err.to_string();
        assert!(msg.contains("state_dir"), "unhelpful error: {msg}");
        assert!(msg.contains(mobile_hotspot_history::ROUTE), "{msg}");
        assert!(msg.contains(usage_stats::ROUTE), "{msg}");
    }

    /// Unlike the ledger, the spool IS safe to share: glacon spools each
    /// output to `<spool_dir>/<route>/<output>`. Refusing it would reject a
    /// configuration that works.
    #[test]
    fn two_routes_sharing_a_spool_dir_are_allowed() {
        let shared = USAGE_STATS.replace(
            "/var/lib/icicle/usage_stats/spool",
            "/var/lib/icicle/mobile_hotspot_history/spool",
        );
        let f = write_settings(&format!("{HISTORY}{shared}"));

        Settings::new(Some(f.path())).expect("a shared spool_dir is fine");
    }

    /// The tables each route defaults to. `usage_stats` and
    /// `enabled_carriers` both live in `hotspots`: production's
    /// `mobile.hotspots.<table>` is catalog, then namespace, then table.
    #[test]
    fn each_route_defaults_to_the_table_glacon_rs_writes() {
        let f = write_settings(&format!("{HISTORY}{USAGE_STATS}{ENABLED_CARRIERS}"));
        let settings = Settings::new(Some(f.path())).expect("valid settings");

        let history = settings.mobile_hotspot_history.as_ref().expect("history");
        assert_eq!(history.table.namespace, "chain");
        assert_eq!(history.table.name, "mobile_hotspot_history");

        let usage_stats = settings.usage_stats.as_ref().expect("usage_stats");
        assert_eq!(usage_stats.table.namespace, "hotspots");
        assert_eq!(usage_stats.table.name, "usage_stats");

        let enabled = settings
            .enabled_carriers
            .as_ref()
            .expect("enabled_carriers");
        assert_eq!(enabled.table.namespace, "hotspots");
        assert_eq!(enabled.table.name, "enabled_carriers_history");
    }

    /// A done batch forgotten and then listed again is delivered again, so
    /// this inversion must not reach the route.
    #[test]
    fn a_retention_shorter_than_the_poller_offset_is_refused() {
        let body = format!(
            "[mobile_hotspot_history.route]\nstate_dir = \"/tmp/s\"\nprocessed_retention = \"5m\"\n{}",
            HISTORY.replace(
                "[mobile_hotspot_history.route]\nstate_dir = \"/var/lib/icicle/mobile_hotspot_history/state\"\n",
                ""
            )
        );
        let f = write_settings(&body);
        let err = Settings::new(Some(f.path())).expect_err("must be refused");
        assert!(
            err.to_string().contains("processed_retention"),
            "unexpected error: {err}"
        );
    }

    /// Validation reaches every configured route, not just the first.
    #[test]
    fn a_later_routes_retention_inversion_is_also_refused() {
        let body = format!(
            "{HISTORY}{}",
            ENABLED_CARRIERS.replace(
                "[enabled_carriers.route]\nstate_dir = \"/var/lib/icicle/enabled_carriers/state\"\n",
                "[enabled_carriers.route]\nstate_dir = \"/tmp/ec\"\nprocessed_retention = \"5m\"\n",
            )
        );
        let f = write_settings(&body);
        let err = Settings::new(Some(f.path())).expect_err("must be refused");
        assert!(
            err.to_string().contains("enabled_carriers input"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn a_route_with_no_inputs_is_refused() {
        let body = format!(
            "{}\n[mobile_hotspot_history.inputs]\n",
            HISTORY
                .split("[mobile_hotspot_history.inputs.chain]")
                .next()
                .expect("prefix")
        );
        let f = write_settings(&body);
        let err = Settings::new(Some(f.path())).expect_err("must be refused");
        assert!(
            err.to_string().contains("no inputs"),
            "unexpected error: {err}"
        );
    }

    /// The settings are printed at startup: no secret may reach the log.
    #[test]
    fn printed_settings_leave_out_every_secret() {
        let body = HISTORY
            .replace(
                "catalog_name = \"mobile\"\n",
                "catalog_name = \"mobile\"\n\
                 [mobile_hotspot_history.output.catalog.auth]\n\
                 credential = \"id:CATALOG-SECRET\"\n\
                 token = \"TOKEN-SECRET\"\n\
                 [mobile_hotspot_history.output.catalog.s3]\n\
                 access_key_id = \"S3-KEY-ID\"\n\
                 secret_access_key = \"S3-SECRET\"\n",
            )
            .replace(
                "bucket = \"ingest-chain\"\n",
                "bucket = \"ingest-chain\"\n\
                 access_key_id = \"BUCKET-KEY-ID\"\n\
                 secret_access_key = \"BUCKET-SECRET\"\n",
            );
        let f = write_settings(&body);
        let settings = Settings::new(Some(f.path())).expect("settings must load");

        let history = settings.mobile_hotspot_history.as_ref().expect("history");
        assert_eq!(
            history.output.catalog.auth.credential.as_deref(),
            Some("id:CATALOG-SECRET"),
            "the secrets must be loaded for this test to mean anything"
        );
        assert_eq!(
            history.inputs["chain"]
                .bucket
                .settings
                .secret_access_key
                .as_deref(),
            Some("BUCKET-SECRET")
        );

        let printed = serde_json::to_string_pretty(&settings).expect("serialize");
        for secret in [
            "CATALOG-SECRET",
            "TOKEN-SECRET",
            "S3-KEY-ID",
            "S3-SECRET",
            "BUCKET-KEY-ID",
            "BUCKET-SECRET",
        ] {
            assert!(!printed.contains(secret), "{secret} leaked:\n{printed}");
        }
        assert!(printed.contains("ingest-chain"), "{printed}");
    }

    /// The template ships as documentation and as the starting point for a
    /// deployment, so it has to stay loadable as the settings evolve.
    #[test]
    fn the_shipped_settings_template_loads() {
        let template = concat!(env!("CARGO_MANIFEST_DIR"), "/pkg/settings-template.toml");
        let settings = Settings::new(Some(template)).expect("template must load");

        assert_eq!(
            settings.configured(),
            [
                mobile_hotspot_history::ROUTE,
                usage_stats::ROUTE,
                enabled_carriers::ROUTE,
            ]
        );

        let history = settings.mobile_hotspot_history.as_ref().expect("history");
        assert_eq!(
            history
                .inputs
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            [mobile_hotspot_history::INPUT]
        );
        assert_eq!(history.inputs["chain"].start_after.timestamp(), 0);
        assert_eq!(history.table.namespace, "chain");
        assert_eq!(history.table.name, "mobile_hotspot_history");
        assert_eq!(history.fresh_state, glacon_helium::FreshState::Refuse);

        for (name, inputs, fresh_state) in [
            (
                usage_stats::INPUT,
                settings
                    .usage_stats
                    .as_ref()
                    .expect("usage_stats")
                    .inputs
                    .keys()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
                settings
                    .usage_stats
                    .as_ref()
                    .expect("usage_stats")
                    .fresh_state,
            ),
            (
                enabled_carriers::INPUT,
                settings
                    .enabled_carriers
                    .as_ref()
                    .expect("enabled_carriers")
                    .inputs
                    .keys()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
                settings
                    .enabled_carriers
                    .as_ref()
                    .expect("enabled_carriers")
                    .fresh_state,
            ),
        ] {
            assert_eq!(inputs, [name]);
            assert_eq!(fresh_state, glacon_helium::FreshState::Refuse);
        }
    }
}
