use anyhow::Context;
use chrono::{DateTime, Utc};
use config::{Config, ConfigError, Environment, File};
use helium_crypto::PublicKeyBinary;
use humantime_serde::re::humantime;
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, path::Path, str::FromStr, time::Duration};

use crate::{multiplier, routing::RoutingKeys};

#[derive(Debug, Deserialize, Serialize)]
pub struct Settings {
    /// RUST_LOG compatible settings string. Default to
    /// "mobile_verifier=debug,poc_store=info"
    #[serde(default = "default_log")]
    pub log: String,
    #[serde(default)]
    pub custom_tracing: custom_tracing::Settings,
    /// Burn period in hours. (Default is 1 hour)
    #[serde(with = "humantime_serde", default = "default_burn_period")]
    pub burn_period: Duration,
    /// Minimum burn period when error. (Default is 15 minutes)
    #[serde(with = "humantime_serde", default = "default_min_burn_period")]
    pub min_burn_period: Duration,
    pub database: db_store::Settings,
    #[serde(default)]
    pub metrics: poc_metrics::Settings,
    pub ingest_bucket: file_store::BucketSettings,
    #[serde(default)]
    pub enable_solana_integration: bool,
    pub solana: Option<solana::burn::Settings>,
    /// Authorized mobile router keys. A data transfer report whose routing key
    /// is not in this list is rejected as `InvalidRoutingKey`.
    /// Comma separated list of b58 keys
    #[serde(default)]
    routing_keys: String,
    /// Trino settings.
    /// Fetch gateway identities from trino instead of mobile-config.
    pub trino: trino_client::Settings,
    /// How often the full snapshot of known gateways is refreshed from Trino.
    #[serde(with = "humantime_serde", default = "default_gateway_refresh_interval")]
    pub gateway_refresh_interval: Duration,
    #[serde(default = "default_start_after")]
    pub start_after: DateTime<Utc>,
    #[serde(with = "humantime_serde", default = "default_purger_interval")]
    pub purger_interval: Duration,
    #[serde(with = "humantime_serde", default = "default_purger_max_age")]
    pub purger_max_age: Duration,
    /// While waiting to learn whether a burn landed, how many RPC errors in a
    /// row to tolerate before leaving it for the next burn to settle.
    #[serde(default = "default_txn_confirmation_retry_attempts")]
    pub txn_confirmation_retry_attempts: usize,
    /// While waiting to learn whether a burn landed, how long to wait between
    /// checks. The wait ends once the burn's blockhash expires.
    #[serde(
        with = "humantime_serde",
        default = "default_txn_confirmation_check_interval"
    )]
    pub txn_confirmation_check_interval: Duration,
    /// The first ingest file timestamp from which every session is in the
    /// Postgres `sessions` table and every burn is in the burn event log. Set
    /// it an hour after the first deploy that logs burns, and again after any
    /// rollback past that deploy. Burns are worked out from the event log, so
    /// until it is set nothing is burned. Startup refuses a floor that a binary
    /// from before session keys ran after; see [`crate::floor`].
    #[serde(default)]
    pub burn_events_floor: Option<DateTime<Utc>>,
    /// Where the burn reads what is left to burn and which burns are
    /// unresolved. Both stores are written either way, so this can be flipped
    /// back and forth.
    #[serde(default)]
    pub burn_source: crate::burner::BurnSource,

    /// HIP-150 data transfer multiplier tickets.
    pub multiplier: multiplier::MultiplierSettings,

    pub iceberg_settings: helium_iceberg::Settings,
}

fn default_purger_interval() -> Duration {
    humantime::parse_duration("1 hour").unwrap()
}

fn default_purger_max_age() -> Duration {
    humantime::parse_duration("24 hours").unwrap()
}

fn default_txn_confirmation_check_interval() -> Duration {
    humantime::parse_duration("1 min").unwrap()
}

fn default_txn_confirmation_retry_attempts() -> usize {
    5
}

fn default_start_after() -> DateTime<Utc> {
    DateTime::UNIX_EPOCH
}

fn default_gateway_refresh_interval() -> Duration {
    humantime::parse_duration("1 hour").unwrap()
}

fn default_log() -> String {
    "mobile_packet_verifier=debug,poc_store=info".to_string()
}

fn default_burn_period() -> Duration {
    humantime::parse_duration("1 hour").unwrap()
}

fn default_min_burn_period() -> Duration {
    humantime::parse_duration("15 minutes").unwrap()
}

impl Settings {
    /// Load Settings from a given path. Settings are loaded from a given
    /// optional path and can be overridden with environment variables.
    ///
    /// Environment overrides have the same name as the entries in the settings
    /// file in uppercase and prefixed with "VERIFY_". For example
    /// "VERIFY_DATABASE_URL" will override the data base url.
    pub fn new(path: Option<impl AsRef<Path>>) -> Result<Self, ConfigError> {
        let mut builder = Config::builder();

        if let Some(file) = path {
            // Add optional settings file
            builder = builder
                .add_source(File::with_name(&file.as_ref().to_string_lossy()).required(false));
        }
        // Add in settings from the environment (with a prefix of VERIFY)
        // Eg.. `INJECT_DEBUG=1 ./target/app` would set the `debug` key
        builder
            .add_source(
                Environment::with_prefix("MPV")
                    .separator("__")
                    .try_parsing(true),
            )
            .build()
            .and_then(|config| config.try_deserialize())
    }

    /// Keys authorized to issue HIP-150 multiplier tickets.
    ///
    /// May be empty, unlike [`Self::routing_keys`]: the release ships before any
    /// ticket can be issued. An empty set rejects every ticket, and
    /// `multiplier::create_managed_task` warns about it at startup.
    pub fn ticket_signers(&self) -> anyhow::Result<multiplier::TicketSigners> {
        let mut keys = HashSet::new();
        for key in self.multiplier.authorized_keys.split(',') {
            let key = key.trim();
            if key.is_empty() {
                continue;
            }
            let key = PublicKeyBinary::from_str(key)
                .with_context(|| format!("settings parsing ticket signer: {key}"))?;
            keys.insert(key);
        }

        Ok(multiplier::TicketSigners::from_iter(keys))
    }

    pub fn routing_keys(&self) -> anyhow::Result<RoutingKeys> {
        if self.routing_keys.is_empty() {
            anyhow::bail!("No routing keys provided in settings")
        }

        let mut keys = HashSet::new();
        for key in self.routing_keys.split(',') {
            let key = PublicKeyBinary::from_str(key)
                .with_context(|| format!("settings parsing routing key: {key}"))?;
            keys.insert(key);
        }

        Ok(RoutingKeys::from_iter(keys))
    }
}
