//! Test environment for the routes: a private Iceberg catalog, a private
//! bucket, and private spool and state directories per test.

use chrono::{DateTime, Duration, Utc};
use file_store::{aws_local::AwsLocal, BucketSettings};
use glacon_helium::{
    task_manager::ManagedTask, FileStoreInputSettings, FreshState, IcebergOutputSettings,
    RouteSettings,
};
use helium_iceberg::IcebergTestHarness;
use helium_proto::services::chain_rewardable_entities::{
    HeliumPubKey, MobileHotspotChangeReportV1, MobileHotspotChangeReqV1, MobileHotspotChangeV1,
    MobileHotspotDeviceType, MobileHotspotMetadata, SolanaPubKey,
};
use helium_proto::services::poc_mobile::{
    CarrierIdV2, EnabledCarriersInfoReportV1, EnabledCarriersInfoReqV1,
    RadioUsageCarrierDataTransferInfoV2, RadioUsageSamplingCarrierDataTransferInfoV1,
    RadioUsageStatsIngestReportV2, RadioUsageStatsReqV2,
};
use icicle::data::{enabled_carriers, mobile_hotspot_history, usage_stats};
use std::collections::BTreeMap;
use trino_rust_client::Trino;

/// Region and credentials `AwsLocal` uses for its buckets.
const S3_REGION: &str = "us-east-1";
const S3_ACCESS_KEY: &str = "admin";
const S3_SECRET_KEY: &str = "adminsecret";

/// Polaris answers 500 when several catalogs are created at once.
const CATALOG_ATTEMPTS: u32 = 5;

pub struct Harness {
    pub iceberg: IcebergTestHarness,
    bucket: AwsLocal,
    spool_root: tempfile::TempDir,
    state_root: tempfile::TempDir,
}

impl Harness {
    pub async fn new() -> anyhow::Result<Self> {
        let mut attempt = 0;
        let iceberg = loop {
            attempt += 1;
            match IcebergTestHarness::new().await {
                Ok(iceberg) => break iceberg,
                Err(err) if attempt < CATALOG_ATTEMPTS => {
                    tracing::warn!(attempt, %err, "creating test catalog failed, retrying");
                    tokio::time::sleep(humantime::parse_duration("250ms")? * attempt).await;
                }
                Err(err) => return Err(err.into()),
            }
        };

        let bucket = AwsLocal::new().await;
        bucket.create_bucket().await?;

        Ok(Self {
            iceberg,
            bucket,
            spool_root: tempfile::tempdir()?,
            state_root: tempfile::tempdir()?,
        })
    }

    /// Upload one gzipped, length-delimited
    /// `mobile_hotspot_change_report.<epoch_ms>.gz` file.
    pub async fn put_file(
        &self,
        timestamp: DateTime<Utc>,
        reports: Vec<MobileHotspotChangeReportV1>,
    ) -> anyhow::Result<String> {
        Ok(self
            .bucket
            .put_protos_at_time(mobile_hotspot_history::FILE_PREFIX, reports, timestamp)
            .await?)
    }

    /// The route's settings as deployed -- the `chain` input from the epoch,
    /// the default `chain.mobile_hotspot_history` table -- pointed at this
    /// test's bucket, catalog and directories. The input polls every 100ms
    /// and stops after 2s without new files, so the route ends on its own.
    pub fn settings(&self) -> anyhow::Result<mobile_hotspot_history::Settings> {
        let input = FileStoreInputSettings {
            bucket: BucketSettings {
                bucket: self.bucket.bucket().to_string(),
                settings: file_store::Settings {
                    region: Some(S3_REGION.to_string()),
                    endpoint: Some(self.bucket.endpoint().to_string()),
                    access_key_id: Some(S3_ACCESS_KEY.to_string()),
                    secret_access_key: Some(S3_SECRET_KEY.to_string()),
                },
            },
            start_after: DateTime::UNIX_EPOCH,
            poll_duration: Some(humantime::parse_duration("100ms")?),
            offset: None,
            idle_timeout: Some(humantime::parse_duration("2s")?),
        };

        Ok(mobile_hotspot_history::Settings {
            // Stable for the life of the harness, so the route can be
            // restarted on it.
            route: RouteSettings::new(self.state_root.path().join(mobile_hotspot_history::ROUTE)),
            inputs: BTreeMap::from([(mobile_hotspot_history::INPUT.to_string(), input)]),
            table: Default::default(),
            output: IcebergOutputSettings {
                catalog: self.iceberg.as_settings(),
                spool_dir: self.spool_root.path().to_path_buf(),
                max_batch_rows: 10_000,
                batch_timeout: humantime::parse_duration("1s")?,
            },
            fresh_state: FreshState::Refuse,
        })
    }

    /// Run the real route, as `icicle server` builds it, until its input idles
    /// out.
    pub async fn run_route(&self) -> anyhow::Result<()> {
        run(mobile_hotspot_history::route(&self.settings()?)?).await
    }

    /// Delete the bucket: `AwsLocal` cannot clean up on drop.
    pub async fn cleanup(self) -> anyhow::Result<()> {
        self.bucket.cleanup().await?;
        Ok(())
    }
}

/// Run a route until its inputs idle out, with a hard timeout.
async fn run(task: impl ManagedTask + 'static) -> anyhow::Result<()> {
    let (_trigger, shutdown) = triggered::trigger();
    tokio::time::timeout(
        humantime::parse_duration("2 minutes")?,
        Box::new(task).start_task(shutdown),
    )
    .await??;
    Ok(())
}

// ---------------------------------------------------------------- fixtures

pub fn minutes_ago(minutes: i64) -> DateTime<Utc> {
    Utc::now() - Duration::minutes(minutes)
}

/// A report for the hotspot whose key bytes are all `key_byte`, asserted at
/// `asserted_hex` (empty for an unasserted hotspot).
pub fn report(key_byte: u8, asserted_hex: &str, at: DateTime<Utc>) -> MobileHotspotChangeReportV1 {
    MobileHotspotChangeReportV1 {
        received_timestamp_ms: at.timestamp_millis() as u64,
        report: Some(MobileHotspotChangeReqV1 {
            change: Some(MobileHotspotChangeV1 {
                block: 42,
                timestamp_seconds: at.timestamp() as u64,
                pub_key: Some(HeliumPubKey {
                    value: vec![key_byte; 33],
                }),
                asset: Some(SolanaPubKey {
                    value: vec![key_byte; 32],
                }),
                metadata: Some(MobileHotspotMetadata {
                    serial_number: format!("SN-{key_byte}"),
                    device_type: MobileHotspotDeviceType::WifiIndoor as i32,
                    asserted_hex: asserted_hex.to_string(),
                    azimuth: 180,
                }),
            }),
            signer: "test-signer".to_string(),
            signature: vec![],
        }),
    }
}

// ---------------------------------------------------------------- reading

/// One row of the table, the columns the tests assert on.
#[derive(Debug, serde::Deserialize, serde::Serialize, Trino)]
pub struct HistoryRow {
    pub file_ts: i64,
    pub record_index: i64,
    pub received_ms: i64,
    pub block: i64,
    pub timestamp_s: i64,
    pub pub_key: String,
    pub animal_name: Option<String>,
    pub asset: String,
    pub serial_number: Option<String>,
    pub device_type: String,
    pub asserted_hex: Option<String>,
    pub asserted_lat: Option<f64>,
    pub asserted_lon: Option<f64>,
    pub azimuth: Option<i32>,
    pub signer: String,
}

pub fn table() -> String {
    format!(
        "{}.{}",
        mobile_hotspot_history::DEFAULT_NAMESPACE,
        mobile_hotspot_history::DEFAULT_TABLE_NAME
    )
}

/// Every row, in the order it was written.
pub async fn rows(h: &Harness) -> anyhow::Result<Vec<HistoryRow>> {
    Ok(h.iceberg
        .trino()
        .get_all::<HistoryRow>(format!(
            // Milliseconds, exactly: `CAST(to_unixtime(..) AS BIGINT)` goes
            // through a double and rounds a sub-second timestamp.
            "SELECT file_ts, record_index, \
                    date_diff('millisecond', from_unixtime(0), received_timestamp) AS received_ms, \
                    block, \
                    date_diff('second', from_unixtime(0), timestamp) AS timestamp_s, \
                    pub_key, animal_name, asset, serial_number, device_type, asserted_hex, \
                    asserted_lat, asserted_lon, azimuth, signer \
             FROM {} ORDER BY file_ts, record_index",
            table()
        ))
        .await?
        .into_vec())
}

// ------------------------------------------------- the two glacon-rs ports
//
// Both read the same mobile ingest bucket, each matching its own file prefix,
// and each keeps its own ledger and spool: the same shape as the deployment.

impl Harness {
    /// One input, over this test's bucket, named as the route deploys it.
    fn ingest_input(&self) -> anyhow::Result<FileStoreInputSettings> {
        Ok(FileStoreInputSettings {
            bucket: BucketSettings {
                bucket: self.bucket.bucket().to_string(),
                settings: file_store::Settings {
                    region: Some(S3_REGION.to_string()),
                    endpoint: Some(self.bucket.endpoint().to_string()),
                    access_key_id: Some(S3_ACCESS_KEY.to_string()),
                    secret_access_key: Some(S3_SECRET_KEY.to_string()),
                },
            },
            start_after: DateTime::UNIX_EPOCH,
            poll_duration: Some(humantime::parse_duration("100ms")?),
            offset: None,
            idle_timeout: Some(humantime::parse_duration("2s")?),
        })
    }

    /// A spool directory of this route's own. Routes never share one: rows
    /// live there between a durable write and the Iceberg commit.
    fn spool_dir(&self, route: &str) -> anyhow::Result<std::path::PathBuf> {
        let dir = self.spool_root.path().join(route);
        std::fs::create_dir_all(&dir)?;
        Ok(dir)
    }

    /// Upload one gzipped, length-delimited
    /// `radio_usage_stats_ingest_report_v2.<epoch_ms>.gz` file.
    pub async fn put_usage_stats_file(
        &self,
        timestamp: DateTime<Utc>,
        reports: Vec<RadioUsageStatsIngestReportV2>,
    ) -> anyhow::Result<String> {
        Ok(self
            .bucket
            .put_protos_at_time(usage_stats::FILE_PREFIX, reports, timestamp)
            .await?)
    }

    /// Upload one gzipped, length-delimited
    /// `enabled_carriers_report.<epoch_ms>.gz` file.
    pub async fn put_enabled_carriers_file(
        &self,
        timestamp: DateTime<Utc>,
        reports: Vec<EnabledCarriersInfoReportV1>,
    ) -> anyhow::Result<String> {
        Ok(self
            .bucket
            .put_protos_at_time(enabled_carriers::FILE_PREFIX, reports, timestamp)
            .await?)
    }

    /// The usage-stats route's settings as deployed -- the `ingest` input from
    /// the epoch, the default `hotspots.usage_stats` table -- pointed at this
    /// test's bucket, catalog and directories.
    pub fn usage_stats_settings(&self) -> anyhow::Result<usage_stats::Settings> {
        Ok(usage_stats::Settings {
            route: RouteSettings::new(self.state_root.path().join(usage_stats::ROUTE)),
            inputs: BTreeMap::from([(usage_stats::INPUT.to_string(), self.ingest_input()?)]),
            table: Default::default(),
            output: IcebergOutputSettings {
                catalog: self.iceberg.as_settings(),
                spool_dir: self.spool_dir(usage_stats::ROUTE)?,
                max_batch_rows: 10_000,
                batch_timeout: humantime::parse_duration("1s")?,
            },
            fresh_state: FreshState::Refuse,
        })
    }

    /// The enabled-carriers route's settings as deployed. `table` is left at
    /// its default on purpose: that is what pins the namespace to `hotspots`
    /// rather than letting a test namespace hide a wrong one.
    pub fn enabled_carriers_settings(&self) -> anyhow::Result<enabled_carriers::Settings> {
        Ok(enabled_carriers::Settings {
            route: RouteSettings::new(self.state_root.path().join(enabled_carriers::ROUTE)),
            inputs: BTreeMap::from([(enabled_carriers::INPUT.to_string(), self.ingest_input()?)]),
            table: Default::default(),
            output: IcebergOutputSettings {
                catalog: self.iceberg.as_settings(),
                spool_dir: self.spool_dir(enabled_carriers::ROUTE)?,
                max_batch_rows: 10_000,
                batch_timeout: humantime::parse_duration("1s")?,
            },
            fresh_state: FreshState::Refuse,
        })
    }

    /// Run the real usage-stats route, as `icicle server` builds it.
    pub async fn run_usage_stats(&self) -> anyhow::Result<()> {
        run(usage_stats::route(&self.usage_stats_settings()?)?).await
    }

    /// Run the real enabled-carriers route, as `icicle server` builds it.
    pub async fn run_enabled_carriers(&self) -> anyhow::Result<()> {
        run(enabled_carriers::route(&self.enabled_carriers_settings()?)?).await
    }
}

/// A usage-stats report for the hotspot whose key bytes are all `key_byte`,
/// with one carrier in each breakdown.
pub fn usage_stats_report(key_byte: u8, at: DateTime<Utc>) -> RadioUsageStatsIngestReportV2 {
    RadioUsageStatsIngestReportV2 {
        received_timestamp_ms: at.timestamp_millis() as u64,
        report: Some(RadioUsageStatsReqV2 {
            hotspot_pubkey: vec![key_byte; 33],
            epoch_start_timestamp_ms: at.timestamp_millis() as u64,
            epoch_end_timestamp_ms: (at + Duration::hours(24)).timestamp_millis() as u64,
            timestamp_ms: (at + Duration::hours(24)).timestamp_millis() as u64,
            carrier_pubkey: vec![key_byte; 33],
            signature: vec![],
            user_count_total: 12,
            rewarded_bytes_transferred_total: 3_000,
            unrewarded_bytes_transferred_total: 400,
            sampling_user_count_total: 5,
            sampling_bytes_transferred_total: 600,
            carrier_transfer_info: vec![RadioUsageCarrierDataTransferInfoV2 {
                carrier_id: CarrierIdV2::Carrier0 as i32,
                user_count: 7,
                rewarded_bytes_transferred: 2_000,
                unrewarded_bytes_transferred: 300,
            }],
            sampling_carrier_transfer_info: vec![RadioUsageSamplingCarrierDataTransferInfoV1 {
                carrier_id: CarrierIdV2::Carrier2 as i32,
                user_count: 5,
                bytes_transferred: 600,
            }],
        }),
    }
}

/// An enabled-carriers report for the hotspot whose key bytes are all
/// `key_byte`, signed by the key whose bytes are all `key_byte + 1`.
pub fn enabled_carriers_report(
    key_byte: u8,
    enabled: &[CarrierIdV2],
    sampling: &[CarrierIdV2],
    firmware_version: &str,
    at: DateTime<Utc>,
) -> EnabledCarriersInfoReportV1 {
    EnabledCarriersInfoReportV1 {
        received_timestamp_ms: at.timestamp_millis() as u64,
        report: Some(EnabledCarriersInfoReqV1 {
            hotspot_pubkey: vec![key_byte; 33],
            enabled_carriers: enabled.iter().map(|c| *c as i32).collect(),
            sampling_enabled_carriers: sampling.iter().map(|c| *c as i32).collect(),
            firmware_version: firmware_version.to_string(),
            timestamp_ms: at.timestamp_millis() as u64,
            signer_pubkey: vec![key_byte + 1; 33],
            signature: vec![],
        }),
    }
}

/// The base58 string the tables hold for the key whose bytes are all
/// `key_byte`.
pub fn pubkey(key_byte: u8) -> String {
    helium_crypto::PublicKeyBinary::from(vec![key_byte; 33]).to_string()
}

/// One row of `hotspots.usage_stats`. The two nested lists come back joined
/// into strings: what matters here is that they survived the write, in order.
#[derive(Debug, serde::Deserialize, serde::Serialize, Trino)]
pub struct UsageStatsRow {
    pub file_ts: i64,
    pub record_index: i64,
    pub received_ms: i64,
    pub hotspot_pubkey: String,
    pub epoch_start_ms: i64,
    pub epoch_end_ms: i64,
    pub timestamp_ms: i64,
    pub user_count_total: i64,
    pub rewarded_bytes_transferred_total: i64,
    pub unrewarded_bytes_transferred_total: i64,
    pub sampling_user_count_total: i64,
    pub sampling_bytes_transferred_total: i64,
    pub carrier_ids: String,
    pub carrier_rewarded_bytes: String,
    pub sampling_carrier_ids: String,
    pub sampling_bytes: String,
}

pub async fn usage_stats_rows(h: &Harness) -> anyhow::Result<Vec<UsageStatsRow>> {
    Ok(h.iceberg
        .trino()
        .get_all::<UsageStatsRow>(format!(
            "SELECT file_ts, record_index, \
                    date_diff('millisecond', from_unixtime(0), received_timestamp) AS received_ms, \
                    hotspot_pubkey, \
                    date_diff('millisecond', from_unixtime(0), epoch_start_timestamp) AS epoch_start_ms, \
                    date_diff('millisecond', from_unixtime(0), epoch_end_timestamp) AS epoch_end_ms, \
                    date_diff('millisecond', from_unixtime(0), timestamp) AS timestamp_ms, \
                    user_count_total, rewarded_bytes_transferred_total, \
                    unrewarded_bytes_transferred_total, sampling_user_count_total, \
                    sampling_bytes_transferred_total, \
                    array_join(transform(carrier_transfer_info, x -> x.carrier_id), ',') AS carrier_ids, \
                    array_join(transform(carrier_transfer_info, \
                        x -> CAST(x.rewarded_bytes_transferred AS varchar)), ',') AS carrier_rewarded_bytes, \
                    array_join(transform(sampling_carrier_transfer_info, x -> x.carrier_id), ',') \
                        AS sampling_carrier_ids, \
                    array_join(transform(sampling_carrier_transfer_info, \
                        x -> CAST(x.bytes_transferred AS varchar)), ',') AS sampling_bytes \
             FROM {}.{} ORDER BY file_ts, record_index",
            usage_stats::DEFAULT_NAMESPACE,
            usage_stats::DEFAULT_TABLE_NAME
        ))
        .await?
        .into_vec())
}

/// One row of `hotspots.enabled_carriers_history`, the two array columns
/// joined into strings so an empty list and an absent one stay distinct.
#[derive(Debug, serde::Deserialize, serde::Serialize, Trino)]
pub struct EnabledCarriersRow {
    pub file_ts: i64,
    pub record_index: i64,
    pub received_ms: i64,
    pub hotspot_pubkey: String,
    pub enabled_carriers: Option<String>,
    pub sampling_enabled_carriers: Option<String>,
    pub firmware_version: Option<String>,
    pub timestamp_ms: i64,
    pub signer: String,
}

pub async fn enabled_carriers_rows(h: &Harness) -> anyhow::Result<Vec<EnabledCarriersRow>> {
    Ok(h.iceberg
        .trino()
        .get_all::<EnabledCarriersRow>(format!(
            "SELECT file_ts, record_index, \
                    date_diff('millisecond', from_unixtime(0), received_timestamp) AS received_ms, \
                    hotspot_pubkey, \
                    array_join(enabled_carriers, ',') AS enabled_carriers, \
                    array_join(sampling_enabled_carriers, ',') AS sampling_enabled_carriers, \
                    firmware_version, \
                    date_diff('millisecond', from_unixtime(0), timestamp) AS timestamp_ms, \
                    signer \
             FROM {}.{} ORDER BY file_ts, record_index",
            enabled_carriers::DEFAULT_NAMESPACE,
            enabled_carriers::DEFAULT_TABLE_NAME
        ))
        .await?
        .into_vec())
}

/// The columns of a table as Trino reports them, in order: the check that the
/// definition the route creates is the one the live table has.
pub async fn columns(
    h: &Harness,
    schema: &str,
    table: &str,
) -> anyhow::Result<Vec<(String, String)>> {
    #[derive(Debug, serde::Deserialize, serde::Serialize, Trino)]
    struct Column {
        column_name: String,
        data_type: String,
    }

    Ok(h.iceberg
        .trino()
        .get_all::<Column>(format!(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_schema = '{schema}' AND table_name = '{table}' \
             ORDER BY ordinal_position"
        ))
        .await?
        .into_vec()
        .into_iter()
        .map(|c| (c.column_name, c.data_type))
        .collect())
}
