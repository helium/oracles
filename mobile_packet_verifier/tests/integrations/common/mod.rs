use std::{
    sync::atomic::{AtomicI64, Ordering},
    time::Duration,
};

use chrono::{DateTime, Utc};
use file_store_oracles::mobile_session::{
    DataTransferEvent, DataTransferSessionIngestReport, DataTransferSessionReq,
};
use helium_crypto::PublicKeyBinary;
use helium_iceberg::IcebergTestHarness;
use helium_proto::services::poc_mobile::{CarrierIdV2, DataTransferRadioAccessTechnology};
use mobile_packet_verifier::{
    burner::{BurnWriters, Burner},
    gateway::GatewayResolver,
    iceberg::{self, IcebergDataTransferSession},
    pending_burns::{self, DataTransferSession},
    sessions,
};
use sqlx::PgPool;

pub mod bans;
pub mod hotspot_inventory;

pub async fn setup_iceberg() -> anyhow::Result<IcebergTestHarness> {
    let harness = IcebergTestHarness::new_with_tables([
        iceberg::session::table_definition()?,
        iceberg::invalid_session::table_definition()?,
        iceberg::burned_session::table_definition()?,
        iceberg::burn_event::table_definition()?,
        iceberg::multiplier_ticket_history::table_definition()?,
        hotspot_inventory::table_definition()?,
        helium_iceberg_oracles::hotspots::ban::table_definition()?,
    ])
    .await?;

    Ok(harness)
}

/// The Iceberg writers a burner records burns with.
pub async fn burn_writers(harness: &IcebergTestHarness) -> anyhow::Result<BurnWriters> {
    Ok(BurnWriters {
        burned_sessions: harness
            .get_table_writer(iceberg::burned_session::TABLE_NAME)
            .await?,
        burn_events: harness
            .get_table_writer(iceberg::burn_event::TABLE_NAME)
            .await?,
    })
}

/// A burner that burns every session it can see: its floor is the epoch.
pub fn burner<S>(
    solana: S,
    failed_retry_attempts: usize,
    failed_check_interval: Duration,
    writers: BurnWriters,
) -> Burner<S> {
    Burner::new(
        solana,
        failed_retry_attempts,
        failed_check_interval,
        writers,
    )
    .with_floor(Some(DateTime::UNIX_EPOCH))
}

/// A new ingest file timestamp, at the millisecond precision file names carry.
/// Every call returns a later one than the last, as real files never share one.
pub fn next_file_ts() -> DateTime<Utc> {
    static LAST: AtomicI64 = AtomicI64::new(0);
    let now = Utc::now().timestamp_millis();
    let ms = LAST
        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |last| {
            Some(now.max(last + 1))
        })
        .map(|last| now.max(last + 1))
        .expect("always updates");
    DateTime::from_timestamp_millis(ms).expect("valid timestamp")
}

/// Ingest one file of valid sessions the way the daemon does: the legacy
/// per-hotspot rows, and one row each in the Postgres copy of
/// `data_transfer.sessions`. Each entry is `(payer, hotspot, rewardable_bytes)`.
pub async fn seed_sessions(
    pool: &PgPool,
    entries: &[(&PublicKeyBinary, &PublicKeyBinary, u64)],
) -> anyhow::Result<DateTime<Utc>> {
    let file_ts = next_file_ts();
    let (legacy, rows) = session_rows(entries, file_ts);

    let mut txn = pool.begin().await?;
    pending_burns::save_data_transfer_sessions(&mut txn, &legacy).await?;
    sessions::save(&mut txn, &rows).await?;
    txn.commit().await?;
    Ok(file_ts)
}

/// [`seed_sessions`], and write the same rows to Iceberg's
/// `data_transfer.sessions`, as ingest does.
pub async fn seed_sessions_everywhere(
    pool: &PgPool,
    harness: &IcebergTestHarness,
    entries: &[(&PublicKeyBinary, &PublicKeyBinary, u64)],
) -> anyhow::Result<DateTime<Utc>> {
    let file_ts = next_file_ts();
    let (legacy, rows) = session_rows(entries, file_ts);

    let writer = harness
        .get_table_writer::<IcebergDataTransferSession>(iceberg::session::TABLE_NAME)
        .await?;
    writer
        .write_idempotent(&format!("file-{file_ts}"), rows.clone())
        .await?;

    let mut txn = pool.begin().await?;
    pending_burns::save_data_transfer_sessions(&mut txn, &legacy).await?;
    sessions::save(&mut txn, &rows).await?;
    txn.commit().await?;
    Ok(file_ts)
}

fn session_rows(
    entries: &[(&PublicKeyBinary, &PublicKeyBinary, u64)],
    file_ts: DateTime<Utc>,
) -> (Vec<DataTransferSession>, Vec<IcebergDataTransferSession>) {
    let mut legacy = vec![];
    let mut rows = vec![];
    for (record_index, (payer, hotspot, rewardable_bytes)) in entries.iter().enumerate() {
        let report = DataTransferSessionIngestReport {
            received_timestamp: file_ts,
            report: DataTransferSessionReq {
                data_transfer_usage: DataTransferEvent {
                    pub_key: (*hotspot).clone(),
                    upload_bytes: rewardable_bytes / 2,
                    download_bytes: rewardable_bytes / 2,
                    radio_access_technology: DataTransferRadioAccessTechnology::Wlan,
                    event_id: format!("event-{file_ts}-{record_index}"),
                    payer: (*payer).clone(),
                    timestamp: file_ts,
                    signature: vec![],
                },
                rewardable_bytes: *rewardable_bytes,
                pub_key: (*hotspot).clone(),
                signature: vec![],
                carrier_id: CarrierIdV2::Carrier9,
                sampling: false,
            },
        };
        legacy.push(DataTransferSession::from_req(&report.report, file_ts));
        rows.push(IcebergDataTransferSession::new(
            file_ts,
            record_index as u64,
            report,
        ));
    }
    (legacy, rows)
}

/// Build a real [`GatewayResolver`] backed by the harness's Trino, pointed at
/// the per-test `chain.mobile_hotspot_inventory` table. Seed the gateways that
/// should be considered known with [`hotspot_inventory::seed`] first.
pub async fn gateway_resolver(harness: &IcebergTestHarness) -> anyhow::Result<GatewayResolver> {
    let trino = trino_client::Client::from_client(harness.owned_trino().await?);
    // Tests exercise the startup snapshot + fallback only; they never build a
    // refresher, so no background refresh fires during a test.
    Ok(GatewayResolver::new_with_inventory_table(
        trino,
        hotspot_inventory::RESOLVER_TABLE,
        Duration::from_secs(3600),
    )
    .await)
}
