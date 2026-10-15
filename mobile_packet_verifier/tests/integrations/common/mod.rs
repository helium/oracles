use std::{
    sync::atomic::{AtomicI64, Ordering},
    time::Duration,
};

use chrono::{DateTime, Utc};
use file_store_oracles::{
    mobile::data_transfer_multiplier::{
        DataTransferMultiplierTicket, DataTransferMultiplierTicketReport,
        VerifiedDataTransferMultiplierTicketReport, VerifiedDataTransferMultiplierTicketStatus,
    },
    mobile_session::{DataTransferEvent, DataTransferSessionIngestReport, DataTransferSessionReq},
};
use helium_crypto::PublicKeyBinary;
use helium_iceberg::IcebergTestHarness;
use helium_proto::services::poc_mobile::{CarrierIdV2, DataTransferRadioAccessTechnology};
use mobile_packet_verifier::{
    burner::{BurnWriters, Burner},
    gateway::GatewayResolver,
    iceberg::{self, IcebergDataTransferSession, IcebergMultiplierTicket},
    pending_burns::DataTransferSession,
    rollup,
};
use rust_decimal::Decimal;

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

/// Reads the burn from the harness's Iceberg tables.
pub async fn iceberg_reader(
    harness: &IcebergTestHarness,
) -> anyhow::Result<rollup::IcebergBurnReader> {
    Ok(rollup::IcebergBurnReader::new(
        trino_client::Client::from_client(harness.owned_trino().await?),
        harness.iceberg_catalog().clone(),
    ))
}

/// A burner over the harness's tables that burns every session it can see:
/// its floor is the epoch.
pub async fn burner<S>(
    harness: &IcebergTestHarness,
    solana: S,
    failed_retry_attempts: usize,
    failed_check_interval: Duration,
) -> anyhow::Result<Burner<S>> {
    Ok(Burner::new(
        solana,
        failed_retry_attempts,
        failed_check_interval,
        burn_writers(harness).await?,
        iceberg_reader(harness).await?,
    )
    .with_floor(Some(DateTime::UNIX_EPOCH)))
}

/// Every row still left to burn, with its multiplier, across payers.
pub async fn burnable(harness: &IcebergTestHarness) -> anyhow::Result<Vec<DataTransferSession>> {
    Ok(iceberg_reader(harness)
        .await?
        .rollup(DateTime::UNIX_EPOCH)
        .await?
        .into_iter()
        .flat_map(|burn| burn.rows)
        .collect())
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

/// A write id for one ingest file. Each must differ, or the Iceberg writer
/// skips the write as already done.
pub fn file_write_id(file_ts: DateTime<Utc>) -> String {
    format!("file-{}", file_ts.timestamp_millis())
}

/// Ingest one file of valid sessions straight into `data_transfer.sessions`.
/// Each entry is `(payer, hotspot, rewardable_bytes)`.
pub async fn seed_sessions(
    harness: &IcebergTestHarness,
    entries: &[(&PublicKeyBinary, &PublicKeyBinary, u64)],
) -> anyhow::Result<DateTime<Utc>> {
    let file_ts = next_file_ts();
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
        rows.push(IcebergDataTransferSession::new(
            file_ts,
            record_index as u64,
            report,
        ));
    }

    harness
        .get_table_writer::<IcebergDataTransferSession>(iceberg::session::TABLE_NAME)
        .await?
        .write_idempotent(&file_write_id(file_ts), rows)
        .await?;
    Ok(file_ts)
}

/// Rule on a ticket and record it in the history, as the multiplier ingestor
/// does. It is received now, so a later call is received later.
pub async fn issue_ticket(
    harness: &IcebergTestHarness,
    hotspot: &PublicKeyBinary,
    multiplier: Option<Decimal>,
    signed: DateTime<Utc>,
    status: VerifiedDataTransferMultiplierTicketStatus,
) -> anyhow::Result<()> {
    let received = next_file_ts();
    let verified = VerifiedDataTransferMultiplierTicketReport {
        verified_timestamp: received,
        report: DataTransferMultiplierTicketReport {
            received_timestamp: received,
            report: DataTransferMultiplierTicket {
                hotspot_pubkey: hotspot.clone(),
                multiplier,
                timestamp: signed,
                message: "test ticket".to_string(),
                signer_pubkey: PublicKeyBinary::from(vec![200]),
                signature: vec![],
            },
        },
        status,
    };

    harness
        .get_table_writer::<IcebergMultiplierTicket>(iceberg::multiplier_ticket_history::TABLE_NAME)
        .await?
        .write(vec![IcebergMultiplierTicket::from(&verified)])
        .await?;
    Ok(())
}

/// Grant `hotspot` a multiplier taking effect at `effective`.
pub async fn grant_multiplier(
    harness: &IcebergTestHarness,
    hotspot: &PublicKeyBinary,
    multiplier: Decimal,
    effective: DateTime<Utc>,
) -> anyhow::Result<()> {
    issue_ticket(
        harness,
        hotspot,
        Some(multiplier),
        effective,
        VerifiedDataTransferMultiplierTicketStatus::Valid,
    )
    .await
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
