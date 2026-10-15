use chrono::{DateTime, Duration, Utc};
use file_store_oracles::{
    mobile_ban::{
        BanAction, BanDetails, BanReason, BanReport, BanRequest, BanType,
        VerifiedBanIngestReportStatus, VerifiedBanReport,
    },
    mobile_session::{DataTransferEvent, DataTransferSessionIngestReport, DataTransferSessionReq},
};
use helium_crypto::PublicKeyBinary;
use helium_iceberg::IcebergTestHarness;
use helium_proto::services::poc_mobile::{
    CarrierIdV2, DataTransferRadioAccessTechnology, DataTransferSessionIngestReportV1,
};
use mobile_packet_verifier::{
    bytes_to_dc, daemon::handle_data_transfer_session_file, iceberg, pending_burns,
    routing::RoutingKeys,
};
use sqlx::PgPool;

use crate::common::{self, hotspot_inventory::MobileHotspotInventory};

#[sqlx::test]
async fn accumulate_no_reports(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let writer = harness
        .get_table_writer(iceberg::session::TABLE_NAME)
        .await?;
    let invalid_session_writer = harness
        .get_table_writer(iceberg::invalid_session::TABLE_NAME)
        .await?;

    run_accumulate_sessions(
        &pool,
        &harness,
        vec![],
        vec![],
        vec![],
        &writer,
        &invalid_session_writer,
    )
    .await?;

    assert_eq!(written_session_count(&harness).await?, 0);

    let pending = pending_burns::get_all(&pool).await?;
    assert!(pending.is_empty());

    Ok(())
}

#[sqlx::test]
async fn accumlate_reports_for_same_key(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let writer = harness
        .get_table_writer(iceberg::session::TABLE_NAME)
        .await?;
    let invalid_session_writer = harness
        .get_table_writer(iceberg::invalid_session::TABLE_NAME)
        .await?;

    let key = PublicKeyBinary::from(vec![1]);

    let reports = vec![
        DataTransferSessionIngestReport {
            received_timestamp: Utc::now(),
            report: DataTransferSessionReq {
                rewardable_bytes: 1_000,
                pub_key: key.clone(),
                signature: vec![],
                carrier_id: CarrierIdV2::Carrier9,
                sampling: false,
                data_transfer_usage: DataTransferEvent {
                    pub_key: key.clone(),
                    upload_bytes: 1,
                    download_bytes: 2,
                    radio_access_technology: DataTransferRadioAccessTechnology::Wlan,
                    event_id: "test".to_string(),
                    payer: vec![0].into(),
                    timestamp: Utc::now(),
                    signature: vec![],
                },
            },
        },
        DataTransferSessionIngestReport {
            received_timestamp: Utc::now(),
            report: DataTransferSessionReq {
                rewardable_bytes: 1_000,
                pub_key: key.clone(),
                signature: vec![],
                carrier_id: CarrierIdV2::Carrier9,
                sampling: false,
                data_transfer_usage: DataTransferEvent {
                    pub_key: key.clone(),
                    upload_bytes: 1,
                    download_bytes: 2,
                    radio_access_technology: DataTransferRadioAccessTechnology::Wlan,
                    event_id: "test".to_string(),
                    payer: vec![0].into(),
                    timestamp: Utc::now(),
                    signature: vec![],
                },
            },
        },
    ];

    run_accumulate_sessions(
        &pool,
        &harness,
        reports,
        vec![key.clone()],
        vec![key.clone()],
        &writer,
        &invalid_session_writer,
    )
    .await?;

    assert_eq!(written_session_count(&harness).await?, 2);

    let pending = pending_burns::get_all(&pool).await?;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].dc_to_burn()?, bytes_to_dc(2_000));

    Ok(())
}

#[sqlx::test]
async fn accumulate_writes_zero_data_event_as_verified_but_not_for_burning(
    pool: PgPool,
) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let writer = harness
        .get_table_writer(iceberg::session::TABLE_NAME)
        .await?;
    let invalid_session_writer = harness
        .get_table_writer(iceberg::invalid_session::TABLE_NAME)
        .await?;

    let key = PublicKeyBinary::from(vec![0]);

    let reports = vec![DataTransferSessionIngestReport {
        report: DataTransferSessionReq {
            data_transfer_usage: DataTransferEvent {
                pub_key: key.clone(),
                upload_bytes: 1,
                download_bytes: 2,
                radio_access_technology: DataTransferRadioAccessTechnology::Wlan,
                event_id: "test".to_string(),
                payer: vec![0].into(),
                timestamp: Utc::now(),
                signature: vec![],
            },
            rewardable_bytes: 0,
            pub_key: key.clone(),
            signature: vec![],
            carrier_id: CarrierIdV2::Carrier9,
            sampling: false,
        },
        received_timestamp: Utc::now(),
    }];

    run_accumulate_sessions(
        &pool,
        &harness,
        reports,
        vec![key.clone()],
        vec![key.clone()],
        &writer,
        &invalid_session_writer,
    )
    .await?;

    assert!(written_session_count(&harness).await? > 0);

    let pending = pending_burns::get_all(&pool).await?;
    assert!(pending.is_empty());

    Ok(())
}

#[sqlx::test]
async fn writes_valid_event_to_db(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let writer = harness
        .get_table_writer(iceberg::session::TABLE_NAME)
        .await?;
    let invalid_session_writer = harness
        .get_table_writer(iceberg::invalid_session::TABLE_NAME)
        .await?;

    let key = PublicKeyBinary::from(vec![0]);

    let reports = vec![DataTransferSessionIngestReport {
        received_timestamp: Utc::now(),
        report: DataTransferSessionReq {
            rewardable_bytes: 1_000,
            pub_key: key.clone(),
            signature: vec![],
            carrier_id: CarrierIdV2::Carrier9,
            sampling: false,
            data_transfer_usage: DataTransferEvent {
                pub_key: key.clone(),
                upload_bytes: 1_000,
                download_bytes: 1_000,
                radio_access_technology: DataTransferRadioAccessTechnology::Wlan,
                event_id: "test-event-id".to_string(),
                payer: PublicKeyBinary::from(vec![0]),
                timestamp: Utc::now(),
                signature: vec![],
            },
        },
    }];

    run_accumulate_sessions(
        &pool,
        &harness,
        reports,
        vec![key.clone()],
        vec![key.clone()],
        &writer,
        &invalid_session_writer,
    )
    .await?;

    assert!(written_session_count(&harness).await? > 0);

    let pending = pending_burns::get_all(&pool).await?;
    assert_eq!(pending.len(), 1);

    Ok(())
}

#[sqlx::test]
async fn ignores_cbrs_data_sessions(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let writer = harness
        .get_table_writer(iceberg::session::TABLE_NAME)
        .await?;
    let invalid_session_writer = harness
        .get_table_writer(iceberg::invalid_session::TABLE_NAME)
        .await?;

    let reports = vec![DataTransferSessionIngestReport {
        received_timestamp: Utc::now(),
        report: DataTransferSessionReq {
            rewardable_bytes: 1_000,
            pub_key: PublicKeyBinary::from(vec![0]),
            signature: vec![],
            carrier_id: CarrierIdV2::Carrier9,
            sampling: false,
            data_transfer_usage: DataTransferEvent {
                pub_key: PublicKeyBinary::from(vec![0]),
                upload_bytes: 1_000,
                download_bytes: 1_000,
                // NOTE: Eutran is CBRS
                radio_access_technology: DataTransferRadioAccessTechnology::Eutran,
                event_id: "test-event-id".to_string(),
                payer: PublicKeyBinary::from(vec![0]),
                timestamp: Utc::now(),
                signature: vec![],
            },
        },
    }];

    // CBRS reports are dropped before the gateway/routing checks run, so no
    // gateway needs to be seeded and no routing key allow-listed.
    run_accumulate_sessions(
        &pool,
        &harness,
        reports,
        vec![],
        vec![],
        &writer,
        &invalid_session_writer,
    )
    .await?;

    // record not written to file or db
    assert_eq!(written_session_count(&harness).await?, 0);

    let pending = pending_burns::get_all(&pool).await?;
    assert!(pending.is_empty());

    Ok(())
}

#[sqlx::test]
async fn ignores_invalid_gateway_keys(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let writer = harness
        .get_table_writer(iceberg::session::TABLE_NAME)
        .await?;
    let invalid_session_writer = harness
        .get_table_writer(iceberg::invalid_session::TABLE_NAME)
        .await?;

    let key = PublicKeyBinary::from(vec![0]);

    let reports = vec![DataTransferSessionIngestReport {
        received_timestamp: Utc::now(),
        report: DataTransferSessionReq {
            rewardable_bytes: 1_000,
            pub_key: key.clone(),
            signature: vec![],
            carrier_id: CarrierIdV2::Carrier9,
            sampling: false,
            data_transfer_usage: DataTransferEvent {
                pub_key: key.clone(),
                upload_bytes: 1_000,
                download_bytes: 1_000,
                radio_access_technology: DataTransferRadioAccessTechnology::Wlan,
                event_id: "test-event-id".to_string(),
                payer: PublicKeyBinary::from(vec![0]),
                timestamp: Utc::now(),
                signature: vec![],
            },
        },
    }];

    // Gateway is NOT seeded into the inventory -> InvalidGatewayKey. The routing
    // key is allow-listed so the gateway check is unambiguously the cause.
    run_accumulate_sessions(
        &pool,
        &harness,
        reports,
        vec![],
        vec![key.clone()],
        &writer,
        &invalid_session_writer,
    )
    .await?;

    // record written to file, but not db
    assert!(written_session_count(&harness).await? > 0);

    let pending = pending_burns::get_all(&pool).await?;
    assert!(pending.is_empty());

    Ok(())
}

#[sqlx::test]
async fn ignores_invalid_routing_keys(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let writer = harness
        .get_table_writer(iceberg::session::TABLE_NAME)
        .await?;
    let invalid_session_writer = harness
        .get_table_writer(iceberg::invalid_session::TABLE_NAME)
        .await?;

    let key = PublicKeyBinary::from(vec![0]);

    let reports = vec![DataTransferSessionIngestReport {
        received_timestamp: Utc::now(),
        report: DataTransferSessionReq {
            rewardable_bytes: 1_000,
            pub_key: key.clone(),
            signature: vec![],
            carrier_id: CarrierIdV2::Carrier9,
            sampling: false,
            data_transfer_usage: DataTransferEvent {
                pub_key: key.clone(),
                upload_bytes: 1_000,
                download_bytes: 1_000,
                radio_access_technology: DataTransferRadioAccessTechnology::Wlan,
                event_id: "test-event-id".to_string(),
                payer: PublicKeyBinary::from(vec![0]),
                timestamp: Utc::now(),
                signature: vec![],
            },
        },
    }];

    // Gateway is seeded (known) but the routing key is NOT allow-listed ->
    // InvalidRoutingKey.
    run_accumulate_sessions(
        &pool,
        &harness,
        reports,
        vec![key.clone()],
        vec![],
        &writer,
        &invalid_session_writer,
    )
    .await?;

    // record written to file, but not db
    assert!(written_session_count(&harness).await? > 0);

    let pending = pending_burns::get_all(&pool).await?;
    assert!(pending.is_empty());

    Ok(())
}

#[sqlx::test]
async fn ban_type_all_sessions_are_valid_with_zero_rewardable_bytes(
    pool: PgPool,
) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let writer = harness
        .get_table_writer(iceberg::session::TABLE_NAME)
        .await?;
    let invalid_session_writer = harness
        .get_table_writer(iceberg::invalid_session::TABLE_NAME)
        .await?;

    let key = PublicKeyBinary::from(vec![1]);

    let reports = vec![DataTransferSessionIngestReport {
        received_timestamp: Utc::now(),
        report: DataTransferSessionReq {
            rewardable_bytes: 1_000,
            pub_key: key.clone(),
            signature: vec![],
            carrier_id: CarrierIdV2::Carrier9,
            sampling: false,
            data_transfer_usage: DataTransferEvent {
                pub_key: key.clone(),
                upload_bytes: 1_000,
                download_bytes: 1_000,
                radio_access_technology: DataTransferRadioAccessTechnology::Wlan,
                event_id: "test-event-id".to_string(),
                payer: PublicKeyBinary::from(vec![0]),
                timestamp: Utc::now(),
                signature: vec![],
            },
        },
    }];

    // Ban radio
    ban_hotspot(&harness, key.clone(), BanType::All).await?;

    run_accumulate_sessions(
        &pool,
        &harness,
        reports,
        vec![key.clone()],
        vec![key.clone()],
        &writer,
        &invalid_session_writer,
    )
    .await?;

    assert_banned_session_written_with_zero_rewardable_bytes(&pool, &harness).await
}

#[sqlx::test]
async fn ban_type_data_sessions_are_valid_with_zero_rewardable_bytes(
    pool: PgPool,
) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let writer = harness
        .get_table_writer(iceberg::session::TABLE_NAME)
        .await?;
    let invalid_session_writer = harness
        .get_table_writer(iceberg::invalid_session::TABLE_NAME)
        .await?;

    let key = PublicKeyBinary::from(vec![1]);

    let reports = vec![DataTransferSessionIngestReport {
        received_timestamp: Utc::now(),
        report: DataTransferSessionReq {
            rewardable_bytes: 1_000,
            pub_key: key.clone(),
            signature: vec![],
            carrier_id: CarrierIdV2::Carrier9,
            sampling: false,
            data_transfer_usage: DataTransferEvent {
                pub_key: key.clone(),
                upload_bytes: 1_000,
                download_bytes: 1_000,
                radio_access_technology: DataTransferRadioAccessTechnology::Wlan,
                event_id: "test-event-id".to_string(),
                payer: PublicKeyBinary::from(vec![0]),
                timestamp: Utc::now(),
                signature: vec![],
            },
        },
    }];

    // Ban radio
    ban_hotspot(&harness, key.clone(), BanType::Data).await?;

    run_accumulate_sessions(
        &pool,
        &harness,
        reports,
        vec![key.clone()],
        vec![key.clone()],
        &writer,
        &invalid_session_writer,
    )
    .await?;

    assert_banned_session_written_with_zero_rewardable_bytes(&pool, &harness).await
}

#[sqlx::test]
async fn banned_sessions_still_fail_other_validity_checks(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let writer = harness
        .get_table_writer(iceberg::session::TABLE_NAME)
        .await?;
    let invalid_session_writer = harness
        .get_table_writer(iceberg::invalid_session::TABLE_NAME)
        .await?;

    let key = PublicKeyBinary::from(vec![1]);

    ban_hotspot(&harness, key.clone(), BanType::All).await?;

    // Gateway is not known, so the session is rejected regardless of the ban
    run_accumulate_sessions(
        &pool,
        &harness,
        vec![make_report(&key)],
        vec![],
        vec![key.clone()],
        &writer,
        &invalid_session_writer,
    )
    .await?;

    let trino = harness.trino();
    assert!(iceberg::session::get_all(trino).await?.is_empty());
    let invalids = iceberg::invalid_session::get_all(trino).await?;
    assert_eq!(invalids.len(), 1);
    assert_eq!(invalids[0].reason, "invalid_gateway_key");

    Ok(())
}

#[sqlx::test]
async fn allows_ban_type_poc_keys(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let writer = harness
        .get_table_writer(iceberg::session::TABLE_NAME)
        .await?;
    let invalid_session_writer = harness
        .get_table_writer(iceberg::invalid_session::TABLE_NAME)
        .await?;

    let key = PublicKeyBinary::from(vec![1]);

    let reports = vec![DataTransferSessionIngestReport {
        received_timestamp: Utc::now(),
        report: DataTransferSessionReq {
            rewardable_bytes: 1_000,
            pub_key: key.clone(),
            signature: vec![],
            carrier_id: CarrierIdV2::Carrier9,
            sampling: false,
            data_transfer_usage: DataTransferEvent {
                pub_key: key.clone(),
                upload_bytes: 1_000,
                download_bytes: 1_000,
                radio_access_technology: DataTransferRadioAccessTechnology::Wlan,
                event_id: "test-event-id".to_string(),
                payer: PublicKeyBinary::from(vec![0]),
                timestamp: Utc::now(),
                signature: vec![],
            },
        },
    }];

    // Ban radio
    ban_hotspot(&harness, key.clone(), BanType::Poc).await?;

    // A POC ban doesn't block data transfer, so the gateway/routing must be
    // valid for the session to be burned.
    run_accumulate_sessions(
        &pool,
        &harness,
        reports,
        vec![key.clone()],
        vec![key.clone()],
        &writer,
        &invalid_session_writer,
    )
    .await?;

    // record written to file and db
    assert!(written_session_count(&harness).await? > 0);

    let pending = pending_burns::get_all(&pool).await?;
    assert!(!pending.is_empty());
    Ok(())
}

#[sqlx::test]
async fn allows_expired_ban_type_data_transfer_keys(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let writer = harness
        .get_table_writer(iceberg::session::TABLE_NAME)
        .await?;
    let invalid_session_writer = harness
        .get_table_writer(iceberg::invalid_session::TABLE_NAME)
        .await?;

    let key = PublicKeyBinary::from(vec![1]);

    let reports = vec![DataTransferSessionIngestReport {
        received_timestamp: Utc::now(),
        report: DataTransferSessionReq {
            rewardable_bytes: 1_000,
            pub_key: key.clone(),
            signature: vec![],
            carrier_id: CarrierIdV2::Carrier9,
            sampling: false,
            data_transfer_usage: DataTransferEvent {
                pub_key: key.clone(),
                upload_bytes: 1_000,
                download_bytes: 1_000,
                radio_access_technology: DataTransferRadioAccessTechnology::Wlan,
                event_id: "test-event-id".to_string(),
                payer: PublicKeyBinary::from(vec![0]),
                timestamp: Utc::now(),
                signature: vec![],
            },
        },
    }];

    // Ban radio with expiration in the past
    common::bans::record(
        &harness,
        [VerifiedBanReport {
            verified_timestamp: Utc::now(),
            status: VerifiedBanIngestReportStatus::Valid,
            report: BanReport {
                received_timestamp: Utc::now(),
                report: BanRequest {
                    hotspot_pubkey: key.clone(),
                    timestamp: Utc::now(),
                    ban_pubkey: PublicKeyBinary::from(vec![0]),
                    signature: vec![],
                    ban_action: BanAction::Ban(BanDetails {
                        hotspot_serial: "serial".to_string(),
                        message: "notes".to_string(),
                        reason: BanReason::LocationGaming,
                        ban_type: BanType::Data,
                        expiration_timestamp: Some(Utc::now() - Duration::hours(6)),
                    }),
                },
            },
        }],
    )
    .await?;

    run_accumulate_sessions(
        &pool,
        &harness,
        reports,
        vec![key.clone()],
        vec![key.clone()],
        &writer,
        &invalid_session_writer,
    )
    .await?;

    // record written to file and db
    assert!(written_session_count(&harness).await? > 0);

    let pending = pending_burns::get_all(&pool).await?;
    assert!(!pending.is_empty());

    Ok(())
}

#[sqlx::test]
async fn rejected_sessions_go_to_the_invalid_table_with_a_reason(
    pool: PgPool,
) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let session_writer = harness
        .get_table_writer(iceberg::session::TABLE_NAME)
        .await?;
    let invalid_session_writer = harness
        .get_table_writer(iceberg::invalid_session::TABLE_NAME)
        .await?;

    let valid_gateway = PublicKeyBinary::from(vec![1]);
    let invalid_gateway = PublicKeyBinary::from(vec![2]);

    let reports = vec![make_report(&valid_gateway), make_report(&invalid_gateway)];

    // Only `valid_gateway` is seeded into the inventory (and allow-listed as a
    // routing key); the other gateway is unknown and gets rejected.
    common::hotspot_inventory::seed(
        &harness,
        vec![MobileHotspotInventory::known(
            &valid_gateway,
            Utc::now() - Duration::hours(1),
        )],
    )
    .await?;
    let resolver = common::gateway_resolver(&harness).await?;
    let routing_keys: RoutingKeys = [valid_gateway.clone()].into_iter().collect();

    let mut txn = pool.begin().await?;
    let banned_radios = common::bans::resolver(&harness)
        .await?
        .banned_radios(Utc::now())
        .await?;

    handle_data_transfer_session_file(
        &mut txn,
        &session_writer,
        &invalid_session_writer,
        "test_write_id",
        banned_radios,
        &resolver,
        &routing_keys,
        Utc::now(),
        futures::stream::iter(reports.into_iter().map(Into::into)),
    )
    .await?;
    txn.commit().await?;

    let trino = harness.trino();

    // The valid session went to the sessions table only.
    let valids = iceberg::session::get_all(trino).await?;
    assert_eq!(valids.len(), 1);

    // The rejected session went to invalid_sessions, tagged with its status.
    let invalids = iceberg::invalid_session::get_all(trino).await?;
    assert_eq!(invalids.len(), 1);
    assert_eq!(invalids[0].reason, "invalid_gateway_key");
    assert_eq!(
        invalids[0].data_transfer_event_pub_key,
        invalid_gateway.to_string()
    );

    Ok(())
}

/// `record_index` is the record's position in the file, counting records that
/// fail to decode, so it matches what glacon would number the same file.
#[sqlx::test]
async fn record_index_counts_records_that_fail_to_decode(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let session_writer = harness
        .get_table_writer(iceberg::session::TABLE_NAME)
        .await?;
    let invalid_session_writer = harness
        .get_table_writer(iceberg::invalid_session::TABLE_NAME)
        .await?;

    let gateway_one = PublicKeyBinary::from(vec![1]);
    let gateway_two = PublicKeyBinary::from(vec![2]);

    // An unknown carrier fails the conversion from the proto.
    let mut undecodable: DataTransferSessionIngestReportV1 = make_report(&gateway_one).into();
    undecodable
        .report
        .as_mut()
        .expect("report is set")
        .carrier_id_v2 = 9_999;

    let reports: Vec<DataTransferSessionIngestReportV1> = vec![
        make_report(&gateway_one).into(),
        undecodable,
        make_report(&gateway_two).into(),
    ];

    common::hotspot_inventory::seed(
        &harness,
        vec![
            MobileHotspotInventory::known(&gateway_one, Utc::now() - Duration::hours(1)),
            MobileHotspotInventory::known(&gateway_two, Utc::now() - Duration::hours(1)),
        ],
    )
    .await?;
    let resolver = common::gateway_resolver(&harness).await?;
    let routing_keys: RoutingKeys = [gateway_one.clone(), gateway_two.clone()]
        .into_iter()
        .collect();

    let mut txn = pool.begin().await?;
    let banned_radios = common::bans::resolver(&harness)
        .await?
        .banned_radios(Utc::now())
        .await?;
    let file_ts = Utc::now();

    handle_data_transfer_session_file(
        &mut txn,
        &session_writer,
        &invalid_session_writer,
        "test_write_id",
        banned_radios,
        &resolver,
        &routing_keys,
        file_ts,
        futures::stream::iter(reports),
    )
    .await?;
    txn.commit().await?;

    let trino = harness.trino();

    let mut valids = iceberg::session::get_all(trino).await?;
    valids.sort_by_key(|session| session.record_index);
    let positions: Vec<_> = valids
        .iter()
        .map(|session| {
            (
                session.record_index,
                session.data_transfer_event_pub_key.clone(),
            )
        })
        .collect();
    assert_eq!(
        positions,
        vec![(0, gateway_one.to_string()), (2, gateway_two.to_string())],
        "the undecodable record keeps index 1"
    );
    assert!(valids
        .iter()
        .all(|session| session.file_ts == file_ts.timestamp_millis() as u64));

    let invalids = iceberg::invalid_session::get_all(trino).await?;
    assert!(invalids.is_empty(), "an undecodable record is not written");

    Ok(())
}

/// Ingest writes the Postgres copy of `data_transfer.sessions` with exactly the
/// rows it writes to Iceberg, and saving a file again adds nothing.
#[sqlx::test]
async fn postgres_sessions_match_iceberg_sessions(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let session_writer = harness
        .get_table_writer(iceberg::session::TABLE_NAME)
        .await?;
    let invalid_session_writer = harness
        .get_table_writer(iceberg::invalid_session::TABLE_NAME)
        .await?;

    let known = [
        PublicKeyBinary::from(vec![1]),
        PublicKeyBinary::from(vec![2]),
    ];
    let unknown = PublicKeyBinary::from(vec![3]);
    common::hotspot_inventory::seed(
        &harness,
        known
            .iter()
            .map(|gw| MobileHotspotInventory::known(gw, Utc::now() - Duration::hours(1)))
            .collect(),
    )
    .await?;
    let resolver = common::gateway_resolver(&harness).await?;
    let routing_keys: RoutingKeys = known.iter().cloned().collect();

    let mut txn = pool.begin().await?;
    let banned_radios = common::bans::resolver(&harness)
        .await?
        .banned_radios(Utc::now())
        .await?;
    handle_data_transfer_session_file(
        &mut txn,
        &session_writer,
        &invalid_session_writer,
        "test_write_id",
        banned_radios,
        &resolver,
        &routing_keys,
        Utc::now(),
        futures::stream::iter(
            [&known[0], &unknown, &known[1]]
                .into_iter()
                .map(|gw| make_report(gw).into()),
        ),
    )
    .await?;
    txn.commit().await?;

    let iceberg_rows = iceberg::session::get_all(harness.trino()).await?;
    let mut expected: Vec<(i64, i64, String, String, i64, String)> = iceberg_rows
        .iter()
        .map(|s| {
            (
                s.file_ts as i64,
                s.record_index as i64,
                s.payer.clone(),
                s.data_transfer_event_pub_key.clone(),
                s.rewardable_bytes as i64,
                s.event_id.clone(),
            )
        })
        .collect();
    expected.sort();
    assert_eq!(
        expected.len(),
        2,
        "the unknown gateway's report is rejected"
    );

    async fn postgres_rows(
        pool: &PgPool,
    ) -> anyhow::Result<Vec<(i64, i64, String, String, i64, String)>> {
        Ok(sqlx::query_as(
            r#"
            SELECT file_ts, record_index, payer, data_transfer_event_pub_key, rewardable_bytes, event_id
            FROM sessions ORDER BY file_ts, record_index
            "#,
        )
        .fetch_all(pool)
        .await?)
    }
    assert_eq!(postgres_rows(&pool).await?, expected);

    let mut txn = pool.begin().await?;
    mobile_packet_verifier::sessions::save(&mut txn, &iceberg_rows).await?;
    txn.commit().await?;
    assert_eq!(postgres_rows(&pool).await?, expected);

    Ok(())
}

/// A gateway written to the inventory *after* the resolver built its snapshot is
/// not in that snapshot, so `is_gateway_known` must fall back to the per-pubkey
/// Trino query — which finds it and marks the session valid.
#[sqlx::test]
async fn fallback_resolves_gateway_added_after_snapshot(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let session_writer = harness
        .get_table_writer(iceberg::session::TABLE_NAME)
        .await?;
    let invalid_session_writer = harness
        .get_table_writer(iceberg::invalid_session::TABLE_NAME)
        .await?;

    let gateway = PublicKeyBinary::from(vec![1]);

    // Build the resolver against an empty inventory: `gateway` is NOT in the snapshot.
    let resolver = common::gateway_resolver(&harness).await?;
    let routing_keys: RoutingKeys = [gateway.clone()].into_iter().collect();

    // Add the gateway to the inventory only now, first seen an hour ago.
    common::hotspot_inventory::seed(
        &harness,
        vec![MobileHotspotInventory::known(
            &gateway,
            Utc::now() - Duration::hours(1),
        )],
    )
    .await?;

    let mut txn = pool.begin().await?;
    let banned_radios = common::bans::resolver(&harness)
        .await?
        .banned_radios(Utc::now())
        .await?;
    handle_data_transfer_session_file(
        &mut txn,
        &session_writer,
        &invalid_session_writer,
        "test_write_id",
        banned_radios,
        &resolver,
        &routing_keys,
        Utc::now(),
        futures::stream::iter([make_report(&gateway).into()]),
    )
    .await?;
    txn.commit().await?;

    // Valid only if the fallback query found it — the snapshot was empty.
    let pending = pending_burns::get_all(&pool).await?;
    assert_eq!(pending.len(), 1);

    Ok(())
}

/// The fallback filters on `inserted_at` (stable first-seen), not
/// `received_timestamp` (which advances on reassertion). A gateway first seen
/// before a report — but whose latest assertion was ingested after it — is still
/// known as of the report time. Guards against reverting to `received_timestamp`.
#[sqlx::test]
async fn fallback_filters_on_inserted_at_not_received_timestamp(
    pool: PgPool,
) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let session_writer = harness
        .get_table_writer(iceberg::session::TABLE_NAME)
        .await?;
    let invalid_session_writer = harness
        .get_table_writer(iceberg::invalid_session::TABLE_NAME)
        .await?;

    let gateway = PublicKeyBinary::from(vec![1]);
    let report_time = Utc::now() - Duration::hours(1);

    // Not in the startup snapshot.
    let resolver = common::gateway_resolver(&harness).await?;
    let routing_keys: RoutingKeys = [gateway.clone()].into_iter().collect();

    // First seen before the report, but the latest assertion was ingested after
    // it (as if the gateway reasserted since).
    let mut row = MobileHotspotInventory::known(&gateway, report_time - Duration::hours(1));
    row.received_timestamp = (report_time + Duration::hours(1)).into();
    common::hotspot_inventory::seed(&harness, vec![row]).await?;

    let mut txn = pool.begin().await?;
    let banned_radios = common::bans::resolver(&harness)
        .await?
        .banned_radios(report_time)
        .await?;
    handle_data_transfer_session_file(
        &mut txn,
        &session_writer,
        &invalid_session_writer,
        "test_write_id",
        banned_radios,
        &resolver,
        &routing_keys,
        report_time,
        futures::stream::iter([make_report_at(&gateway, report_time).into()]),
    )
    .await?;
    txn.commit().await?;

    // Known via `inserted_at` (report_time - 1h ≤ report_time); it would be
    // rejected if the query used `received_timestamp` (report_time + 1h).
    let pending = pending_burns::get_all(&pool).await?;
    assert_eq!(pending.len(), 1);

    Ok(())
}

fn make_report(gateway: &PublicKeyBinary) -> DataTransferSessionIngestReport {
    make_report_at(gateway, Utc::now())
}

fn make_report_at(
    gateway: &PublicKeyBinary,
    received_timestamp: DateTime<Utc>,
) -> DataTransferSessionIngestReport {
    DataTransferSessionIngestReport {
        received_timestamp,
        report: DataTransferSessionReq {
            rewardable_bytes: 1_000,
            pub_key: gateway.clone(),
            signature: vec![],
            carrier_id: CarrierIdV2::Carrier9,
            sampling: false,
            data_transfer_usage: DataTransferEvent {
                pub_key: gateway.clone(),
                upload_bytes: 1_000,
                download_bytes: 1_000,
                radio_access_technology: DataTransferRadioAccessTechnology::Wlan,
                event_id: format!("event-{gateway}"),
                payer: PublicKeyBinary::from(vec![0]),
                timestamp: received_timestamp,
                signature: vec![],
            },
        },
    }
}

/// Seed the given `known_gateways` into the per-test inventory table, build a
/// real [`GatewayResolver`](mobile_packet_verifier::GatewayResolver) backed by
/// the harness Trino, and run the reports through
/// `handle_data_transfer_session_file`.
async fn run_accumulate_sessions(
    pool: &PgPool,
    harness: &IcebergTestHarness,
    reports: Vec<DataTransferSessionIngestReport>,
    known_gateways: Vec<PublicKeyBinary>,
    routing_keys: Vec<PublicKeyBinary>,
    iceberg_writer: &iceberg::DataTransferWriter,
    invalid_session_writer: &iceberg::InvalidDataTransferWriter,
) -> anyhow::Result<()> {
    // Mark each known gateway as present on-chain, comfortably before the
    // reports' received timestamps so the `inserted_at <= query timestamp` check passes.
    let seed_ts = Utc::now() - Duration::hours(1);
    let rows = known_gateways
        .iter()
        .map(|gw| MobileHotspotInventory::known(gw, seed_ts))
        .collect();
    common::hotspot_inventory::seed(harness, rows).await?;

    let resolver = common::gateway_resolver(harness).await?;
    let routing_keys: RoutingKeys = routing_keys.into_iter().collect();

    let mut txn = pool.begin().await?;

    let ts = Utc::now();

    let banned_radios = common::bans::resolver(harness)
        .await?
        .banned_radios(Utc::now())
        .await?;

    handle_data_transfer_session_file(
        &mut txn,
        iceberg_writer,
        invalid_session_writer,
        "test_write_id",
        banned_radios,
        &resolver,
        &routing_keys,
        ts,
        futures::stream::iter(reports.into_iter().map(Into::into)),
    )
    .await?;

    txn.commit().await?;

    Ok(())
}

/// Every session written to Iceberg, valid or rejected.
async fn written_session_count(harness: &IcebergTestHarness) -> anyhow::Result<usize> {
    let trino = harness.trino();
    let valid = iceberg::session::get_all(trino).await?.len();
    let invalid = iceberg::invalid_session::get_all(trino).await?.len();
    Ok(valid + invalid)
}

/// A banned hotspot's session is written as valid (to the iceberg sessions
/// table) with its rewardable bytes zeroed, so nothing is burned or rewarded.
async fn assert_banned_session_written_with_zero_rewardable_bytes(
    pool: &PgPool,
    harness: &IcebergTestHarness,
) -> anyhow::Result<()> {
    let trino = harness.trino();
    let sessions = iceberg::session::get_all(trino).await?;
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].rewardable_bytes, 0);
    assert!(iceberg::invalid_session::get_all(trino).await?.is_empty());

    let pending = pending_burns::get_all(pool).await?;
    assert!(pending.is_empty());

    Ok(())
}

async fn ban_hotspot(
    harness: &IcebergTestHarness,
    hotspot_pubkey: PublicKeyBinary,
    ban_type: BanType,
) -> anyhow::Result<()> {
    common::bans::record(
        harness,
        [VerifiedBanReport {
            verified_timestamp: Utc::now(),
            status: VerifiedBanIngestReportStatus::Valid,
            report: BanReport {
                received_timestamp: Utc::now(),
                report: BanRequest {
                    hotspot_pubkey,
                    timestamp: Utc::now(),
                    ban_pubkey: PublicKeyBinary::from(vec![0]),
                    signature: vec![],
                    ban_action: BanAction::Ban(BanDetails {
                        hotspot_serial: "serial".to_string(),
                        message: "notes".to_string(),
                        reason: BanReason::LocationGaming,
                        ban_type,
                        expiration_timestamp: None,
                    }),
                },
            },
        }],
    )
    .await?;

    Ok(())
}
