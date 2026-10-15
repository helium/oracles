//! The burn event log: burns made from it, and burns found in it after a
//! crash or a rollback, settled without a pending txn.

use chrono::{DateTime, Duration, Utc};
use file_store_oracles::mobile_session::{
    DataTransferEvent, DataTransferSessionIngestReport, DataTransferSessionReq,
};
use helium_crypto::PublicKeyBinary;
use helium_iceberg::IcebergTestHarness;
use helium_proto::services::poc_mobile::{CarrierIdV2, DataTransferRadioAccessTechnology};
use mobile_packet_verifier::{
    burn_events::{self, Burn, Event, Source},
    burner::Burner,
    bytes_to_dc,
    iceberg::{burn_event, burned_session, IcebergDataTransferSession},
    pending_burns::{self, DataTransferSession},
    rollup, sessions,
};
use solana::{burn::TestSolanaClientMap, Signature};
use sqlx::PgPool;

use crate::common;

fn payer() -> PublicKeyBinary {
    PublicKeyBinary::from(vec![0])
}

fn hotspot(n: u8) -> PublicKeyBinary {
    PublicKeyBinary::from(vec![n])
}

/// A file timestamp, at the millisecond precision file names carry.
fn file_ts(minutes_ago: i64) -> DateTime<Utc> {
    let ts = Utc::now() - Duration::minutes(minutes_ago);
    DateTime::from_timestamp_millis(ts.timestamp_millis()).unwrap()
}

/// Ingest one report the way the daemon does: one legacy row, and one row in
/// the Postgres copy of `data_transfer.sessions`.
async fn ingest(
    pool: &PgPool,
    hotspot: &PublicKeyBinary,
    rewardable_bytes: u64,
    file: DateTime<Utc>,
    record_index: u64,
) -> anyhow::Result<()> {
    let report = DataTransferSessionIngestReport {
        received_timestamp: file,
        report: DataTransferSessionReq {
            data_transfer_usage: DataTransferEvent {
                pub_key: hotspot.clone(),
                upload_bytes: rewardable_bytes / 2,
                download_bytes: rewardable_bytes / 2,
                radio_access_technology: DataTransferRadioAccessTechnology::Wlan,
                event_id: format!("event-{hotspot}-{record_index}"),
                payer: payer(),
                timestamp: file,
                signature: vec![],
            },
            rewardable_bytes,
            pub_key: hotspot.clone(),
            signature: vec![],
            carrier_id: CarrierIdV2::Carrier9,
            sampling: false,
        },
    };

    let mut txn = pool.begin().await?;
    pending_burns::save_data_transfer_sessions(
        &mut txn,
        &[DataTransferSession::from_req(&report.report, file)],
    )
    .await?;
    sessions::save(
        &mut txn,
        &[IcebergDataTransferSession::new(file, record_index, report)],
    )
    .await?;
    txn.commit().await?;
    Ok(())
}

async fn burner(
    harness: &IcebergTestHarness,
    solana: &TestSolanaClientMap,
) -> anyhow::Result<Burner<TestSolanaClientMap>> {
    Ok(common::burner(
        solana.clone(),
        0,
        std::time::Duration::default(),
        common::burn_writers(harness).await?,
    ))
}

/// `(event, source, iceberg_synced)` for every Postgres event of a burn.
async fn postgres_events(
    pool: &PgPool,
    signature: &Signature,
) -> anyhow::Result<Vec<(String, String, bool)>> {
    Ok(sqlx::query_as(
        "SELECT event, source, iceberg_synced FROM burn_events WHERE signature = $1 ORDER BY at, event",
    )
    .bind(signature.to_string())
    .fetch_all(pool)
    .await?)
}

async fn only_submitted(pool: &PgPool) -> anyhow::Result<Burn> {
    let signatures: Vec<String> =
        sqlx::query_scalar("SELECT signature FROM burn_events WHERE event = 'submitted'")
            .fetch_all(pool)
            .await?;
    assert_eq!(signatures.len(), 1, "one burn submitted");
    Ok(burn_events::submitted(pool, &signatures[0].parse()?)
        .await?
        .expect("submitted"))
}

async fn record_event(pool: &PgPool, event: Event, burn: &Burn) -> anyhow::Result<()> {
    let mut txn = pool.begin().await?;
    burn_events::record(&mut txn, event, burn).await?;
    txn.commit().await?;
    Ok(())
}

async fn legacy_files(pool: &PgPool) -> anyhow::Result<Vec<DateTime<Utc>>> {
    let mut files: Vec<DateTime<Utc>> = pending_burns::get_all(pool)
        .await?
        .iter()
        .map(|row| row.last_timestamp())
        .collect();
    files.sort();
    Ok(files)
}

#[sqlx::test]
async fn burn_logs_submitted_and_burned(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::with(&[(&payer(), 1_000_000)]).await;
    let burner = burner(&harness, &solana).await?;
    let (first, second) = (file_ts(20), file_ts(10));
    ingest(&pool, &hotspot(1), 1_000_000, first, 0).await?;
    ingest(&pool, &hotspot(1), 1_000_000, second, 0).await?;

    burner.burn(&pool).await?;

    let burn = only_submitted(&pool).await?;
    assert_eq!(burn.source, Source::EventLog);
    assert_eq!(burn.payer, payer());
    assert_eq!(burn.dc_amount, bytes_to_dc(2_000_000));
    assert_eq!(burn.rewardable_bytes, 2_000_000);
    assert_eq!(burn.files(), vec![first, second]);
    assert_eq!(
        postgres_events(&pool, &burn.signature).await?,
        vec![
            ("submitted".into(), "event_log".into(), true),
            ("burned".into(), "event_log".into(), true),
        ]
    );

    let mut copied = burn_event::get_all(harness.trino()).await?;
    copied.sort_by(|a, b| a.at.cmp(&b.at).then(a.event.cmp(&b.event)));
    let copied: Vec<_> = copied.iter().map(|e| e.event.as_str()).collect();
    assert_eq!(copied, vec!["submitted", "burned"]);

    let burned = burned_session::get_all(harness.trino()).await?;
    assert_eq!(burned.len(), 1);
    assert_eq!(burned[0].signature, Some(burn.signature.to_string()));

    // The burned files leave the legacy table, but stay in `sessions`, where
    // the event log claims them.
    assert!(legacy_files(&pool).await?.is_empty());
    let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM sessions")
        .fetch_one(&pool)
        .await?;
    assert_eq!(left, 2);
    assert!(rollup::postgres(&pool, first).await?.is_empty());

    Ok(())
}

#[sqlx::test]
async fn burn_that_never_lands_logs_failed(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::with(&[(&payer(), 1_000_000)]).await;
    solana.fail_submissions().await;
    solana.add_confirmed(Signature::new_unique()).await;
    solana.advance_block_height_by(100).await;
    let burner = burner(&harness, &solana).await?;
    ingest(&pool, &hotspot(1), 1_000_000, file_ts(10), 0).await?;

    burner.burn(&pool).await?;

    let burn = only_submitted(&pool).await?;
    let events: Vec<_> = postgres_events(&pool, &burn.signature)
        .await?
        .into_iter()
        .map(|(event, ..)| event)
        .collect();
    assert_eq!(events, vec!["submitted", "failed"]);
    assert!(burned_session::get_all(harness.trino()).await?.is_empty());
    assert_eq!(
        pending_burns::get_all(&pool).await?.len(),
        1,
        "still to burn"
    );

    Ok(())
}

#[sqlx::test]
async fn burned_sessions_written_before_a_crash_are_not_written_again(
    pool: PgPool,
) -> anyhow::Result<()> {
    // A burn landed and its burned sessions were written, then the process
    // died before the burn was logged. The next cycle records it again, and
    // must not add a second set of burned sessions.
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::with(&[(&payer(), 1_000_000)]).await;
    solana.fail_submissions().await;
    solana.fail_height_reads(1).await;
    let burner = burner(&harness, &solana).await?;
    ingest(&pool, &hotspot(1), 1_000_000, file_ts(10), 0).await?;
    ingest(&pool, &hotspot(2), 1_000_000, file_ts(10), 1).await?;

    // The send fails and the first check fails too, so the burn stays
    // unresolved.
    burner.burn(&pool).await?;
    let burn = only_submitted(&pool).await?;
    assert_eq!(burn_events::unresolved(&pool).await?.len(), 1);

    // What the crashed attempt wrote before dying.
    let writers = common::burn_writers(&harness).await?;
    let rows = rollup::postgres_burn(&pool, &burn.payer, &burn.file_ts).await?;
    let sessions: Vec<_> = pending_burns::payer_burns(rows)?[0]
        .sessions()
        .into_iter()
        .map(file_store_oracles::mobile_transfer::ValidDataTransferSession::try_from)
        .collect::<anyhow::Result<Vec<_>>>()?
        .into_iter()
        .map(|session| burned_session::IcebergBurnedDataTransferSession {
            signature: Some(burn.signature.to_string()),
            ..session.into()
        })
        .collect();
    assert_eq!(sessions.len(), 2);
    writers
        .burned_sessions
        .write_idempotent(&format!("burned:{}", burn.signature), sessions)
        .await?;

    burner.resolve_burns(&pool).await?;

    assert!(burn_events::unresolved(&pool).await?.is_empty());
    assert_eq!(burned_session::get_all(harness.trino()).await?.len(), 2);

    Ok(())
}

#[sqlx::test]
async fn sync_copies_each_event_to_iceberg_once(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let writers = common::burn_writers(&harness).await?;
    let burn = Burn::new(
        Signature::new_unique(),
        Source::EventLog,
        payer(),
        3,
        3_000_000,
        100,
        [file_ts(10)],
    );
    record_event(&pool, Event::Submitted, &burn).await?;

    // The copy lands, but the process dies before marking the row synced.
    burn_events::sync_to_iceberg(&pool, &writers.burn_events).await?;
    sqlx::query("UPDATE burn_events SET iceberg_synced = FALSE")
        .execute(&pool)
        .await?;

    burn_events::sync_to_iceberg(&pool, &writers.burn_events).await?;
    burn_events::sync_to_iceberg(&pool, &writers.burn_events).await?;

    let copied = burn_event::get_all(harness.trino()).await?;
    assert_eq!(copied.len(), 1);
    assert_eq!(copied[0].signature, burn.signature.to_string());
    assert_eq!(copied[0].source, "event_log");
    assert_eq!(copied[0].rewardable_bytes, burn.rewardable_bytes);
    assert_eq!(copied[0].file_ts, burn.file_ts);

    Ok(())
}

/// A burn the event-log burn submitted, for the files given, at what they
/// cost.
async fn event_log_burn(pool: &PgPool, files: &[DateTime<Utc>]) -> anyhow::Result<Burn> {
    let file_ts: Vec<u64> = files.iter().map(|f| f.timestamp_millis() as u64).collect();
    let rows = rollup::postgres_burn(pool, &payer(), &file_ts).await?;
    let burn = Burn::new(
        Signature::new_unique(),
        Source::EventLog,
        payer(),
        pending_burns::total_dcs(&rows)?,
        pending_burns::total_rewardable_bytes(&rows),
        100,
        files.iter().copied(),
    );
    record_event(pool, Event::Submitted, &burn).await?;
    Ok(burn)
}

/// DC counted since the last call, across all payers: in `burned` as burned,
/// in `burned` as failed, and in `burned_dc_by_multiplier`. Taking a snapshot
/// resets every counter.
fn counted_dc(snapshotter: &metrics_util::debugging::Snapshotter) -> (u64, u64, u64) {
    let (mut burned, mut failed, mut by_multiplier) = (0, 0, 0);
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        let metrics_util::debugging::DebugValue::Counter(value) = value else {
            continue;
        };
        let key = key.key();
        let success = key
            .labels()
            .find(|label| label.key() == "success")
            .map(|label| label.value().to_string());
        match (key.name(), success.as_deref()) {
            ("burned", Some("true")) => burned += value,
            ("burned", Some("false")) => failed += value,
            ("burned_dc_by_multiplier", _) => by_multiplier += value,
            _ => {}
        }
    }
    (burned, failed, by_multiplier)
}

#[sqlx::test]
async fn resolves_an_event_log_burn_that_landed(pool: PgPool) -> anyhow::Result<()> {
    // What a rollback from the event-log burn leaves: a burn in flight, with
    // its sessions still in `data_transfer_sessions` and no pending txn.
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::default();
    let burner = burner(&harness, &solana).await?;
    let (burned_file, later_file) = (file_ts(20), file_ts(10));
    ingest(&pool, &hotspot(1), 1_000_000, burned_file, 0).await?;
    ingest(&pool, &hotspot(2), 500_000, burned_file, 1).await?;
    let burn = event_log_burn(&pool, &[burned_file]).await?;
    ingest(&pool, &hotspot(1), 1_000_000, later_file, 0).await?;

    burner.resolve_burns(&pool).await?;

    let events: Vec<_> = postgres_events(&pool, &burn.signature)
        .await?
        .into_iter()
        .map(|(event, ..)| event)
        .collect();
    assert_eq!(events, vec!["submitted", "burned"]);

    let burned = burned_session::get_all(harness.trino()).await?;
    assert_eq!(burned.len(), 2, "one per hotspot");
    assert!(burned
        .iter()
        .all(|b| b.signature == Some(burn.signature.to_string())));
    assert_eq!(
        burned.iter().map(|b| b.num_dcs).sum::<u64>(),
        burn.dc_amount
    );

    assert_eq!(
        legacy_files(&pool).await?,
        vec![later_file],
        "the burned file's legacy rows are gone; the later file's are not"
    );

    // Counted once, as burned. Nothing else counts a burn from the event log.
    assert_eq!(
        counted_dc(&snapshotter),
        (burn.dc_amount, 0, burn.dc_amount)
    );

    Ok(())
}

#[sqlx::test]
async fn an_event_log_burn_whose_sessions_do_not_add_up_is_not_recorded(
    pool: PgPool,
) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::default();
    let burner = burner(&harness, &solana).await?;
    let file = file_ts(10);
    ingest(&pool, &hotspot(1), 1_000_000, file, 0).await?;
    let burn = Burn::new(
        Signature::new_unique(),
        Source::EventLog,
        payer(),
        bytes_to_dc(1_000_000),
        1_000_001,
        100,
        [file],
    );
    record_event(&pool, Event::Submitted, &burn).await?;

    let err = burner.resolve_burns(&pool).await.unwrap_err();
    assert!(
        err.to_string().contains("but its sessions come to"),
        "{err:#}"
    );
    assert_eq!(burn_events::unresolved(&pool).await?.len(), 1);
    assert!(burned_session::get_all(harness.trino()).await?.is_empty());

    Ok(())
}

#[sqlx::test]
async fn an_event_log_burn_whose_sessions_price_differently_now_is_recorded(
    pool: PgPool,
) -> anyhow::Result<()> {
    // What a ticket processed after the burn was sent does: the same
    // sessions, at a different price than the one charged.
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::default();
    let burner = burner(&harness, &solana).await?;
    let file = file_ts(10);
    ingest(&pool, &hotspot(1), 1_000_000, file, 0).await?;
    let burn = Burn::new(
        Signature::new_unique(),
        Source::EventLog,
        payer(),
        bytes_to_dc(1_000_000) + 1,
        1_000_000,
        100,
        [file],
    );
    record_event(&pool, Event::Submitted, &burn).await?;

    burner.resolve_burns(&pool).await?;

    let events: Vec<_> = postgres_events(&pool, &burn.signature)
        .await?
        .into_iter()
        .map(|(event, ..)| event)
        .collect();
    assert_eq!(events, vec!["submitted", "burned"]);
    let burned = burned_session::get_all(harness.trino()).await?;
    assert_eq!(
        burned.iter().map(|b| b.num_dcs).sum::<u64>(),
        bytes_to_dc(1_000_000),
        "written at today's price"
    );
    assert!(legacy_files(&pool).await?.is_empty());

    Ok(())
}

#[sqlx::test]
async fn resolves_an_event_log_burn_that_failed(pool: PgPool) -> anyhow::Result<()> {
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::default();
    solana.add_confirmed(Signature::new_unique()).await;
    solana.advance_block_height_by(100).await;
    let burner = burner(&harness, &solana).await?;
    let file = file_ts(10);
    ingest(&pool, &hotspot(1), 1_000_000, file, 0).await?;
    let burn = event_log_burn(&pool, &[file]).await?;
    assert!(
        rollup::postgres(&pool, file).await?.is_empty(),
        "claimed while in flight"
    );

    burner.resolve_burns(&pool).await?;

    let events: Vec<_> = postgres_events(&pool, &burn.signature)
        .await?
        .into_iter()
        .map(|(event, ..)| event)
        .collect();
    assert_eq!(events, vec!["submitted", "failed"]);
    assert!(burned_session::get_all(harness.trino()).await?.is_empty());
    assert_eq!(legacy_files(&pool).await?, vec![file]);
    let left = rollup::postgres(&pool, file).await?;
    assert_eq!(left.len(), 1, "burnable again");
    assert_eq!(left[0].total_dcs, burn.dc_amount);

    assert_eq!(counted_dc(&snapshotter), (0, burn.dc_amount, 0));

    Ok(())
}

#[sqlx::test]
async fn a_pending_txns_burn_settled_by_an_older_binary_only_logs_its_outcome(
    pool: PgPool,
) -> anyhow::Result<()> {
    // Submitted by this binary, then a rollback: the binary before this one
    // settled the pending txn and wrote the burned sessions, but logged
    // nothing. Rolled forward, the burn is unresolved with no pending txn.
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::default();
    let burner = burner(&harness, &solana).await?;
    let burn = Burn::new(
        Signature::new_unique(),
        Source::PendingTxns,
        payer(),
        10,
        10_000_000,
        100,
        [file_ts(10)],
    );
    record_event(&pool, Event::Submitted, &burn).await?;

    burner.resolve_burns(&pool).await?;

    let events: Vec<_> = postgres_events(&pool, &burn.signature)
        .await?
        .into_iter()
        .map(|(event, ..)| event)
        .collect();
    assert_eq!(events, vec!["submitted", "burned"]);
    assert!(
        burned_session::get_all(harness.trino()).await?.is_empty(),
        "the older binary wrote them; writing them again would pay twice"
    );
    assert_eq!(
        counted_dc(&snapshotter),
        (0, 0, 0),
        "the older binary counted it when it settled the pending txn"
    );

    Ok(())
}

#[sqlx::test]
async fn a_failed_pending_txns_burn_settled_by_an_older_binary_only_logs_its_outcome(
    pool: PgPool,
) -> anyhow::Result<()> {
    // As above, but the burn failed. The older binary released its sessions
    // and counted it as failed, so only the outcome is logged here.
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::default();
    let burner = burner(&harness, &solana).await?;
    let burn = Burn::new(
        Signature::new_unique(),
        Source::PendingTxns,
        payer(),
        10,
        10_000_000,
        100,
        [file_ts(10)],
    );
    solana.add_failed(burn.signature).await;
    record_event(&pool, Event::Submitted, &burn).await?;

    burner.resolve_burns(&pool).await?;

    let events: Vec<_> = postgres_events(&pool, &burn.signature)
        .await?
        .into_iter()
        .map(|(event, ..)| event)
        .collect();
    assert_eq!(events, vec!["submitted", "failed"]);
    assert_eq!(
        counted_dc(&snapshotter),
        (0, 0, 0),
        "the older binary counted it when it settled the pending txn"
    );

    Ok(())
}

#[sqlx::test]
async fn burning_waits_while_a_burn_is_unresolved(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::with(&[(&payer(), 1_000_000)]).await;
    solana.fail_height_reads(1).await;
    let burner = burner(&harness, &solana).await?;
    let file = file_ts(20);
    ingest(&pool, &hotspot(1), 1_000_000, file, 0).await?;
    ingest(&pool, &hotspot(1), 1_000_000, file_ts(10), 0).await?;
    event_log_burn(&pool, &[file]).await?;

    // The chain can't be reached, so the burn stays unresolved.
    assert!(burner.confirm_and_burn(&pool).await.is_err());
    let err = burner.burn(&pool).await.unwrap_err();
    assert!(err.to_string().contains("burns are unresolved"), "{err:#}");
    assert_eq!(only_submitted(&pool).await?.source, Source::EventLog);

    Ok(())
}

#[sqlx::test]
async fn event_log_burn_matches_the_pending_txns_burn(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::default();
    let burner = burner(&harness, &solana).await?;
    let floor = file_ts(60);
    let before_floor = file_ts(90);
    ingest(&pool, &hotspot(1), 1_000_000, before_floor, 0).await?;
    let mut files = vec![];
    for (minutes_ago, bytes) in [(30, 1_000_000), (20, 50_000), (10, 2_500_000)] {
        let file = file_ts(minutes_ago);
        ingest(&pool, &hotspot(1), bytes, file, 0).await?;
        ingest(&pool, &hotspot(2), bytes, file, 1).await?;
        files.push(file);
    }

    assert!(burner
        .compare_with_event_log(&pool, floor)
        .await?
        .is_empty());
    assert_eq!(
        rollup::legacy_pending_txns_rows_before(&pool, floor).await?,
        1
    );

    // A session the event log never got.
    sqlx::query("DELETE FROM sessions WHERE file_ts = $1 AND record_index = 1")
        .bind(files[2].timestamp_millis())
        .execute(&pool)
        .await?;
    let mismatches = burner.compare_with_event_log(&pool, floor).await?;
    assert_eq!(mismatches.len(), 1);
    assert_ne!(mismatches[0].first_dc, mismatches[0].second_dc);

    Ok(())
}

#[sqlx::test]
async fn purge_keeps_rows_still_to_burn(pool: PgPool) -> anyhow::Result<()> {
    let old_burned = file_ts(3 * 24 * 60);
    let old_unburned = file_ts(2 * 24 * 60);
    let old_empty = file_ts(2 * 24 * 60 + 1);
    let recent_burned = file_ts(10);
    ingest(&pool, &hotspot(1), 1_000_000, old_burned, 0).await?;
    ingest(&pool, &hotspot(1), 1_000_000, old_unburned, 0).await?;
    ingest(&pool, &hotspot(1), 0, old_empty, 0).await?;
    ingest(&pool, &hotspot(1), 1_000_000, recent_burned, 0).await?;
    let burn = Burn::new(
        Signature::new_unique(),
        Source::EventLog,
        payer(),
        20,
        2_000_000,
        100,
        [old_burned, recent_burned],
    );
    record_event(&pool, Event::Submitted, &burn).await?;
    record_event(&pool, Event::Burned, &burn).await?;

    let purged = sessions::purge(&pool, Utc::now() - Duration::days(1)).await?;
    assert_eq!(purged, 2);

    let mut left: Vec<i64> = sqlx::query_scalar("SELECT file_ts FROM sessions")
        .fetch_all(&pool)
        .await?;
    left.sort();
    assert_eq!(
        left,
        vec![
            old_unburned.timestamp_millis(),
            recent_burned.timestamp_millis()
        ]
    );

    Ok(())
}

#[sqlx::test]
async fn a_burn_cannot_both_land_and_fail(pool: PgPool) -> anyhow::Result<()> {
    let burn = Burn::new(
        Signature::new_unique(),
        Source::EventLog,
        payer(),
        1,
        1_000_000,
        100,
        [file_ts(10)],
    );
    record_event(&pool, Event::Submitted, &burn).await?;
    record_event(&pool, Event::Burned, &burn).await?;
    record_event(&pool, Event::Burned, &burn).await?;

    let err = record_event(&pool, Event::Failed, &burn).await.unwrap_err();
    assert!(err.to_string().contains("already burned"), "{err:#}");

    Ok(())
}

/// DC across every burned session in Iceberg.
async fn burned_dc(harness: &IcebergTestHarness) -> anyhow::Result<u64> {
    Ok(burned_session::get_all(harness.trino())
        .await?
        .iter()
        .map(|b| b.num_dcs)
        .sum())
}

/// `(files, event)` for every outcome logged, oldest first.
async fn outcomes(pool: &PgPool) -> anyhow::Result<Vec<(Vec<i64>, String)>> {
    Ok(sqlx::query_as(
        "SELECT file_ts, event FROM burn_events WHERE event <> 'submitted' ORDER BY at",
    )
    .fetch_all(pool)
    .await?)
}

#[sqlx::test]
async fn a_file_ingested_while_a_burn_is_in_flight_is_burned_next_cycle(
    pool: PgPool,
) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::with(&[(&payer(), 10_000_000)]).await;
    solana.fail_submissions().await;
    solana.fail_height_reads(1).await;
    let burner = burner(&harness, &solana).await?;
    let (in_flight, arrives_later) = (file_ts(20), file_ts(10));
    ingest(&pool, &hotspot(1), 1_000_000, in_flight, 0).await?;

    // The send fails and the chain can't be reached: the burn is in flight.
    burner.burn(&pool).await?;
    assert_eq!(burn_events::unresolved(&pool).await?.len(), 1);

    ingest(&pool, &hotspot(1), 3_000_000, arrives_later, 0).await?;
    assert!(
        rollup::postgres(&pool, in_flight)
            .await?
            .iter()
            .all(|burn| burn
                .rows
                .iter()
                .all(|row| row.last_timestamp() == arrives_later)),
        "only the later file is left to burn while the first is in flight"
    );

    // The chain is back: the first burn landed, and the later file is burned
    // on its own.
    burner.confirm_and_burn(&pool).await?;

    assert_eq!(
        outcomes(&pool).await?,
        vec![
            (vec![in_flight.timestamp_millis()], "burned".into()),
            (vec![arrives_later.timestamp_millis()], "burned".into()),
        ]
    );
    assert_eq!(
        burned_dc(&harness).await?,
        bytes_to_dc(1_000_000) + bytes_to_dc(3_000_000)
    );
    assert!(burner
        .compare_with_event_log(&pool, in_flight)
        .await?
        .is_empty());
    assert!(legacy_files(&pool).await?.is_empty());

    Ok(())
}

#[sqlx::test]
async fn a_failed_burns_files_go_into_the_next_bigger_burn_once(
    pool: PgPool,
) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let (failed_file, next_file) = (file_ts(20), file_ts(10));
    ingest(&pool, &hotspot(1), 1_000_000, failed_file, 0).await?;

    // Never lands.
    let failing = TestSolanaClientMap::with(&[(&payer(), 10_000_000)]).await;
    failing.fail_submissions().await;
    failing.add_confirmed(Signature::new_unique()).await;
    failing.advance_block_height_by(100).await;
    let burner_that_fails = burner(&harness, &failing).await?;
    burner_that_fails.burn(&pool).await?;

    ingest(&pool, &hotspot(1), 1_000_000, next_file, 0).await?;
    let working = TestSolanaClientMap::with(&[(&payer(), 10_000_000)]).await;
    let burner_that_works = burner(&harness, &working).await?;
    burner_that_works.confirm_and_burn(&pool).await?;

    assert_eq!(
        outcomes(&pool).await?,
        vec![
            (vec![failed_file.timestamp_millis()], "failed".into()),
            (
                vec![failed_file.timestamp_millis(), next_file.timestamp_millis()],
                "burned".into()
            ),
        ]
    );
    // Both files' bytes go through one conversion.
    assert_eq!(burned_dc(&harness).await?, bytes_to_dc(2_000_000));

    burner_that_works.confirm_and_burn(&pool).await?;
    assert_eq!(outcomes(&pool).await?.len(), 2, "nothing left to burn");

    Ok(())
}

#[sqlx::test]
async fn a_burn_logged_but_never_sent_is_released_and_burned_again(
    pool: PgPool,
) -> anyhow::Result<()> {
    // The process died after logging a burn and before sending it.
    let harness = common::setup_iceberg().await?;
    let file = file_ts(10);
    ingest(&pool, &hotspot(1), 1_000_000, file, 0).await?;
    let never_sent = event_log_burn(&pool, &[file]).await?;

    let solana = TestSolanaClientMap::with(&[(&payer(), 10_000_000)]).await;
    solana.add_confirmed(Signature::new_unique()).await;
    solana
        .set_block_height(never_sent.last_valid_block_height + 151)
        .await;
    let burner = burner(&harness, &solana).await?;

    burner.confirm_and_burn(&pool).await?;

    assert_eq!(
        outcomes(&pool).await?,
        vec![
            (vec![file.timestamp_millis()], "failed".into()),
            (vec![file.timestamp_millis()], "burned".into()),
        ]
    );
    assert_eq!(burned_dc(&harness).await?, never_sent.dc_amount);

    Ok(())
}

#[sqlx::test]
async fn burning_needs_the_floor(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::with(&[(&payer(), 10_000_000)]).await;
    let burner = Burner::new(
        solana,
        0,
        std::time::Duration::default(),
        common::burn_writers(&harness).await?,
    );
    ingest(&pool, &hotspot(1), 1_000_000, file_ts(10), 0).await?;

    let err = burner.burn(&pool).await.unwrap_err();
    assert!(
        err.to_string().contains("burn_events_floor is not set"),
        "{err:#}"
    );
    assert!(burned_session::get_all(harness.trino()).await?.is_empty());

    Ok(())
}

#[sqlx::test]
async fn burning_waits_for_legacy_sessions_from_before_the_floor(
    pool: PgPool,
) -> anyhow::Result<()> {
    // Sessions the pending_txns burn still holds from before the floor would
    // never be burned from the event log, so nothing burns until they are.
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::with(&[(&payer(), 10_000_000)]).await;
    ingest(&pool, &hotspot(1), 1_000_000, file_ts(30), 0).await?;
    let floor = file_ts(20);
    ingest(&pool, &hotspot(1), 1_000_000, file_ts(10), 0).await?;
    let burner = Burner::new(
        solana,
        0,
        std::time::Duration::default(),
        common::burn_writers(&harness).await?,
    )
    .with_floor(Some(floor));

    let err = burner.burn(&pool).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("1 sessions from before burn_events_floor are not burned yet"),
        "{err:#}"
    );
    assert!(burned_session::get_all(harness.trino()).await?.is_empty());

    Ok(())
}

#[sqlx::test]
async fn a_file_shared_by_two_payers_is_burned_once_for_each(pool: PgPool) -> anyhow::Result<()> {
    // One ingest file carries sessions for two payers. A burn claims the file
    // for its own payer only, so one payer burning doesn't stop the other's
    // sessions in the same file from being burned later.
    let harness = common::setup_iceberg().await?;
    let (funded, broke) = (hotspot(100), hotspot(101));
    let file = common::seed_sessions(
        &pool,
        &[
            (&funded, &hotspot(1), 1_000_000),
            (&broke, &hotspot(2), 3_000_000),
        ],
    )
    .await?;

    let solana = TestSolanaClientMap::with(&[(&funded, 10_000_000), (&broke, 0)]).await;
    let burner = burner(&harness, &solana).await?;
    burner.confirm_and_burn(&pool).await?;

    let left = rollup::postgres(&pool, DateTime::UNIX_EPOCH).await?;
    assert_eq!(left.len(), 1, "only the payer that couldn't pay is left");
    assert_eq!(left[0].payer, broke);
    assert_eq!(left[0].rows[0].last_timestamp(), file);

    solana.insert(&broke, 10_000_000).await;
    burner.confirm_and_burn(&pool).await?;

    let file_ms = file.timestamp_millis();
    assert_eq!(
        outcomes(&pool).await?,
        vec![
            (vec![file_ms], "burned".into()),
            (vec![file_ms], "burned".into()),
        ]
    );
    assert_eq!(
        burned_dc(&harness).await?,
        bytes_to_dc(1_000_000) + bytes_to_dc(3_000_000)
    );
    assert!(rollup::postgres(&pool, DateTime::UNIX_EPOCH)
        .await?
        .is_empty());
    assert!(legacy_files(&pool).await?.is_empty());

    Ok(())
}
