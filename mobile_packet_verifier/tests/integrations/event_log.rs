//! The burn event log: burns made from it, and burns found unresolved in it
//! after a crash, settled from the log alone.

use chrono::{DateTime, Utc};
use helium_crypto::PublicKeyBinary;
use helium_iceberg::IcebergTestHarness;
use mobile_packet_verifier::{
    burn_events::{self, Burn, Event, Source},
    burner::Burner,
    bytes_to_dc,
    iceberg::{burn_event, burned_session},
    pending_burns,
};
use solana::{burn::TestSolanaClientMap, Signature};

use crate::common;

fn payer() -> PublicKeyBinary {
    PublicKeyBinary::from(vec![0])
}

fn hotspot(n: u8) -> PublicKeyBinary {
    PublicKeyBinary::from(vec![n])
}

/// Ingest one file of sessions billed to [`payer`], one per `(hotspot,
/// rewardable_bytes)`.
async fn ingest(
    harness: &IcebergTestHarness,
    sessions: &[(&PublicKeyBinary, u64)],
) -> anyhow::Result<DateTime<Utc>> {
    let payer = payer();
    let entries: Vec<_> = sessions
        .iter()
        .map(|(hotspot, bytes)| (&payer, *hotspot, *bytes))
        .collect();
    common::seed_sessions(harness, &entries).await
}

async fn burner(
    harness: &IcebergTestHarness,
    solana: &TestSolanaClientMap,
) -> anyhow::Result<Burner<TestSolanaClientMap>> {
    let burner = common::burner(harness, solana.clone(), 0, std::time::Duration::default()).await?;
    Ok(burner)
}

/// `(event, files)` for every event of every burn, oldest first.
async fn events(harness: &IcebergTestHarness) -> anyhow::Result<Vec<(String, Vec<u64>)>> {
    let mut all = burn_event::get_all(harness.trino()).await?;
    all.sort_by(|a, b| a.at.cmp(&b.at).then(b.event.cmp(&a.event)));
    Ok(all.into_iter().map(|e| (e.event, e.file_ts)).collect())
}

fn ms(file: DateTime<Utc>) -> u64 {
    file.timestamp_millis() as u64
}

async fn unresolved(harness: &IcebergTestHarness) -> anyhow::Result<Vec<Burn>> {
    common::iceberg_reader(harness).await?.unresolved().await
}

async fn record_event(
    harness: &IcebergTestHarness,
    event: Event,
    burn: &Burn,
) -> anyhow::Result<()> {
    burn_events::record(
        &common::burn_writers(harness).await?.burn_events,
        &common::iceberg_reader(harness).await?,
        event,
        burn,
    )
    .await
}

/// A burn the event log names for the given files, at what they cost, as if
/// sent and then left in flight.
async fn burn_in_flight(
    harness: &IcebergTestHarness,
    files: &[DateTime<Utc>],
) -> anyhow::Result<Burn> {
    let file_ts: Vec<u64> = files.iter().map(|f| ms(*f)).collect();
    let rows = common::iceberg_reader(harness)
        .await?
        .burn(&payer(), &file_ts)
        .await?;
    let burn = Burn::new(
        Signature::new_unique(),
        Source::EventLog,
        payer(),
        pending_burns::total_dcs(&rows)?,
        pending_burns::total_rewardable_bytes(&rows),
        100,
        files.iter().copied(),
    );
    record_event(harness, Event::Submitted, &burn).await?;
    Ok(burn)
}

async fn burned_dc(harness: &IcebergTestHarness) -> anyhow::Result<u64> {
    Ok(burned_session::get_all(harness.trino())
        .await?
        .iter()
        .map(|b| b.num_dcs)
        .sum())
}

#[tokio::test]
async fn burn_logs_submitted_and_burned() -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::with(&[(&payer(), 1_000_000)]).await;
    let burner = burner(&harness, &solana).await?;
    let first = ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;
    let second = ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;

    burner.burn().await?;

    let logged = burn_event::get_all(harness.trino()).await?;
    let submitted = logged
        .iter()
        .find(|e| e.event == "submitted")
        .expect("submitted");
    assert_eq!(submitted.source, "event_log");
    assert_eq!(submitted.payer, payer().to_string());
    assert_eq!(submitted.dc_amount, bytes_to_dc(2_000_000));
    assert_eq!(submitted.file_ts, vec![ms(first), ms(second)]);
    assert_eq!(
        events(&harness).await?,
        vec![
            ("submitted".into(), vec![ms(first), ms(second)]),
            ("burned".into(), vec![ms(first), ms(second)]),
        ]
    );

    let burned = burned_session::get_all(harness.trino()).await?;
    assert_eq!(burned.len(), 1);
    assert_eq!(burned[0].signature, Some(submitted.signature.clone()));
    assert!(common::burnable(&harness).await?.is_empty());

    Ok(())
}

#[tokio::test]
async fn burn_that_never_lands_logs_failed() -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::with(&[(&payer(), 1_000_000)]).await;
    solana.fail_submissions().await;
    solana.add_confirmed(Signature::new_unique()).await;
    solana.advance_block_height_by(100).await;
    let burner = burner(&harness, &solana).await?;
    let file = ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;

    burner.burn().await?;

    assert_eq!(
        events(&harness).await?,
        vec![
            ("submitted".into(), vec![ms(file)]),
            ("failed".into(), vec![ms(file)]),
        ]
    );
    assert!(burned_session::get_all(harness.trino()).await?.is_empty());
    assert_eq!(common::burnable(&harness).await?.len(), 1, "still to burn");

    Ok(())
}

#[tokio::test]
async fn burned_sessions_written_before_a_crash_are_not_written_again() -> anyhow::Result<()> {
    // A burn landed and its burned sessions were written, then the process
    // died before the burn was logged. The next cycle records it again, and
    // must not add a second set of burned sessions.
    let harness = common::setup_iceberg().await?;
    let file = ingest(
        &harness,
        &[(&hotspot(1), 1_000_000), (&hotspot(2), 1_000_000)],
    )
    .await?;
    let burn = burn_in_flight(&harness, &[file]).await?;

    // What the crashed attempt wrote before dying.
    let rows = common::iceberg_reader(&harness)
        .await?
        .burn(&burn.payer, &burn.file_ts)
        .await?;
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
    common::burn_writers(&harness)
        .await?
        .burned_sessions
        .write_idempotent(&format!("burned:{}", burn.signature), sessions)
        .await?;

    let solana = TestSolanaClientMap::default();
    let burner = burner(&harness, &solana).await?;
    burner.resolve_burns().await?;

    assert!(unresolved(&harness).await?.is_empty());
    assert_eq!(burned_session::get_all(harness.trino()).await?.len(), 2);

    Ok(())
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

#[tokio::test]
async fn resolves_a_burn_left_in_flight_that_landed() -> anyhow::Result<()> {
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::default();
    let burner = burner(&harness, &solana).await?;
    let burned_file = ingest(
        &harness,
        &[(&hotspot(1), 1_000_000), (&hotspot(2), 500_000)],
    )
    .await?;
    let burn = burn_in_flight(&harness, &[burned_file]).await?;
    let later_file = ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;

    burner.resolve_burns().await?;

    assert_eq!(
        events(&harness).await?,
        vec![
            ("submitted".into(), vec![ms(burned_file)]),
            ("burned".into(), vec![ms(burned_file)]),
        ]
    );
    let burned = burned_session::get_all(harness.trino()).await?;
    assert_eq!(burned.len(), 2, "one per hotspot");
    assert!(burned
        .iter()
        .all(|b| b.signature == Some(burn.signature.to_string())));
    assert_eq!(burned_dc(&harness).await?, burn.dc_amount);

    let left = common::burnable(&harness).await?;
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].last_timestamp(), later_file);

    // Counted once, as burned.
    assert_eq!(
        counted_dc(&snapshotter),
        (burn.dc_amount, 0, burn.dc_amount)
    );

    Ok(())
}

#[tokio::test]
async fn a_burn_whose_sessions_do_not_add_up_is_not_recorded() -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::default();
    let burner = burner(&harness, &solana).await?;
    let file = ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;
    let burn = Burn::new(
        Signature::new_unique(),
        Source::EventLog,
        payer(),
        bytes_to_dc(1_000_000),
        1_000_001,
        100,
        [file],
    );
    record_event(&harness, Event::Submitted, &burn).await?;

    let err = burner.resolve_burns().await.unwrap_err();
    assert!(
        err.to_string().contains("but its sessions come to"),
        "{err:#}"
    );
    assert_eq!(unresolved(&harness).await?.len(), 1);
    assert!(burned_session::get_all(harness.trino()).await?.is_empty());

    Ok(())
}

#[tokio::test]
async fn a_burn_whose_sessions_price_differently_now_is_recorded() -> anyhow::Result<()> {
    // What a ticket processed after the burn was sent does: the same
    // sessions, at a different price than the one charged.
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::default();
    let burner = burner(&harness, &solana).await?;
    let file = ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;
    let burn = Burn::new(
        Signature::new_unique(),
        Source::EventLog,
        payer(),
        bytes_to_dc(1_000_000) + 1,
        1_000_000,
        100,
        [file],
    );
    record_event(&harness, Event::Submitted, &burn).await?;

    burner.resolve_burns().await?;

    assert_eq!(
        events(&harness).await?,
        vec![
            ("submitted".into(), vec![ms(file)]),
            ("burned".into(), vec![ms(file)]),
        ]
    );
    assert_eq!(
        burned_dc(&harness).await?,
        bytes_to_dc(1_000_000),
        "written at today's price"
    );
    assert!(common::burnable(&harness).await?.is_empty());

    Ok(())
}

#[tokio::test]
async fn resolves_a_burn_left_in_flight_that_failed() -> anyhow::Result<()> {
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::default();
    solana.add_confirmed(Signature::new_unique()).await;
    solana.advance_block_height_by(100).await;
    let burner = burner(&harness, &solana).await?;
    let file = ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;
    let burn = burn_in_flight(&harness, &[file]).await?;
    assert!(
        common::burnable(&harness).await?.is_empty(),
        "claimed while in flight"
    );

    burner.resolve_burns().await?;

    assert_eq!(
        events(&harness).await?,
        vec![
            ("submitted".into(), vec![ms(file)]),
            ("failed".into(), vec![ms(file)]),
        ]
    );
    assert!(burned_session::get_all(harness.trino()).await?.is_empty());
    let left = common::iceberg_reader(&harness)
        .await?
        .rollup(DateTime::UNIX_EPOCH)
        .await?;
    assert_eq!(left.len(), 1, "burnable again");
    assert_eq!(left[0].total_dcs, burn.dc_amount);

    assert_eq!(counted_dc(&snapshotter), (0, burn.dc_amount, 0));

    Ok(())
}

#[tokio::test]
async fn a_pending_txns_burn_left_unresolved_only_logs_its_outcome() -> anyhow::Result<()> {
    // Burned by the pending_txns burn, which wrote its burned sessions when it
    // settled the pending txn but never logged the outcome.
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::default();
    let burner = burner(&harness, &solana).await?;
    let file = ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;
    let burn = Burn::new(
        Signature::new_unique(),
        Source::PendingTxns,
        payer(),
        10,
        1_000_000,
        100,
        [file],
    );
    record_event(&harness, Event::Submitted, &burn).await?;

    burner.resolve_burns().await?;

    assert_eq!(
        events(&harness).await?,
        vec![
            ("submitted".into(), vec![ms(file)]),
            ("burned".into(), vec![ms(file)]),
        ]
    );
    assert!(
        burned_session::get_all(harness.trino()).await?.is_empty(),
        "the pending_txns burn wrote them; writing them again would pay twice"
    );
    assert_eq!(
        counted_dc(&snapshotter),
        (0, 0, 0),
        "the pending_txns burn counted it when it settled the pending txn"
    );

    Ok(())
}

#[tokio::test]
async fn a_failed_pending_txns_burn_left_unresolved_only_logs_its_outcome() -> anyhow::Result<()> {
    // As above, but the burn failed. The pending_txns burn released its
    // sessions and counted it as failed, so only the outcome is logged here.
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::default();
    let burner = burner(&harness, &solana).await?;
    let file = ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;
    let burn = Burn::new(
        Signature::new_unique(),
        Source::PendingTxns,
        payer(),
        10,
        1_000_000,
        100,
        [file],
    );
    solana.add_failed(burn.signature).await;
    record_event(&harness, Event::Submitted, &burn).await?;

    burner.resolve_burns().await?;

    assert_eq!(
        events(&harness).await?,
        vec![
            ("submitted".into(), vec![ms(file)]),
            ("failed".into(), vec![ms(file)]),
        ]
    );
    assert_eq!(
        counted_dc(&snapshotter),
        (0, 0, 0),
        "the pending_txns burn counted it when it settled the pending txn"
    );

    Ok(())
}

#[tokio::test]
async fn burning_waits_while_a_burn_is_unresolved() -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::with(&[(&payer(), 1_000_000)]).await;
    solana.fail_height_reads(1).await;
    let burner = burner(&harness, &solana).await?;
    let file = ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;
    ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;
    burn_in_flight(&harness, &[file]).await?;

    // The chain can't be reached, so the burn stays unresolved.
    assert!(burner.confirm_and_burn().await.is_err());
    let err = burner.burn().await.unwrap_err();
    assert!(err.to_string().contains("burns are unresolved"), "{err:#}");
    assert!(burned_session::get_all(harness.trino()).await?.is_empty());

    Ok(())
}

#[tokio::test]
async fn a_file_ingested_while_a_burn_is_in_flight_is_burned_next_cycle() -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::with(&[(&payer(), 10_000_000)]).await;
    solana.fail_submissions().await;
    solana.fail_height_reads(1).await;
    let burner = burner(&harness, &solana).await?;
    let in_flight = ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;

    // The send fails and the chain can't be reached: the burn is in flight.
    burner.burn().await?;
    assert_eq!(unresolved(&harness).await?.len(), 1);

    let arrives_later = ingest(&harness, &[(&hotspot(1), 3_000_000)]).await?;
    let left = common::burnable(&harness).await?;
    assert!(
        left.iter().all(|row| row.last_timestamp() == arrives_later),
        "only the later file is left to burn while the first is in flight"
    );

    // The chain is back: the first burn landed, and the later file is burned
    // on its own.
    burner.confirm_and_burn().await?;

    let outcomes: Vec<_> = events(&harness)
        .await?
        .into_iter()
        .filter(|(event, _)| event != "submitted")
        .collect();
    assert_eq!(
        outcomes,
        vec![
            ("burned".into(), vec![ms(in_flight)]),
            ("burned".into(), vec![ms(arrives_later)]),
        ]
    );
    assert_eq!(
        burned_dc(&harness).await?,
        bytes_to_dc(1_000_000) + bytes_to_dc(3_000_000)
    );
    assert!(common::burnable(&harness).await?.is_empty());

    Ok(())
}

#[tokio::test]
async fn a_failed_burns_files_go_into_the_next_bigger_burn_once() -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let failed_file = ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;

    // Never lands.
    let failing = TestSolanaClientMap::with(&[(&payer(), 10_000_000)]).await;
    failing.fail_submissions().await;
    failing.add_confirmed(Signature::new_unique()).await;
    failing.advance_block_height_by(100).await;
    let burner_that_fails = burner(&harness, &failing).await?;
    burner_that_fails.burn().await?;

    let next_file = ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;
    let working = TestSolanaClientMap::with(&[(&payer(), 10_000_000)]).await;
    let burner_that_works = burner(&harness, &working).await?;
    burner_that_works.confirm_and_burn().await?;

    let outcomes: Vec<_> = events(&harness)
        .await?
        .into_iter()
        .filter(|(event, _)| event != "submitted")
        .collect();
    assert_eq!(
        outcomes,
        vec![
            ("failed".into(), vec![ms(failed_file)]),
            ("burned".into(), vec![ms(failed_file), ms(next_file)]),
        ]
    );
    // Both files' bytes go through one conversion.
    assert_eq!(burned_dc(&harness).await?, bytes_to_dc(2_000_000));

    burner_that_works.confirm_and_burn().await?;
    assert_eq!(events(&harness).await?.len(), 4, "nothing left to burn");

    Ok(())
}

#[tokio::test]
async fn a_burn_logged_but_never_sent_is_released_and_burned_again() -> anyhow::Result<()> {
    // The process died after logging a burn and before sending it.
    let harness = common::setup_iceberg().await?;
    let file = ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;
    let never_sent = burn_in_flight(&harness, &[file]).await?;

    let solana = TestSolanaClientMap::with(&[(&payer(), 10_000_000)]).await;
    solana.add_confirmed(Signature::new_unique()).await;
    solana
        .set_block_height(never_sent.last_valid_block_height + 151)
        .await;
    let burner = burner(&harness, &solana).await?;

    burner.confirm_and_burn().await?;

    let outcomes: Vec<_> = events(&harness)
        .await?
        .into_iter()
        .filter(|(event, _)| event != "submitted")
        .collect();
    assert_eq!(
        outcomes,
        vec![
            ("failed".into(), vec![ms(file)]),
            ("burned".into(), vec![ms(file)]),
        ]
    );
    assert_eq!(burned_dc(&harness).await?, never_sent.dc_amount);

    Ok(())
}

#[tokio::test]
async fn burning_needs_the_floor() -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let solana = TestSolanaClientMap::with(&[(&payer(), 10_000_000)]).await;
    let burner = Burner::new(
        solana,
        0,
        std::time::Duration::default(),
        common::burn_writers(&harness).await?,
        common::iceberg_reader(&harness).await?,
    );
    ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;

    let err = burner.burn().await.unwrap_err();
    assert!(
        err.to_string().contains("burn_events_floor is not set"),
        "{err:#}"
    );
    assert!(burned_session::get_all(harness.trino()).await?.is_empty());

    Ok(())
}

#[tokio::test]
async fn nothing_before_the_floor_is_burned() -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;
    let floor = common::next_file_ts();
    let after = ingest(&harness, &[(&hotspot(1), 3_000_000)]).await?;

    let left = common::iceberg_reader(&harness)
        .await?
        .rollup(floor)
        .await?;
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].rows.len(), 1);
    assert_eq!(left[0].rows[0].last_timestamp(), after);

    Ok(())
}

#[tokio::test]
async fn a_burn_cannot_both_land_and_fail() -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let burn = Burn::new(
        Signature::new_unique(),
        Source::EventLog,
        payer(),
        1,
        1_000_000,
        100,
        [common::next_file_ts()],
    );
    record_event(&harness, Event::Submitted, &burn).await?;
    record_event(&harness, Event::Burned, &burn).await?;
    record_event(&harness, Event::Burned, &burn).await?;

    let err = record_event(&harness, Event::Failed, &burn)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("already burned"), "{err:#}");
    assert_eq!(events(&harness).await?.len(), 2, "logging again is a no-op");

    Ok(())
}

#[tokio::test]
async fn the_log_is_read_at_its_last_commit() -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let reader = common::iceberg_reader(&harness).await?;
    let file = ingest(&harness, &[(&hotspot(1), 1_000_000)]).await?;
    let burn = Burn::new(
        Signature::new_unique(),
        Source::EventLog,
        payer(),
        10,
        1_000_000,
        100,
        [file],
    );

    record_event(&harness, Event::Submitted, &burn).await?;
    assert!(
        reader.rollup(DateTime::UNIX_EPOCH).await?.is_empty(),
        "claimed while in flight"
    );

    record_event(&harness, Event::Failed, &burn).await?;
    assert_eq!(
        reader.rollup(DateTime::UNIX_EPOCH).await?.len(),
        1,
        "free again once failed"
    );

    Ok(())
}

#[tokio::test]
async fn a_file_shared_by_two_payers_is_burned_once_for_each() -> anyhow::Result<()> {
    // One ingest file carries sessions for two payers. A burn claims the file
    // for its own payer only, so one payer burning doesn't stop the other's
    // sessions in the same file from being burned later.
    let harness = common::setup_iceberg().await?;
    let (funded, broke) = (hotspot(100), hotspot(101));
    let file = common::seed_sessions(
        &harness,
        &[
            (&funded, &hotspot(1), 1_000_000),
            (&broke, &hotspot(2), 3_000_000),
        ],
    )
    .await?;

    let solana = TestSolanaClientMap::with(&[(&funded, 10_000_000), (&broke, 0)]).await;
    let burner = burner(&harness, &solana).await?;
    burner.confirm_and_burn().await?;

    let left = common::iceberg_reader(&harness)
        .await?
        .rollup(DateTime::UNIX_EPOCH)
        .await?;
    assert_eq!(left.len(), 1, "only the payer that couldn't pay is left");
    assert_eq!(left[0].payer, broke);
    assert_eq!(left[0].rows[0].last_timestamp(), file);

    solana.insert(&broke, 10_000_000).await;
    burner.confirm_and_burn().await?;

    let outcomes: Vec<_> = events(&harness)
        .await?
        .into_iter()
        .filter(|(event, _)| event != "submitted")
        .collect();
    assert_eq!(
        outcomes,
        vec![
            ("burned".into(), vec![ms(file)]),
            ("burned".into(), vec![ms(file)]),
        ]
    );
    assert_eq!(
        burned_dc(&harness).await?,
        bytes_to_dc(1_000_000) + bytes_to_dc(3_000_000)
    );
    assert!(common::burnable(&harness).await?.is_empty());

    Ok(())
}
