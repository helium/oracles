use helium_crypto::PublicKeyBinary;
use helium_iceberg::IcebergTestHarness;
use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use mobile_packet_verifier::{burner::Burner, iceberg::burned_session};
use solana::{burn::TestSolanaClientMap, Signature};
use std::collections::HashMap;

use crate::common;

#[tokio::test]
async fn burn_checks_for_sufficient_balance() -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;

    let payer_insufficent = PublicKeyBinary::from(vec![1]);
    let payer_sufficient = PublicKeyBinary::from(vec![2]);
    const ORIGINAL_BALANCE: u64 = 10_000;

    let solana_network = TestSolanaClientMap::with(&[
        (&payer_insufficent, ORIGINAL_BALANCE),
        (&payer_sufficient, ORIGINAL_BALANCE),
    ])
    .await;

    common::seed_sessions(
        &harness,
        &[
            (&payer_insufficent, &payer_insufficent, 2_000_000_000), // exceed balance
            (&payer_sufficient, &payer_sufficient, 1_000_000),       // within balance
        ],
    )
    .await?;

    let burner = common::burner(
        &harness,
        solana_network.clone(),
        0,
        std::time::Duration::default(),
    )
    .await?;

    burner.burn().await?;

    // 1 burn succeeded, the other payer has insufficient balance
    let left = common::burnable(&harness).await?;
    assert_eq!(left.len(), 1, "1 burn left");

    assert_eq!(
        solana_network.get_payer_balance(&payer_insufficent).await,
        ORIGINAL_BALANCE,
        "original balance"
    );
    assert!(
        solana_network.get_payer_balance(&payer_sufficient).await < ORIGINAL_BALANCE,
        "reduced balance"
    );

    let iceberg_burns = burned_session::get_all(harness.trino()).await?;
    assert_eq!(iceberg_burns.len(), 1);

    Ok(())
}

/// One payer with sessions ready to burn and the balance to pay for them,
/// and a burner whose settle loop tolerates `rpc_errors` failed reads.
async fn burn_setup(
    harness: &IcebergTestHarness,
    solana_network: &TestSolanaClientMap,
    rpc_errors: usize,
) -> anyhow::Result<(PublicKeyBinary, Burner<TestSolanaClientMap>)> {
    let payer = PublicKeyBinary::from(vec![0]);
    let pubkey = PublicKeyBinary::from(vec![1]);
    common::seed_sessions(harness, &[(&payer, &pubkey, 1_000)]).await?;
    solana_network.insert(&payer, 10_000).await;

    let burner = common::burner(
        harness,
        solana_network.clone(),
        rpc_errors,
        std::time::Duration::default(),
    )
    .await?;
    Ok((payer, burner))
}

async fn unresolved(harness: &IcebergTestHarness) -> anyhow::Result<usize> {
    Ok(common::iceberg_reader(harness)
        .await?
        .unresolved()
        .await?
        .len())
}

#[tokio::test]
async fn failed_submission_that_landed_is_burned() -> anyhow::Result<()> {
    // The send reports an error, but the burn landed. Settling it straight
    // away finds that and records the burn.
    let harness = common::setup_iceberg().await?;
    let solana_network = TestSolanaClientMap::default();
    solana_network.fail_submissions().await;
    let (_payer, burner) = burn_setup(&harness, &solana_network, 0).await?;

    burner.burn().await?;

    assert_eq!(unresolved(&harness).await?, 0);
    assert!(common::burnable(&harness).await?.is_empty());
    assert_eq!(burned_session::get_all(harness.trino()).await?.len(), 1);

    Ok(())
}

#[tokio::test]
async fn failed_submission_that_never_lands_leaves_sessions_to_burn() -> anyhow::Result<()> {
    // The send reports an error and the burn never finalizes. Settling waits
    // for the blockhash to expire, and the sessions are left for the next
    // burn.
    let harness = common::setup_iceberg().await?;
    let solana_network = TestSolanaClientMap::default();
    solana_network.fail_submissions().await;
    solana_network.add_confirmed(Signature::new_unique()).await;
    solana_network.advance_block_height_by(100).await;
    let (payer, burner) = burn_setup(&harness, &solana_network, 0).await?;

    burner.burn().await?;

    assert_eq!(unresolved(&harness).await?, 0);
    let left = common::burnable(&harness).await?;
    assert_eq!(left.len(), 1, "sessions are back for burning");
    assert!(burned_session::get_all(harness.trino()).await?.is_empty());
    assert_eq!(
        common::iceberg_reader(&harness)
            .await?
            .rollup(chrono::DateTime::UNIX_EPOCH)
            .await?[0]
            .payer,
        payer
    );

    Ok(())
}

#[tokio::test]
async fn settle_retries_rpc_errors_up_to_the_limit() -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let solana_network = TestSolanaClientMap::default();
    solana_network.fail_submissions().await;
    solana_network.fail_height_reads(2).await;
    let (_payer, burner) = burn_setup(&harness, &solana_network, 2).await?;

    burner.burn().await?;

    assert_eq!(unresolved(&harness).await?, 0);
    assert_eq!(burned_session::get_all(harness.trino()).await?.len(), 1);

    Ok(())
}

#[tokio::test]
async fn settle_past_the_rpc_error_limit_leaves_txn_for_next_cycle() -> anyhow::Result<()> {
    // Giving up must not release the burn: it may have landed. It stays
    // unresolved in the event log, and the next cycle settles it.
    let harness = common::setup_iceberg().await?;
    let solana_network = TestSolanaClientMap::default();
    solana_network.fail_submissions().await;
    solana_network.fail_height_reads(3).await;
    let (_payer, burner) = burn_setup(&harness, &solana_network, 2).await?;

    burner.burn().await?;

    assert_eq!(unresolved(&harness).await?, 1);
    assert!(burned_session::get_all(harness.trino()).await?.is_empty());

    // The RPC recovers by the next cycle.
    burner.resolve_burns().await?;

    assert_eq!(unresolved(&harness).await?, 0);
    assert_eq!(burned_session::get_all(harness.trino()).await?.len(), 1);

    Ok(())
}

#[tokio::test]
async fn settle_gives_up_at_the_timeout_and_leaves_txn_for_next_cycle() -> anyhow::Result<()> {
    // The burn neither finalizes nor expires, so it could still land. Giving
    // up at the timeout must leave it unresolved, both after the send and in
    // the next cycle.
    let harness = common::setup_iceberg().await?;
    let solana_network = TestSolanaClientMap::default();
    solana_network.fail_submissions().await;
    solana_network.add_confirmed(Signature::new_unique()).await;
    let (_payer, burner) = burn_setup(&harness, &solana_network, 0).await?;
    let burner = burner.with_settle_timeout(std::time::Duration::ZERO);

    burner.burn().await?;

    assert_eq!(unresolved(&harness).await?, 1);
    assert!(burned_session::get_all(harness.trino()).await?.is_empty());

    let err = burner.resolve_burns().await.unwrap_err();
    assert!(format!("{err:#}").contains("still pending"), "{err:#}");
    assert_eq!(unresolved(&harness).await?, 1);
    assert!(
        common::burnable(&harness).await?.is_empty(),
        "its sessions stay claimed"
    );

    Ok(())
}

/// What `burned` and `burned_dc_by_multiplier` counted for one payer.
#[derive(Debug, Default, PartialEq, Eq)]
struct Counted {
    burned: u64,
    failed: u64,
    by_multiplier: u64,
}

/// What each payer had counted since the last call. Taking a snapshot resets
/// every counter, so each call sees only the steps since the one before.
fn take_counted(snapshotter: &Snapshotter) -> HashMap<String, Counted> {
    let mut counted: HashMap<String, Counted> = HashMap::new();
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        let DebugValue::Counter(value) = value else {
            continue;
        };
        let key = key.key();
        let label = |name: &str| {
            key.labels()
                .find(|label| label.key() == name)
                .map(|label| label.value().to_string())
        };
        let Some(payer) = label("payer") else {
            continue;
        };
        let entry = counted.entry(payer).or_default();
        match (key.name(), label("success").as_deref()) {
            ("burned", Some("true")) => entry.burned += value,
            ("burned", Some("false")) => entry.failed += value,
            ("burned_dc_by_multiplier", _) => entry.by_multiplier += value,
            _ => {}
        }
    }
    counted.retain(|_, counted| *counted != Counted::default());
    counted
}

/// What the payer in [`burn_setup`] owes, before anything is burned.
async fn owed(harness: &IcebergTestHarness) -> anyhow::Result<u64> {
    Ok(common::iceberg_reader(harness)
        .await?
        .rollup(chrono::DateTime::UNIX_EPOCH)
        .await?[0]
        .total_dcs)
}

#[tokio::test]
async fn burn_sent_successfully_is_counted_once() -> anyhow::Result<()> {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _recorder = metrics::set_default_local_recorder(&recorder);

    let harness = common::setup_iceberg().await?;
    let solana_network = TestSolanaClientMap::default();
    let (payer, burner) = burn_setup(&harness, &solana_network, 0).await?;
    let total_dcs = owed(&harness).await?;

    burner.burn().await?;
    burner.resolve_burns().await?;

    let counted = take_counted(&snapshotter);
    assert_eq!(
        counted[&payer.to_string()],
        Counted {
            burned: total_dcs,
            failed: 0,
            by_multiplier: total_dcs,
        }
    );

    Ok(())
}

#[tokio::test]
async fn burn_left_unresolved_after_a_failed_send_is_counted_once() -> anyhow::Result<()> {
    // The send fails and settling gives up, so the burn stays unresolved and
    // nothing is counted yet. The next cycle settles it and counts it, once.
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _recorder = metrics::set_default_local_recorder(&recorder);

    let harness = common::setup_iceberg().await?;
    let solana_network = TestSolanaClientMap::default();
    solana_network.fail_submissions().await;
    solana_network.add_confirmed(Signature::new_unique()).await;
    let (payer, burner) = burn_setup(&harness, &solana_network, 0).await?;
    let burner = burner.with_settle_timeout(std::time::Duration::ZERO);
    let total_dcs = owed(&harness).await?;

    burner.burn().await?;
    assert!(
        take_counted(&snapshotter).is_empty(),
        "nothing is counted while the burn may still land"
    );

    let unresolved = common::iceberg_reader(&harness).await?.unresolved().await?;
    solana_network.add_confirmed(unresolved[0].signature).await;
    burner.resolve_burns().await?;
    burner.resolve_burns().await?;

    let counted = take_counted(&snapshotter);
    assert_eq!(
        counted[&payer.to_string()],
        Counted {
            burned: total_dcs,
            failed: 0,
            by_multiplier: total_dcs,
        }
    );

    Ok(())
}

#[tokio::test]
async fn failed_send_that_never_lands_is_counted_once() -> anyhow::Result<()> {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let _recorder = metrics::set_default_local_recorder(&recorder);

    let harness = common::setup_iceberg().await?;
    let solana_network = TestSolanaClientMap::default();
    solana_network.fail_submissions().await;
    solana_network.add_confirmed(Signature::new_unique()).await;
    solana_network.advance_block_height_by(100).await;
    let (payer, burner) = burn_setup(&harness, &solana_network, 0).await?;
    let total_dcs = owed(&harness).await?;

    burner.burn().await?;
    burner.resolve_burns().await?;

    let counted = take_counted(&snapshotter);
    assert_eq!(
        counted[&payer.to_string()],
        Counted {
            burned: 0,
            failed: total_dcs,
            by_multiplier: 0,
        }
    );

    Ok(())
}
