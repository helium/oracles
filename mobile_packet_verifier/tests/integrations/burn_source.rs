//! Burning from Iceberg instead of Postgres, and switching between the two.
//!
//! Both stores are written whichever is read, so the switch can go either way
//! at any time, including while a burn the other side made is in flight.

use chrono::{DateTime, Utc};
use helium_crypto::PublicKeyBinary;
use helium_iceberg::IcebergTestHarness;
use mobile_packet_verifier::{
    burn_events::{self, Burn, Event, Source, POSTGRES_RETIRED},
    burner::{BurnSource, Burner},
    bytes_to_dc,
    iceberg::{burn_event, burned_session, IcebergBurnEvent},
    pending_burns, rollup,
};
use solana::{burn::TestSolanaClientMap, Signature};
use sqlx::PgPool;

use crate::common;

fn key(byte: u8) -> PublicKeyBinary {
    PublicKeyBinary::from(vec![byte])
}

/// A burner reading from `source`.
async fn burner(
    harness: &IcebergTestHarness,
    solana: &TestSolanaClientMap,
    source: BurnSource,
) -> anyhow::Result<Burner<TestSolanaClientMap>> {
    let burner = common::burner(
        solana.clone(),
        0,
        std::time::Duration::default(),
        common::burn_writers(harness).await?,
    )
    .with_iceberg(Some(rollup::IcebergBurnReader::new(
        trino_client::Client::from_client(harness.owned_trino().await?),
        harness.iceberg_catalog().clone(),
    )))
    .with_source(source);
    Ok(burner)
}

/// `(files, event)` for every outcome logged in Postgres, oldest first.
async fn outcomes(pool: &PgPool) -> anyhow::Result<Vec<(Vec<i64>, String)>> {
    Ok(sqlx::query_as(
        "SELECT file_ts, event FROM burn_events WHERE event IN ('burned', 'failed') ORDER BY at",
    )
    .fetch_all(pool)
    .await?)
}

async fn burned_dc(harness: &IcebergTestHarness, payer: &PublicKeyBinary) -> anyhow::Result<u64> {
    Ok(burned_session::get_all(harness.trino())
        .await?
        .iter()
        .filter(|b| b.payer == payer.to_string())
        .map(|b| b.num_dcs)
        .sum())
}

#[sqlx::test]
async fn burning_from_iceberg_burns_what_postgres_would(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let (first, second) = (key(100), key(101));
    for _ in 0..2 {
        common::seed_sessions_everywhere(
            &pool,
            &harness,
            &[
                (&first, &key(1), 1_234_567),
                (&first, &key(2), 70_000),
                (&second, &key(1), 2_000_000),
            ],
        )
        .await?;
    }
    let owed = rollup::postgres(&pool, DateTime::UNIX_EPOCH).await?;

    let solana = TestSolanaClientMap::with(&[(&first, 1_000_000), (&second, 1_000_000)]).await;
    let burner = burner(&harness, &solana, BurnSource::Iceberg).await?;
    burner.confirm_and_burn(&pool).await?;

    for payer_owed in &owed {
        assert_eq!(
            burned_dc(&harness, &payer_owed.payer).await?,
            payer_owed.total_dcs,
            "{} burned what postgres said it owed",
            payer_owed.payer
        );
    }
    assert_eq!(outcomes(&pool).await?.len(), 2);
    assert!(rollup::postgres(&pool, DateTime::UNIX_EPOCH)
        .await?
        .is_empty());
    assert!(
        pending_burns::get_all(&pool).await?.is_empty(),
        "postgres is kept up to date, so it can be burned from again"
    );

    Ok(())
}

/// Make a burn and leave it in flight: the send fails and the chain can't be
/// reached to settle it.
async fn leave_a_burn_in_flight(
    pool: &PgPool,
    harness: &IcebergTestHarness,
    source: BurnSource,
) -> anyhow::Result<()> {
    let solana = TestSolanaClientMap::with(&[(&key(100), 1_000_000)]).await;
    solana.fail_submissions().await;
    solana.fail_height_reads(1).await;
    let burner = burner(harness, &solana, source).await?;
    burner.burn(pool).await?;
    assert_eq!(burn_events::unresolved(pool).await?.len(), 1);
    Ok(())
}

async fn switching_settles_the_other_sides_burn(
    pool: PgPool,
    from: BurnSource,
    to: BurnSource,
) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let payer = key(100);
    let in_flight =
        common::seed_sessions_everywhere(&pool, &harness, &[(&payer, &key(1), 1_000_000)]).await?;
    leave_a_burn_in_flight(&pool, &harness, from).await?;
    let later =
        common::seed_sessions_everywhere(&pool, &harness, &[(&payer, &key(1), 3_000_000)]).await?;

    let solana = TestSolanaClientMap::with(&[(&payer, 1_000_000)]).await;
    let burner = burner(&harness, &solana, to).await?;
    burner.confirm_and_burn(&pool).await?;

    assert_eq!(
        outcomes(&pool).await?,
        vec![
            (vec![in_flight.timestamp_millis()], "burned".into()),
            (vec![later.timestamp_millis()], "burned".into()),
        ]
    );
    assert_eq!(
        burned_dc(&harness, &payer).await?,
        bytes_to_dc(1_000_000) + bytes_to_dc(3_000_000)
    );
    assert!(burner
        .compare_with_iceberg(&pool, DateTime::UNIX_EPOCH)
        .await?
        .is_empty());

    Ok(())
}

#[sqlx::test]
async fn switching_to_iceberg_settles_a_burn_postgres_left_in_flight(
    pool: PgPool,
) -> anyhow::Result<()> {
    switching_settles_the_other_sides_burn(pool, BurnSource::Postgres, BurnSource::Iceberg).await
}

#[sqlx::test]
async fn switching_back_to_postgres_settles_a_burn_iceberg_left_in_flight(
    pool: PgPool,
) -> anyhow::Result<()> {
    switching_settles_the_other_sides_burn(pool, BurnSource::Iceberg, BurnSource::Postgres).await
}

#[sqlx::test]
async fn a_burn_logged_only_in_postgres_is_copied_before_iceberg_settles_it(
    pool: PgPool,
) -> anyhow::Result<()> {
    // The process died after logging a burn in Postgres, before copying it
    // to Iceberg, so it was never sent.
    let harness = common::setup_iceberg().await?;
    let payer = key(100);
    let file =
        common::seed_sessions_everywhere(&pool, &harness, &[(&payer, &key(1), 1_000_000)]).await?;
    let never_sent = Burn::new(
        Signature::new_unique(),
        Source::EventLog,
        payer.clone(),
        bytes_to_dc(1_000_000),
        1_000_000,
        100,
        [file],
    );
    let mut txn = pool.begin().await?;
    burn_events::record(&mut txn, Event::Submitted, &never_sent).await?;
    txn.commit().await?;

    let solana = TestSolanaClientMap::with(&[(&payer, 1_000_000)]).await;
    solana.add_confirmed(Signature::new_unique()).await;
    solana.set_block_height(100 + 151).await;
    let burner = burner(&harness, &solana, BurnSource::Iceberg).await?;
    burner.confirm_and_burn(&pool).await?;

    assert_eq!(
        outcomes(&pool).await?,
        vec![
            (vec![file.timestamp_millis()], "failed".into()),
            (vec![file.timestamp_millis()], "burned".into()),
        ]
    );
    assert_eq!(burned_dc(&harness, &payer).await?, bytes_to_dc(1_000_000));

    Ok(())
}

#[sqlx::test]
async fn burning_from_postgres_stops_once_postgres_is_retired(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let payer = key(100);
    common::seed_sessions_everywhere(&pool, &harness, &[(&payer, &key(1), 1_000_000)]).await?;
    common::burn_writers(&harness)
        .await?
        .burn_events
        .write(vec![IcebergBurnEvent {
            event: POSTGRES_RETIRED.to_string(),
            signature: POSTGRES_RETIRED.to_string(),
            source: Source::EventLog.as_str().to_string(),
            payer: String::new(),
            dc_amount: 0,
            rewardable_bytes: 0,
            last_valid_block_height: 0,
            file_ts: vec![],
            at: Utc::now().into(),
        }])
        .await?;
    let solana = TestSolanaClientMap::with(&[(&payer, 1_000_000)]).await;

    let from_postgres = burner(&harness, &solana, BurnSource::Postgres).await?;
    let err = from_postgres.confirm_and_burn(&pool).await.unwrap_err();
    assert!(
        err.to_string().contains("moved off postgres for good"),
        "{err:#}"
    );
    assert_eq!(burned_dc(&harness, &payer).await?, 0);

    let from_iceberg = burner(&harness, &solana, BurnSource::Iceberg).await?;
    from_iceberg.confirm_and_burn(&pool).await?;
    assert_eq!(burned_dc(&harness, &payer).await?, bytes_to_dc(1_000_000));

    Ok(())
}

#[sqlx::test]
async fn burning_from_iceberg_needs_an_iceberg_reader(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    common::seed_sessions_everywhere(&pool, &harness, &[(&key(100), &key(1), 1_000_000)]).await?;
    let burner = common::burner(
        TestSolanaClientMap::with(&[(&key(100), 1_000_000)]).await,
        0,
        std::time::Duration::default(),
        common::burn_writers(&harness).await?,
    )
    .with_source(BurnSource::Iceberg);

    let err = burner.burn(&pool).await.unwrap_err();
    assert!(err.to_string().contains("no iceberg reader"), "{err:#}");

    Ok(())
}

/// Forget a file in Postgres. The next binary writes sessions to Iceberg only,
/// so this is how a file it ingested looks after a rollback to this one.
async fn only_in_iceberg(pool: &PgPool, file: DateTime<Utc>) -> anyhow::Result<()> {
    sqlx::query("DELETE FROM sessions WHERE file_ts = $1")
        .bind(file.timestamp_millis())
        .execute(pool)
        .await?;
    sqlx::query("DELETE FROM data_transfer_sessions WHERE last_timestamp = $1")
        .bind(file)
        .execute(pool)
        .await?;
    Ok(())
}

#[sqlx::test]
async fn burning_from_iceberg_takes_over_from_the_next_binary(pool: PgPool) -> anyhow::Result<()> {
    // What a rollback from the next binary leaves: sessions, burns and the
    // postgres-retired marker in Iceberg only, with two burns still in flight,
    // one that landed and one that never will. Burning from Iceberg settles
    // both and burns what is left, each file once.
    let harness = common::setup_iceberg().await?;
    let payer = key(100);
    let landed_file =
        common::seed_sessions_everywhere(&pool, &harness, &[(&payer, &key(1), 1_000_000)]).await?;
    let failed_file =
        common::seed_sessions_everywhere(&pool, &harness, &[(&payer, &key(1), 2_000_000)]).await?;
    let new_file =
        common::seed_sessions_everywhere(&pool, &harness, &[(&payer, &key(1), 3_000_000)]).await?;
    for file in [landed_file, failed_file, new_file] {
        only_in_iceberg(&pool, file).await?;
    }

    let landed = Signature::new_unique();
    let failed = Signature::new_unique();
    let events = common::burn_writers(&harness).await?.burn_events;
    for (signature, file, bytes) in [
        (landed, landed_file, 1_000_000),
        (failed, failed_file, 2_000_000),
    ] {
        events
            .write_idempotent(
                &format!("submitted:{signature}"),
                vec![IcebergBurnEvent {
                    event: Event::Submitted.as_str().to_string(),
                    signature: signature.to_string(),
                    source: Source::EventLog.as_str().to_string(),
                    payer: payer.to_string(),
                    dc_amount: bytes_to_dc(bytes),
                    rewardable_bytes: bytes,
                    last_valid_block_height: 100,
                    file_ts: vec![file.timestamp_millis() as u64],
                    at: Utc::now().into(),
                }],
            )
            .await?;
    }
    events
        .write_idempotent(
            POSTGRES_RETIRED,
            vec![IcebergBurnEvent {
                event: POSTGRES_RETIRED.to_string(),
                signature: POSTGRES_RETIRED.to_string(),
                source: Source::EventLog.as_str().to_string(),
                payer: String::new(),
                dc_amount: 0,
                rewardable_bytes: 0,
                last_valid_block_height: 0,
                file_ts: vec![],
                at: Utc::now().into(),
            }],
        )
        .await?;

    let solana = TestSolanaClientMap::with(&[(&payer, 1_000_000)]).await;
    solana.add_confirmed(landed).await;
    solana.set_block_height(100 + 151).await;
    let burner = burner(&harness, &solana, BurnSource::Iceberg).await?;
    burner.confirm_and_burn(&pool).await?;

    let ms = |file: DateTime<Utc>| file.timestamp_millis() as u64;
    let mut outcomes: Vec<(String, Vec<u64>)> = burn_event::get_all(harness.trino())
        .await?
        .into_iter()
        .filter(|e| e.event == "burned" || e.event == "failed")
        .map(|e| (e.event, e.file_ts))
        .collect();
    outcomes.sort();
    assert_eq!(
        outcomes,
        vec![
            ("burned".into(), vec![ms(landed_file)]),
            ("burned".into(), vec![ms(failed_file), ms(new_file)]),
            ("failed".into(), vec![ms(failed_file)]),
        ]
    );
    assert_eq!(
        burned_dc(&harness, &payer).await?,
        bytes_to_dc(1_000_000) + bytes_to_dc(5_000_000),
        "the landed burn's sessions once, then the rest in one burn"
    );

    let reader = rollup::IcebergBurnReader::new(
        trino_client::Client::from_client(harness.owned_trino().await?),
        harness.iceberg_catalog().clone(),
    );
    assert!(reader.unresolved().await?.is_empty());
    assert!(reader.rollup(DateTime::UNIX_EPOCH).await?.is_empty());

    Ok(())
}
