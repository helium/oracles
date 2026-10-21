//! Postgres and Iceberg work out what is left to burn the same way. Every
//! cycle compares the two, so these tests hold them to agreeing exactly.

use chrono::{DateTime, Duration, Utc};
use file_store_oracles::mobile::data_transfer_multiplier::{
    DataTransferMultiplierTicket, DataTransferMultiplierTicketReport,
    VerifiedDataTransferMultiplierTicketReport,
    VerifiedDataTransferMultiplierTicketStatus as Status,
};
use helium_crypto::PublicKeyBinary;
use helium_iceberg::IcebergTestHarness;
use mobile_packet_verifier::{
    burn_events::{self, Burn, Event, Source},
    burner::Burner,
    iceberg::{multiplier_ticket_history, IcebergMultiplierTicket},
    multiplier::{db, ingestor::granted_multiplier},
    rollup,
};
use rust_decimal::{dec, Decimal};
use solana::{burn::TestSolanaClientMap, Signature};
use sqlx::PgPool;

use crate::common;

fn key(byte: u8) -> PublicKeyBinary {
    PublicKeyBinary::from(vec![byte])
}

async fn iceberg_reader(harness: &IcebergTestHarness) -> anyhow::Result<rollup::IcebergBurnReader> {
    Ok(rollup::IcebergBurnReader::new(
        trino_client::Client::from_client(harness.owned_trino().await?),
        harness.iceberg_catalog().clone(),
    ))
}

/// A burner that compares with Iceberg.
async fn burner(
    harness: &IcebergTestHarness,
    solana: &TestSolanaClientMap,
) -> anyhow::Result<Burner<TestSolanaClientMap>> {
    let burner = common::burner(
        solana.clone(),
        0,
        std::time::Duration::default(),
        common::burn_writers(harness).await?,
    )
    .with_iceberg(Some(iceberg_reader(harness).await?));
    Ok(burner)
}

/// Rule on a ticket and record it in both stores, as the multiplier ingestor
/// does: the verdict in the Iceberg history, the grant (if any) in Postgres.
async fn issue_ticket(
    pool: &PgPool,
    harness: &IcebergTestHarness,
    hotspot: &PublicKeyBinary,
    multiplier: Option<Decimal>,
    signed: DateTime<Utc>,
    received: DateTime<Utc>,
    status: Status,
) -> anyhow::Result<()> {
    let verified = VerifiedDataTransferMultiplierTicketReport {
        verified_timestamp: received,
        report: DataTransferMultiplierTicketReport {
            received_timestamp: received,
            report: DataTransferMultiplierTicket {
                hotspot_pubkey: hotspot.clone(),
                multiplier,
                timestamp: signed,
                message: "test ticket".to_string(),
                signer_pubkey: key(200),
                signature: vec![],
            },
        },
        status,
    };

    let writer = harness
        .get_table_writer::<IcebergMultiplierTicket>(multiplier_ticket_history::TABLE_NAME)
        .await?;
    writer
        .write(vec![IcebergMultiplierTicket::from(&verified)])
        .await?;

    let mut txn = pool.begin().await?;
    db::save(&mut txn, granted_multiplier(&verified).as_slice()).await?;
    txn.commit().await?;
    Ok(())
}

#[sqlx::test]
async fn iceberg_works_out_the_same_burn_as_postgres(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let (paying, broke) = (key(100), key(101));
    let (ticketed, plain) = (key(1), key(2));
    let start = Utc::now() - Duration::hours(2);

    // A grant, the same ticket resent later, and two refused tickets.
    issue_ticket(
        &pool,
        &harness,
        &ticketed,
        Some(dec!(1.5)),
        start,
        start,
        Status::Valid,
    )
    .await?;
    issue_ticket(
        &pool,
        &harness,
        &ticketed,
        Some(dec!(1.5)),
        start,
        start + Duration::minutes(1),
        Status::Valid,
    )
    .await?;
    issue_ticket(
        &pool,
        &harness,
        &plain,
        Some(dec!(5)),
        start,
        start,
        Status::InvalidSigner,
    )
    .await?;
    issue_ticket(
        &pool,
        &harness,
        &plain,
        None,
        start,
        start,
        Status::InvalidMultiplier,
    )
    .await?;

    for _ in 0..3 {
        common::seed_sessions_everywhere(
            &pool,
            &harness,
            &[
                (&paying, &ticketed, 1_234_567),
                (&paying, &plain, 250_000),
                (&broke, &ticketed, 900_000),
                (&broke, &plain, 50_000),
            ],
        )
        .await?;
    }

    let floor = DateTime::UNIX_EPOCH;
    let solana = TestSolanaClientMap::with(&[(&paying, 1_000_000_000), (&broke, 0)]).await;
    let burner = burner(&harness, &solana).await?;

    let before = burner.compare_with_iceberg(&pool, floor).await?;
    assert!(before.is_empty(), "{before:?}");
    let iceberg = iceberg_reader(&harness).await?.rollup(floor).await?;
    assert_eq!(iceberg.len(), 2);
    assert!(
        iceberg
            .iter()
            .flat_map(|burn| &burn.rows)
            .any(|row| row.multiplier() == dec!(1.5)),
        "the grant applies to the ticketed hotspot"
    );

    // One payer burns, the other can't. What's left must still agree.
    burner.confirm_and_burn(&pool).await?;

    let after = burner.compare_with_iceberg(&pool, floor).await?;
    assert!(after.is_empty(), "{after:?}");
    let left = iceberg_reader(&harness).await?.rollup(floor).await?;
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].payer, broke);

    Ok(())
}

#[sqlx::test]
async fn a_session_only_one_store_has_is_a_mismatch(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let payer = key(100);
    common::seed_sessions_everywhere(&pool, &harness, &[(&payer, &key(1), 1_000_000)]).await?;
    let only_in_postgres = common::seed_sessions(&pool, &[(&payer, &key(1), 1_000_000)]).await?;

    let solana = TestSolanaClientMap::default();
    let burner = burner(&harness, &solana).await?;
    let mismatches = burner
        .compare_with_iceberg(&pool, DateTime::UNIX_EPOCH)
        .await?;

    assert_eq!(mismatches.len(), 1);
    assert_eq!(
        mismatches[0].files_only_in_first,
        vec![only_in_postgres.timestamp_millis()]
    );
    assert!(mismatches[0].files_only_in_second.is_empty());

    Ok(())
}

#[sqlx::test]
async fn iceberg_reads_the_burn_log_at_its_last_commit(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let writers = common::burn_writers(&harness).await?;
    let iceberg = iceberg_reader(&harness).await?;
    let payer = key(100);
    let file =
        common::seed_sessions_everywhere(&pool, &harness, &[(&payer, &key(1), 1_000_000)]).await?;

    let burn = Burn::new(
        Signature::new_unique(),
        Source::EventLog,
        payer.clone(),
        10,
        1_000_000,
        100,
        [file],
    );
    for event in [Event::Submitted, Event::Failed] {
        let mut txn = pool.begin().await?;
        burn_events::record(&mut txn, event, &burn).await?;
        txn.commit().await?;
        burn_events::sync_to_iceberg(&pool, &writers.burn_events).await?;

        let left = iceberg.rollup(DateTime::UNIX_EPOCH).await?;
        match event {
            Event::Submitted => assert!(left.is_empty(), "claimed while in flight"),
            _ => assert_eq!(left.len(), 1, "free again once failed"),
        }
    }

    Ok(())
}

#[sqlx::test]
async fn iceberg_works_out_one_burn_like_postgres(pool: PgPool) -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;
    let payer = key(100);
    issue_ticket(
        &pool,
        &harness,
        &key(1),
        Some(dec!(2)),
        Utc::now() - Duration::hours(1),
        Utc::now() - Duration::hours(1),
        Status::Valid,
    )
    .await?;
    let mut files = vec![];
    for bytes in [300_000, 700_000] {
        files.push(
            common::seed_sessions_everywhere(
                &pool,
                &harness,
                &[(&payer, &key(1), bytes), (&payer, &key(2), bytes)],
            )
            .await?
            .timestamp_millis() as u64,
        );
    }

    let mut postgres = rollup::postgres_burn(&pool, &payer, &files).await?;
    let mut iceberg = iceberg_reader(&harness).await?.burn(&payer, &files).await?;
    let order = |row: &mobile_packet_verifier::pending_burns::DataTransferSession| {
        (row.pub_key().to_string(), row.last_timestamp())
    };
    postgres.sort_by_key(order);
    iceberg.sort_by_key(order);

    assert_eq!(postgres.len(), 4);
    assert_eq!(postgres, iceberg);

    Ok(())
}
