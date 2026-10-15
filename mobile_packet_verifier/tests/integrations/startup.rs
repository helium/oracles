use chrono::{DateTime, Utc};
use helium_iceberg::{FieldDefinition, IcebergTestHarness, TableDefinition};
use mobile_packet_verifier::{daemon::run_migrations, floor, iceberg};
use sqlx::PgPool;

use crate::common;

#[sqlx::test]
async fn migrations_ignore_ones_from_a_newer_binary(pool: PgPool) -> anyhow::Result<()> {
    // What a newer binary leaves behind before this one is rolled back to.
    sqlx::query(
        r#"
        INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
        VALUES (99999, 'from a newer binary', true, '\x00', 0)
        "#,
    )
    .execute(&pool)
    .await?;

    run_migrations(&pool).await?;

    Ok(())
}

#[tokio::test]
async fn writers_start_when_session_tables_have_session_keys() -> anyhow::Result<()> {
    let harness = common::setup_iceberg().await?;

    iceberg::get_writers(&harness.as_settings()).await?;

    Ok(())
}

#[tokio::test]
async fn writers_refuse_session_tables_without_session_keys() -> anyhow::Result<()> {
    // A live table created before file_ts and record_index existed, with the
    // ALTER TABLE statements not yet run.
    let harness = IcebergTestHarness::new().await?;
    harness
        .create_table(
            TableDefinition::builder(iceberg::NAMESPACE, iceberg::session::TABLE_NAME)
                .with_fields([FieldDefinition::required_string("request_pub_key")])
                .build()?,
        )
        .await?;

    let Err(err) = iceberg::get_writers(&harness.as_settings()).await else {
        panic!("writers started against a table missing file_ts and record_index");
    };
    assert!(
        err.to_string()
            .contains(r#"missing columns ["file_ts", "record_index"]"#),
        "unexpected error: {err:#}"
    );

    Ok(())
}

#[tokio::test]
async fn writers_refuse_burned_sessions_without_signature() -> anyhow::Result<()> {
    let harness = IcebergTestHarness::new().await?;
    for definition in [
        iceberg::session::table_definition()?,
        iceberg::invalid_session::table_definition()?,
        TableDefinition::builder(iceberg::NAMESPACE, iceberg::burned_session::TABLE_NAME)
            .with_fields([FieldDefinition::required_string("pub_key")])
            .build()?,
    ] {
        harness.create_table(definition).await?;
    }

    let Err(err) = iceberg::get_writers(&harness.as_settings()).await else {
        panic!("writers started against burned_sessions missing signature");
    };
    assert!(
        err.to_string()
            .contains(r#"burned_sessions is missing columns ["signature"]"#),
        "unexpected error: {err:#}"
    );

    Ok(())
}

/// `data_transfer.sessions` as it is live: created before session keys, so
/// file_ts reaches it only by ALTER TABLE. The floor check reads no other
/// columns.
async fn sessions_before_session_keys(harness: &IcebergTestHarness) -> anyhow::Result<()> {
    harness
        .create_table(
            TableDefinition::builder(iceberg::NAMESPACE, iceberg::session::TABLE_NAME)
                .with_fields([FieldDefinition::required_timestamptz(
                    "report_received_timestamp",
                )])
                .build()?,
        )
        .await?;
    Ok(())
}

async fn add_file_ts(harness: &IcebergTestHarness) -> anyhow::Result<()> {
    harness
        .trino()
        .execute(format!(
            "ALTER TABLE {}.{} ADD COLUMN file_ts BIGINT",
            iceberg::NAMESPACE,
            iceberg::session::TABLE_NAME
        ))
        .await?;
    Ok(())
}

/// A row from a binary before session keys, received at `received` (UTC).
/// Before [`add_file_ts`] its data file has no file_ts column at all.
async fn insert_keyless(harness: &IcebergTestHarness, received: &str) -> anyhow::Result<()> {
    harness
        .trino()
        .execute(format!(
            "INSERT INTO {}.{} (report_received_timestamp) VALUES (TIMESTAMP '{received} UTC')",
            iceberg::NAMESPACE,
            iceberg::session::TABLE_NAME
        ))
        .await?;
    Ok(())
}

async fn insert_keyed(harness: &IcebergTestHarness, received: &str) -> anyhow::Result<()> {
    harness
        .trino()
        .execute(format!(
            "INSERT INTO {}.{} (report_received_timestamp, file_ts) \
             VALUES (TIMESTAMP '{received} UTC', 1)",
            iceberg::NAMESPACE,
            iceberg::session::TABLE_NAME
        ))
        .await?;
    Ok(())
}

async fn check_floor(harness: &IcebergTestHarness, floor: &str) -> anyhow::Result<()> {
    let trino = trino_client::Client::from_client(harness.owned_trino().await?);
    floor::require_session_keys_from(&trino, floor.parse::<DateTime<Utc>>()?).await
}

#[tokio::test]
async fn floor_check_passes_when_keyless_rows_are_before_the_floor() -> anyhow::Result<()> {
    let harness = IcebergTestHarness::new().await?;
    sessions_before_session_keys(&harness).await?;
    insert_keyless(&harness, "2026-10-19 22:00:00").await?;
    add_file_ts(&harness).await?;
    // The binary before session keys, still running after the ALTER, was
    // replaced before the floor.
    insert_keyless(&harness, "2026-10-19 23:50:00").await?;
    insert_keyed(&harness, "2026-10-20 01:00:00").await?;

    check_floor(&harness, "2026-10-20T00:00:00Z").await
}

#[tokio::test]
async fn floor_check_refuses_keyless_rows_from_the_floor_on() -> anyhow::Result<()> {
    let harness = IcebergTestHarness::new().await?;
    sessions_before_session_keys(&harness).await?;
    // From before the ALTER, so its data file has no file_ts column.
    insert_keyless(&harness, "2026-10-20 00:30:00").await?;
    add_file_ts(&harness).await?;
    insert_keyless(&harness, "2026-10-20 02:03:00").await?;
    insert_keyed(&harness, "2026-10-20 03:00:00").await?;

    let Err(err) = check_floor(&harness, "2026-10-20T00:00:00Z").await else {
        panic!("floor check passed with rows without file_ts after the floor");
    };
    let err = err.to_string();
    assert!(
        err.contains(
            "has rows without file_ts received since 2026-10-19T23:55:00Z: \
             2 of them, the newest at 2026-10-20T02:03:00Z"
        ),
        "unexpected error: {err}"
    );
    assert!(
        err.contains("Set burn_events_floor to 2026-10-20T04:00:00Z or later"),
        "unexpected error: {err}"
    );

    // The floor it suggests passes.
    check_floor(&harness, "2026-10-20T04:00:00Z").await
}

#[tokio::test]
async fn floor_check_refuses_keyless_rows_received_just_before_the_floor() -> anyhow::Result<()> {
    // Received a minute before the floor, this report can be in a file opened
    // at the floor.
    let harness = IcebergTestHarness::new().await?;
    sessions_before_session_keys(&harness).await?;
    add_file_ts(&harness).await?;
    insert_keyless(&harness, "2026-10-19 23:59:00").await?;

    let Err(err) = check_floor(&harness, "2026-10-20T00:00:00Z").await else {
        panic!("floor check passed with a row without file_ts a minute before the floor");
    };
    assert!(
        err.to_string().contains("1 of them"),
        "unexpected error: {err}"
    );

    Ok(())
}

#[tokio::test]
async fn floor_check_requires_a_trino_catalog() -> anyhow::Result<()> {
    let settings = trino_client::Settings {
        host: "localhost".to_string(),
        port: 8080,
        user: "mobile-packet-verifier".to_string(),
        catalog: None,
        schema: None,
        secure: false,
        insecure_skip_tls_verify: false,
        auth: None,
        session_properties: Default::default(),
    };

    let Err(err) = floor::check(&settings, "2026-10-20T00:00:00Z".parse()?).await else {
        panic!("floor check ran without a trino catalog");
    };
    assert!(
        err.to_string()
            .contains("burn_events_floor is set, but [trino] catalog is not"),
        "unexpected error: {err}"
    );

    Ok(())
}

/// What an earlier binary left in Postgres: a burn it logged there and had not
/// copied to Iceberg yet.
#[sqlx::test]
async fn startup_copies_burns_an_earlier_binary_left_in_postgres(
    pool: PgPool,
) -> anyhow::Result<()> {
    use mobile_packet_verifier::{burn_events, iceberg::burn_event};

    let harness = common::setup_iceberg().await?;
    let writers = common::burn_writers(&harness).await?;
    let at = chrono::DateTime::from_timestamp_millis(1_700_000_000_000).unwrap();
    sqlx::query(
        r#"
        INSERT INTO burn_events
            (event, signature, source, payer, dc_amount, rewardable_bytes,
             last_valid_block_height, file_ts, at)
        VALUES ('submitted', $1, 'event_log', $2, 7, 7000000, 100, ARRAY[1699999999000], $3)
        "#,
    )
    .bind(solana::Signature::new_unique().to_string())
    .bind(helium_crypto::PublicKeyBinary::from(vec![0]).to_string())
    .bind(at)
    .execute(&pool)
    .await?;

    burn_events::copy_postgres_burn_events_to_iceberg(&pool, &writers.burn_events).await?;
    burn_events::copy_postgres_burn_events_to_iceberg(&pool, &writers.burn_events).await?;
    burn_events::mark_postgres_retired(&writers.burn_events).await?;

    let copied = burn_event::get_all(harness.trino()).await?;
    let submitted: Vec<_> = copied.iter().filter(|e| e.event == "submitted").collect();
    assert_eq!(submitted.len(), 1, "copied once");
    assert_eq!(submitted[0].at, at);
    assert_eq!(submitted[0].rewardable_bytes, 7_000_000);
    assert_eq!(submitted[0].file_ts, vec![1_699_999_999_000]);

    let reader = common::iceberg_reader(&harness).await?;
    assert_eq!(
        reader.unresolved().await?.len(),
        1,
        "settled from iceberg now"
    );
    assert!(
        copied
            .iter()
            .any(|e| e.event == burn_events::POSTGRES_RETIRED),
        "postgres marked retired"
    );

    Ok(())
}

#[sqlx::test]
async fn startup_refuses_pending_txns_left_by_an_earlier_binary(
    pool: PgPool,
) -> anyhow::Result<()> {
    use mobile_packet_verifier::burn_events;

    let harness = common::setup_iceberg().await?;
    sqlx::query(
        r#"
        INSERT INTO pending_txns (signature, payer, amount, time_of_submission)
        VALUES ($1, $2, 1, now())
        "#,
    )
    .bind(solana::Signature::new_unique().to_string())
    .bind(helium_crypto::PublicKeyBinary::from(vec![0]).to_string())
    .execute(&pool)
    .await?;

    let err = burn_events::copy_postgres_burn_events_to_iceberg(
        &pool,
        &common::burn_writers(&harness).await?.burn_events,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("pending txns are left"), "{err:#}");

    Ok(())
}

/// The next binary drops the Postgres burn tables. Rolled back to this one,
/// startup must still run.
#[sqlx::test]
async fn startup_runs_once_the_burn_tables_are_dropped(pool: PgPool) -> anyhow::Result<()> {
    use mobile_packet_verifier::burn_events;

    let harness = common::setup_iceberg().await?;
    sqlx::query("DROP TABLE pending_txns, burn_events")
        .execute(&pool)
        .await?;

    burn_events::copy_postgres_burn_events_to_iceberg(
        &pool,
        &common::burn_writers(&harness).await?.burn_events,
    )
    .await?;

    Ok(())
}
