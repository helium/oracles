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

/// The burn tables are gone, and the other tables are not.
#[sqlx::test]
async fn migrations_drop_the_burn_tables(pool: PgPool) -> anyhow::Result<()> {
    async fn exists(pool: &PgPool, table: &str) -> anyhow::Result<bool> {
        Ok(sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(table)
            .fetch_one(pool)
            .await?)
    }

    for dropped in [
        "data_transfer_sessions",
        "pending_data_transfer_sessions",
        "pending_txns",
        "data_transfer_multipliers",
        "burn_events",
        "sessions",
    ] {
        assert!(!exists(&pool, dropped).await?, "{dropped} is dropped");
    }
    for kept in ["files_processed", "event_ids", "hotspot_bans"] {
        assert!(exists(&pool, kept).await?, "{kept} is kept");
    }

    Ok(())
}
