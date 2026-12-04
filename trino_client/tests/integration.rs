use chrono::{NaiveDate, TimeZone, Utc};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use trino_client::{
    Client, ClientBuilder, SqlQuery, SqlStatement, Statement, TrinoFromRow, TypedStatement,
};

fn builder() -> ClientBuilder {
    let host = std::env::var("TRINO_HOST").unwrap_or_else(|_| "localhost".to_string());
    let port = std::env::var("TRINO_PORT")
        .ok()
        .and_then(|port| port.parse().ok())
        .unwrap_or(8080);

    ClientBuilder::new(host, port, "admin")
}

fn client() -> Client {
    builder().build().expect("build trino client")
}

#[derive(Debug, Clone, TrinoFromRow, Deserialize, Serialize, PartialEq)]
struct Scalars {
    n: i64,
    s: String,
    b: bool,
    d: f64,
}

#[derive(Debug, Clone, TrinoFromRow, Deserialize, Serialize, PartialEq)]
struct DateRow {
    d: NaiveDate,
}

#[derive(Debug, Clone, TrinoFromRow, Deserialize, Serialize, PartialEq)]
struct StringRow {
    s: String,
}

#[derive(Debug, Clone, TrinoFromRow, Deserialize, Serialize, PartialEq)]
struct EqRow {
    eq: bool,
}

#[tokio::test]
async fn parameterized_scalars_round_trip() -> anyhow::Result<()> {
    let sql = Statement::new("SELECT :n AS n, :s AS s, :b AS b, :d AS d")
        .bind("n", 42i64)
        .bind("s", "alice")
        .bind("b", true)
        .bind("d", 1.5_f64)
        .render()?;
    let rows: Vec<Scalars> = client().get_all_raw(sql).await?;
    assert_eq!(
        rows,
        vec![Scalars {
            n: 42,
            s: "alice".into(),
            b: true,
            d: 1.5,
        }]
    );
    Ok(())
}

#[tokio::test]
async fn parameterized_date_round_trip() -> anyhow::Result<()> {
    let d = NaiveDate::from_ymd_opt(2024, 1, 15).unwrap();
    let sql = Statement::new("SELECT :d AS d").bind("d", d).render()?;
    let rows: Vec<DateRow> = client().get_all_raw(sql).await?;
    assert_eq!(rows, vec![DateRow { d }]);
    Ok(())
}

#[tokio::test]
async fn naive_timestamp_matches_trino_literal() -> anyhow::Result<()> {
    let t = NaiveDate::from_ymd_opt(2024, 1, 15)
        .unwrap()
        .and_hms_milli_opt(12, 34, 56, 789)
        .unwrap();
    let sql = Statement::new("SELECT (TIMESTAMP '2024-01-15 12:34:56.789' = :t) AS eq")
        .bind("t", t)
        .render()?;
    let rows: Vec<EqRow> = client().get_all_raw(sql).await?;
    assert_eq!(rows, vec![EqRow { eq: true }]);
    Ok(())
}

#[tokio::test]
async fn utc_timestamp_matches_trino_literal() -> anyhow::Result<()> {
    let t = Utc
        .with_ymd_and_hms(2024, 1, 15, 12, 34, 56)
        .single()
        .unwrap();
    let sql = Statement::new("SELECT (TIMESTAMP '2024-01-15 12:34:56 UTC' = :t) AS eq")
        .bind("t", t)
        .render()?;
    let rows: Vec<EqRow> = client().get_all_raw(sql).await?;
    assert_eq!(rows, vec![EqRow { eq: true }]);
    Ok(())
}

// A nanosecond-precision literal is `timestamp(9)`; comparing it to a
// microsecond Iceberg column makes Trino cast the column, which disables
// partition pruning. Bound timestamps must always reach Trino as precision 6.
#[tokio::test]
async fn nanosecond_utc_timestamp_binds_as_precision_6() -> anyhow::Result<()> {
    let t = Utc
        .with_ymd_and_hms(2024, 1, 15, 12, 34, 56)
        .single()
        .unwrap()
        + chrono::Duration::nanoseconds(982_612_543);
    let sql = Statement::new("SELECT typeof(:t) AS s")
        .bind("t", t)
        .render()?;
    let rows: Vec<StringRow> = client().get_all_raw(sql).await?;
    assert_eq!(
        rows,
        vec![StringRow {
            s: "timestamp(6) with time zone".into()
        }]
    );
    Ok(())
}

#[tokio::test]
async fn nanosecond_naive_timestamp_binds_as_precision_6() -> anyhow::Result<()> {
    let t = NaiveDate::from_ymd_opt(2024, 1, 15)
        .unwrap()
        .and_hms_nano_opt(12, 34, 56, 982_612_543)
        .unwrap();
    let sql = Statement::new("SELECT typeof(:t) AS s")
        .bind("t", t)
        .render()?;
    let rows: Vec<StringRow> = client().get_all_raw(sql).await?;
    assert_eq!(
        rows,
        vec![StringRow {
            s: "timestamp(6)".into()
        }]
    );
    Ok(())
}

#[tokio::test]
async fn nanosecond_utc_timestamp_truncates_to_micros() -> anyhow::Result<()> {
    let t = Utc
        .with_ymd_and_hms(2024, 1, 15, 12, 34, 56)
        .single()
        .unwrap()
        + chrono::Duration::nanoseconds(982_612_999);
    let sql = Statement::new("SELECT (TIMESTAMP '2024-01-15 12:34:56.982612 UTC' = :t) AS eq")
        .bind("t", t)
        .render()?;
    let rows: Vec<EqRow> = client().get_all_raw(sql).await?;
    assert_eq!(rows, vec![EqRow { eq: true }]);
    Ok(())
}

#[tokio::test]
async fn string_with_apostrophe_round_trip() -> anyhow::Result<()> {
    let s = "O'Brien".to_string();
    let sql = Statement::new("SELECT :s AS s")
        .bind("s", s.clone())
        .render()?;
    let rows: Vec<StringRow> = client().get_all_raw(sql).await?;
    assert_eq!(rows, vec![StringRow { s }]);
    Ok(())
}

#[tokio::test]
async fn execute_runs_a_parameterized_statement() -> anyhow::Result<()> {
    let sql = Statement::new("SELECT :x").bind("x", 1i64).render()?;
    client().execute_raw(sql).await?;
    Ok(())
}

/// A struct that owns its bind values and implements SqlStatement —
/// proves the execute() path works through the trait.
struct Ping {
    value: i64,
}

impl SqlStatement for Ping {
    fn to_statement(&self) -> Statement {
        Statement::new("SELECT :v").bind("v", self.value)
    }
}

#[tokio::test]
async fn sql_statement_executes_via_client() -> anyhow::Result<()> {
    client().execute(&Ping { value: 7 }).await?;
    Ok(())
}

/// A typed query: SqlStatement + SqlQuery binds Row to the struct,
/// so callers don't need a turbofish on .get_all().
struct FindUser {
    user_id: i64,
}

#[derive(Debug, Clone, TrinoFromRow, Deserialize, Serialize, PartialEq)]
struct User {
    id: i64,
    name: String,
}

impl SqlStatement for FindUser {
    fn to_statement(&self) -> Statement {
        Statement::new("SELECT :id AS id, 'user-' || CAST(:id AS VARCHAR) AS name")
            .bind("id", self.user_id)
    }
}

impl SqlQuery for FindUser {
    type Row = User;
}

#[tokio::test]
async fn sql_query_returns_typed_rows() -> anyhow::Result<()> {
    let rows = client().get_all(&FindUser { user_id: 42 }).await?;
    assert_eq!(
        rows,
        vec![User {
            id: 42,
            name: "user-42".into(),
        }]
    );
    Ok(())
}

#[tokio::test]
async fn none_option_binds_as_null() -> anyhow::Result<()> {
    let none: Option<i64> = None;
    let sql = Statement::new("SELECT (:v IS NULL) AS eq")
        .bind("v", none)
        .render()?;
    let rows: Vec<EqRow> = client().get_all_raw(sql).await?;
    assert_eq!(rows, vec![EqRow { eq: true }]);
    Ok(())
}

#[tokio::test]
async fn some_option_binds_as_inner_value() -> anyhow::Result<()> {
    let sql = Statement::new("SELECT (:v = CAST(42 AS BIGINT)) AS eq")
        .bind("v", Some(42i64))
        .render()?;
    let rows: Vec<EqRow> = client().get_all_raw(sql).await?;
    assert_eq!(rows, vec![EqRow { eq: true }]);
    Ok(())
}

#[tokio::test]
async fn u64_binds_as_bigint() -> anyhow::Result<()> {
    let sql = Statement::new("SELECT (:n = CAST(9000000000 AS BIGINT)) AS eq")
        .bind("n", 9_000_000_000u64)
        .render()?;
    let rows: Vec<EqRow> = client().get_all_raw(sql).await?;
    assert_eq!(rows, vec![EqRow { eq: true }]);
    Ok(())
}

#[tokio::test]
async fn bytes_bind_as_varbinary() -> anyhow::Result<()> {
    let bytes = vec![0xDEu8, 0xAD, 0xBE, 0xEF];
    let sql = Statement::new("SELECT (:b = X'deadbeef') AS eq")
        .bind("b", bytes)
        .render()?;
    let rows: Vec<EqRow> = client().get_all_raw(sql).await?;
    assert_eq!(rows, vec![EqRow { eq: true }]);
    Ok(())
}

#[tokio::test]
async fn statement_directly_via_execute() -> anyhow::Result<()> {
    let stmt = Statement::new("SELECT :x").bind("x", 1i64);
    client().execute(&stmt).await?;
    Ok(())
}

#[tokio::test]
async fn typed_statement_via_get_all() -> anyhow::Result<()> {
    let typed: TypedStatement<Scalars> =
        Statement::new("SELECT :n AS n, :s AS s, :b AS b, :d AS d")
            .bind("n", 42i64)
            .bind("s", "alice")
            .bind("b", true)
            .bind("d", 1.5_f64)
            .typed();
    let rows = client().get_all(&typed).await?;
    assert_eq!(
        rows,
        vec![Scalars {
            n: 42,
            s: "alice".into(),
            b: true,
            d: 1.5,
        }]
    );
    Ok(())
}

// ── chunks ───────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, TrinoFromRow, Deserialize, Serialize, PartialEq)]
struct Num {
    n: i64,
}

/// `SELECT n FROM (VALUES (1), (2), ...) AS t(n) ORDER BY n` over `1..=count`.
fn numbers(count: i64) -> TypedStatement<Num> {
    let values = (1..=count)
        .map(|n| format!("({n})"))
        .collect::<Vec<_>>()
        .join(", ");
    Statement::new(format!(
        "SELECT n FROM (VALUES {values}) AS t(n) ORDER BY n"
    ))
    .typed()
}

async fn collect_chunks(count: i64, size: usize) -> anyhow::Result<Vec<Vec<i64>>> {
    let stream = client().chunks(numbers(count), size);
    futures::pin_mut!(stream);
    let mut out = Vec::new();
    while let Some(batch) = stream.next().await {
        out.push(batch?.into_iter().map(|r| r.n).collect());
    }
    Ok(out)
}

#[tokio::test]
async fn chunks_splits_on_an_exact_multiple() -> anyhow::Result<()> {
    assert_eq!(
        collect_chunks(6, 2).await?,
        vec![vec![1, 2], vec![3, 4], vec![5, 6]]
    );
    Ok(())
}

#[tokio::test]
async fn chunks_leaves_a_short_final_batch() -> anyhow::Result<()> {
    // 7 rows in 3s: the tail is short, not padded, and not dropped.
    assert_eq!(
        collect_chunks(7, 3).await?,
        vec![vec![1, 2, 3], vec![4, 5, 6], vec![7]]
    );
    Ok(())
}

#[tokio::test]
async fn chunks_yields_nothing_for_an_empty_result() -> anyhow::Result<()> {
    // Not one empty batch — no batches at all.
    let stream = client().chunks(
        Statement::new("SELECT n FROM (VALUES (1)) AS t(n) WHERE n < 0").typed::<Num>(),
        10,
    );
    futures::pin_mut!(stream);
    assert!(stream.next().await.is_none());
    Ok(())
}

#[tokio::test]
async fn chunks_renders_bound_parameters() -> anyhow::Result<()> {
    let stmt = Statement::new("SELECT :n AS n")
        .bind("n", 7i64)
        .typed::<Num>();
    let stream = client().chunks(stmt, 10);
    futures::pin_mut!(stream);
    let batch = stream.next().await.expect("one batch")?;
    assert_eq!(batch, vec![Num { n: 7 }]);
    Ok(())
}

#[tokio::test]
async fn chunks_surfaces_a_query_error() -> anyhow::Result<()> {
    let stream = client().chunks(
        Statement::new("SELECT * FROM no_such_table").typed::<Num>(),
        10,
    );
    futures::pin_mut!(stream);
    assert!(stream.next().await.expect("an item").is_err());
    Ok(())
}

// --- session properties ---

const ROW_GROUP_MAX_ROW_COUNT: &str = "parquet_writer_row_group_max_row_count";

/// One row of `SHOW SESSION`, as Trino itself reports it.
#[derive(Debug, Clone, TrinoFromRow, Deserialize, Serialize, PartialEq)]
struct SessionRow {
    name: String,
    value: String,
    default: String,
    ty: String,
    description: String,
}

/// The value `client`'s session has for property `name`, read back from Trino.
async fn session_value(client: &Client, name: &str) -> anyhow::Result<SessionRow> {
    let rows: Vec<SessionRow> = client
        .get_all_raw(format!("SHOW SESSION LIKE '{name}'"))
        .await?;
    rows.into_iter()
        .find(|row| row.name == name)
        .ok_or_else(|| anyhow::anyhow!("trino has no session property {name}"))
}

/// Register a throwaway Iceberg catalog so a catalog session property has
/// somewhere to live, run `body` against its name, then drop it. The metastore
/// URI points nowhere: Trino registers the catalog and its session properties
/// without connecting, and nothing here reads a table. Needs dynamic catalog
/// management, which the compose and CI Trino both enable.
async fn with_scratch_catalog<F, Fut>(body: F) -> anyhow::Result<()>
where
    F: FnOnce(String) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<()>>,
{
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let catalog = format!("session_props_{}_{nanos}", std::process::id());
    let admin = client();
    admin
        .execute_raw(format!(
            r#"CREATE CATALOG "{catalog}" USING iceberg WITH (
                "iceberg.catalog.type" = 'hive_metastore',
                "hive.metastore.uri" = 'thrift://127.0.0.1:1'
            )"#
        ))
        .await?;
    let result = body(catalog.clone()).await;
    admin
        .execute_raw(format!(r#"DROP CATALOG "{catalog}""#))
        .await?;
    result
}

#[tokio::test]
async fn session_properties_are_applied_by_trino() -> anyhow::Result<()> {
    with_scratch_catalog(|catalog| async move {
        let catalog_prop = format!("{catalog}.{ROW_GROUP_MAX_ROW_COUNT}");
        let client = builder()
            .session_property("query_max_run_time", "1h")
            // A later value for the same name replaces the earlier one.
            .session_properties([
                ("query_max_run_time", "2h"),
                (catalog_prop.as_str(), "100000"),
            ])
            .build()?;

        assert_eq!(
            session_value(&client, "query_max_run_time").await?.value,
            "2h"
        );
        let row_groups = session_value(&client, &catalog_prop).await?;
        assert_eq!(row_groups.value, "100000");
        assert_ne!(row_groups.value, row_groups.default);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn without_session_properties_trino_reports_defaults() -> anyhow::Result<()> {
    with_scratch_catalog(|catalog| async move {
        let client = client();
        for name in [
            "query_max_run_time".to_owned(),
            format!("{catalog}.{ROW_GROUP_MAX_ROW_COUNT}"),
        ] {
            let row = session_value(&client, &name).await?;
            assert_eq!(row.value, row.default, "{name}");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn unknown_session_property_is_rejected_by_trino() -> anyhow::Result<()> {
    let client = builder()
        .session_property("no_such_session_property", "1")
        .build()?;
    let err = client
        .get_all_raw::<Num>("SELECT 1 AS n")
        .await
        .expect_err("trino should reject an unknown session property");
    assert!(
        err.to_string().contains("no_such_session_property"),
        "unexpected error: {err}"
    );
    Ok(())
}
