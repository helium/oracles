//! The usage-stats route end to end: a file in the bucket, the real route
//! over the deployed settings shape, rows read back from Trino.
//!
//! The decisions themselves are tested in the input's unit tests. This proves
//! the wiring: the input reads the file, the rows it decodes reach the table
//! and what it drops does not, and the values survive the trip through
//! Arrow, Parquet and Iceberg -- including the two nested carrier breakdowns,
//! which a unit test can only check before the write.

use crate::common::{self, Harness};

#[tokio::test]
async fn a_file_of_reports_becomes_rows() -> anyhow::Result<()> {
    let h = Harness::new().await?;

    let epoch_start = common::minutes_ago(30);
    let file_time = common::minutes_ago(20);

    h.put_usage_stats_file(
        file_time,
        vec![
            common::usage_stats_report(1, epoch_start),
            common::usage_stats_report(2, epoch_start),
        ],
    )
    .await?;

    h.run_usage_stats().await?;

    let rows = common::usage_stats_rows(&h).await?;
    assert_eq!(
        rows.iter().map(|r| r.record_index).collect::<Vec<_>>(),
        [0, 1]
    );

    let row = &rows[0];
    assert_eq!(
        row.file_ts,
        file_time.timestamp_millis(),
        "file_ts must be the file name's epoch MILLISECONDS"
    );
    assert_eq!(row.received_ms, epoch_start.timestamp_millis());
    assert_eq!(row.hotspot_pubkey, common::pubkey(1));
    assert_eq!(row.epoch_start_ms, epoch_start.timestamp_millis());
    assert_eq!(
        row.epoch_end_ms,
        (epoch_start + chrono::Duration::hours(24)).timestamp_millis()
    );
    assert_eq!(row.timestamp_ms, row.epoch_end_ms);
    assert_eq!(row.user_count_total, 12);
    assert_eq!(row.rewarded_bytes_transferred_total, 3_000);
    assert_eq!(row.unrewarded_bytes_transferred_total, 400);
    assert_eq!(row.sampling_user_count_total, 5);
    assert_eq!(row.sampling_bytes_transferred_total, 600);

    // The nested breakdowns, with the proto's `carrier_id_v2_` prefix
    // stripped, as the column holds them.
    assert_eq!(row.carrier_ids, "carrier_0");
    assert_eq!(row.carrier_rewarded_bytes, "2000");
    assert_eq!(row.sampling_carrier_ids, "carrier_2");
    assert_eq!(row.sampling_bytes, "600");

    h.cleanup().await
}

/// A report-less envelope and an out-of-range timestamp are both dropped at
/// decode, and the rest of the file is still written.
#[tokio::test]
async fn undecodable_messages_are_dropped_and_the_rest_is_kept() -> anyhow::Result<()> {
    let h = Harness::new().await?;
    let at = common::minutes_ago(30);

    let mut no_report = common::usage_stats_report(2, at);
    no_report.report = None;

    let mut bad_received = common::usage_stats_report(3, at);
    bad_received.received_timestamp_ms = u64::MAX;

    let mut bad_epoch = common::usage_stats_report(4, at);
    bad_epoch
        .report
        .as_mut()
        .expect("report")
        .epoch_start_timestamp_ms = u64::MAX;

    h.put_usage_stats_file(
        common::minutes_ago(20),
        vec![
            common::usage_stats_report(1, at),
            no_report,
            bad_received,
            bad_epoch,
        ],
    )
    .await?;

    h.run_usage_stats().await?;

    let rows = common::usage_stats_rows(&h).await?;
    assert_eq!(
        rows.iter()
            .map(|r| r.hotspot_pubkey.as_str())
            .collect::<Vec<_>>(),
        [common::pubkey(1)],
        "only the usable report is written"
    );

    h.cleanup().await
}

/// A report with no carrier breakdown at all still writes a row: the columns
/// are nullable lists, and the totals are what the table is for.
#[tokio::test]
async fn a_report_without_carrier_breakdowns_still_writes_a_row() -> anyhow::Result<()> {
    let h = Harness::new().await?;
    let at = common::minutes_ago(30);

    let mut bare = common::usage_stats_report(1, at);
    let report = bare.report.as_mut().expect("report");
    report.carrier_transfer_info = vec![];
    report.sampling_carrier_transfer_info = vec![];

    h.put_usage_stats_file(common::minutes_ago(20), vec![bare])
        .await?;
    h.run_usage_stats().await?;

    let rows = common::usage_stats_rows(&h).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].carrier_ids, "");
    assert_eq!(rows[0].sampling_carrier_ids, "");
    assert_eq!(rows[0].user_count_total, 12);

    h.cleanup().await
}

/// The schema the route creates, read back from Trino. The namespace is
/// spelled out rather than taken from the constant on purpose: this is what
/// catches the table being addressed at the wrong place.
#[tokio::test]
async fn the_table_is_hotspots_usage_stats_with_the_glacon_rs_columns() -> anyhow::Result<()> {
    let h = Harness::new().await?;

    h.put_usage_stats_file(
        common::minutes_ago(20),
        vec![common::usage_stats_report(1, common::minutes_ago(30))],
    )
    .await?;
    h.run_usage_stats().await?;

    let columns = common::columns(&h, "hotspots", "usage_stats").await?;
    let names: Vec<_> = columns.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(
        names,
        [
            "file_ts",
            "record_index",
            "received_timestamp",
            "hotspot_pubkey",
            "epoch_start_timestamp",
            "epoch_end_timestamp",
            "timestamp",
            "user_count_total",
            "rewarded_bytes_transferred_total",
            "unrewarded_bytes_transferred_total",
            "sampling_user_count_total",
            "sampling_bytes_transferred_total",
            "carrier_transfer_info",
            "sampling_carrier_transfer_info",
        ]
    );

    let types: std::collections::HashMap<_, _> = columns
        .iter()
        .map(|(name, kind)| (name.as_str(), kind.as_str()))
        .collect();
    assert_eq!(types["file_ts"], "bigint");
    assert_eq!(types["record_index"], "bigint");
    assert_eq!(
        types["received_timestamp"], "timestamp(6) with time zone",
        "the timestamps must keep microsecond precision and a zone"
    );
    assert_eq!(
        types["epoch_start_timestamp"],
        "timestamp(6) with time zone"
    );
    assert_eq!(types["epoch_end_timestamp"], "timestamp(6) with time zone");
    assert_eq!(types["timestamp"], "timestamp(6) with time zone");
    assert_eq!(types["hotspot_pubkey"], "varchar");
    assert_eq!(types["user_count_total"], "bigint");
    assert_eq!(types["sampling_bytes_transferred_total"], "bigint");

    // Trino's spelling of a nested row type is long; assert its shape and the
    // fields that matter rather than the whole string.
    for (column, fields) in [
        (
            "carrier_transfer_info",
            vec![
                "carrier_id",
                "user_count",
                "rewarded_bytes_transferred",
                "unrewarded_bytes_transferred",
            ],
        ),
        (
            "sampling_carrier_transfer_info",
            vec!["carrier_id", "user_count", "bytes_transferred"],
        ),
    ] {
        let kind = types[column];
        assert!(
            kind.starts_with("array(row("),
            "{column} is {kind}, not a list of structs"
        );
        for field in fields {
            assert!(kind.contains(field), "{column} is missing {field}: {kind}");
        }
    }

    h.cleanup().await
}
