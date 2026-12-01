//! The enabled-carriers route end to end: a file in the bucket, the real route
//! over the deployed settings shape, rows read back from Trino.
//!
//! This route writes a LIVE table, so the last test here is the important one:
//! it reads the created schema back out of Trino and asserts the nine columns
//! and types of the production DDL that `dbt/scripts/external_sources.sql`
//! mirrors -- at the namespace production uses, spelled out rather than taken
//! from the constant.

use crate::common::{self, Harness};
use helium_proto::services::poc_mobile::CarrierIdV2;

#[tokio::test]
async fn a_file_of_reports_becomes_rows() -> anyhow::Result<()> {
    let h = Harness::new().await?;

    let at = common::minutes_ago(30);
    let file_time = common::minutes_ago(20);

    h.put_enabled_carriers_file(
        file_time,
        vec![
            common::enabled_carriers_report(
                7,
                &[CarrierIdV2::Carrier0, CarrierIdV2::Carrier2],
                &[CarrierIdV2::Carrier5],
                "1.2.3",
                at,
            ),
            common::enabled_carriers_report(9, &[CarrierIdV2::Carrier0], &[], "2.0.0", at),
        ],
    )
    .await?;

    h.run_enabled_carriers().await?;

    let rows = common::enabled_carriers_rows(&h).await?;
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
    assert_eq!(row.received_ms, at.timestamp_millis());
    assert_eq!(row.timestamp_ms, at.timestamp_millis());
    assert_eq!(row.hotspot_pubkey, common::pubkey(7));
    assert_eq!(row.signer, common::pubkey(8));
    assert_eq!(
        row.enabled_carriers.as_deref(),
        Some("carrier_0,carrier_2"),
        "the carrier list did not survive, or lost the prefix stripping"
    );
    assert_eq!(row.sampling_enabled_carriers.as_deref(), Some("carrier_5"));
    assert_eq!(row.firmware_version.as_deref(), Some("1.2.3"));

    h.cleanup().await
}

/// An empty firmware version is a null column, an empty carrier list stays an
/// empty list, and a carrier id this build does not know is written as
/// `unknown` rather than failing the record.
#[tokio::test]
async fn empty_and_unknown_values_are_written_as_the_table_expects() -> anyhow::Result<()> {
    let h = Harness::new().await?;
    let at = common::minutes_ago(30);

    let mut unknown = common::enabled_carriers_report(1, &[CarrierIdV2::Carrier0], &[], "", at);
    // A carrier id from a newer proto than this build knows.
    unknown.report.as_mut().expect("report").enabled_carriers = vec![9999];

    h.put_enabled_carriers_file(common::minutes_ago(20), vec![unknown])
        .await?;
    h.run_enabled_carriers().await?;

    let rows = common::enabled_carriers_rows(&h).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].enabled_carriers.as_deref(), Some("unknown"));
    assert_eq!(
        rows[0].sampling_enabled_carriers.as_deref(),
        Some(""),
        "an empty list must stay an empty list, not become null"
    );
    assert_eq!(rows[0].firmware_version, None);

    h.cleanup().await
}

/// A report-less envelope and an out-of-range timestamp are both dropped at
/// decode, and the rest of the file is still written.
#[tokio::test]
async fn undecodable_messages_are_dropped_and_the_rest_is_kept() -> anyhow::Result<()> {
    let h = Harness::new().await?;
    let at = common::minutes_ago(30);

    let mut no_report = common::enabled_carriers_report(2, &[], &[], "1.0", at);
    no_report.report = None;

    let mut bad_received = common::enabled_carriers_report(3, &[], &[], "1.0", at);
    bad_received.received_timestamp_ms = u64::MAX;

    let mut bad_timestamp = common::enabled_carriers_report(4, &[], &[], "1.0", at);
    bad_timestamp.report.as_mut().expect("report").timestamp_ms = u64::MAX;

    h.put_enabled_carriers_file(
        common::minutes_ago(20),
        vec![
            common::enabled_carriers_report(1, &[CarrierIdV2::Carrier0], &[], "1.0", at),
            no_report,
            bad_received,
            bad_timestamp,
        ],
    )
    .await?;

    h.run_enabled_carriers().await?;

    let rows = common::enabled_carriers_rows(&h).await?;
    assert_eq!(
        rows.iter()
            .map(|r| r.hotspot_pubkey.as_str())
            .collect::<Vec<_>>(),
        [common::pubkey(1)],
        "only the usable report is written"
    );

    h.cleanup().await
}

/// A restart on the same state directory must neither lose nor duplicate: the
/// ledger is the only record of what was delivered.
#[tokio::test]
async fn a_restart_skips_files_already_read() -> anyhow::Result<()> {
    let h = Harness::new().await?;

    for i in 0..3u8 {
        let at = common::minutes_ago(40 - i as i64);
        h.put_enabled_carriers_file(
            at,
            vec![common::enabled_carriers_report(
                i * 2 + 1,
                &[CarrierIdV2::Carrier0],
                &[],
                "1.0",
                at,
            )],
        )
        .await?;
    }
    h.run_enabled_carriers().await?;
    assert_eq!(common::enabled_carriers_rows(&h).await?.len(), 3);

    for i in 0..2u8 {
        let at = common::minutes_ago(10 - i as i64);
        h.put_enabled_carriers_file(
            at,
            vec![common::enabled_carriers_report(
                i * 2 + 11,
                &[CarrierIdV2::Carrier0],
                &[],
                "1.0",
                at,
            )],
        )
        .await?;
    }
    // The same harness, so the same state dir and the same spool: a restart.
    h.run_enabled_carriers().await?;

    assert_eq!(
        common::enabled_carriers_rows(&h).await?.len(),
        5,
        "a restart lost or duplicated rows"
    );

    h.cleanup().await
}

/// The cutover appends to the live `mobile.hotspots.enabled_carriers_history`,
/// and glacon's `create_table_if_not_exists` will not migrate it. The schema
/// the route creates must therefore be the production one, column for column
/// and type for type -- and at the production namespace, which is `hotspots`
/// and not the `mobile` that `glacon-rs`'s source defaults to.
#[tokio::test]
async fn the_table_matches_the_production_ddl() -> anyhow::Result<()> {
    let h = Harness::new().await?;

    h.put_enabled_carriers_file(
        common::minutes_ago(20),
        vec![common::enabled_carriers_report(
            1,
            &[CarrierIdV2::Carrier0],
            &[],
            "1.0",
            common::minutes_ago(30),
        )],
    )
    .await?;
    h.run_enabled_carriers().await?;

    let columns = common::columns(&h, "hotspots", "enabled_carriers_history").await?;
    let got: Vec<_> = columns
        .iter()
        .map(|(name, kind)| (name.as_str(), kind.as_str()))
        .collect();

    // Verbatim from dbt/scripts/external_sources.sql, which mirrors
    // `SHOW CREATE TABLE mobile.hotspots.enabled_carriers_history`.
    assert_eq!(
        got,
        [
            ("file_ts", "bigint"),
            ("record_index", "bigint"),
            ("received_timestamp", "timestamp(6) with time zone"),
            ("hotspot_pubkey", "varchar"),
            ("enabled_carriers", "array(varchar)"),
            ("sampling_enabled_carriers", "array(varchar)"),
            ("firmware_version", "varchar"),
            ("timestamp", "timestamp(6) with time zone"),
            ("signer", "varchar"),
        ]
    );

    h.cleanup().await
}
