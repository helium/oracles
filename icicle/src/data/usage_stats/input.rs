//! Reading `radio_usage_stats_ingest_report_v2.<epoch_ms>.gz` files.
//!
//! The input makes no decisions: every message becomes a
//! [`RadioUsageStatsReport`], the report untouched plus where it came from.
//! Validating and converting it is the middleware's job.

use super::{RadioUsageStatsReport, FILE_PREFIX};
use glacon_helium::{FileMeta, GlaconInput};
use helium_proto::services::poc_mobile::RadioUsageStatsIngestReportV2;

#[derive(Clone, Copy, Debug, Default)]
pub struct UsageStatsInput;

impl GlaconInput for UsageStatsInput {
    type Proto = RadioUsageStatsIngestReportV2;
    type Record = RadioUsageStatsReport;

    fn prefix(&self) -> &str {
        FILE_PREFIX
    }

    fn decode(
        &self,
        report: RadioUsageStatsIngestReportV2,
        file: FileMeta<'_>,
    ) -> Option<RadioUsageStatsReport> {
        Some(RadioUsageStatsReport {
            // The file name carries MILLISECONDS; `record_index` is the
            // message's position within the file.
            file_ts: file.timestamp.timestamp_millis() as u64,
            record_index: file.index as u64,
            report,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::DateTime;

    #[test]
    fn the_file_prefix_is_the_oracles_file_type() {
        assert_eq!(
            UsageStatsInput.prefix(),
            "radio_usage_stats_ingest_report_v2"
        );
    }

    /// The file name carries milliseconds. Reading it as seconds would be off
    /// by a factor of 1000 and would not be caught anywhere else.
    #[test]
    fn file_ts_is_millis_and_record_index_is_the_position() {
        let record = UsageStatsInput
            .decode(
                RadioUsageStatsIngestReportV2::default(),
                FileMeta {
                    key: "radio_usage_stats_ingest_report_v2.999888777666.gz",
                    timestamp: DateTime::from_timestamp_millis(999_888_777_666).expect("in range"),
                    index: 42,
                },
            )
            .expect("the input drops nothing");

        assert_eq!(record.file_ts, 999_888_777_666);
        assert_eq!(record.record_index, 42);
    }
}
