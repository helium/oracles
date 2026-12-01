//! Reading `enabled_carriers_report.<epoch_ms>.gz` files.
//!
//! The input makes no decisions: every message becomes an
//! [`EnabledCarriersReport`], the report untouched plus where it came from.
//! Validating and converting it is the middleware's job.

use super::{EnabledCarriersReport, FILE_PREFIX};
use glacon_helium::{FileMeta, GlaconInput};
use helium_proto::services::poc_mobile::EnabledCarriersInfoReportV1;

#[derive(Clone, Copy, Debug, Default)]
pub struct EnabledCarriersInput;

impl GlaconInput for EnabledCarriersInput {
    type Proto = EnabledCarriersInfoReportV1;
    type Record = EnabledCarriersReport;

    fn prefix(&self) -> &str {
        FILE_PREFIX
    }

    fn decode(
        &self,
        report: EnabledCarriersInfoReportV1,
        file: FileMeta<'_>,
    ) -> Option<EnabledCarriersReport> {
        Some(EnabledCarriersReport {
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
        assert_eq!(EnabledCarriersInput.prefix(), "enabled_carriers_report");
    }

    /// The file name carries milliseconds. Reading it as seconds would be off
    /// by a factor of 1000 and would not be caught anywhere else.
    #[test]
    fn file_ts_is_millis_and_record_index_is_the_position() {
        let record = EnabledCarriersInput
            .decode(
                EnabledCarriersInfoReportV1::default(),
                FileMeta {
                    key: "enabled_carriers_report.999888777666.gz",
                    timestamp: DateTime::from_timestamp_millis(999_888_777_666).expect("in range"),
                    index: 42,
                },
            )
            .expect("the input drops nothing");

        assert_eq!(record.file_ts, 999_888_777_666);
        assert_eq!(record.record_index, 42);
    }
}
