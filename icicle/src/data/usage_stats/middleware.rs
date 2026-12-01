//! The route's middleware: every decision about a report, in one place.
//!
//! The input hands over each report untouched. This turns it into a row of
//! `hotspots.usage_stats`, or rejects it with a reason:
//!
//! 1. **Validate.** A report with no report, or with a timestamp out of range,
//!    is rejected as a [`Rejected`]. glacon counts rejections by
//!    [`reason`](GlaconRecordError::reason) in `glacon_middleware_errors_total`
//!    and logs them; the output writes nothing for them.
//! 2. **Convert**, as `glacon-rs` did for `hotspots.usage_stats`: every
//!    timestamp from epoch **milliseconds**, `hotspot_pubkey` to its base58
//!    string, and each carrier id to its name.
//!
//! Nothing else is dropped: `glacon-rs` implements neither `should_ingest` nor
//! `dedup_column` for this type, so every report that converts is written.
//!
//! One result per report, in order. The middleware holds no state, so a
//! replayed batch gives the same results.

use super::{CarrierTransferInfo, RadioUsageStatsReport, SamplingCarrierTransferInfo, UsageStats};
use crate::data::carrier_id_v2_name;
use glacon_helium::{
    async_trait,
    file_store::traits::{TimestampDecode, TimestampDecodeError},
    BatchId, BoxError, GlaconCoreMiddleware, GlaconRecordError, RecordResult,
};
use helium_crypto::PublicKeyBinary;

#[derive(Clone, Copy, Debug, Default)]
pub struct UsageStatsMiddleware;

#[async_trait]
impl GlaconCoreMiddleware<RadioUsageStatsReport, UsageStats> for UsageStatsMiddleware {
    type Error = Rejected;

    async fn handle_data(
        &mut self,
        _batch: &BatchId,
        records: Vec<RadioUsageStatsReport>,
    ) -> Result<Vec<RecordResult<UsageStats, Rejected>>, BoxError> {
        Ok(records
            .into_iter()
            .map(|record| -> RecordResult<UsageStats, Rejected> {
                let RadioUsageStatsReport {
                    file_ts,
                    record_index,
                    report: proto,
                } = record;

                // Every timestamp on this wire format is in MILLISECONDS,
                // unlike the chain route's seconds. An unrepresentable value
                // rejects the record, exactly as `glacon-rs` dropped it.
                macro_rules! timestamp {
                    ($value:expr, $field:literal) => {
                        $value
                            .to_timestamp_millis()
                            .map_err(|source| Rejected::InvalidTimestamp {
                                record_index,
                                field: $field,
                                source,
                            })?
                            .fixed_offset()
                    };
                }

                // 1. Validate.
                let received_timestamp =
                    timestamp!(proto.received_timestamp_ms, "received_timestamp_ms");

                let report = proto
                    .report
                    .ok_or(Rejected::MissingReport { record_index })?;

                let epoch_start_timestamp =
                    timestamp!(report.epoch_start_timestamp_ms, "epoch_start_timestamp_ms");
                let epoch_end_timestamp =
                    timestamp!(report.epoch_end_timestamp_ms, "epoch_end_timestamp_ms");
                let timestamp = timestamp!(report.timestamp_ms, "timestamp_ms");

                // 2. Convert.
                let hotspot_pubkey = PublicKeyBinary::from(report.hotspot_pubkey).to_string();

                let carrier_transfer_info = report
                    .carrier_transfer_info
                    .into_iter()
                    .map(|info| CarrierTransferInfo {
                        carrier_id: carrier_id_v2_name(info.carrier_id),
                        user_count: info.user_count,
                        rewarded_bytes_transferred: info.rewarded_bytes_transferred,
                        unrewarded_bytes_transferred: info.unrewarded_bytes_transferred,
                    })
                    .collect();

                let sampling_carrier_transfer_info = report
                    .sampling_carrier_transfer_info
                    .into_iter()
                    .map(|info| SamplingCarrierTransferInfo {
                        carrier_id: carrier_id_v2_name(info.carrier_id),
                        user_count: info.user_count,
                        bytes_transferred: info.bytes_transferred,
                    })
                    .collect();

                Ok(UsageStats {
                    file_ts,
                    record_index,
                    received_timestamp,
                    hotspot_pubkey,
                    epoch_start_timestamp,
                    epoch_end_timestamp,
                    timestamp,
                    user_count_total: report.user_count_total,
                    rewarded_bytes_transferred_total: report.rewarded_bytes_transferred_total,
                    unrewarded_bytes_transferred_total: report.unrewarded_bytes_transferred_total,
                    sampling_user_count_total: report.sampling_user_count_total,
                    sampling_bytes_transferred_total: report.sampling_bytes_transferred_total,
                    carrier_transfer_info,
                    sampling_carrier_transfer_info,
                })
            })
            .collect())
    }
}

/// Why a report was not written.
#[derive(Debug, thiserror::Error)]
pub enum Rejected {
    #[error("record {record_index}: missing report")]
    MissingReport { record_index: u64 },

    #[error("record {record_index}: invalid {field}")]
    InvalidTimestamp {
        record_index: u64,
        field: &'static str,
        #[source]
        source: TimestampDecodeError,
    },
}

impl GlaconRecordError for Rejected {
    fn reason(&self) -> &'static str {
        match self {
            Self::MissingReport { .. } => "missing_report",
            Self::InvalidTimestamp { .. } => "invalid_timestamp",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::usage_stats::RadioUsageStatsReport;
    use helium_proto::services::poc_mobile::{
        CarrierIdV2, RadioUsageCarrierDataTransferInfoV2,
        RadioUsageSamplingCarrierDataTransferInfoV1, RadioUsageStatsIngestReportV2,
        RadioUsageStatsReqV2,
    };

    const EPOCH_START_MS: u64 = 1_700_000_000_000;
    const EPOCH_END_MS: u64 = 1_700_086_400_000;
    const REPORT_MS: u64 = 1_700_086_500_000;
    const RECEIVED_MS: u64 = 1_000;
    const FILE_TS_MS: u64 = 1_700_000_123_456;

    fn req() -> RadioUsageStatsReqV2 {
        RadioUsageStatsReqV2 {
            hotspot_pubkey: vec![1; 33],
            epoch_start_timestamp_ms: EPOCH_START_MS,
            epoch_end_timestamp_ms: EPOCH_END_MS,
            timestamp_ms: REPORT_MS,
            carrier_pubkey: vec![2; 33],
            signature: vec![],
            user_count_total: 12,
            rewarded_bytes_transferred_total: 3_000,
            unrewarded_bytes_transferred_total: 400,
            sampling_user_count_total: 5,
            sampling_bytes_transferred_total: 600,
            carrier_transfer_info: vec![RadioUsageCarrierDataTransferInfoV2 {
                carrier_id: CarrierIdV2::Carrier0 as i32,
                user_count: 7,
                rewarded_bytes_transferred: 2_000,
                unrewarded_bytes_transferred: 300,
            }],
            sampling_carrier_transfer_info: vec![RadioUsageSamplingCarrierDataTransferInfoV1 {
                carrier_id: CarrierIdV2::Carrier2 as i32,
                user_count: 5,
                bytes_transferred: 600,
            }],
        }
    }

    fn record(report: Option<RadioUsageStatsReqV2>) -> RadioUsageStatsIngestReportV2 {
        RadioUsageStatsIngestReportV2 {
            received_timestamp_ms: RECEIVED_MS,
            report,
        }
    }

    /// Runs reports through the middleware as one batch, the way glacon does:
    /// each report's `record_index` is its position. One result per record, in
    /// order, which is what the route relies on.
    async fn convert(
        reports: Vec<RadioUsageStatsIngestReportV2>,
    ) -> Vec<RecordResult<UsageStats, Rejected>> {
        let batch = BatchId {
            input: super::super::INPUT.into(),
            key: "radio_usage_stats_ingest_report_v2.1700000123456.gz".to_string(),
            timestamp: chrono::DateTime::from_timestamp_millis(FILE_TS_MS as i64)
                .expect("in range"),
        };
        let records = reports
            .into_iter()
            .enumerate()
            .map(|(index, report)| RadioUsageStatsReport {
                file_ts: FILE_TS_MS,
                record_index: index as u64,
                report,
            })
            .collect();

        UsageStatsMiddleware
            .handle_data(&batch, records)
            .await
            .expect("the middleware itself never fails")
    }

    async fn convert_one(
        report: RadioUsageStatsIngestReportV2,
    ) -> RecordResult<UsageStats, Rejected> {
        convert(vec![report]).await.pop().expect("one result")
    }

    #[tokio::test]
    async fn a_report_becomes_a_row() {
        let row = convert_one(record(Some(req())))
            .await
            .expect("a valid report");

        assert_eq!(row.file_ts, FILE_TS_MS);
        assert_eq!(row.record_index, 0);
        assert_eq!(
            row.received_timestamp.timestamp_millis(),
            RECEIVED_MS as i64
        );
        assert_eq!(
            row.epoch_start_timestamp.timestamp_millis(),
            EPOCH_START_MS as i64
        );
        assert_eq!(
            row.epoch_end_timestamp.timestamp_millis(),
            EPOCH_END_MS as i64
        );
        assert_eq!(row.timestamp.timestamp_millis(), REPORT_MS as i64);
        assert_eq!(
            row.hotspot_pubkey,
            PublicKeyBinary::from(vec![1u8; 33]).to_string()
        );
        assert_eq!(row.user_count_total, 12);
        assert_eq!(row.rewarded_bytes_transferred_total, 3_000);
        assert_eq!(row.unrewarded_bytes_transferred_total, 400);
        assert_eq!(row.sampling_user_count_total, 5);
        assert_eq!(row.sampling_bytes_transferred_total, 600);

        assert_eq!(
            row.carrier_transfer_info,
            vec![CarrierTransferInfo {
                carrier_id: "carrier_0".to_string(),
                user_count: 7,
                rewarded_bytes_transferred: 2_000,
                unrewarded_bytes_transferred: 300,
            }]
        );
        assert_eq!(
            row.sampling_carrier_transfer_info,
            vec![SamplingCarrierTransferInfo {
                carrier_id: "carrier_2".to_string(),
                user_count: 5,
                bytes_transferred: 600,
            }]
        );
    }

    #[tokio::test]
    async fn an_envelope_without_a_report_is_rejected() {
        let err = convert_one(record(None)).await.expect_err("no report");
        assert_eq!(err.reason(), "missing_report");
    }

    #[tokio::test]
    async fn an_unusable_timestamp_is_rejected_and_names_its_field() {
        type Mutate = Box<dyn Fn(&mut RadioUsageStatsIngestReportV2)>;

        for (field, mutate) in [
            (
                "received_timestamp_ms",
                Box::new(|r: &mut RadioUsageStatsIngestReportV2| {
                    r.received_timestamp_ms = u64::MAX;
                }) as Mutate,
            ),
            (
                "epoch_start_timestamp_ms",
                Box::new(|r: &mut RadioUsageStatsIngestReportV2| {
                    r.report.as_mut().expect("report").epoch_start_timestamp_ms = u64::MAX;
                }),
            ),
            (
                "epoch_end_timestamp_ms",
                Box::new(|r: &mut RadioUsageStatsIngestReportV2| {
                    r.report.as_mut().expect("report").epoch_end_timestamp_ms = u64::MAX;
                }),
            ),
            (
                "timestamp_ms",
                Box::new(|r: &mut RadioUsageStatsIngestReportV2| {
                    r.report.as_mut().expect("report").timestamp_ms = u64::MAX;
                }),
            ),
        ] {
            let mut bad = record(Some(req()));
            mutate(&mut bad);

            let err = convert_one(bad).await.expect_err(field);
            assert_eq!(err.reason(), "invalid_timestamp");
            assert!(
                err.to_string().contains(field),
                "{field}: rejection named the wrong field: {err}"
            );
        }
    }

    /// A carrier id from a newer proto than this build must not fail a file.
    #[tokio::test]
    async fn an_unknown_carrier_id_becomes_unknown() {
        let mut req = req();
        req.carrier_transfer_info[0].carrier_id = 9999;
        req.sampling_carrier_transfer_info[0].carrier_id = 9999;

        let row = convert_one(record(Some(req))).await.expect("still valid");
        assert_eq!(row.carrier_transfer_info[0].carrier_id, "unknown");
        assert_eq!(row.sampling_carrier_transfer_info[0].carrier_id, "unknown");
    }

    #[tokio::test]
    async fn empty_carrier_breakdowns_stay_empty() {
        let mut req = req();
        req.carrier_transfer_info = vec![];
        req.sampling_carrier_transfer_info = vec![];

        let row = convert_one(record(Some(req))).await.expect("still valid");
        assert!(row.carrier_transfer_info.is_empty());
        assert!(row.sampling_carrier_transfer_info.is_empty());
    }

    /// A rejected record must not shift the ones around it.
    #[tokio::test]
    async fn one_rejection_does_not_disturb_the_batch() {
        let results = convert(vec![record(Some(req())), record(None), record(Some(req()))]).await;

        assert_eq!(results.len(), 3);
        assert!(results[0].is_ok());
        assert!(results[1].is_err());
        assert!(results[2].is_ok());
    }
}
