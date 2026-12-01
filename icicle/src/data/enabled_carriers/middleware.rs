//! The route's middleware: every decision about a report, in one place.
//!
//! The input hands over each report untouched. This turns it into a row of
//! `hotspots.enabled_carriers_history`, or rejects it with a reason:
//!
//! 1. **Validate.** A report with no report, or with a timestamp out of range,
//!    is rejected as a [`Rejected`]. glacon counts rejections by
//!    [`reason`](GlaconRecordError::reason) in `glacon_middleware_errors_total`
//!    and logs them; the output writes nothing for them.
//! 2. **Convert**, as `glacon-rs` did for this table: both timestamps from
//!    epoch **milliseconds**, `hotspot_pubkey` and `signer` to their base58
//!    strings, each carrier id to its name, and an empty `firmware_version` to
//!    `None`.
//!
//! Nothing else is dropped: `glacon-rs` implements neither `should_ingest` nor
//! `dedup_column` for this type, so every report that converts is written.
//!
//! One result per report, in order. The middleware holds no state, so a
//! replayed batch gives the same results.

use super::{EnabledCarriers, EnabledCarriersReport};
use crate::data::{carrier_id_v2_name, opt_str};
use glacon_helium::{
    async_trait,
    file_store::traits::{TimestampDecode, TimestampDecodeError},
    BatchId, BoxError, GlaconCoreMiddleware, GlaconRecordError, RecordResult,
};
use helium_crypto::PublicKeyBinary;

#[derive(Clone, Copy, Debug, Default)]
pub struct EnabledCarriersMiddleware;

#[async_trait]
impl GlaconCoreMiddleware<EnabledCarriersReport, EnabledCarriers> for EnabledCarriersMiddleware {
    type Error = Rejected;

    async fn handle_data(
        &mut self,
        _batch: &BatchId,
        records: Vec<EnabledCarriersReport>,
    ) -> Result<Vec<RecordResult<EnabledCarriers, Rejected>>, BoxError> {
        Ok(records
            .into_iter()
            .map(|record| -> RecordResult<EnabledCarriers, Rejected> {
                let EnabledCarriersReport {
                    file_ts,
                    record_index,
                    report: proto,
                } = record;

                // BOTH wire timestamps are MILLISECONDS here, like `file_ts`
                // and unlike the chain route's seconds. An unrepresentable
                // value rejects the record, exactly as `glacon-rs` dropped it.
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

                // The outer message carries only the receipt time; everything
                // else is the signed report, and a report-less envelope has
                // nothing to write.
                let report = proto
                    .report
                    .ok_or(Rejected::MissingReport { record_index })?;

                let timestamp = timestamp!(report.timestamp_ms, "timestamp_ms");

                // 2. Convert.
                Ok(EnabledCarriers {
                    file_ts,
                    record_index,
                    received_timestamp,
                    hotspot_pubkey: PublicKeyBinary::from(report.hotspot_pubkey).to_string(),
                    enabled_carriers: carrier_names(report.enabled_carriers),
                    sampling_enabled_carriers: carrier_names(report.sampling_enabled_carriers),
                    firmware_version: opt_str(&report.firmware_version),
                    timestamp,
                    signer: PublicKeyBinary::from(report.signer_pubkey).to_string(),
                })
            })
            .collect())
    }
}

/// `carrier_id_v2` wire values to the names the table stores.
fn carrier_names(ids: Vec<i32>) -> Vec<String> {
    ids.into_iter().map(carrier_id_v2_name).collect()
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
    use helium_proto::services::poc_mobile::{
        CarrierIdV2, EnabledCarriersInfoReportV1, EnabledCarriersInfoReqV1,
    };

    const RECEIVED_MS: u64 = 1_000;
    const REPORT_MS: u64 = 1_700_000_000_000;
    const FILE_TS_MS: u64 = 1_700_000_123_456;

    fn req() -> EnabledCarriersInfoReqV1 {
        EnabledCarriersInfoReqV1 {
            hotspot_pubkey: vec![1; 33],
            enabled_carriers: vec![CarrierIdV2::Carrier0 as i32, CarrierIdV2::Carrier2 as i32],
            sampling_enabled_carriers: vec![CarrierIdV2::Carrier5 as i32],
            firmware_version: "1.2.3".to_string(),
            timestamp_ms: REPORT_MS,
            signer_pubkey: vec![2; 33],
            signature: vec![],
        }
    }

    fn record(report: Option<EnabledCarriersInfoReqV1>) -> EnabledCarriersInfoReportV1 {
        EnabledCarriersInfoReportV1 {
            received_timestamp_ms: RECEIVED_MS,
            report,
        }
    }

    /// Runs reports through the middleware as one batch, the way glacon does:
    /// each report's `record_index` is its position. One result per record, in
    /// order, which is what the route relies on.
    async fn convert(
        reports: Vec<EnabledCarriersInfoReportV1>,
    ) -> Vec<RecordResult<EnabledCarriers, Rejected>> {
        let batch = BatchId {
            input: super::super::INPUT.into(),
            key: "enabled_carriers_report.1700000123456.gz".to_string(),
            timestamp: chrono::DateTime::from_timestamp_millis(FILE_TS_MS as i64)
                .expect("in range"),
        };
        let records = reports
            .into_iter()
            .enumerate()
            .map(|(index, report)| EnabledCarriersReport {
                file_ts: FILE_TS_MS,
                record_index: index as u64,
                report,
            })
            .collect();

        EnabledCarriersMiddleware
            .handle_data(&batch, records)
            .await
            .expect("the middleware itself never fails")
    }

    async fn convert_one(
        report: EnabledCarriersInfoReportV1,
    ) -> RecordResult<EnabledCarriers, Rejected> {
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
        assert_eq!(row.timestamp.timestamp_millis(), REPORT_MS as i64);
        assert_eq!(
            row.hotspot_pubkey,
            PublicKeyBinary::from(vec![1u8; 33]).to_string()
        );
        assert_eq!(row.signer, PublicKeyBinary::from(vec![2u8; 33]).to_string());
        assert_eq!(row.enabled_carriers, ["carrier_0", "carrier_2"]);
        assert_eq!(row.sampling_enabled_carriers, ["carrier_5"]);
        assert_eq!(row.firmware_version.as_deref(), Some("1.2.3"));
    }

    #[tokio::test]
    async fn an_envelope_without_a_report_is_rejected() {
        let err = convert_one(record(None)).await.expect_err("no report");
        assert_eq!(err.reason(), "missing_report");
    }

    #[tokio::test]
    async fn an_unusable_timestamp_is_rejected_and_names_its_field() {
        let mut bad_received = record(Some(req()));
        bad_received.received_timestamp_ms = u64::MAX;
        let err = convert_one(bad_received).await.expect_err("received");
        assert_eq!(err.reason(), "invalid_timestamp");
        assert!(
            err.to_string().contains("received_timestamp_ms"),
            "rejection named the wrong field: {err}"
        );

        let mut bad_timestamp = record(Some(req()));
        bad_timestamp.report.as_mut().expect("report").timestamp_ms = u64::MAX;
        let err = convert_one(bad_timestamp).await.expect_err("timestamp");
        assert_eq!(err.reason(), "invalid_timestamp");
        assert!(
            err.to_string().contains("timestamp_ms"),
            "rejection named the wrong field: {err}"
        );
    }

    /// An empty firmware version is an absent value, not an empty string: the
    /// column is nullable for exactly this.
    #[tokio::test]
    async fn an_empty_firmware_version_is_absent() {
        let mut req = req();
        req.firmware_version = String::new();

        let row = convert_one(record(Some(req))).await.expect("still valid");
        assert_eq!(row.firmware_version, None);
    }

    /// A carrier id from a newer proto than this build must not fail a file.
    #[tokio::test]
    async fn an_unknown_carrier_id_becomes_unknown() {
        let mut req = req();
        req.enabled_carriers = vec![9999];

        let row = convert_one(record(Some(req))).await.expect("still valid");
        assert_eq!(row.enabled_carriers, ["unknown"]);
    }

    /// An empty list stays an empty list. The column distinguishes it from an
    /// absent one, and a model reading it relies on that.
    #[tokio::test]
    async fn empty_carrier_lists_stay_empty() {
        let mut req = req();
        req.enabled_carriers = vec![];
        req.sampling_enabled_carriers = vec![];

        let row = convert_one(record(Some(req))).await.expect("still valid");
        assert!(row.enabled_carriers.is_empty());
        assert!(row.sampling_enabled_carriers.is_empty());
    }

    /// A rejected record must not shift the ones around it.
    #[tokio::test]
    async fn one_rejection_does_not_disturb_the_batch() {
        let results = convert(vec![record(Some(req())), record(None), record(Some(req()))]).await;

        assert_eq!(results.len(), 3);
        assert!(results[0].is_ok());
        assert!(results[1].is_err());
        assert_eq!(
            results[2].as_ref().expect("third is kept").record_index,
            2,
            "a rejection must not renumber the records after it"
        );
    }
}
