//! Decoding `radio_usage_stats_ingest_report_v2.<epoch_ms>.gz` files into
//! [`UsageStats`] rows.
//!
//! All of this route's decisions are decoding decisions, so they live here:
//! a message that cannot be turned into a row is dropped, and glacon counts it
//! in `glacon_decode_failures_total` and logs the file it came from. The warn
//! below adds which message and why.
//!
//! A message is dropped when it carries no report, or when one of its four
//! timestamps is out of range. Nothing else is: `glacon-rs` implements neither
//! `should_ingest` nor `dedup_column` for this type, so there is no filtering
//! and no dedup, and the route's middleware is [`Passthrough`].
//!
//! [`Passthrough`]: glacon_helium::Passthrough

use super::{CarrierTransferInfo, SamplingCarrierTransferInfo, UsageStats, FILE_PREFIX};
use crate::data::carrier_id_v2_name;
use glacon_helium::{file_store::traits::TimestampDecode, FileMeta, GlaconInput};
use helium_crypto::PublicKeyBinary;
use helium_proto::services::poc_mobile::RadioUsageStatsIngestReportV2;

#[derive(Clone, Copy, Debug, Default)]
pub struct UsageStatsInput;

impl GlaconInput for UsageStatsInput {
    type Proto = RadioUsageStatsIngestReportV2;
    type Record = UsageStats;

    fn prefix(&self) -> &str {
        FILE_PREFIX
    }

    fn decode(
        &self,
        proto: RadioUsageStatsIngestReportV2,
        file: FileMeta<'_>,
    ) -> Option<UsageStats> {
        // Every timestamp on this wire format is in MILLISECONDS, unlike the
        // chain route's seconds. An unrepresentable value drops the record,
        // exactly as `glacon-rs` dropped it.
        macro_rules! timestamp {
            ($value:expr, $field:literal) => {
                $value
                    .to_timestamp_millis()
                    .inspect_err(|err| {
                        tracing::warn!(
                            file = file.key,
                            index = file.index,
                            field = $field,
                            %err,
                            "skipping UsageStats: invalid timestamp",
                        )
                    })
                    .map(|ts| ts.fixed_offset())
                    .ok()?
            };
        }

        let received_timestamp = timestamp!(proto.received_timestamp_ms, "received_timestamp_ms");

        let Some(report) = proto.report else {
            tracing::warn!(
                file = file.key,
                index = file.index,
                "skipping UsageStats: no report"
            );
            return None;
        };

        let epoch_start_timestamp =
            timestamp!(report.epoch_start_timestamp_ms, "epoch_start_timestamp_ms");
        let epoch_end_timestamp =
            timestamp!(report.epoch_end_timestamp_ms, "epoch_end_timestamp_ms");
        let timestamp = timestamp!(report.timestamp_ms, "timestamp_ms");

        // Base58, via helium-crypto: the same string the table already holds
        // for every row `glacon-rs` wrote.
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

        Some(UsageStats {
            // The file name carries MILLISECONDS; `record_index` is the
            // message's position within the file.
            file_ts: file.timestamp.timestamp_millis() as u64,
            record_index: file.index as u64,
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
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::DateTime;
    use helium_proto::services::poc_mobile::{
        CarrierIdV2, RadioUsageCarrierDataTransferInfoV2,
        RadioUsageSamplingCarrierDataTransferInfoV1, RadioUsageStatsReqV2,
    };

    const EPOCH_START_MS: u64 = 1_700_000_000_000;
    const EPOCH_END_MS: u64 = 1_700_086_400_000;
    const REPORT_MS: u64 = 1_700_086_500_000;
    const RECEIVED_MS: u64 = 1_000;
    const FILE_TS_MS: i64 = 1_700_000_123_456;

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

    fn proto(report: Option<RadioUsageStatsReqV2>) -> RadioUsageStatsIngestReportV2 {
        RadioUsageStatsIngestReportV2 {
            received_timestamp_ms: RECEIVED_MS,
            report,
        }
    }

    /// Decodes one message as the library does, at position `index` of a file
    /// named for `FILE_TS_MS`.
    fn decode_at(proto: RadioUsageStatsIngestReportV2, index: usize) -> Option<UsageStats> {
        UsageStatsInput.decode(
            proto,
            FileMeta {
                key: "radio_usage_stats_ingest_report_v2.1700000123456.gz",
                timestamp: DateTime::from_timestamp_millis(FILE_TS_MS).expect("in range"),
                index,
            },
        )
    }

    fn decode(proto: RadioUsageStatsIngestReportV2) -> Option<UsageStats> {
        decode_at(proto, 0)
    }

    #[test]
    fn the_file_prefix_is_the_oracles_file_type() {
        assert_eq!(
            UsageStatsInput.prefix(),
            "radio_usage_stats_ingest_report_v2"
        );
    }

    #[test]
    fn a_report_becomes_a_row() {
        let row = decode(proto(Some(req()))).expect("a valid report");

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

    /// The file name carries milliseconds. Reading it as seconds would be off
    /// by a factor of 1000 and would not be caught anywhere else.
    #[test]
    fn file_ts_is_millis_and_record_index_is_the_position() {
        let row = decode_at(proto(Some(req())), 42).expect("a valid report");
        assert_eq!(row.file_ts, FILE_TS_MS as u64);
        assert_eq!(row.record_index, 42);
    }

    #[test]
    fn an_envelope_without_a_report_is_dropped() {
        assert!(decode(proto(None)).is_none());
    }

    #[test]
    fn an_unusable_timestamp_drops_the_record() {
        let mut bad_received = proto(Some(req()));
        bad_received.received_timestamp_ms = u64::MAX;
        assert!(decode(bad_received).is_none(), "received_timestamp_ms");

        for mutate in [
            |r: &mut RadioUsageStatsReqV2| r.epoch_start_timestamp_ms = u64::MAX,
            |r: &mut RadioUsageStatsReqV2| r.epoch_end_timestamp_ms = u64::MAX,
            |r: &mut RadioUsageStatsReqV2| r.timestamp_ms = u64::MAX,
        ] {
            let mut req = req();
            mutate(&mut req);
            assert!(decode(proto(Some(req))).is_none());
        }
    }

    /// A carrier id from a newer proto than this build must not fail a file.
    #[test]
    fn an_unknown_carrier_id_becomes_unknown() {
        let mut req = req();
        req.carrier_transfer_info[0].carrier_id = 9999;
        req.sampling_carrier_transfer_info[0].carrier_id = 9999;

        let row = decode(proto(Some(req))).expect("still valid");
        assert_eq!(row.carrier_transfer_info[0].carrier_id, "unknown");
        assert_eq!(row.sampling_carrier_transfer_info[0].carrier_id, "unknown");
    }

    #[test]
    fn empty_carrier_breakdowns_stay_empty() {
        let mut req = req();
        req.carrier_transfer_info = vec![];
        req.sampling_carrier_transfer_info = vec![];

        let row = decode(proto(Some(req))).expect("still valid");
        assert!(row.carrier_transfer_info.is_empty());
        assert!(row.sampling_carrier_transfer_info.is_empty());
    }
}
