//! Decoding `enabled_carriers_report.<epoch_ms>.gz` files into
//! [`EnabledCarriers`] rows.
//!
//! All of this route's decisions are decoding decisions, so they live here: a
//! message that cannot be turned into a row is dropped, and glacon counts it
//! in `glacon_decode_failures_total` and logs the file it came from. The warn
//! below adds which message and why.
//!
//! A message is dropped when it carries no report, or when either of its two
//! timestamps is out of range. Nothing else is: `glacon-rs` implements neither
//! `should_ingest` nor `dedup_column` for this type, so there is no filtering
//! and no dedup, and the route's middleware is [`Passthrough`].
//!
//! [`Passthrough`]: glacon_helium::Passthrough

use super::{EnabledCarriers, FILE_PREFIX};
use crate::data::{carrier_id_v2_name, opt_str};
use glacon_helium::{file_store::traits::TimestampDecode, FileMeta, GlaconInput};
use helium_crypto::PublicKeyBinary;
use helium_proto::services::poc_mobile::EnabledCarriersInfoReportV1;

#[derive(Clone, Copy, Debug, Default)]
pub struct EnabledCarriersInput;

impl GlaconInput for EnabledCarriersInput {
    type Proto = EnabledCarriersInfoReportV1;
    type Record = EnabledCarriers;

    fn prefix(&self) -> &str {
        FILE_PREFIX
    }

    fn decode(
        &self,
        proto: EnabledCarriersInfoReportV1,
        file: FileMeta<'_>,
    ) -> Option<EnabledCarriers> {
        // BOTH wire timestamps are MILLISECONDS here, like `file_ts` and
        // unlike the chain route's seconds. An unrepresentable value drops the
        // record, exactly as `glacon-rs` dropped it.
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
                            "skipping EnabledCarriers: invalid timestamp",
                        )
                    })
                    .map(|ts| ts.fixed_offset())
                    .ok()?
            };
        }

        let received_timestamp = timestamp!(proto.received_timestamp_ms, "received_timestamp_ms");

        // The outer message carries only the receipt time; everything else is
        // the signed report, and a report-less envelope has nothing to write.
        let Some(report) = proto.report else {
            tracing::warn!(
                file = file.key,
                index = file.index,
                "skipping EnabledCarriers: no report"
            );
            return None;
        };

        let timestamp = timestamp!(report.timestamp_ms, "timestamp_ms");

        Some(EnabledCarriers {
            // The file name carries MILLISECONDS; `record_index` is the
            // message's position within the file.
            file_ts: file.timestamp.timestamp_millis() as u64,
            record_index: file.index as u64,
            received_timestamp,
            hotspot_pubkey: PublicKeyBinary::from(report.hotspot_pubkey).to_string(),
            enabled_carriers: carrier_names(report.enabled_carriers),
            sampling_enabled_carriers: carrier_names(report.sampling_enabled_carriers),
            firmware_version: opt_str(&report.firmware_version),
            timestamp,
            signer: PublicKeyBinary::from(report.signer_pubkey).to_string(),
        })
    }
}

/// `carrier_id_v2` wire values to the names the table stores. An id this build
/// does not know becomes `"unknown"` rather than failing the record: the proto
/// gains carriers faster than this service is redeployed.
fn carrier_names(ids: Vec<i32>) -> Vec<String> {
    ids.into_iter().map(carrier_id_v2_name).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::DateTime;
    use helium_proto::services::poc_mobile::{CarrierIdV2, EnabledCarriersInfoReqV1};

    const RECEIVED_MS: u64 = 1_000;
    const REPORT_MS: u64 = 1_700_000_000_000;
    const FILE_TS_MS: i64 = 1_700_000_123_456;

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

    fn proto(report: Option<EnabledCarriersInfoReqV1>) -> EnabledCarriersInfoReportV1 {
        EnabledCarriersInfoReportV1 {
            received_timestamp_ms: RECEIVED_MS,
            report,
        }
    }

    /// Decodes one message as the library does, at position `index` of a file
    /// named for `FILE_TS_MS`.
    fn decode_at(proto: EnabledCarriersInfoReportV1, index: usize) -> Option<EnabledCarriers> {
        EnabledCarriersInput.decode(
            proto,
            FileMeta {
                key: "enabled_carriers_report.1700000123456.gz",
                timestamp: DateTime::from_timestamp_millis(FILE_TS_MS).expect("in range"),
                index,
            },
        )
    }

    fn decode(proto: EnabledCarriersInfoReportV1) -> Option<EnabledCarriers> {
        decode_at(proto, 0)
    }

    #[test]
    fn the_file_prefix_is_the_oracles_file_type() {
        assert_eq!(EnabledCarriersInput.prefix(), "enabled_carriers_report");
    }

    #[test]
    fn a_report_becomes_a_row() {
        let row = decode(proto(Some(req()))).expect("a valid report");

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

        let mut req = req();
        req.timestamp_ms = u64::MAX;
        assert!(decode(proto(Some(req))).is_none(), "timestamp_ms");
    }

    /// An empty firmware version is an absent value, not an empty string: the
    /// column is nullable for exactly this.
    #[test]
    fn an_empty_firmware_version_is_absent() {
        let mut req = req();
        req.firmware_version = String::new();

        let row = decode(proto(Some(req))).expect("still valid");
        assert_eq!(row.firmware_version, None);
    }

    /// A carrier id from a newer proto than this build must not fail a file.
    #[test]
    fn an_unknown_carrier_id_becomes_unknown() {
        let mut req = req();
        req.enabled_carriers = vec![9999];

        let row = decode(proto(Some(req))).expect("still valid");
        assert_eq!(row.enabled_carriers, ["unknown"]);
    }

    /// An empty list stays an empty list. The column distinguishes it from an
    /// absent one, and a model reading it relies on that.
    #[test]
    fn empty_carrier_lists_stay_empty() {
        let mut req = req();
        req.enabled_carriers = vec![];
        req.sampling_enabled_carriers = vec![];

        let row = decode(proto(Some(req))).expect("still valid");
        assert!(row.enabled_carriers.is_empty());
        assert!(row.sampling_enabled_carriers.is_empty());
    }
}
