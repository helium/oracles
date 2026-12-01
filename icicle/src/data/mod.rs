//! The data types this service moves. One module per type: its records, its
//! input, its output, a middleware where the route needs one, and the route
//! that wires them together. A route whose only decisions are decoding ones
//! makes them in its input and uses the library's `Passthrough`.
//!
//! A new type is a sibling module, a section on [`crate::Settings`] and a
//! route added in `cli::server`.

pub mod enabled_carriers;
pub mod mobile_hotspot_history;
pub mod usage_stats;

/// Human-readable name for a `carrier_id_v2` enum value, with the proto's
/// `carrier_id_v2_` prefix stripped. A value this build does not know becomes
/// `"unknown"` rather than failing the record: the proto gains carriers faster
/// than this service is redeployed.
///
/// Kept byte-identical to `glacon-rs`'s helper of the same name. These strings
/// land in live Iceberg columns, so a different spelling here would split a
/// column's values across two vocabularies.
pub fn carrier_id_v2_name(id: i32) -> String {
    helium_proto::services::poc_mobile::CarrierIdV2::try_from(id)
        .map(|carrier| {
            let name = carrier.as_str_name();
            name.strip_prefix("carrier_id_v2_")
                .unwrap_or(name)
                .to_string()
        })
        .unwrap_or_else(|_| "unknown".to_string())
}

/// An empty proto string is an absent value, not an empty one. `glacon-rs`'s
/// helper of the same name, and the reason `firmware_version` is nullable.
pub fn opt_str(value: &str) -> Option<String> {
    (!value.is_empty()).then(|| value.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use helium_proto::services::poc_mobile::CarrierIdV2;

    /// These strings land in `hotspots.enabled_carriers_history.enabled_carriers`
    /// and in the carrier breakdowns of `hotspots.usage_stats`, so the prefix
    /// stripping is part of both tables' contract.
    #[test]
    fn a_carrier_id_loses_the_protos_prefix() {
        assert_eq!(
            carrier_id_v2_name(CarrierIdV2::Carrier0 as i32),
            "carrier_0"
        );
        assert_eq!(
            carrier_id_v2_name(CarrierIdV2::Carrier2 as i32),
            "carrier_2"
        );
        assert_eq!(
            carrier_id_v2_name(CarrierIdV2::Unspecified as i32),
            "unspecified"
        );
    }

    /// A carrier added to the proto after this build must not fail a file.
    #[test]
    fn an_unrecognized_carrier_id_is_unknown() {
        assert_eq!(carrier_id_v2_name(9999), "unknown");
        assert_eq!(carrier_id_v2_name(-1), "unknown");
    }

    #[test]
    fn an_empty_string_is_absent() {
        assert_eq!(opt_str(""), None);
        assert_eq!(opt_str("1.2.3"), Some("1.2.3".to_string()));
    }
}
