//! What a payer owes: one row per hotspot per ingest file, each with the
//! multiplier in force for that file, grouped and converted to data credits.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use file_store_oracles::mobile_transfer::ValidDataTransferSession;
use helium_crypto::PublicKeyBinary;

use anyhow::Context;
use file_store_oracles::mobile::data_transfer_multiplier::DataTransferMultiplier;
use rust_decimal::Decimal;

use crate::bytes_to_dc;

const METRIC_NAME: &str = "pending_dc_burn";

#[derive(Debug, Clone, PartialEq)]
pub struct DataTransferSession {
    pub_key: PublicKeyBinary,
    payer: PublicKeyBinary,
    uploaded_bytes: i64,
    downloaded_bytes: i64,
    rewardable_bytes: i64,
    /// HIP-150: the multiplier in force for this row's file, the newest
    /// granted at or before it. [`DataTransferSession::dc_to_burn`]
    /// validates it before use.
    multiplier: Decimal,
    first_timestamp: DateTime<Utc>,
    last_timestamp: DateTime<Utc>,
}

impl DataTransferSession {
    /// Data credits to burn: bytes converted once, then multiplied.
    ///
    /// Call this on a group, not a raw row. `bytes_to_dc` rounds up off a
    /// one-DC floor, so the number of times it runs affects what a payer pays.
    /// [`group_by_multiplier`] decides that; this is just the arithmetic.
    ///
    /// It fails if the multiplier is outside the accepted range, or if the
    /// multiplication overflows. Neither should happen: the first needs the
    /// range to have been narrowed since the ticket was recorded, the second a
    /// DC count near `u64::MAX`. Both abort the burn from [`payer_burns`],
    /// before any transaction exists, so nothing is spent and the rows wait for
    /// the next attempt.
    pub fn dc_to_burn(&self) -> anyhow::Result<u64> {
        let multiplier = DataTransferMultiplier::new(self.multiplier).with_context(|| {
            format!(
                "multiplier {} for {} is not acceptable",
                self.multiplier, self.pub_key
            )
        })?;

        Ok(multiplier.apply(bytes_to_dc(self.rewardable_bytes as u64))?)
    }

    /// One hotspot's sessions in one file, with the multiplier in force for
    /// that file.
    pub fn new(
        pub_key: PublicKeyBinary,
        payer: PublicKeyBinary,
        uploaded_bytes: u64,
        downloaded_bytes: u64,
        rewardable_bytes: u64,
        multiplier: Decimal,
        file_time: DateTime<Utc>,
    ) -> Self {
        Self {
            pub_key,
            payer,
            uploaded_bytes: uploaded_bytes as i64,
            downloaded_bytes: downloaded_bytes as i64,
            rewardable_bytes: rewardable_bytes as i64,
            multiplier,
            first_timestamp: file_time,
            last_timestamp: file_time,
        }
    }

    pub fn pub_key(&self) -> &PublicKeyBinary {
        &self.pub_key
    }

    pub fn multiplier(&self) -> Decimal {
        self.multiplier
    }

    pub fn last_timestamp(&self) -> DateTime<Utc> {
        self.last_timestamp
    }
}

/// Fallible because [`DataTransferSession::dc_to_burn`] is. The burned record
/// states what was charged, so it cannot be written without a price.
impl TryFrom<DataTransferSession> for ValidDataTransferSession {
    type Error = anyhow::Error;

    fn try_from(session: DataTransferSession) -> anyhow::Result<Self> {
        let num_dcs = session.dc_to_burn()?;
        let multiplier = DataTransferMultiplier::new(session.multiplier)?;

        Ok(ValidDataTransferSession {
            pub_key: session.pub_key,
            payer: session.payer,
            upload_bytes: session.uploaded_bytes as u64,
            download_bytes: session.downloaded_bytes as u64,
            rewardable_bytes: session.rewardable_bytes as u64,
            num_dcs,
            multiplier,
            first_timestamp: session.first_timestamp,
            last_timestamp: session.last_timestamp,
            burn_timestamp: Utc::now(),
        })
    }
}

pub struct PendingPayerBurn {
    pub payer: PublicKeyBinary,
    /// What the payer is charged: the sum over [`Self::sessions`].
    pub total_dcs: u64,
    /// The per-file rows, each with its multiplier. Their files are what the
    /// burn logs as paid for.
    pub rows: Vec<DataTransferSession>,
}

impl PendingPayerBurn {
    /// One session per `(hotspot, multiplier)`. Each becomes one burned record,
    /// so a hotspot billed at two rates produces two records.
    ///
    /// Derived rather than stored, so it cannot drift from [`Self::rows`] or
    /// from the `total_dcs` computed off it.
    pub fn sessions(&self) -> Vec<DataTransferSession> {
        group_by_multiplier(&self.rows)
    }
}

/// Collapse priced rows into one session per `(hotspot, multiplier)`.
///
/// This has to happen before the data credit conversion. `bytes_to_dc` carries
/// two penalties -- a full DC for anything under 100KB, and a round up to the
/// next whole DC above that -- and you pay them once per conversion. Ten
/// 10,000-byte sessions summed are 100,000 bytes, so 1 DC. Converted one at a
/// time they are 10, because each one hits the floor by itself.
///
/// It matters to the deployer too. `floor(1 DC x 1.5)` is 1, so multiplying
/// per session would erase any multiplier below 2x on a single-DC session.
/// Grouping lets the fractions add up to whole data credits before the floor
/// lands on them.
///
/// Grouping first means bytes billed at the same rate are summed and converted
/// once, the way they were before HIP-150. Bytes billed at different rates end
/// up in different groups and convert separately, which is unavoidable: one
/// conversion cannot produce two rates.
///
/// So an unticketed hotspot rounds exactly as it always did, and a hotspot whose
/// multiplier changed mid-window pays one extra rounding.
pub(crate) fn group_by_multiplier(rows: &[DataTransferSession]) -> Vec<DataTransferSession> {
    let mut grouped: HashMap<_, DataTransferSession> = HashMap::new();

    for row in rows {
        grouped
            .entry((row.pub_key.clone(), row.payer.clone(), row.multiplier))
            .and_modify(|existing| merge_session(existing, row))
            .or_insert_with(|| row.clone());
    }

    grouped.into_values().collect()
}

/// Split rows, each with its multiplier, by payer, and work out what each
/// payer owes.
pub fn payer_burns(
    rows: impl IntoIterator<Item = DataTransferSession>,
) -> anyhow::Result<Vec<PendingPayerBurn>> {
    let mut by_payer = HashMap::<PublicKeyBinary, Vec<DataTransferSession>>::new();
    for row in rows {
        by_payer.entry(row.payer.clone()).or_default().push(row);
    }

    let mut burns = Vec::with_capacity(by_payer.len());
    for (payer, rows) in by_payer {
        burns.push(PendingPayerBurn {
            total_dcs: total_dcs(&rows)?,
            payer,
            rows,
        });
    }

    Ok(burns)
}

/// The DC `rows` cost, billed the way a burn bills them.
///
/// Fails rather than skip a group. A session whose multiplier can't be
/// applied is not one to leave quietly out of a payer's bill.
pub fn total_dcs(rows: &[DataTransferSession]) -> anyhow::Result<u64> {
    let mut total_dcs = 0u64;
    for session in group_by_multiplier(rows) {
        total_dcs += session.dc_to_burn()?;
    }
    Ok(total_dcs)
}

/// The rewardable bytes `rows` cover, before any price is applied.
pub fn total_rewardable_bytes(rows: &[DataTransferSession]) -> u64 {
    rows.iter().map(|row| row.rewardable_bytes as u64).sum()
}

fn merge_session(existing: &mut DataTransferSession, other: &DataTransferSession) {
    existing.uploaded_bytes += other.uploaded_bytes;
    existing.downloaded_bytes += other.downloaded_bytes;
    existing.rewardable_bytes += other.rewardable_bytes;
    existing.first_timestamp = existing.first_timestamp.min(other.first_timestamp);
    existing.last_timestamp = existing.last_timestamp.max(other.last_timestamp);
}

pub fn set_metric(payer: &PublicKeyBinary, value: u64) {
    metrics::gauge!(METRIC_NAME, "payer" => payer.to_string()).set(value as f64);
}

pub fn increment_metric(payer: &PublicKeyBinary, value: u64) {
    metrics::gauge!(METRIC_NAME, "payer" => payer.to_string()).increment(value as f64);
}
