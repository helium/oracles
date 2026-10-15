use anyhow::Context;
use chrono::{DateTime, Utc};
use file_store_oracles::mobile_transfer::ValidDataTransferSession;
use helium_crypto::PublicKeyBinary;
use solana::{
    burn::{BurnOutcome, SolanaNetwork, BLOCKHASH_EXPIRY_MARGIN},
    GetLastValidBlockHeight, GetSignature, Signature, SolanaRpcError,
};
use tracing::Instrument;

use crate::{
    burn_events::{self, Burn, Event, Source},
    iceberg::{
        burned_session::IcebergBurnedDataTransferSession, BurnEventWriter, BurnedDataTransferWriter,
    },
    pending_burns, rollup,
};

/// How long [`Burner::settle`] waits on a burn that is still pending before
/// leaving it for the next cycle. A burn normally settles within about two
/// minutes of being signed.
const SETTLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5 * 60);

/// Where burns are recorded in Iceberg.
#[derive(Clone)]
pub struct BurnWriters {
    pub burned_sessions: BurnedDataTransferWriter,
    pub burn_events: BurnEventWriter,
}

/// Burns what the Iceberg burn event log says is left to burn.
pub struct Burner<S> {
    solana: S,
    failed_retry_attempts: usize,
    failed_check_interval: std::time::Duration,
    settle_timeout: std::time::Duration,
    burned_sessions: BurnedDataTransferWriter,
    burn_events: BurnEventWriter,
    burn_events_log: rollup::IcebergBurnReader,
    floor: Option<DateTime<Utc>>,
}

impl<S> Burner<S> {
    pub fn new(
        solana: S,
        failed_retry_attempts: usize,
        failed_check_interval: std::time::Duration,
        writers: BurnWriters,
        burn_events_log: rollup::IcebergBurnReader,
    ) -> Self {
        Self {
            solana,
            failed_retry_attempts,
            failed_check_interval,
            settle_timeout: SETTLE_TIMEOUT,
            burned_sessions: writers.burned_sessions,
            burn_events: writers.burn_events,
            burn_events_log,
            floor: None,
        }
    }

    /// How long to wait on a burn that is still pending before leaving it for
    /// the next cycle. Five minutes unless set.
    pub fn with_settle_timeout(mut self, settle_timeout: std::time::Duration) -> Self {
        self.settle_timeout = settle_timeout;
        self
    }

    /// The first file every burn of which is in the burn event log. Nothing
    /// before it is burned, and until it is set nothing is burned at all.
    pub fn with_floor(mut self, floor: Option<DateTime<Utc>>) -> Self {
        self.floor = floor;
        self
    }
}

impl<S> Burner<S>
where
    S: SolanaNetwork,
{
    pub async fn confirm_and_burn(&self) -> anyhow::Result<()> {
        self.resolve_burns().await.context("resolving burns")?;
        self.burn().await.context("burning")?;
        Ok(())
    }

    /// Settle every burn in the event log that has no outcome: one left in
    /// flight by a crash, or by an RPC outage that outlasted the inline wait.
    pub async fn resolve_burns(&self) -> anyhow::Result<()> {
        for burn in self.burn_events_log.unresolved().await? {
            let burned = self
                .settle(&burn.signature, burn.last_valid_block_height)
                .await?;
            tracing::info!(%burn, source = burn.source.as_str(), burned, "resolved burn");

            match (burned, burn.source) {
                (false, Source::EventLog) => self.burn_failed(&burn).await?,
                // Settled by the pending_txns burn, which wrote its burned
                // sessions and counted it when it settled the pending txn. Only
                // the outcome is logged here.
                (burned, Source::PendingTxns) => {
                    let event = if burned { Event::Burned } else { Event::Failed };
                    self.record(event, &burn).await?
                }
                (true, Source::EventLog) => {
                    let rows = self
                        .burn_events_log
                        .burn(&burn.payer, &burn.file_ts)
                        .await?;
                    let rewardable_bytes = pending_burns::total_rewardable_bytes(&rows);
                    anyhow::ensure!(
                        rewardable_bytes == burn.rewardable_bytes,
                        "burn {burn} paid for {} rewardable bytes, but its sessions come to {rewardable_bytes}",
                        burn.rewardable_bytes
                    );
                    // The same rows, so only their price can have changed: a
                    // ticket processed since the burn was sent. The charge has
                    // landed either way, so the burn is recorded at today's
                    // price rather than left unresolved.
                    let priced = pending_burns::total_dcs(&rows)?;
                    if priced != burn.dc_amount {
                        tracing::warn!(
                            %burn,
                            charged = burn.dc_amount,
                            priced,
                            "burn's sessions price differently than when it was sent"
                        );
                        metrics::counter!("burn_repriced", "payer" => burn.payer.to_string())
                            .increment(1);
                    }
                    self.burn_landed(&burn, pending_burns::group_by_multiplier(&rows))
                        .await?;
                }
            }
        }

        Ok(())
    }

    /// Burn what the event log says is left to burn, payer by payer.
    pub async fn burn(&self) -> anyhow::Result<()> {
        let floor = self
            .floor
            .context("burn_events_floor is not set, so there is nothing to burn from")?;

        // A burn in flight could still land, so nothing it names can be burned
        // again until it settles.
        let unresolved = self.burn_events_log.unresolved().await?;
        anyhow::ensure!(
            unresolved.is_empty(),
            "{} burns are unresolved, not burning",
            unresolved.len()
        );

        for payer_burn in self.burn_events_log.rollup(floor).await? {
            let total_dcs = payer_burn.total_dcs;
            let payer = payer_burn.payer.clone();
            // Set the gauge to what this payer owes. It runs before the
            // balance check, so a payer that cannot pay keeps a gauge showing
            // its real debt.
            pending_burns::set_metric(&payer, total_dcs);

            let payer_balance = self.solana.payer_balance(&payer).await?;
            if payer_balance < total_dcs {
                tracing::warn!(
                    %payer,
                    %payer_balance,
                    %total_dcs,
                    "Payer does not have enough balance to burn dcs"
                );
                continue;
            }

            tracing::info!(%total_dcs, %payer, "Burning DC");
            let txn = self.solana.make_burn_transaction(&payer, total_dcs).await?;
            let burn = Burn::new(
                *txn.get_signature(),
                Source::EventLog,
                payer.clone(),
                total_dcs,
                pending_burns::total_rewardable_bytes(&payer_burn.rows),
                txn.last_valid_block_height(),
                payer_burn.rows.iter().map(|row| row.last_timestamp()),
            );
            let sessions = payer_burn.sessions();

            // Not sent until it is logged. If logging fails, the burn was never
            // sent, and nothing it names is claimed.
            self.record(Event::Submitted, &burn)
                .await
                .context("logging submitted burn")?;

            match self.solana.submit_transaction(&txn).await {
                Ok(()) => self.burn_landed(&burn, sessions).await?,
                Err(err) => {
                    let span = tracing::info_span!(
                        "txn_confirmation",
                        %burn,
                        total_dcs,
                        max_rpc_errors = self.failed_retry_attempts
                    );
                    self.settle_failed_send(err, &burn, sessions)
                        .instrument(span)
                        .await;
                }
            }
        }

        Ok(())
    }

    async fn record(&self, event: Event, burn: &Burn) -> anyhow::Result<()> {
        burn_events::record(&self.burn_events, &self.burn_events_log, event, burn).await
    }

    /// The send failed, but the burn may still land. Wait for the chain to
    /// settle it. If the chain can't be reached, the burn stays unresolved
    /// and the next cycle settles it.
    async fn settle_failed_send(
        &self,
        err: SolanaRpcError,
        burn: &Burn,
        sessions: Vec<pending_burns::DataTransferSession>,
    ) {
        tracing::warn!(?err, "starting txn confirmation check");

        let burned = match self
            .settle(&burn.signature, burn.last_valid_block_height)
            .await
        {
            Ok(burned) => burned,
            Err(err) => {
                tracing::error!(?err, "failed to confirm txn, leaving it unresolved");
                return;
            }
        };

        let recorded = if burned {
            self.burn_landed(burn, sessions).await
        } else {
            tracing::warn!("txn can no longer land, its sessions go into the next burn");
            self.burn_failed(burn).await
        };
        if let Err(err) = recorded {
            // Still unresolved, so the next cycle settles it again.
            tracing::error!(?err, burned, "failed to record settled txn");
        }
    }

    /// Record a burn that landed.
    ///
    /// The burned sessions are written first, keyed by signature, then the
    /// burn is logged. A crash in between leaves the burn unresolved, and
    /// recording it again writes the burned sessions only once.
    async fn burn_landed(
        &self,
        burn: &Burn,
        sessions: Vec<pending_burns::DataTransferSession>,
    ) -> anyhow::Result<()> {
        let written = self
            .write_burned_sessions(sessions, &burn.signature)
            .await?;
        self.record(Event::Burned, burn).await?;
        count_settled_burn(&burn.payer, burn.dc_amount, true);
        count_burned_by_multiplier(&written);

        pending_burns::set_metric(&burn.payer, 0);

        Ok(())
    }

    /// Record a burn that can never land. Its files are left for the next
    /// burn.
    async fn burn_failed(&self, burn: &Burn) -> anyhow::Result<()> {
        self.record(Event::Failed, burn).await?;
        count_settled_burn(&burn.payer, burn.dc_amount, false);

        Ok(())
    }

    /// Write a burn's sessions to `burned_sessions`.
    ///
    /// The write is keyed by signature, so writing the same burn again is a
    /// no-op.
    async fn write_burned_sessions(
        &self,
        sessions: Vec<pending_burns::DataTransferSession>,
        signature: &Signature,
    ) -> anyhow::Result<Vec<ValidDataTransferSession>> {
        // Fallible: a session whose multiplier cannot be applied has no
        // price, and a burned record without one would be a lie about what was
        // charged. This runs after the burn has settled, so it cannot prevent
        // the spend. It surfaces as a write failure, and the burn stays
        // unrecorded until it succeeds.
        let sessions = sessions
            .into_iter()
            .map(ValidDataTransferSession::try_from)
            .collect::<anyhow::Result<Vec<_>>>()?;

        let iceberg_sessions = sessions
            .iter()
            .cloned()
            .map(|session| IcebergBurnedDataTransferSession {
                signature: Some(signature.to_string()),
                ..IcebergBurnedDataTransferSession::from(session)
            })
            .collect::<Vec<_>>();
        self.burned_sessions
            .write_idempotent(&format!("burned:{signature}"), iceberg_sessions)
            .await?;

        Ok(sessions)
    }

    /// Wait for the chain to settle a burn, and return whether it spent the DC.
    ///
    /// Loops while the burn is [`BurnOutcome::Pending`]. That ends once the
    /// finalized block height passes the burn's expiry, about two minutes
    /// after it was signed. RPC errors are retried `failed_retry_attempts`
    /// times in a row before giving up.
    ///
    /// A burn still pending after `settle_timeout` is an error, so a stalled
    /// chain or a lagging RPC can't hold the daemon here. The burn may still
    /// land, so it is left as it is, never released, and the next cycle
    /// settles it.
    async fn settle(
        &self,
        signature: &Signature,
        last_valid_block_height: u64,
    ) -> anyhow::Result<bool> {
        let expiry = last_valid_block_height.saturating_add(BLOCKHASH_EXPIRY_MARGIN);
        let started = std::time::Instant::now();
        let mut checks = 0;
        let mut rpc_errors = 0;

        tracing::info!(%signature, last_valid_block_height, expiry, "settling txn");

        loop {
            checks += 1;
            match self
                .solana
                .burn_outcome(signature, last_valid_block_height)
                .await
            {
                Ok(BurnOutcome::Pending {
                    finalized_block_height,
                }) => {
                    rpc_errors = 0;
                    if started.elapsed() >= self.settle_timeout {
                        tracing::warn!(
                            %signature,
                            checks,
                            elapsed = ?started.elapsed(),
                            finalized_block_height,
                            blocks_until_expiry = expiry.saturating_sub(finalized_block_height),
                            "txn still pending at the settle timeout, leaving it for the next cycle"
                        );
                        anyhow::bail!(
                            "txn {signature} still pending after {:?}",
                            self.settle_timeout
                        );
                    }
                    tracing::info!(
                        %signature,
                        checks,
                        elapsed = ?started.elapsed(),
                        finalized_block_height,
                        blocks_until_expiry = expiry.saturating_sub(finalized_block_height),
                        next_check_in = ?self.failed_check_interval,
                        "txn not settled yet, waiting"
                    );
                }
                Ok(outcome) => {
                    tracing::info!(
                        %signature,
                        ?outcome,
                        checks,
                        elapsed = ?started.elapsed(),
                        "txn settled"
                    );
                    return Ok(outcome == BurnOutcome::Burned);
                }
                Err(err) if rpc_errors < self.failed_retry_attempts => {
                    rpc_errors += 1;
                    tracing::warn!(
                        ?err,
                        %signature,
                        checks,
                        rpc_errors,
                        max_rpc_errors = self.failed_retry_attempts,
                        "failed to check txn, retrying"
                    );
                }
                Err(err) => {
                    tracing::warn!(
                        %signature,
                        checks,
                        rpc_errors,
                        elapsed = ?started.elapsed(),
                        "too many rpc errors, giving up settling txn"
                    );
                    return Err(err).context("checking burn outcome");
                }
            }
            tokio::time::sleep(self.failed_check_interval).await;
        }
    }
}

/// Count a settled burn's DC in `burned`, as `success` true or false.
///
/// Called right after a burn from the event log has its Burned or Failed event
/// recorded. That happens once per burn and nothing is counted before it, so
/// each burn is counted exactly once: on whichever path settles it, however
/// many times settling it was retried first. A burn whose settling gives up is
/// left unresolved and counted when a later cycle settles it. A burn from
/// `pending_txns` was counted by the binary that settled its pending txn.
fn count_settled_burn(payer: &PublicKeyBinary, total_dcs: u64, burned: bool) {
    metrics::counter!(
        "burned",
        "payer" => payer.to_string(),
        "success" => if burned { "true" } else { "false" }
    )
    .increment(total_dcs);
}

/// Count a successful burn's DC again, split by the multiplier that produced
/// it.
///
/// `burned` counts what the transaction charged, which is the right number
/// but says nothing about where it came from. This splits the same total, so
/// summing it back up gives `burned{success="true"}` again, and grouping by
/// multiplier shows how much of the burn is coming from ticketed hotspots.
///
/// Called next to [`count_settled_burn`], with the sessions that were written
/// before the outcome committed, so the two count the same burns. The
/// multiplier is normalized, so `1.5` and `1.50` are one series rather than
/// two.
fn count_burned_by_multiplier(sessions: &[ValidDataTransferSession]) {
    for session in sessions {
        metrics::counter!(
            "burned_dc_by_multiplier",
            "payer" => session.payer.to_string(),
            "multiplier" => session.multiplier.to_string(),
        )
        .increment(session.num_dcs);
    }
}
