use anyhow::Context;
use chrono::{DateTime, Utc};
use file_store_oracles::mobile_transfer::ValidDataTransferSession;
use helium_crypto::PublicKeyBinary;
use solana::{
    burn::{BurnOutcome, SolanaNetwork, BLOCKHASH_EXPIRY_MARGIN, BLOCKHASH_VALID_BLOCKS},
    GetLastValidBlockHeight, GetSignature, Signature, SolanaRpcError,
};
use sqlx::PgPool;
use tracing::Instrument;

use crate::{
    burn_events::{self, Burn, Event, Source},
    iceberg::{
        burned_session::IcebergBurnedDataTransferSession, BurnEventWriter, BurnedDataTransferWriter,
    },
    pending_burns, pending_txns, rollup, sessions,
};

/// How long [`Burner::settle`] waits on a burn that is still pending before
/// leaving it for the next cycle. A burn normally settles within about two
/// minutes of being signed.
const SETTLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5 * 60);

/// How long a burned or empty row stays in `sessions` after its file.
const SESSION_RETENTION: chrono::Duration = chrono::Duration::days(1);

/// Which store the burn reads from: what is left to burn, which burns are
/// unresolved, and the rows a burn paid for. Both stores are written either
/// way, so the two can be switched back and forth.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum BurnSource {
    #[default]
    Postgres,
    Iceberg,
}

/// Where burns are recorded in Iceberg.
#[derive(Clone)]
pub struct BurnWriters {
    pub burned_sessions: BurnedDataTransferWriter,
    pub burn_events: BurnEventWriter,
}

pub struct Burner<S> {
    solana: S,
    failed_retry_attempts: usize,
    failed_check_interval: std::time::Duration,
    settle_timeout: std::time::Duration,
    burned_sessions: BurnedDataTransferWriter,
    burn_events: BurnEventWriter,
    floor: Option<DateTime<Utc>>,
    iceberg: Option<rollup::IcebergBurnReader>,
    source: BurnSource,
}

impl<S> Burner<S> {
    pub fn new(
        solana: S,
        failed_retry_attempts: usize,
        failed_check_interval: std::time::Duration,
        writers: BurnWriters,
    ) -> Self {
        Self {
            solana,
            failed_retry_attempts,
            failed_check_interval,
            settle_timeout: SETTLE_TIMEOUT,
            burned_sessions: writers.burned_sessions,
            burn_events: writers.burn_events,
            floor: None,
            iceberg: None,
            source: BurnSource::default(),
        }
    }

    /// How long to wait on a burn that is still pending before leaving it for
    /// the next cycle. Five minutes unless set.
    pub fn with_settle_timeout(mut self, settle_timeout: std::time::Duration) -> Self {
        self.settle_timeout = settle_timeout;
        self
    }

    /// The first file every burn of which is in the burn event log, and every
    /// session of which is in the Postgres `sessions` table. Nothing before it
    /// is burned, and until it is set nothing is burned at all.
    pub fn with_floor(mut self, floor: Option<DateTime<Utc>>) -> Self {
        self.floor = floor;
        self
    }

    /// Read the Iceberg tables too, and compare what they say is left to burn
    /// with what Postgres says, every cycle.
    pub fn with_iceberg(mut self, iceberg: Option<rollup::IcebergBurnReader>) -> Self {
        self.iceberg = iceberg;
        self
    }

    /// Read from `source`. Burning from Iceberg needs [`Self::with_iceberg`].
    pub fn with_source(mut self, source: BurnSource) -> Self {
        self.source = source;
        self
    }
}

impl<S> Burner<S>
where
    S: SolanaNetwork,
{
    pub async fn confirm_and_burn(&self, pool: &PgPool) -> anyhow::Result<()> {
        // Once burning has moved off Postgres for good, Postgres stops being
        // kept up to date, and burning from it would burn what Iceberg already
        // has.
        if self.source == BurnSource::Postgres {
            if let Some(iceberg) = &self.iceberg {
                anyhow::ensure!(
                    !iceberg.postgres_retired().await?,
                    "burning has moved off postgres for good; set burn_source to iceberg"
                );
            }
        }

        burn_events::sync_to_iceberg(pool, &self.burn_events)
            .await
            .context("copying burn events to iceberg")?;
        self.confirm_pending_txns(pool)
            .await
            .context("confirming pending txns")?;
        self.resolve_burns(pool).await.context("resolving burns")?;
        self.burn(pool).await.context("burning")?;

        match sessions::purge(pool, Utc::now() - SESSION_RETENTION).await {
            Ok(purged) => tracing::info!(purged, "purged sessions"),
            Err(err) => tracing::warn!(?err, "failed to purge sessions"),
        }

        Ok(())
    }

    pub async fn confirm_pending_txns(&self, pool: &PgPool) -> anyhow::Result<()> {
        let pending_txns = pending_txns::fetch_all_pending_txns(pool).await?;
        tracing::info!(count = pending_txns.len(), "confirming pending txns");

        for pending in pending_txns {
            let signature = pending.signature;
            let last_valid_block_height = match pending.last_valid_block_height {
                0 => self.bound_unrecorded_expiry(pool, &signature).await?,
                recorded => recorded,
            };
            let burned = self.settle(&signature, last_valid_block_height).await?;
            tracing::info!(?pending, burned, "settled pending txn");

            if burned {
                self.pending_burned(pool, &signature, &pending.payer, pending.amount)
                    .await?;
            } else {
                self.pending_failed(pool, &signature, &pending.payer, pending.amount)
                    .await?;
            }
        }

        Ok(())
    }

    /// Settle every burn in the event log that has no outcome.
    ///
    /// This runs after [`Self::confirm_pending_txns`], which records the
    /// outcome of every burn that still has a pending txn. A burn still
    /// unresolved here was submitted by the event-log burn, or was submitted
    /// by this binary and then settled by one that does not write events,
    /// after a rollback.
    pub async fn resolve_burns(&self, pool: &PgPool) -> anyhow::Result<()> {
        for burn in self.unresolved(pool).await? {
            let burned = self
                .settle(&burn.signature, burn.last_valid_block_height)
                .await?;
            tracing::info!(%burn, source = burn.source.as_str(), burned, "resolved burn");

            match (burned, burn.source) {
                (false, Source::EventLog) => self.burn_failed(pool, &burn).await?,
                // Whichever binary settled its pending txn wrote the burned
                // sessions then, and without a key that would make writing
                // them again a no-op. It counted the burn then too, so only
                // the outcome is logged here.
                (burned, Source::PendingTxns) => {
                    let event = if burned { Event::Burned } else { Event::Failed };
                    let mut txn = pool.begin().await?;
                    burn_events::record(&mut txn, event, &burn).await?;
                    txn.commit().await?;
                    burn_events::sync_to_iceberg(pool, &self.burn_events).await?;
                }
                (true, Source::EventLog) => {
                    let rows = self.burn_rows(pool, &burn).await?;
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
                    self.burn_landed(pool, &burn, pending_burns::group_by_multiplier(&rows))
                        .await?;
                }
            }
        }

        Ok(())
    }

    /// Burn what the event log says is left to burn, payer by payer.
    pub async fn burn(&self, pool: &PgPool) -> anyhow::Result<()> {
        let floor = self
            .floor
            .context("burn_events_floor is not set, so there is nothing to burn from")?;

        let pending_txns = pending_txns::pending_txn_count(pool).await?;
        if pending_txns > 0 {
            tracing::error!(pending_txns, "ignoring burn");
            return Ok(());
        }

        // A burn in flight could still land, so nothing it names can be burned
        // again until it settles.
        let unresolved = self.unresolved(pool).await?;
        anyhow::ensure!(
            unresolved.is_empty(),
            "{} burns are unresolved, not burning",
            unresolved.len()
        );

        // Nothing before the floor is read from here on, so sessions the
        // pending_txns burn still holds from before it would never be burned.
        let before_floor = rollup::legacy_pending_txns_rows_before(pool, floor).await?;
        anyhow::ensure!(
            before_floor == 0,
            "{before_floor} sessions from before burn_events_floor are not burned yet, not burning"
        );

        // The pending_txns burn's view is still kept up to date, for a
        // rollback. Nothing is in flight here, so the two should agree.
        if let Err(err) = self.compare_with_event_log(pool, floor).await {
            tracing::warn!(?err, "failed to compare burns with the event log");
        }
        if let Err(err) = self.compare_with_iceberg(pool, floor).await {
            tracing::warn!(?err, "failed to compare burns with iceberg");
        }

        for payer_burn in self.left_to_burn(pool, floor).await? {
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

            let mut db = pool.begin().await?;
            burn_events::record(&mut db, Event::Submitted, &burn).await?;
            db.commit().await?;

            // Not sent until it is logged in both stores. If the copy fails,
            // the burn was never sent: its blockhash expires and the next cycle
            // logs it failed.
            burn_events::sync_to_iceberg(pool, &self.burn_events)
                .await
                .context("copying submitted burn to iceberg")?;

            match self.solana.submit_transaction(&txn).await {
                Ok(()) => self.burn_landed(pool, &burn, sessions).await?,
                Err(err) => {
                    let span = tracing::info_span!(
                        "txn_confirmation",
                        %burn,
                        total_dcs,
                        max_rpc_errors = self.failed_retry_attempts
                    );
                    self.settle_failed_send(pool, err, &burn, sessions)
                        .instrument(span)
                        .await;
                }
            }
        }

        Ok(())
    }

    fn iceberg(&self) -> anyhow::Result<&rollup::IcebergBurnReader> {
        self.iceberg
            .as_ref()
            .context("burn_source is iceberg, but there is no iceberg reader")
    }

    async fn unresolved(&self, pool: &PgPool) -> anyhow::Result<Vec<Burn>> {
        match self.source {
            BurnSource::Postgres => burn_events::unresolved(pool).await,
            BurnSource::Iceberg => self.iceberg()?.unresolved().await,
        }
    }

    async fn left_to_burn(
        &self,
        pool: &PgPool,
        floor: DateTime<Utc>,
    ) -> anyhow::Result<Vec<pending_burns::PendingPayerBurn>> {
        match self.source {
            BurnSource::Postgres => rollup::postgres(pool, floor).await,
            BurnSource::Iceberg => self.iceberg()?.rollup(floor).await,
        }
    }

    async fn burn_rows(
        &self,
        pool: &PgPool,
        burn: &Burn,
    ) -> anyhow::Result<Vec<pending_burns::DataTransferSession>> {
        match self.source {
            BurnSource::Postgres => rollup::postgres_burn(pool, &burn.payer, &burn.file_ts).await,
            BurnSource::Iceberg => self.iceberg()?.burn(&burn.payer, &burn.file_ts).await,
        }
    }

    /// Work out what the event-log burn would burn, and compare it with what
    /// the `pending_txns` burn would.
    ///
    /// Runs while nothing is in flight, so the two read the same sessions.
    pub async fn compare_with_event_log(
        &self,
        pool: &PgPool,
        floor: DateTime<Utc>,
    ) -> anyhow::Result<Vec<rollup::Mismatch>> {
        let event_log = rollup::postgres(pool, floor).await?;
        let legacy_pending_txn_burns = rollup::legacy_pending_txn_burns(pool, floor).await?;
        let mismatches = rollup::compare(&event_log, &legacy_pending_txn_burns);
        for mismatch in &mismatches {
            tracing::warn!(?mismatch, "event-log burn disagrees with pending_txns burn");
        }
        metrics::gauge!("burn_event_log_mismatched_payers").set(mismatches.len() as f64);

        let before_floor = rollup::legacy_pending_txns_rows_before(pool, floor).await?;
        metrics::gauge!("burn_legacy_pending_txns_rows_before_floor").set(before_floor as f64);

        Ok(mismatches)
    }

    /// Work out what the Iceberg tables say is left to burn, and compare it
    /// with what Postgres says. The two run the same rule over the same rows,
    /// so any difference is a bug in one store or the other.
    ///
    /// Returns nothing when no Iceberg reader is configured.
    pub async fn compare_with_iceberg(
        &self,
        pool: &PgPool,
        floor: DateTime<Utc>,
    ) -> anyhow::Result<Vec<rollup::Mismatch>> {
        let Some(iceberg) = &self.iceberg else {
            return Ok(vec![]);
        };

        let postgres = rollup::postgres(pool, floor).await?;
        let iceberg = iceberg.rollup(floor).await?;
        let mismatches = rollup::compare(&postgres, &iceberg);
        for mismatch in &mismatches {
            tracing::warn!(?mismatch, "postgres burn disagrees with iceberg burn");
        }
        metrics::gauge!("burn_iceberg_mismatched_payers").set(mismatches.len() as f64);

        Ok(mismatches)
    }

    /// The send failed, but the burn may still land. Wait for the chain to
    /// settle it. If the chain can't be reached, the burn stays unresolved
    /// and the next cycle settles it.
    async fn settle_failed_send(
        &self,
        pool: &PgPool,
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
            self.burn_landed(pool, burn, sessions).await
        } else {
            tracing::warn!("txn can no longer land, its sessions go into the next burn");
            self.burn_failed(pool, burn).await
        };
        if let Err(err) = recorded {
            // Still unresolved, so the next cycle settles it again.
            tracing::error!(?err, burned, "failed to record settled txn");
        }
    }

    /// The expiry to settle a pending txn against when it was written without
    /// one.
    ///
    /// The binaries before this one don't record `last_valid_block_height`,
    /// so their pending txns read 0. They sign with the latest finalized
    /// blockhash, which expires [`BLOCKHASH_VALID_BLOCKS`] blocks past the
    /// finalized height at signing. The txn was signed before now, so the
    /// finalized height now plus [`BLOCKHASH_VALID_BLOCKS`] is at or past its
    /// real expiry. A node serving this read that is behind the one that
    /// served the blockhash is covered by [`BLOCKHASH_EXPIRY_MARGIN`], the same
    /// as for a recorded expiry.
    ///
    /// The bound is stored on the first read and reused after that. Otherwise
    /// a settle that times out would take a new, later bound on the next cycle
    /// and push the release out again.
    ///
    /// A wait measured in time would not do: time keeps passing while the
    /// chain is stalled, which is when a burn that can still land would be
    /// released. This bound only expires as the chain advances.
    async fn bound_unrecorded_expiry(
        &self,
        pool: &PgPool,
        signature: &Signature,
    ) -> anyhow::Result<u64> {
        let finalized_block_height = self
            .solana
            .finalized_block_height()
            .await
            .context("reading the finalized block height to bound an unrecorded expiry")?;
        let bound = finalized_block_height.saturating_add(BLOCKHASH_VALID_BLOCKS);
        let last_valid_block_height =
            pending_txns::bound_unrecorded_expiry(pool, signature, bound).await?;
        tracing::info!(
            %signature,
            finalized_block_height,
            last_valid_block_height,
            "pending txn was written without its expiry, settling against a bound"
        );
        Ok(last_valid_block_height)
    }

    /// Record a burn from the event log that landed.
    ///
    /// The burned sessions are written first, keyed by signature. Then the
    /// burn is logged and its files deleted from `data_transfer_sessions`, in
    /// one transaction. A crash in between leaves the burn unresolved, and
    /// recording it again writes the burned sessions only once.
    async fn burn_landed(
        &self,
        pool: &PgPool,
        burn: &Burn,
        sessions: Vec<pending_burns::DataTransferSession>,
    ) -> anyhow::Result<()> {
        let written = self.write_burned_sessions(sessions, burn).await?;

        let mut txn = pool.begin().await?;
        burn_events::record(&mut txn, Event::Burned, burn).await?;
        pending_burns::delete_files(&mut txn, &burn.payer, &burn.files()).await?;
        txn.commit().await?;
        count_settled_burn(&burn.payer, burn.dc_amount, true);
        count_burned_by_multiplier(&written);
        burn_events::sync_to_iceberg(pool, &self.burn_events).await?;

        pending_burns::set_metric(&burn.payer, 0);

        Ok(())
    }

    /// Record a burn from the event log that can never land. Its files are
    /// left for the next burn.
    async fn burn_failed(&self, pool: &PgPool, burn: &Burn) -> anyhow::Result<()> {
        let mut txn = pool.begin().await?;
        burn_events::record(&mut txn, Event::Failed, burn).await?;
        txn.commit().await?;
        count_settled_burn(&burn.payer, burn.dc_amount, false);
        burn_events::sync_to_iceberg(pool, &self.burn_events).await?;

        Ok(())
    }

    /// Record a pending txn that landed.
    ///
    /// The burned sessions are written first, keyed by signature, then the
    /// pending txn is removed and the burn logged in one transaction. A crash
    /// in between leaves the pending txn, and doing it all again writes the
    /// burned sessions only once.
    async fn pending_burned(
        &self,
        pool: &PgPool,
        signature: &Signature,
        payer: &PublicKeyBinary,
        total_dcs: u64,
    ) -> anyhow::Result<()> {
        // A pending txn written by a binary that doesn't log burns has no
        // event. Nothing about it is logged then.
        let burn = burn_events::submitted(pool, signature).await?;

        let sessions =
            pending_txns::get_pending_data_sessions_for_signature(pool, signature).await?;
        let written = self.write_burned_sessions_for(sessions, signature).await?;

        let mut txn = pool.begin().await?;
        pending_txns::remove_pending_txn_success(&mut txn, signature).await?;
        if let Some(burn) = &burn {
            burn_events::record(&mut txn, Event::Burned, burn).await?;
        }
        txn.commit().await?;
        count_settled_burn(payer, total_dcs, true);
        count_burned_by_multiplier(&written);
        burn_events::sync_to_iceberg(pool, &self.burn_events).await?;

        // The payer has no rows left, so 0 is exact. Setting rather than
        // subtracting the burned amount because that only lands on 0 while the
        // two figures agree, and `accumulate` counts differently from the burn.
        pending_burns::set_metric(payer, 0);

        Ok(())
    }

    /// Record a pending txn that can never land, and put its sessions back.
    async fn pending_failed(
        &self,
        pool: &PgPool,
        signature: &Signature,
        payer: &PublicKeyBinary,
        total_dcs: u64,
    ) -> anyhow::Result<()> {
        let burn = burn_events::submitted(pool, signature).await?;

        let mut txn = pool.begin().await?;
        pending_txns::remove_pending_txn_failure(&mut txn, signature).await?;
        if let Some(burn) = &burn {
            burn_events::record(&mut txn, Event::Failed, burn).await?;
        }
        txn.commit().await?;
        count_settled_burn(payer, total_dcs, false);
        burn_events::sync_to_iceberg(pool, &self.burn_events).await?;

        Ok(())
    }

    async fn write_burned_sessions(
        &self,
        sessions: Vec<pending_burns::DataTransferSession>,
        burn: &Burn,
    ) -> anyhow::Result<Vec<ValidDataTransferSession>> {
        self.write_burned_sessions_for(sessions, &burn.signature)
            .await
    }

    /// Write a burn's sessions to `burned_sessions`, and return them as
    /// written.
    ///
    /// The write is keyed by signature, so writing the same burn again is a
    /// no-op.
    async fn write_burned_sessions_for(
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
/// Called right after a burn's outcome commits: for a burn from
/// `pending_txns`, the removal of its pending txn; for one from the event log,
/// its Burned or Failed event. Each happens once per burn and nothing is
/// counted before it, so each burn is counted exactly once: on whichever path
/// settles it, however many times settling it was retried first. A burn whose
/// settling gives up is left as it was and counted when a later cycle settles
/// it.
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
