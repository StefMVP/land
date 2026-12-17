//! Pure hexagonal merge-queue engine driven strictly through Ports traits.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use serde_json::json;

use crate::domain::{
    BatchAssembly, BatchStatus, BisectMode, LandConfig, LandError, NotifyState, PipelineMode,
    PrePushGateMode, Result, StepEvent, Submission, is_placeholder_subject, join_trace_ids,
    repo_notify_scope, round3, tier_cap,
};
use crate::ports::{
    ClockPort, GitPort, NoopPrePushGate, NotifierPort, PrePushGatePort, PrePushGateRequest,
    PreSubmitPort, PushOutcome, ReceiptSignerPort, VerifierPort, VerifyRequest,
};
use crate::revert::{SILENT_REVERT_WINDOW_SECONDS, find_silent_reverts, silent_revert_message};
use crate::signal::{format_failure_summary, sha256_short, tail_chars};
use crate::store::{EnqueueParams, QueueDb};

pub const RECEIPT_NOTES_REF: &str = "refs/notes/land-receipts";

/// Options for submitting a commit from a working repository.
#[derive(Debug, Clone)]
pub struct SubmitOptions<'a> {
    pub rev: &'a str,
    pub agent: &'a str,
    pub proof_ref: &'a str,
    pub lane: &'a str,
    pub skip_precheck: bool,
    pub notify_session: &'a str,
    pub set_waiting_label: bool,
    pub trace_id: Option<&'a str>,
    /// Message for the squashed commit when `rev` has more than one commit over the branch.
    pub message: Option<&'a str>,
}

/// One commit that land wrote from several branch commits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Squashed {
    pub sha: String,
    pub commits: usize,
}

/// A queued submission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubmitOutcome {
    pub id: i64,
    pub commit_sha: String,
    pub squashed: Option<Squashed>,
}

/// Core PR-less speculative batch merge-queue engine.
pub struct LandEngine<G, V, P, S, N, C> {
    pub config: LandConfig,
    pub db: QueueDb,
    pub git: G,
    pub verifier: V,
    pub pre_submit: P,
    pub signer: S,
    pub notifier: N,
    pub clock: C,
    pub pre_push_gate: Arc<dyn PrePushGatePort>,
    pub key_path: PathBuf,
    pub pub_key_path: PathBuf,
}

impl<G, V, P, S, N, C> std::fmt::Debug for LandEngine<G, V, P, S, N, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LandEngine")
            .field("branch", &self.config.branch)
            .field("pre_push_gate", &self.config.pre_push_gate)
            .finish_non_exhaustive()
    }
}

impl<G, V, P, S, N, C> LandEngine<G, V, P, S, N, C>
where
    G: GitPort,
    V: VerifierPort,
    P: PreSubmitPort,
    S: ReceiptSignerPort,
    N: NotifierPort,
    C: ClockPort,
{
    pub fn new(
        config: LandConfig,
        git: G,
        verifier: V,
        pre_submit: P,
        signer: S,
        notifier: N,
        clock: C,
    ) -> Result<Self> {
        let db = QueueDb::open(&config.db_path)?;
        let (key_path, pub_key_path) = signer.ensure_signing_key(&config.signing_key_path)?;
        git.ensure_mirror(&config.mirror_path, &config.remote_url)?;
        Ok(Self {
            config,
            db,
            git,
            verifier,
            pre_submit,
            signer,
            notifier,
            clock,
            pre_push_gate: Arc::new(NoopPrePushGate),
            key_path,
            pub_key_path,
        })
    }

    /// Attach an optional pre-push security/policy gate adapter (e.g. `RepoGuardAdapter`).
    #[must_use]
    pub fn with_pre_push_gate(mut self, gate: Arc<dyn PrePushGatePort>) -> Self {
        self.pre_push_gate = gate;
        self
    }

    fn repo_name(&self) -> String {
        self.config
            .db_path
            .parent()
            .and_then(Path::parent)
            .and_then(Path::file_name)
            .and_then(|s| s.to_str())
            .unwrap_or("repo")
            .to_owned()
    }

    fn write_batch_log(&self, batch_id: i64, output: &str) -> Option<PathBuf> {
        if output.is_empty() {
            return None;
        }
        let logs_dir = self.config.db_path.parent()?.join("logs");
        std::fs::create_dir_all(&logs_dir).ok()?;
        let log_path = logs_dir.join(format!("batch-{batch_id}.log"));
        std::fs::write(&log_path, output).ok()?;

        // Keep at most 200 recent batch logs.
        if let Ok(entries) = std::fs::read_dir(&logs_dir) {
            let mut logs: Vec<(std::time::SystemTime, PathBuf)> = entries
                .filter_map(std::result::Result::ok)
                .map(|e| e.path())
                .filter(|p| {
                    p.file_name().and_then(|n| n.to_str()).is_some_and(|n| {
                        n.starts_with("batch-")
                            && Path::new(n)
                                .extension()
                                .is_some_and(|ext| ext.eq_ignore_ascii_case("log"))
                    })
                })
                .filter_map(|p| {
                    let mtime = p.metadata().ok()?.modified().ok()?;
                    Some((mtime, p))
                })
                .collect();
            logs.sort_by_key(|a| std::cmp::Reverse(a.0));
            for (_, stale) in logs.into_iter().skip(200) {
                let _ = std::fs::remove_file(stale);
            }
        }
        Some(log_path)
    }

    fn format_failed_batch(&self, batch_id: i64, output: &str) -> String {
        let log_path = self.write_batch_log(batch_id, output);
        format_failure_summary(output, log_path.as_deref(), 3800)
    }

    fn prune_refs(&self, subs: &[Submission], ids: &[i64]) {
        for sid in ids {
            if let Some(sub) = subs.iter().find(|s| s.id == *sid) {
                let _ = self
                    .git
                    .prune_submission_ref(&self.config.mirror_path, &sub.source_ref);
            }
        }
    }

    fn notify_repo_scope(&self) -> String {
        repo_notify_scope(&self.repo_name(), &self.config.db_path)
    }

    /// Deliver idempotent terminal wakes for landed/rejected/cancelled submissions.
    pub fn flush_notifications(&self) -> Result<usize> {
        let mut delivered = 0usize;
        let repo_scope = self.notify_repo_scope();
        for sub in self.db.pending_notifications()? {
            let now = self.clock.now();
            let state = sub.notify_state();
            if !state.is_due(now) {
                continue;
            }
            let res = self.notifier.notify_terminal(&repo_scope, &sub);
            let finished_at = self.clock.now();
            let next = state.transition(res.outcome.should_mark_notified(), finished_at);
            self.db.record_notify_state(sub.id, next, finished_at)?;
            if matches!(next, NotifyState::Delivered { .. }) {
                delivered += 1;
            }
        }
        Ok(delivered)
    }

    /// Recover interrupted batches on startup, enforce crash-loop circuit breaker, and flush wakes.
    pub fn recover_in_flight(&self) -> Result<Vec<Submission>> {
        let tripped = self
            .db
            .recover_in_flight(self.config.max_interrupts, self.clock.now())?;
        for sub in &tripped {
            let _ = self
                .git
                .prune_submission_ref(&self.config.mirror_path, &sub.source_ref);
        }
        let _ = self.flush_notifications()?;
        Ok(tripped)
    }

    /// Cancel a queued submission, clear wait label, prune ref, and notify.
    pub fn cancel(&self, sub_id: i64, reason: &str) -> Result<Submission> {
        let sub = self
            .db
            .cancel_submission(sub_id, reason, self.clock.now())?;
        let _ = self
            .git
            .prune_submission_ref(&self.config.mirror_path, &sub.source_ref);
        if !sub.notify_session.is_empty() {
            let _ = self.notifier.clear_waiting(&sub.notify_session, sub.id);
        }
        let _ = self.flush_notifications()?;
        Ok(sub)
    }

    /// Seconds to wait for burst arrivals before sealing a partial normal-priority batch.
    pub fn coalesce_wait(&self, lane: Option<&str>) -> Result<f64> {
        let base_window = self.config.batch_coalesce_seconds;
        if base_window <= 0.0 {
            return Ok(0.0);
        }
        let queued = self.db.next_queued(self.config.max_batch, lane, &[])?;
        if queued.is_empty() || queued.len() >= self.config.max_batch {
            return Ok(0.0);
        }
        if queued.iter().any(|s| s.priority > 0) {
            return Ok(0.0);
        }
        let burst = self.config.burst_coalesce_seconds;
        let window = if burst > 0.0 {
            if queued.len() >= 2 {
                base_window.max(burst)
            } else {
                base_window
            }
        } else if queued.len() >= 2 {
            base_window
        } else {
            // Idle single commit: half the base window for fast latency;
            // concurrent arrivals widen to the full base window (preserving 2x base cap).
            base_window * 0.5
        };
        let now = self.clock.now();
        let newest_ts = queued
            .iter()
            .map(|s| s.submitted_at)
            .fold(f64::NEG_INFINITY, f64::max);
        let oldest_ts = queued
            .iter()
            .map(|s| s.submitted_at)
            .fold(f64::INFINITY, f64::min);
        let newest_age = (now - newest_ts).max(0.0);
        let oldest_age = (now - oldest_ts).max(0.0);
        let max_wait = window * 2.0;
        if newest_age >= window || oldest_age >= max_wait {
            return Ok(0.0);
        }
        Ok((window - newest_age).min(max_wait - oldest_age).max(0.0))
    }

    /// Push commit from working repo into mirror and enqueue it.
    ///
    /// Land applies only one commit. When `opts.rev` has earlier commits that are not on the
    /// branch, land squashes them all into one new commit on their merge base and queues that.
    pub fn submit_from_repo(
        &self,
        repo_path: &Path,
        opts: &SubmitOptions<'_>,
    ) -> Result<SubmitOutcome> {
        let earlier = self
            .git
            .unlanded_parents(repo_path, &self.config.branch, opts.rev)?;
        let squashed = if earlier.is_empty() {
            None
        } else {
            let sha = self.git.squash_onto_base(
                repo_path,
                &self.config.branch,
                opts.rev,
                opts.message,
            )?;
            Some(Squashed {
                sha,
                commits: earlier.len() + 1,
            })
        };
        let rev = squashed.as_ref().map_or(opts.rev, |s| s.sha.as_str());
        let (commit_sha, title, sub_ref) =
            self.git
                .push_submission_from_repo(repo_path, &self.config.mirror_path, rev)?;
        if is_placeholder_subject(&title) {
            let _ = self
                .git
                .prune_submission_ref(&self.config.mirror_path, &sub_ref);
            return Err(LandError::InvalidArg(format!(
                "commit subject {title:?} marks unfinished work, and land keeps the subject on {branch}. Write the real subject (git commit --amend -m \"type(scope): what changed\") and submit again.",
                branch = self.config.branch,
            )));
        }
        // Runs even with --skip-precheck: a silent revert of landed work is never intended.
        let reverts = self
            .git
            .revert_inputs(
                repo_path,
                &commit_sha,
                self.clock.now() - SILENT_REVERT_WINDOW_SECONDS,
            )
            .map(|inputs| find_silent_reverts(&inputs));
        if !matches!(&reverts, Ok(found) if found.is_empty()) {
            let _ = self
                .git
                .prune_submission_ref(&self.config.mirror_path, &sub_ref);
            return Err(match reverts {
                Ok(found) => {
                    LandError::InvalidArg(silent_revert_message(&self.config.branch, &found))
                }
                Err(e) => e,
            });
        }
        if !opts.skip_precheck && !self.config.pre_submit_cmd.trim().is_empty() {
            let res = self.pre_submit.run_pre_submit(
                repo_path,
                &self.config.pre_submit_cmd,
                &commit_sha,
                &self.config.branch,
                &self.config.mirror_path,
                opts.trace_id,
            )?;
            if res.exit_code != 0 {
                let _ = self
                    .git
                    .prune_submission_ref(&self.config.mirror_path, &sub_ref);
                return Err(LandError::PreSubmitFailed {
                    exit_code: res.exit_code,
                    output: tail_chars(&res.output, 4000).to_owned(),
                });
            }
        }
        let sub_id = self.db.enqueue(&EnqueueParams {
            commit_sha: &commit_sha,
            source_ref: &sub_ref,
            agent: opts.agent,
            title: &title,
            proof_ref: opts.proof_ref,
            lane: opts.lane,
            priority: 0,
            notify_session: opts.notify_session,
            trace_id: opts.trace_id,
            now: self.clock.now(),
        })?;
        if !opts.notify_session.is_empty() && opts.set_waiting_label {
            let _ = self.notifier.set_waiting(opts.notify_session, sub_id);
        }
        Ok(SubmitOutcome {
            id: sub_id,
            commit_sha,
            squashed,
        })
    }

    fn maybe_autofix(
        &self,
        base_sha: &str,
        mut assembly: BatchAssembly,
        trace_id: Option<&str>,
    ) -> Result<BatchAssembly> {
        if self.config.autofix_cmd.trim().is_empty() || assembly.applied_ids.is_empty() {
            return Ok(assembly);
        }
        let (new_tip, changed, _) = self.git.apply_autofix(
            &self.config.mirror_path,
            base_sha,
            &assembly.tip_sha,
            &self.config.autofix_cmd,
            trace_id,
        )?;
        if changed {
            if let Some(&last_id) = assembly.applied_ids.last() {
                assembly.landed_shas.insert(last_id, new_tip.clone());
            }
            assembly.tip_sha = new_tip;
        }
        Ok(assembly)
    }

    fn sync_parent_checkout(&self) {
        if let Some(checkout) = self.config.db_path.parent().and_then(Path::parent) {
            let _ = self.git.sync_parent_checkout(
                checkout,
                &self.config.mirror_path,
                &self.config.branch,
            );
        }
    }

    fn try_land_verified(
        &self,
        batch_id: i64,
        base_sha: &str,
        assembly: &BatchAssembly,
        subs: &[Submission],
        elapsed: f64,
        output: &str,
    ) -> Result<(bool, Option<String>, Option<String>)> {
        let tree_sha = self
            .git
            .tree_of(&self.config.mirror_path, &assembly.tip_sha)?;
        #[allow(clippy::cast_possible_truncation)]
        let ts = self.clock.now() as i64;
        let verify_cmd_ref = if self.config.verify_cmd.is_empty() {
            "custom"
        } else {
            &self.config.verify_cmd
        };
        let unsigned = json!({
            "schema": 1,
            "branch": self.config.branch,
            "base_sha": base_sha,
            "commit_sha": assembly.tip_sha,
            "tree_sha": tree_sha,
            "batch_id": batch_id,
            "submission_ids": assembly.applied_ids,
            "verify_seconds": round3(elapsed),
            "ci_config_sha": sha256_short(verify_cmd_ref),
            "timestamp": ts,
        });
        let signed = self.signer.sign_receipt(&unsigned, &self.key_path)?;
        self.git.attach_receipt_note(
            &self.config.mirror_path,
            RECEIPT_NOTES_REF,
            &assembly.tip_sha,
            &signed,
        )?;
        match self.git.push_landed(
            &self.config.mirror_path,
            &self.config.branch,
            base_sha,
            &assembly.tip_sha,
        )? {
            PushOutcome::StaleBase(err) => {
                self.db.finish_batch(
                    batch_id,
                    BatchStatus::StaleBase,
                    elapsed,
                    1,
                    &err,
                    self.clock.now(),
                )?;
                let max_prio = subs.iter().map(|s| s.priority).max().unwrap_or(0);
                let cap = tier_cap(max_prio);
                self.db.requeue_for_bisect(
                    &assembly.applied_ids,
                    cap.min(max_prio.max(1)),
                    self.clock.now(),
                )?;
                Ok((false, None, Some(err)))
            }
            PushOutcome::Pushed => {
                self.db.finish_batch(
                    batch_id,
                    BatchStatus::Landed,
                    elapsed,
                    0,
                    output,
                    self.clock.now(),
                )?;
                self.db.mark_landed(
                    &assembly.applied_ids,
                    &assembly.landed_shas,
                    self.clock.now(),
                )?;
                self.sync_parent_checkout();
                self.prune_refs(subs, &assembly.applied_ids);
                let _ = self.flush_notifications()?;
                Ok((true, Some(tree_sha), None))
            }
        }
    }

    fn build_verify_req(
        &self,
        base_sha: &str,
        tip_sha: &str,
        slot: Option<u8>,
        trace_id: Option<String>,
    ) -> VerifyRequest {
        let cmd = if self.config.verify_cmd.trim().is_empty() {
            "true".to_owned()
        } else {
            self.config.verify_cmd.clone()
        };
        VerifyRequest {
            mirror: self.config.mirror_path.clone(),
            base_sha: base_sha.to_owned(),
            tip_sha: tip_sha.to_owned(),
            verify_cmd: cmd,
            worktree_mode: self.config.worktree_mode(),
            slot,
            repo_name: self.repo_name(),
            trace_id,
        }
    }

    fn build_pre_push_req(&self, base_sha: &str, tip_sha: &str) -> PrePushGateRequest {
        PrePushGateRequest {
            mirror: self.config.mirror_path.clone(),
            remote_url: self.config.remote_url.clone(),
            branch: self.config.branch.clone(),
            base_sha: base_sha.to_owned(),
            tip_sha: tip_sha.to_owned(),
            strict_public: self.config.pre_push_gate == PrePushGateMode::StrictPublic,
        }
    }

    fn verify_with_gate(
        verifier: &V,
        gate: &dyn PrePushGatePort,
        gate_mode: PrePushGateMode,
        gate_req: &PrePushGateRequest,
        verify_req: &VerifyRequest,
    ) -> Result<(i32, String, f64)> {
        let started = Instant::now();
        match gate_mode {
            PrePushGateMode::Disabled => {}
            PrePushGateMode::Private | PrePushGateMode::StrictPublic => {
                let gres = gate.check_pre_push(gate_req)?;
                if !gres.ok {
                    let code = if gres.exit_code == 0 {
                        1
                    } else {
                        gres.exit_code
                    };
                    return Ok((code, gres.output, started.elapsed().as_secs_f64()));
                }
            }
        }
        let res = verifier.verify(verify_req)?;
        Ok((res.exit_code, res.output, res.elapsed_seconds))
    }

    fn verify_tip(
        &self,
        base_sha: &str,
        tip_sha: &str,
        slot: Option<u8>,
        trace_id: Option<String>,
    ) -> Result<(i32, String, f64)> {
        let req = self.build_verify_req(base_sha, tip_sha, slot, trace_id);
        let gate_req = self.build_pre_push_req(base_sha, tip_sha);
        Self::verify_with_gate(
            &self.verifier,
            self.pre_push_gate.as_ref(),
            self.config.pre_push_gate,
            &gate_req,
            &req,
        )
    }

    /// Execute one batch-verify-land (or speculative pipeline / bisect) cycle.
    #[allow(clippy::too_many_lines)]
    pub fn step(&self, lane: Option<&str>) -> Result<Option<StepEvent>> {
        let _ = self.flush_notifications()?;
        let queued = self.db.next_queued(self.config.max_batch, lane, &[])?;
        if queued.is_empty() {
            return Ok(None);
        }

        let base_sha = self
            .git
            .fetch_target(&self.config.mirror_path, &self.config.branch)?;
        let assembly = self.git.assemble_batch(
            &self.config.mirror_path,
            &base_sha,
            &queued,
            &self.config.regen_prefixes,
            &self.config.regen_cmd,
        )?;

        let conflicted_ids: Vec<i64> = assembly.rejected.iter().map(|(id, _)| *id).collect();
        for (rejected_id, why) in &assembly.rejected {
            self.db.mark_rejected(
                *rejected_id,
                &why.reason(&self.config.branch),
                self.clock.now(),
            )?;
        }
        if !conflicted_ids.is_empty() {
            self.prune_refs(&queued, &conflicted_ids);
            let _ = self.flush_notifications()?;
        }

        if assembly.applied_ids.is_empty() {
            return Ok(Some(StepEvent::AllConflicted {
                rejected_ids: conflicted_ids,
            }));
        }

        let applied_subs: Vec<Submission> = queued
            .iter()
            .filter(|s| assembly.applied_ids.contains(&s.id))
            .cloned()
            .collect();
        let batch_trace_id = join_trace_ids(applied_subs.iter().map(|s| s.trace_id.as_deref()));
        let assembly = self.maybe_autofix(&base_sha, assembly, batch_trace_id.as_deref())?;

        match self.config.pipeline_mode() {
            PipelineMode::Speculative => {
                let exclude: Vec<i64> = queued.iter().map(|s| s.id).collect();
                let next_queued = self.db.next_queued(self.config.max_batch, lane, &exclude)?;
                if let (Some(first_b), Some(first_a)) = (next_queued.first(), applied_subs.first())
                    && first_b.priority == first_a.priority
                    && let Some(ev) = self.step_speculative_pipeline(
                        &base_sha,
                        &assembly,
                        &applied_subs,
                        &next_queued,
                        &conflicted_ids,
                    )?
                {
                    return Ok(Some(ev));
                }
            }
            PipelineMode::Serial => {}
        }

        let batch_id = self.db.create_batch(
            &base_sha,
            &assembly.tip_sha,
            &assembly.applied_ids,
            batch_trace_id.as_deref(),
            self.clock.now(),
        )?;

        let (exit_code, output, elapsed) =
            self.verify_tip(&base_sha, &assembly.tip_sha, None, batch_trace_id)?;
        if exit_code == 0 {
            let (ok, tree_sha, stale_err) = self.try_land_verified(
                batch_id,
                &base_sha,
                &assembly,
                &applied_subs,
                elapsed,
                &output,
            )?;
            if !ok {
                return Ok(Some(StepEvent::StaleBaseRequeued {
                    batch_id,
                    error: stale_err.unwrap_or_default(),
                }));
            }
            return Ok(Some(StepEvent::Landed {
                batch_id,
                landed_ids: assembly.applied_ids,
                tip_sha: assembly.tip_sha,
                tree_sha: tree_sha.unwrap_or_default(),
                verify_seconds: round3(elapsed),
                conflicted_ids,
            }));
        }

        let formatted_err = self.format_failed_batch(batch_id, &output);
        self.db.finish_batch(
            batch_id,
            BatchStatus::Failed,
            elapsed,
            exit_code,
            &formatted_err,
            self.clock.now(),
        )?;
        if assembly.applied_ids.len() == 1 {
            let bad_id = assembly.applied_ids[0];
            self.db.mark_rejected(
                bad_id,
                &format!("verify_failed (exit {exit_code}): {formatted_err}"),
                self.clock.now(),
            )?;
            self.prune_refs(&applied_subs, &[bad_id]);
            let _ = self.flush_notifications()?;
            return Ok(Some(StepEvent::Rejected {
                batch_id,
                rejected_id: bad_id,
                exit_code,
                verify_seconds: round3(elapsed),
            }));
        }

        let mid = assembly.applied_ids.len() / 2;
        let left_ids = assembly.applied_ids[..mid].to_vec();
        let right_ids = assembly.applied_ids[mid..].to_vec();
        let max_prio = applied_subs.iter().map(|s| s.priority).max().unwrap_or(0);
        let cap = tier_cap(max_prio);

        match self.config.bisect_mode() {
            BisectMode::Parallel => {
                return self
                    .parallel_bisect(
                        &base_sha,
                        &applied_subs,
                        &left_ids,
                        &right_ids,
                        max_prio,
                        cap,
                        batch_id,
                        elapsed,
                        &conflicted_ids,
                    )
                    .map(Some);
            }
            BisectMode::Sequential => {}
        }

        self.db
            .requeue_for_bisect(&left_ids, cap.min(max_prio + 2), self.clock.now())?;
        self.db
            .requeue_for_bisect(&right_ids, cap.min(max_prio + 1), self.clock.now())?;
        Ok(Some(StepEvent::Bisected {
            batch_id,
            left_ids,
            right_ids,
            verify_seconds: round3(elapsed),
        }))
    }

    #[allow(clippy::similar_names, clippy::too_many_lines)]
    fn step_speculative_pipeline(
        &self,
        base_sha: &str,
        assembly_a: &BatchAssembly,
        subs_a: &[Submission],
        queued_b: &[Submission],
        conflicted_a: &[i64],
    ) -> Result<Option<StepEvent>> {
        let assembly_b = self.git.assemble_batch(
            &self.config.mirror_path,
            &assembly_a.tip_sha,
            queued_b,
            &self.config.regen_prefixes,
            &self.config.regen_cmd,
        )?;
        if !assembly_b.rejected.is_empty() || assembly_b.applied_ids.is_empty() {
            return Ok(None);
        }
        let subs_b: Vec<Submission> = queued_b
            .iter()
            .filter(|s| assembly_b.applied_ids.contains(&s.id))
            .cloned()
            .collect();
        let trace_a = join_trace_ids(subs_a.iter().map(|s| s.trace_id.as_deref()));
        let trace_b = join_trace_ids(subs_b.iter().map(|s| s.trace_id.as_deref()));
        let assembly_b = self.maybe_autofix(&assembly_a.tip_sha, assembly_b, trace_b.as_deref())?;

        let batch_a_id = self.db.create_batch(
            base_sha,
            &assembly_a.tip_sha,
            &assembly_a.applied_ids,
            trace_a.as_deref(),
            self.clock.now(),
        )?;
        let batch_b_id = self.db.create_batch(
            &assembly_a.tip_sha,
            &assembly_b.tip_sha,
            &assembly_b.applied_ids,
            trace_b.as_deref(),
            self.clock.now(),
        )?;

        let req_a = self.build_verify_req(base_sha, &assembly_a.tip_sha, Some(0), trace_a);
        let req_b =
            self.build_verify_req(&assembly_a.tip_sha, &assembly_b.tip_sha, Some(1), trace_b);
        let gate_a = self.build_pre_push_req(base_sha, &assembly_a.tip_sha);
        let gate_b = self.build_pre_push_req(&assembly_a.tip_sha, &assembly_b.tip_sha);
        let verifier = &self.verifier;
        let gate = self.pre_push_gate.as_ref();
        let gate_enabled = self.config.pre_push_gate;
        let (res_a, res_b) = std::thread::scope(|scope| {
            let ha = scope
                .spawn(|| Self::verify_with_gate(verifier, gate, gate_enabled, &gate_a, &req_a));
            let hb = scope
                .spawn(|| Self::verify_with_gate(verifier, gate, gate_enabled, &gate_b, &req_b));
            let ra = ha.join().unwrap_or_else(|_| {
                Err(LandError::Adapter("slot 0 verify thread failed".to_owned()))
            });
            let rb = hb.join().unwrap_or_else(|_| {
                Err(LandError::Adapter("slot 1 verify thread failed".to_owned()))
            });
            (ra, rb)
        });
        let (rc_a, out_a, dur_a) = res_a?;
        let (rc_b, out_b, dur_b) = res_b?;

        if rc_a == 0 && rc_b == 0 {
            let mut combined_ids = assembly_a.applied_ids.clone();
            combined_ids.extend_from_slice(&assembly_b.applied_ids);
            let mut combined_shas = assembly_a.landed_shas.clone();
            for (k, v) in &assembly_b.landed_shas {
                combined_shas.insert(*k, v.clone());
            }
            let combined_asm = BatchAssembly {
                base_sha: base_sha.to_owned(),
                tip_sha: assembly_b.tip_sha.clone(),
                applied_ids: combined_ids.clone(),
                landed_shas: combined_shas,
                rejected: Vec::new(),
            };
            let mut combined_subs = subs_a.to_vec();
            combined_subs.extend_from_slice(&subs_b);
            let (ok, tree_sha, stale_err) = self.try_land_verified(
                batch_b_id,
                base_sha,
                &combined_asm,
                &combined_subs,
                dur_a.max(dur_b),
                &out_b,
            )?;
            if ok {
                self.db.finish_batch(
                    batch_a_id,
                    BatchStatus::Landed,
                    dur_a,
                    0,
                    &out_a,
                    self.clock.now(),
                )?;
                return Ok(Some(StepEvent::PipelinedLanded {
                    batch_a_id,
                    batch_b_id,
                    landed_ids: combined_ids,
                    tip_sha: assembly_b.tip_sha,
                    tree_sha: tree_sha.unwrap_or_default(),
                    verify_seconds: round3(dur_a.max(dur_b)),
                    conflicted_ids: conflicted_a.to_vec(),
                }));
            }
            self.db.finish_batch(
                batch_a_id,
                BatchStatus::StaleBase,
                dur_a,
                1,
                stale_err.as_deref().unwrap_or(""),
                self.clock.now(),
            )?;
            return Ok(Some(StepEvent::StaleBaseRequeued {
                batch_id: batch_a_id,
                error: stale_err.unwrap_or_default(),
            }));
        }

        if rc_a == 0 && rc_b != 0 {
            let (ok, tree_sha, stale_err) =
                self.try_land_verified(batch_a_id, base_sha, assembly_a, subs_a, dur_a, &out_a)?;
            let formatted_b = self.format_failed_batch(batch_b_id, &out_b);
            self.db.finish_batch(
                batch_b_id,
                BatchStatus::Failed,
                dur_b,
                rc_b,
                &formatted_b,
                self.clock.now(),
            )?;
            let mut rejected_b = Vec::new();
            let mut requeued_b = Vec::new();
            if assembly_b.applied_ids.len() == 1 {
                let bad_id = assembly_b.applied_ids[0];
                self.db.mark_rejected(
                    bad_id,
                    &format!("verify_failed (exit {rc_b}): {formatted_b}"),
                    self.clock.now(),
                )?;
                rejected_b.push(bad_id);
                self.prune_refs(&subs_b, &[bad_id]);
                let _ = self.flush_notifications()?;
            } else {
                let max_p = subs_b.iter().map(|s| s.priority).max().unwrap_or(0);
                let cap = tier_cap(max_p);
                let mid = assembly_b.applied_ids.len() / 2;
                self.db.requeue_for_bisect(
                    &assembly_b.applied_ids[..mid],
                    cap.min(max_p + 2),
                    self.clock.now(),
                )?;
                self.db.requeue_for_bisect(
                    &assembly_b.applied_ids[mid..],
                    cap.min(max_p + 1),
                    self.clock.now(),
                )?;
                requeued_b.extend_from_slice(&assembly_b.applied_ids);
            }
            if !ok {
                requeued_b.extend_from_slice(&assembly_a.applied_ids);
            }
            return Ok(Some(StepEvent::PipelinedPartial {
                batch_a_id,
                batch_b_id,
                landed_ids: if ok {
                    assembly_a.applied_ids.clone()
                } else {
                    Vec::new()
                },
                rejected_ids: rejected_b,
                requeued_ids: requeued_b,
                tip_sha: ok.then(|| assembly_a.tip_sha.clone()),
                tree_sha,
                error: stale_err.unwrap_or_default(),
                verify_seconds: round3(dur_a.max(dur_b)),
                conflicted_ids: conflicted_a.to_vec(),
            }));
        }

        // Batch A failed -> B's speculative assumption is invalid.
        let formatted_a = self.format_failed_batch(batch_a_id, &out_a);
        self.db.finish_batch(
            batch_a_id,
            BatchStatus::Failed,
            dur_a,
            rc_a,
            &formatted_a,
            self.clock.now(),
        )?;
        self.db.finish_batch(
            batch_b_id,
            BatchStatus::StaleBase,
            dur_b,
            rc_b,
            "speculative batch invalidated because preceding batch failed",
            self.clock.now(),
        )?;
        let prio_b = subs_b.iter().map(|s| s.priority).max().unwrap_or(0);
        self.db
            .requeue_for_bisect(&assembly_b.applied_ids, prio_b, self.clock.now())?;

        let mut rejected_a = Vec::new();
        let mut requeued_a = Vec::new();
        if assembly_a.applied_ids.len() == 1 {
            let bad_id = assembly_a.applied_ids[0];
            self.db.mark_rejected(
                bad_id,
                &format!("verify_failed (exit {rc_a}): {formatted_a}"),
                self.clock.now(),
            )?;
            rejected_a.push(bad_id);
            self.prune_refs(subs_a, &[bad_id]);
            let _ = self.flush_notifications()?;
        } else {
            let max_p = subs_a.iter().map(|s| s.priority).max().unwrap_or(0);
            let cap = tier_cap(max_p);
            let mid = assembly_a.applied_ids.len() / 2;
            self.db.requeue_for_bisect(
                &assembly_a.applied_ids[..mid],
                cap.min(max_p + 2),
                self.clock.now(),
            )?;
            self.db.requeue_for_bisect(
                &assembly_a.applied_ids[mid..],
                cap.min(max_p + 1),
                self.clock.now(),
            )?;
            requeued_a.extend_from_slice(&assembly_a.applied_ids);
        }
        requeued_a.extend_from_slice(&assembly_b.applied_ids);
        Ok(Some(StepEvent::PipelinedAFailed {
            batch_a_id,
            batch_b_id,
            rejected_ids: rejected_a,
            requeued_ids: requeued_a,
            verify_seconds: round3(dur_a.max(dur_b)),
            conflicted_ids: conflicted_a.to_vec(),
        }))
    }

    #[allow(
        clippy::too_many_arguments,
        clippy::similar_names,
        clippy::too_many_lines
    )]
    fn parallel_bisect(
        &self,
        base_sha: &str,
        applied_subs: &[Submission],
        left_ids: &[i64],
        right_ids: &[i64],
        max_prio: i64,
        cap: i64,
        parent_batch_id: i64,
        parent_elapsed: f64,
        conflicted_ids: &[i64],
    ) -> Result<StepEvent> {
        let sub_by_id: BTreeMap<i64, &Submission> =
            applied_subs.iter().map(|s| (s.id, s)).collect();
        let left_subs: Vec<Submission> = left_ids
            .iter()
            .filter_map(|id| sub_by_id.get(id).copied().cloned())
            .collect();
        let right_subs: Vec<Submission> = right_ids
            .iter()
            .filter_map(|id| sub_by_id.get(id).copied().cloned())
            .collect();

        let left_asm = self.git.assemble_batch(
            &self.config.mirror_path,
            base_sha,
            &left_subs,
            &self.config.regen_prefixes,
            &self.config.regen_cmd,
        )?;
        let right_asm = self.git.assemble_batch(
            &self.config.mirror_path,
            base_sha,
            &right_subs,
            &self.config.regen_prefixes,
            &self.config.regen_cmd,
        )?;
        if !left_asm.rejected.is_empty()
            || !right_asm.rejected.is_empty()
            || left_asm.applied_ids.is_empty()
            || right_asm.applied_ids.is_empty()
        {
            self.db
                .requeue_for_bisect(left_ids, cap.min(max_prio + 2), self.clock.now())?;
            self.db
                .requeue_for_bisect(right_ids, cap.min(max_prio + 1), self.clock.now())?;
            return Ok(StepEvent::Bisected {
                batch_id: parent_batch_id,
                left_ids: left_ids.to_vec(),
                right_ids: right_ids.to_vec(),
                verify_seconds: round3(parent_elapsed),
            });
        }

        let left_trace = join_trace_ids(left_subs.iter().map(|s| s.trace_id.as_deref()));
        let right_trace = join_trace_ids(right_subs.iter().map(|s| s.trace_id.as_deref()));
        let left_batch_id = self.db.create_batch(
            base_sha,
            &left_asm.tip_sha,
            left_ids,
            left_trace.as_deref(),
            self.clock.now(),
        )?;
        let right_batch_id = self.db.create_batch(
            base_sha,
            &right_asm.tip_sha,
            right_ids,
            right_trace.as_deref(),
            self.clock.now(),
        )?;

        let left_req = self.build_verify_req(base_sha, &left_asm.tip_sha, Some(0), left_trace);
        let right_req = self.build_verify_req(base_sha, &right_asm.tip_sha, Some(1), right_trace);
        let left_gate = self.build_pre_push_req(base_sha, &left_asm.tip_sha);
        let right_gate = self.build_pre_push_req(base_sha, &right_asm.tip_sha);
        let verifier = &self.verifier;
        let gate = self.pre_push_gate.as_ref();
        let gate_enabled = self.config.pre_push_gate;
        let (left_res, right_res) = std::thread::scope(|scope| {
            let hl = scope.spawn(|| {
                Self::verify_with_gate(verifier, gate, gate_enabled, &left_gate, &left_req)
            });
            let hr = scope.spawn(|| {
                Self::verify_with_gate(verifier, gate, gate_enabled, &right_gate, &right_req)
            });
            let rl = hl.join().unwrap_or_else(|_| {
                Err(LandError::Adapter("slot 0 bisect thread failed".to_owned()))
            });
            let rr = hr.join().unwrap_or_else(|_| {
                Err(LandError::Adapter("slot 1 bisect thread failed".to_owned()))
            });
            (rl, rr)
        });
        let (left_rc, left_out, left_elapsed) = left_res?;
        let (right_rc, right_out, right_elapsed) = right_res?;

        let mut landed_ids = Vec::new();
        let mut rejected_ids = Vec::new();
        let mut requeued_ids = Vec::new();

        let handle_failure = |bid: i64,
                              ids: &[i64],
                              subs: &[Submission],
                              rc: i32,
                              out: &str,
                              dur: f64,
                              prio: i64,
                              rejected: &mut Vec<i64>,
                              requeued: &mut Vec<i64>|
         -> Result<()> {
            let formatted = self.format_failed_batch(bid, out);
            self.db.finish_batch(
                bid,
                BatchStatus::Failed,
                dur,
                rc,
                &formatted,
                self.clock.now(),
            )?;
            if ids.len() == 1 {
                self.db.mark_rejected(
                    ids[0],
                    &format!("verify_failed (exit {rc}): {formatted}"),
                    self.clock.now(),
                )?;
                rejected.push(ids[0]);
                self.prune_refs(subs, ids);
                let _ = self.flush_notifications()?;
            } else {
                self.db.requeue_for_bisect(ids, prio, self.clock.now())?;
                requeued.extend_from_slice(ids);
            }
            Ok(())
        };

        match (left_rc == 0, right_rc == 0) {
            (true, true) => {
                let (ok, _, _) = self.try_land_verified(
                    left_batch_id,
                    base_sha,
                    &left_asm,
                    &left_subs,
                    left_elapsed,
                    &left_out,
                )?;
                if ok {
                    landed_ids.extend_from_slice(left_ids);
                } else {
                    requeued_ids.extend_from_slice(left_ids);
                }
                self.db.finish_batch(
                    right_batch_id,
                    BatchStatus::StaleBase,
                    right_elapsed,
                    0,
                    "requeued after sibling half landed on same base_sha",
                    self.clock.now(),
                )?;
                self.db
                    .requeue_for_bisect(right_ids, cap.min(max_prio + 1), self.clock.now())?;
                requeued_ids.extend_from_slice(right_ids);
            }
            (true, false) => {
                let (ok, _, _) = self.try_land_verified(
                    left_batch_id,
                    base_sha,
                    &left_asm,
                    &left_subs,
                    left_elapsed,
                    &left_out,
                )?;
                if ok {
                    landed_ids.extend_from_slice(left_ids);
                } else {
                    requeued_ids.extend_from_slice(left_ids);
                }
                handle_failure(
                    right_batch_id,
                    right_ids,
                    &right_subs,
                    right_rc,
                    &right_out,
                    right_elapsed,
                    cap.min(max_prio + 1),
                    &mut rejected_ids,
                    &mut requeued_ids,
                )?;
            }
            (false, true) => {
                let (ok, _, _) = self.try_land_verified(
                    right_batch_id,
                    base_sha,
                    &right_asm,
                    &right_subs,
                    right_elapsed,
                    &right_out,
                )?;
                if ok {
                    landed_ids.extend_from_slice(right_ids);
                } else {
                    requeued_ids.extend_from_slice(right_ids);
                }
                handle_failure(
                    left_batch_id,
                    left_ids,
                    &left_subs,
                    left_rc,
                    &left_out,
                    left_elapsed,
                    cap.min(max_prio + 2),
                    &mut rejected_ids,
                    &mut requeued_ids,
                )?;
            }
            (false, false) => {
                handle_failure(
                    left_batch_id,
                    left_ids,
                    &left_subs,
                    left_rc,
                    &left_out,
                    left_elapsed,
                    cap.min(max_prio + 2),
                    &mut rejected_ids,
                    &mut requeued_ids,
                )?;
                handle_failure(
                    right_batch_id,
                    right_ids,
                    &right_subs,
                    right_rc,
                    &right_out,
                    right_elapsed,
                    cap.min(max_prio + 1),
                    &mut rejected_ids,
                    &mut requeued_ids,
                )?;
            }
        }

        Ok(StepEvent::ParallelBisected {
            batch_id: parent_batch_id,
            left_batch_id,
            right_batch_id,
            landed_ids,
            rejected_ids,
            requeued_ids,
            conflicted_ids: conflicted_ids.to_vec(),
            verify_seconds: round3(parent_elapsed + left_elapsed.max(right_elapsed)),
        })
    }

    /// Drain queue until idle (or `max_steps`).
    pub fn drain(&self, max_steps: usize) -> Result<Vec<StepEvent>> {
        let _ = self.recover_in_flight()?;
        let mut events = Vec::new();
        for _ in 0..max_steps {
            match self.step(None)? {
                Some(ev) => events.push(ev),
                None => break,
            }
        }
        let _ = self.flush_notifications()?;
        Ok(events)
    }
}
