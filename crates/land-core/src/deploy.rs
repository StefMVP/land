//! Post-land coalescing deploy, promotion, crash recovery, and zero-build rollback engine.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use serde_json::{Value, json};

use crate::domain::{
    DeployEvent, DeployStatus, GateDecision, GatePhase, LandConfig, LandError, ProofPublishOutcome,
    Result, resolve_trace_id_from_env, round3,
};
use crate::ports::{
    BuilderPort, ClockPort, DeployGatePort, DeployLockPort, GateContext, GitPort,
    LockAcquireOutcome, NoopDeployGate, NoopDeployLock, NoopProofPublisher, ProofPublisherPort,
    ReceiptSignerPort, ReleaserPort,
};
use crate::signal::{
    format_deploy_failure_summary, is_deterministic_env_error, is_transient_registry_error,
};
use crate::store::QueueDb;

pub const DEPLOY_NOTES_REF: &str = "refs/notes/land-deploys";

#[derive(Debug, Clone, Copy)]
enum ReleaseMode<'a> {
    Release,
    Promote { from_env: &'a str },
    Rollback,
}

impl ReleaseMode<'_> {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Release => "release",
            Self::Promote { .. } => "promote",
            Self::Rollback => "rollback",
        }
    }
}

/// Hexagonal deploy worker driven strictly through `GitPort`, `BuilderPort`, `ReleaserPort`,
/// `DeployLockPort`, `DeployGatePort`, `ProofPublisherPort`, `ReceiptSignerPort`, and `ClockPort`.
pub struct DeployEngine<G, B, R, S, C> {
    pub config: LandConfig,
    pub db: QueueDb,
    pub git: G,
    pub builder: B,
    pub releaser: Option<R>,
    pub signer: S,
    pub clock: C,
    pub lock: Arc<dyn DeployLockPort>,
    pub lock_wait_seconds: u64,
    pub gate: Arc<dyn DeployGatePort>,
    pub proof_publisher: Arc<dyn ProofPublisherPort>,
    pub key_path: PathBuf,
    pub pub_key_path: PathBuf,
}

impl<G, B, R, S, C> std::fmt::Debug for DeployEngine<G, B, R, S, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeployEngine")
            .field("branch", &self.config.branch)
            .field("has_releaser", &self.releaser.is_some())
            .field("lock_wait_seconds", &self.lock_wait_seconds)
            .finish_non_exhaustive()
    }
}

impl<G, B, R, S, C> DeployEngine<G, B, R, S, C>
where
    G: GitPort,
    B: BuilderPort,
    R: ReleaserPort,
    S: ReceiptSignerPort,
    C: ClockPort,
{
    pub fn new(
        config: LandConfig,
        git: G,
        builder: B,
        releaser: Option<R>,
        signer: S,
        clock: C,
    ) -> Result<Self> {
        let db = QueueDb::open(&config.db_path)?;
        let (key_path, pub_key_path) = signer.ensure_signing_key(&config.signing_key_path)?;
        git.ensure_mirror(&config.mirror_path, &config.remote_url)?;
        Ok(Self {
            config,
            db,
            git,
            builder,
            releaser,
            signer,
            clock,
            lock: Arc::new(NoopDeployLock),
            lock_wait_seconds: 360,
            gate: Arc::new(NoopDeployGate),
            proof_publisher: Arc::new(NoopProofPublisher),
            key_path,
            pub_key_path,
        })
    }

    /// Attach a per-environment mutual exclusion lock adapter.
    #[must_use]
    pub fn with_lock(mut self, lock: Arc<dyn DeployLockPort>, wait_seconds: u64) -> Self {
        self.lock = lock;
        self.lock_wait_seconds = wait_seconds;
        self
    }

    /// Attach a composable pre-release / post-release gate adapter.
    #[must_use]
    pub fn with_gate(mut self, gate: Arc<dyn DeployGatePort>) -> Self {
        self.gate = gate;
        self
    }

    /// Attach an external proof publisher invoked after a verified release succeeds.
    #[must_use]
    pub fn with_proof_publisher(mut self, publisher: Arc<dyn ProofPublisherPort>) -> Self {
        self.proof_publisher = publisher;
        self
    }

    /// Recover any zombie `running` deploy rows from an earlier crash/restart.
    pub fn recover_in_flight(&self) -> Result<u64> {
        self.db.recover_in_flight_deploys(self.clock.now())
    }

    pub fn fetch_ref_from_repo(&self, repo: &Path, rev: &str) -> Result<String> {
        self.git
            .fetch_ref_from_repo(&self.config.mirror_path, repo, rev)
    }

    fn should_skip_auto(&self, env: &str, sha: &str, max_failures: u32) -> Result<bool> {
        if let Some(prev) = self.db.latest_deploy(env)?
            && prev.commit_sha == sha
        {
            return Ok(true);
        }
        if max_failures > 0 && self.db.failure_count_for_sha(sha, env)? >= max_failures {
            return Ok(true);
        }
        if let Some(prev_fail) = self.db.latest_failed_deploy_for_sha(sha, env)?
            && prev_fail.status == DeployStatus::BuildFailed
            && prev_fail
                .summary
                .as_deref()
                .is_some_and(is_deterministic_env_error)
        {
            return Ok(true);
        }
        Ok(false)
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn execute_release(
        &self,
        deploy_id: i64,
        env: &str,
        commit_sha: &str,
        manifest: Value,
        build_s: f64,
        build_log: Option<&str>,
        trace_id: Option<&str>,
        mode: ReleaseMode<'_>,
        releaser: &R,
    ) -> Result<DeployEvent> {
        let pre_ctx = GateContext {
            env,
            commit_sha,
            phase: GatePhase::PreRelease,
            manifest: &manifest,
            trace_id,
        };
        match self.gate.evaluate(&pre_ctx)? {
            GateDecision::Pass => {}
            GateDecision::Block { gate, reason } => {
                let summary = format!("pre_release gate '{gate}' blocked: {reason}");
                self.db.finish_deploy(
                    deploy_id,
                    DeployStatus::Blocked,
                    Some(&manifest),
                    Some(build_s),
                    Some(0.0),
                    None,
                    &summary,
                    self.clock.now(),
                )?;
                return Ok(DeployEvent::GateBlocked {
                    deploy_id,
                    commit_sha: commit_sha.to_owned(),
                    env: env.to_owned(),
                    phase: GatePhase::PreRelease,
                    gate,
                    reason,
                });
            }
            GateDecision::NeedsApproval { gate, reason } => {
                let summary = format!("pre_release gate '{gate}' requires approval: {reason}");
                self.db.finish_deploy(
                    deploy_id,
                    DeployStatus::Blocked,
                    Some(&manifest),
                    Some(build_s),
                    Some(0.0),
                    None,
                    &summary,
                    self.clock.now(),
                )?;
                return Ok(DeployEvent::ApprovalRequired {
                    deploy_id,
                    commit_sha: commit_sha.to_owned(),
                    env: env.to_owned(),
                    phase: GatePhase::PreRelease,
                    gate,
                    reason,
                });
            }
        }

        let t_rel = Instant::now();
        let rel = releaser.release(commit_sha, &manifest, trace_id)?;
        let rel_s = t_rel.elapsed().as_secs_f64();
        let verified = rel.ok
            && rel.proof.get("passing").and_then(Value::as_bool) == Some(true)
            && rel.proof.get("commit_sha").and_then(Value::as_str) == Some(commit_sha);

        if !verified {
            let combined = match build_log {
                Some(bl) => format!("{}\n--- build_log ---\n{bl}", rel.output),
                None => rel.output.clone(),
            };
            let summary = format_deploy_failure_summary(&combined, 4000);
            self.db.finish_deploy(
                deploy_id,
                DeployStatus::ReleaseFailed,
                Some(&manifest),
                Some(build_s),
                Some(rel_s),
                None,
                &summary,
                self.clock.now(),
            )?;
            return Ok(DeployEvent::ReleaseFailed {
                deploy_id,
                commit_sha: commit_sha.to_owned(),
                env: env.to_owned(),
                build_seconds: round3(build_s),
                release_seconds: round3(rel_s),
                proof: rel.proof,
            });
        }

        let post_ctx = GateContext {
            env,
            commit_sha,
            phase: GatePhase::PostRelease,
            manifest: &manifest,
            trace_id,
        };
        match self.gate.evaluate(&post_ctx)? {
            GateDecision::Pass => {}
            GateDecision::Block { gate, reason } | GateDecision::NeedsApproval { gate, reason } => {
                let summary = format!("post_release gate '{gate}' failed: {reason}");
                let failed_proof = json!({
                    "passing": false,
                    "commit_sha": commit_sha,
                    "post_release_gate": gate,
                    "reason": reason,
                    "release_proof": rel.proof,
                });
                self.db.finish_deploy(
                    deploy_id,
                    DeployStatus::ReleaseFailed,
                    Some(&manifest),
                    Some(build_s),
                    Some(rel_s),
                    None,
                    &summary,
                    self.clock.now(),
                )?;
                return Ok(DeployEvent::ReleaseFailed {
                    deploy_id,
                    commit_sha: commit_sha.to_owned(),
                    env: env.to_owned(),
                    build_seconds: round3(build_s),
                    release_seconds: round3(rel_s),
                    proof: failed_proof,
                });
            }
        }

        let publish_outcome = self
            .proof_publisher
            .publish(env, commit_sha, &rel.proof, trace_id);

        #[allow(clippy::cast_possible_truncation)]
        let ts = self.clock.now() as i64;
        let mut receipt_payload = json!({
            "schema": 1,
            "kind": "land_deploy",
            "env": env,
            "mode": mode.as_str(),
            "commit_sha": commit_sha,
            "deploy_id": deploy_id,
            "manifest": manifest,
            "proof": rel.proof,
            "build_seconds": round3(build_s),
            "release_seconds": round3(rel_s),
            "timestamp": ts,
        });
        if let ReleaseMode::Promote { from_env } = mode
            && let Some(obj) = receipt_payload.as_object_mut()
        {
            obj.insert("promoted_from".to_owned(), json!(from_env));
        }
        if publish_outcome != ProofPublishOutcome::Skipped
            && let Some(obj) = receipt_payload.as_object_mut()
        {
            obj.insert("proof_publish".to_owned(), json!(publish_outcome));
        }

        let rec = self.signer.sign_receipt(&receipt_payload, &self.key_path)?;
        let _ = self.git.attach_receipt_note(
            &self.config.mirror_path,
            DEPLOY_NOTES_REF,
            commit_sha,
            &rec,
        );
        self.db.finish_deploy(
            deploy_id,
            DeployStatus::Succeeded,
            Some(&manifest),
            Some(build_s),
            Some(rel_s),
            Some(&rec),
            &rel.output,
            self.clock.now(),
        )?;

        Ok(match mode {
            ReleaseMode::Release => DeployEvent::Succeeded {
                deploy_id,
                commit_sha: commit_sha.to_owned(),
                env: env.to_owned(),
                build_seconds: round3(build_s),
                release_seconds: round3(rel_s),
                manifest,
            },
            ReleaseMode::Promote { .. } => DeployEvent::Promoted {
                deploy_id,
                commit_sha: commit_sha.to_owned(),
                env: env.to_owned(),
                build_seconds: round3(build_s),
                release_seconds: round3(rel_s),
                manifest,
            },
            ReleaseMode::Rollback => DeployEvent::RolledBack {
                deploy_id,
                commit_sha: commit_sha.to_owned(),
                env: env.to_owned(),
                release_seconds: round3(rel_s),
                manifest,
            },
        })
    }

    /// Coalesce to the latest landed SHA (or explicit `target_sha`), build immutable digests, and optionally release.
    #[allow(clippy::too_many_lines)]
    pub fn step(
        &self,
        env: &str,
        target_sha: Option<&str>,
        max_failures: u32,
        transient_retries: u32,
        mut retry_sleep: impl FnMut(f64),
    ) -> Result<Option<DeployEvent>> {
        let sha = match target_sha {
            Some(s) => s.to_owned(),
            None => match self.db.latest_landed_sha()? {
                Some(s) => s,
                None => return Ok(None),
            },
        };
        if target_sha.is_none() && self.should_skip_auto(env, &sha, max_failures)? {
            return Ok(None);
        }

        let _lock_guard = match self.lock.acquire(env, &sha, self.lock_wait_seconds)? {
            LockAcquireOutcome::Acquired(guard) => guard,
            LockAcquireOutcome::Busy {
                holder,
                waited_seconds,
            } => {
                return Ok(Some(DeployEvent::LockBusy {
                    commit_sha: sha,
                    env: env.to_owned(),
                    holder,
                    waited_seconds: round3(waited_seconds),
                }));
            }
        };

        // Re-check after acquiring lock in case a concurrent worker already deployed this SHA.
        if target_sha.is_none() && self.should_skip_auto(env, &sha, max_failures)? {
            return Ok(None);
        }

        let trace_id = self
            .db
            .trace_id_for_commit(&sha)?
            .or_else(resolve_trace_id_from_env);
        let deploy_id = self
            .db
            .create_deploy(&sha, env, trace_id.as_deref(), self.clock.now())?;
        let t0 = Instant::now();
        let mut attempts = 0u32;
        let build_res = loop {
            attempts += 1;
            let res = self
                .builder
                .build(&self.config.mirror_path, &sha, trace_id.as_deref())?;
            if res.ok
                || attempts > transient_retries
                || is_deterministic_env_error(&res.output)
                || !is_transient_registry_error(&res.output)
            {
                break res;
            }
            retry_sleep(3.0);
        };
        let build_s = t0.elapsed().as_secs_f64();

        let (true, Some(manifest)) = (build_res.ok, build_res.manifest) else {
            let deterministic_env_error = is_deterministic_env_error(&build_res.output);
            let summary = format_deploy_failure_summary(&build_res.output, 4000);
            self.db.finish_deploy(
                deploy_id,
                DeployStatus::BuildFailed,
                None,
                Some(build_s),
                None,
                None,
                &summary,
                self.clock.now(),
            )?;
            return Ok(Some(DeployEvent::BuildFailed {
                deploy_id,
                commit_sha: sha,
                env: env.to_owned(),
                build_seconds: round3(build_s),
                deterministic_env_error,
            }));
        };

        let Some(releaser) = &self.releaser else {
            #[allow(clippy::cast_possible_truncation)]
            let ts = self.clock.now() as i64;
            let rec = self.signer.sign_receipt(
                &json!({
                    "schema": 1,
                    "kind": "land_deploy",
                    "env": env,
                    "mode": "shadow",
                    "commit_sha": sha,
                    "deploy_id": deploy_id,
                    "manifest": manifest,
                    "build_seconds": round3(build_s),
                    "timestamp": ts,
                }),
                &self.key_path,
            )?;
            let _ = self.git.attach_receipt_note(
                &self.config.mirror_path,
                DEPLOY_NOTES_REF,
                &sha,
                &rec,
            );
            self.db.finish_deploy(
                deploy_id,
                DeployStatus::ShadowBuilt,
                Some(&manifest),
                Some(build_s),
                Some(0.0),
                Some(&rec),
                &build_res.output,
                self.clock.now(),
            )?;
            return Ok(Some(DeployEvent::ShadowBuilt {
                deploy_id,
                commit_sha: sha,
                env: env.to_owned(),
                build_seconds: round3(build_s),
                manifest,
            }));
        };

        self.execute_release(
            deploy_id,
            env,
            &sha,
            manifest,
            build_s,
            Some(&build_res.output),
            trace_id.as_deref(),
            ReleaseMode::Release,
            releaser,
        )
        .map(Some)
    }

    /// Promote an already-verified immutable digest manifest from `from_env` to `target_env` with 0s build time.
    pub fn promote(
        &self,
        commit_sha: &str,
        from_env: &str,
        target_env: &str,
    ) -> Result<DeployEvent> {
        let Some(prior) = self.db.deploy_for_sha(commit_sha, from_env)? else {
            return Err(LandError::NotFound(format!(
                "no verified {from_env} deploy manifest found for {commit_sha}"
            )));
        };
        if prior.status != DeployStatus::Succeeded {
            return Err(LandError::InvalidArg(format!(
                "{from_env} deploy for {commit_sha} is '{}', not 'succeeded'",
                prior.status
            )));
        }
        let Some(manifest_str) = prior.manifest_json else {
            return Err(LandError::NotFound(format!(
                "{from_env} deploy for {commit_sha} has no manifest"
            )));
        };
        let manifest: Value = serde_json::from_str(&manifest_str)?;
        let Some(releaser) = &self.releaser else {
            return Err(LandError::InvalidArg(
                "promote requires a releaser".to_owned(),
            ));
        };

        let _lock_guard = match self
            .lock
            .acquire(target_env, commit_sha, self.lock_wait_seconds)?
        {
            LockAcquireOutcome::Acquired(guard) => guard,
            LockAcquireOutcome::Busy {
                holder,
                waited_seconds,
            } => {
                return Ok(DeployEvent::LockBusy {
                    commit_sha: commit_sha.to_owned(),
                    env: target_env.to_owned(),
                    holder,
                    waited_seconds: round3(waited_seconds),
                });
            }
        };

        let trace_id = prior
            .trace_id
            .or_else(|| self.db.trace_id_for_commit(commit_sha).ok().flatten())
            .or_else(resolve_trace_id_from_env);
        let deploy_id = self.db.create_deploy(
            commit_sha,
            target_env,
            trace_id.as_deref(),
            self.clock.now(),
        )?;
        self.execute_release(
            deploy_id,
            target_env,
            commit_sha,
            manifest,
            0.0,
            None,
            trace_id.as_deref(),
            ReleaseMode::Promote { from_env },
            releaser,
        )
    }

    /// Zero-build rollback to the previous `succeeded` immutable digest manifest in `env` (or explicit `to_sha`).
    pub fn rollback(&self, env: &str, to_sha: Option<&str>) -> Result<DeployEvent> {
        let Some(releaser) = &self.releaser else {
            return Err(LandError::InvalidArg(
                "rollback requires a releaser (--release-cmd or environments.<env>.releaser)"
                    .to_owned(),
            ));
        };
        let target_deploy = if let Some(sha) = to_sha {
            let Some(d) = self.db.deploy_for_sha(sha, env)? else {
                return Err(LandError::NotFound(format!(
                    "no verified {env} deploy found for {sha}"
                )));
            };
            d
        } else {
            let current_sha = self.db.latest_deploy(env)?.map(|d| d.commit_sha);
            let Some(prev) = self
                .db
                .previous_succeeded_deploy(env, current_sha.as_deref())?
            else {
                return Err(LandError::NotFound(format!(
                    "no previous succeeded {env} deploy available for rollback"
                )));
            };
            prev
        };

        let Some(manifest_str) = target_deploy.manifest_json else {
            return Err(LandError::NotFound(format!(
                "deploy {} has no saved manifest for rollback",
                target_deploy.id
            )));
        };
        let manifest: Value = serde_json::from_str(&manifest_str)?;
        let sha = target_deploy.commit_sha;

        let _lock_guard = match self.lock.acquire(env, &sha, self.lock_wait_seconds)? {
            LockAcquireOutcome::Acquired(guard) => guard,
            LockAcquireOutcome::Busy {
                holder,
                waited_seconds,
            } => {
                return Ok(DeployEvent::LockBusy {
                    commit_sha: sha,
                    env: env.to_owned(),
                    holder,
                    waited_seconds: round3(waited_seconds),
                });
            }
        };

        let trace_id = target_deploy.trace_id.or_else(resolve_trace_id_from_env);
        let deploy_id = self
            .db
            .create_deploy(&sha, env, trace_id.as_deref(), self.clock.now())?;
        self.execute_release(
            deploy_id,
            env,
            &sha,
            manifest,
            0.0,
            None,
            trace_id.as_deref(),
            ReleaseMode::Rollback,
            releaser,
        )
    }
}
