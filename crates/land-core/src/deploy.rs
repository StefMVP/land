//! Post-land coalescing deploy, promotion, crash recovery, and zero-build rollback engine.

use std::path::{Path, PathBuf};
use std::time::Instant;

use serde_json::{Value, json};

use crate::domain::{
    DeployEvent, DeployStatus, LandConfig, LandError, Result, resolve_trace_id_from_env, round3,
};
use crate::ports::{BuilderPort, ClockPort, GitPort, ReceiptSignerPort, ReleaserPort};
use crate::signal::{
    format_deploy_failure_summary, is_deterministic_env_error, is_transient_registry_error,
};
use crate::store::QueueDb;

pub const DEPLOY_NOTES_REF: &str = "refs/notes/land-deploys";

/// Hexagonal deploy worker driven strictly through `GitPort`, `BuilderPort`, `ReleaserPort`, `ReceiptSignerPort`, and `ClockPort`.
#[derive(Debug)]
pub struct DeployEngine<G, B, R, S, C> {
    pub config: LandConfig,
    pub db: QueueDb,
    pub git: G,
    pub builder: B,
    pub releaser: Option<R>,
    pub signer: S,
    pub clock: C,
    pub key_path: PathBuf,
    pub pub_key_path: PathBuf,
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
            key_path,
            pub_key_path,
        })
    }

    /// Recover any zombie `running` deploy rows from an earlier crash/restart.
    pub fn recover_in_flight(&self) -> Result<u64> {
        self.db.recover_in_flight_deploys(self.clock.now())
    }

    pub fn fetch_ref_from_repo(&self, repo: &Path, rev: &str) -> Result<String> {
        self.git
            .fetch_ref_from_repo(&self.config.mirror_path, repo, rev)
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
        if target_sha.is_none() {
            if let Some(prev) = self.db.latest_deploy(env)?
                && prev.commit_sha == sha
            {
                return Ok(None);
            }
            if max_failures > 0 && self.db.failure_count_for_sha(&sha, env)? >= max_failures {
                return Ok(None);
            }
            if let Some(prev_fail) = self.db.latest_failed_deploy_for_sha(&sha, env)?
                && prev_fail.status == DeployStatus::BuildFailed
                && prev_fail
                    .summary
                    .as_deref()
                    .is_some_and(is_deterministic_env_error)
            {
                return Ok(None);
            }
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

        let t1 = Instant::now();
        let rel = releaser.release(&sha, &manifest, trace_id.as_deref())?;
        let rel_s = t1.elapsed().as_secs_f64();
        let verified = rel.ok
            && rel.proof.get("passing").and_then(Value::as_bool) == Some(true)
            && rel.proof.get("commit_sha").and_then(Value::as_str) == Some(sha.as_str());

        if !verified {
            let combined = format!("{}\n--- build_log ---\n{}", rel.output, build_res.output);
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
            return Ok(Some(DeployEvent::ReleaseFailed {
                deploy_id,
                commit_sha: sha,
                env: env.to_owned(),
                build_seconds: round3(build_s),
                release_seconds: round3(rel_s),
                proof: rel.proof,
            }));
        }

        #[allow(clippy::cast_possible_truncation)]
        let ts = self.clock.now() as i64;
        let rec = self.signer.sign_receipt(
            &json!({
                "schema": 1,
                "kind": "land_deploy",
                "env": env,
                "mode": "release",
                "commit_sha": sha,
                "deploy_id": deploy_id,
                "manifest": manifest,
                "proof": rel.proof,
                "build_seconds": round3(build_s),
                "release_seconds": round3(rel_s),
                "timestamp": ts,
            }),
            &self.key_path,
        )?;
        let _ =
            self.git
                .attach_receipt_note(&self.config.mirror_path, DEPLOY_NOTES_REF, &sha, &rec);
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
        Ok(Some(DeployEvent::Succeeded {
            deploy_id,
            commit_sha: sha,
            env: env.to_owned(),
            build_seconds: round3(build_s),
            release_seconds: round3(rel_s),
            manifest,
        }))
    }

    /// Promote an already-verified immutable digest manifest from `from_env` to `target_env` with 0s build time.
    #[allow(clippy::too_many_lines)]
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
        let t0 = Instant::now();
        let rel = releaser.release(commit_sha, &manifest, trace_id.as_deref())?;
        let rel_s = t0.elapsed().as_secs_f64();
        let verified = rel.ok
            && rel.proof.get("passing").and_then(Value::as_bool) == Some(true)
            && rel.proof.get("commit_sha").and_then(Value::as_str) == Some(commit_sha);
        if !verified {
            let summary = format_deploy_failure_summary(&rel.output, 4000);
            self.db.finish_deploy(
                deploy_id,
                DeployStatus::ReleaseFailed,
                Some(&manifest),
                Some(0.0),
                Some(rel_s),
                None,
                &summary,
                self.clock.now(),
            )?;
            return Ok(DeployEvent::ReleaseFailed {
                deploy_id,
                commit_sha: commit_sha.to_owned(),
                env: target_env.to_owned(),
                build_seconds: 0.0,
                release_seconds: round3(rel_s),
                proof: rel.proof,
            });
        }

        #[allow(clippy::cast_possible_truncation)]
        let ts = self.clock.now() as i64;
        let rec = self.signer.sign_receipt(
            &json!({
                "schema": 1,
                "kind": "land_deploy",
                "env": target_env,
                "mode": "promote",
                "promoted_from": from_env,
                "commit_sha": commit_sha,
                "deploy_id": deploy_id,
                "manifest": manifest,
                "proof": rel.proof,
                "build_seconds": 0.0,
                "release_seconds": round3(rel_s),
                "timestamp": ts,
            }),
            &self.key_path,
        )?;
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
            Some(0.0),
            Some(rel_s),
            Some(&rec),
            &rel.output,
            self.clock.now(),
        )?;
        Ok(DeployEvent::Promoted {
            deploy_id,
            commit_sha: commit_sha.to_owned(),
            env: target_env.to_owned(),
            build_seconds: 0.0,
            release_seconds: round3(rel_s),
            manifest,
        })
    }

    /// Zero-build rollback to the previous `succeeded` immutable digest manifest in `env` (or explicit `to_sha`).
    #[allow(clippy::too_many_lines)]
    pub fn rollback(&self, env: &str, to_sha: Option<&str>) -> Result<DeployEvent> {
        let Some(releaser) = &self.releaser else {
            return Err(LandError::InvalidArg(
                "rollback requires a releaser (--release-cmd)".to_owned(),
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
        let trace_id = target_deploy.trace_id.or_else(resolve_trace_id_from_env);
        let deploy_id = self
            .db
            .create_deploy(&sha, env, trace_id.as_deref(), self.clock.now())?;
        let t0 = Instant::now();
        let rel = releaser.release(&sha, &manifest, trace_id.as_deref())?;
        let rel_s = t0.elapsed().as_secs_f64();
        let verified = rel.ok
            && rel.proof.get("passing").and_then(Value::as_bool) == Some(true)
            && rel.proof.get("commit_sha").and_then(Value::as_str) == Some(sha.as_str());
        if !verified {
            let summary = format_deploy_failure_summary(&rel.output, 4000);
            self.db.finish_deploy(
                deploy_id,
                DeployStatus::ReleaseFailed,
                Some(&manifest),
                Some(0.0),
                Some(rel_s),
                None,
                &summary,
                self.clock.now(),
            )?;
            return Ok(DeployEvent::ReleaseFailed {
                deploy_id,
                commit_sha: sha,
                env: env.to_owned(),
                build_seconds: 0.0,
                release_seconds: round3(rel_s),
                proof: rel.proof,
            });
        }

        #[allow(clippy::cast_possible_truncation)]
        let ts = self.clock.now() as i64;
        let rec = self.signer.sign_receipt(
            &json!({
                "schema": 1,
                "kind": "land_deploy",
                "env": env,
                "mode": "rollback",
                "commit_sha": sha,
                "deploy_id": deploy_id,
                "manifest": manifest,
                "proof": rel.proof,
                "build_seconds": 0.0,
                "release_seconds": round3(rel_s),
                "timestamp": ts,
            }),
            &self.key_path,
        )?;
        let _ =
            self.git
                .attach_receipt_note(&self.config.mirror_path, DEPLOY_NOTES_REF, &sha, &rec);
        self.db.finish_deploy(
            deploy_id,
            DeployStatus::Succeeded,
            Some(&manifest),
            Some(0.0),
            Some(rel_s),
            Some(&rec),
            &rel.output,
            self.clock.now(),
        )?;
        Ok(DeployEvent::RolledBack {
            deploy_id,
            commit_sha: sha,
            env: env.to_owned(),
            release_seconds: round3(rel_s),
            manifest,
        })
    }
}
