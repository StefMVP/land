//! Local shell and optional `fleet job run` verifier adapters, plus pre-submit adapter.

use std::path::Path;
use std::process::Command;
use std::time::Instant;

use land_core::domain::{Result, VerifyAdapterKind, WorktreeMode};
use land_core::ports::{PreSubmitPort, PreSubmitResult, VerifierPort, VerifyRequest, VerifyResult};
use land_git::worktree::EphemeralWorktree;

use crate::which_bin;

/// Local shell verifier (zero external dependencies; works standalone anywhere).
#[derive(Debug, Default, Clone, Copy)]
pub struct LocalShellVerifier;

impl LocalShellVerifier {
    fn run_in_dir(dir: &Path, req: &VerifyRequest, use_fleet: bool) -> Result<VerifyResult> {
        let dir_str = dir.to_string_lossy().into_owned();
        let mirror_str = req.mirror.to_string_lossy().into_owned();
        let cmd = req
            .verify_cmd
            .replace("{base}", &req.base_sha)
            .replace("{head}", &req.tip_sha)
            .replace("{worktree}", &dir_str)
            .replace("{mirror}", &mirror_str);

        let started = Instant::now();
        let mut proc = if use_fleet && let Some(fleet_bin) = which_bin("fleet") {
            let mut c = Command::new(fleet_bin);
            c.args([
                "job",
                "run",
                "--repo",
                &req.repo_name,
                "--check",
                "land-verify",
                "--workdir",
                &dir_str,
                "--",
                "sh",
                "-c",
                &cmd,
            ]);
            c
        } else {
            let mut c = Command::new("sh");
            c.args(["-c", &cmd]);
            c
        };
        proc.current_dir(dir);
        if let Some(slot) = req.slot {
            proc.env("LAND_VERIFY_SLOT", slot.to_string());
        }
        let out = proc.output()?;
        let elapsed = started.elapsed().as_secs_f64();
        let combined = format!(
            "{}\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        Ok(VerifyResult {
            exit_code: out.status.code().unwrap_or(1),
            output: combined.trim().to_owned(),
            elapsed_seconds: elapsed,
        })
    }

    fn execute(req: &VerifyRequest, use_fleet: bool) -> Result<VerifyResult> {
        match req.worktree_mode {
            WorktreeMode::InPlaceMirror => Self::run_in_dir(&req.mirror, req, use_fleet),
            WorktreeMode::Ephemeral => {
                let wt = EphemeralWorktree::create(&req.mirror, &req.tip_sha, "land-verify-")?;
                Self::run_in_dir(wt.path(), req, use_fleet)
            }
        }
    }
}

impl VerifierPort for LocalShellVerifier {
    fn verify(&self, req: &VerifyRequest) -> Result<VerifyResult> {
        Self::execute(req, false)
    }
}

/// Adaptive verifier selecting either `LocalShellVerifier` or optional `fleet job run` lease wrapper.
#[derive(Debug, Clone, Copy)]
pub struct AdaptiveVerifier {
    kind: VerifyAdapterKind,
}

impl AdaptiveVerifier {
    pub const fn new(kind: VerifyAdapterKind) -> Self {
        Self { kind }
    }
}

impl VerifierPort for AdaptiveVerifier {
    fn verify(&self, req: &VerifyRequest) -> Result<VerifyResult> {
        let use_fleet = match self.kind {
            VerifyAdapterKind::Local => false,
            VerifyAdapterKind::Fleet => true,
        };
        LocalShellVerifier::execute(req, use_fleet)
    }
}

/// Runs fast local `pre_submit_cmd` stripping `GIT_*` env variables (so hooks/worktrees don't leak).
#[derive(Debug, Default, Clone, Copy)]
pub struct ShellPreSubmitAdapter;

impl PreSubmitPort for ShellPreSubmitAdapter {
    fn run_pre_submit(
        &self,
        repo_path: &Path,
        cmd_template: &str,
        commit_sha: &str,
        branch: &str,
        mirror_path: &Path,
    ) -> Result<PreSubmitResult> {
        let cmd = cmd_template
            .replace("{repo}", &repo_path.to_string_lossy())
            .replace("{rev}", commit_sha)
            .replace("{branch}", branch)
            .replace("{mirror}", &mirror_path.to_string_lossy());
        let mut proc = Command::new("sh");
        proc.args(["-c", &cmd]).current_dir(repo_path);
        for (k, _) in std::env::vars() {
            if k.starts_with("GIT_") {
                proc.env_remove(&k);
            }
        }
        let out = proc.output()?;
        let combined = format!(
            "{}\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        Ok(PreSubmitResult {
            exit_code: out.status.code().unwrap_or(1),
            output: combined.trim().to_owned(),
        })
    }
}
