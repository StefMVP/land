//! Local shell and optional `fleet job run` verifier adapters, plus pre-submit adapter.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::Instant;

use land_core::domain::{Result, VerifyAdapterKind, WorktreeMode};
use land_core::ports::{PreSubmitPort, PreSubmitResult, VerifierPort, VerifyRequest, VerifyResult};
use land_git::worktree::EphemeralWorktree;

use crate::which_bin;

/// Resolved execution plan for one verification run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VerifyPlan {
    /// Offload via `fleet job run --git-mirror ...`; `fleet` materializes the checkout on the worker.
    FleetGitMirror {
        program: PathBuf,
        args: Vec<String>,
        cwd: PathBuf,
    },
    /// Execute directly in a local worktree or mirror via `sh -c <cmd>`.
    LocalShell,
}

/// Render placeholder tokens (`{base}`, `{head}`, `{worktree}`, `{mirror}`) in `verify_cmd`.
pub fn render_verify_cmd(req: &VerifyRequest, worktree_placeholder: &str) -> String {
    let mirror_str = req.mirror.to_string_lossy();
    req.verify_cmd
        .replace("{base}", &req.base_sha)
        .replace("{head}", &req.tip_sha)
        .replace("{worktree}", worktree_placeholder)
        .replace("{mirror}", &mirror_str)
}

/// Build the exact `fleet job run` argv for `--git-mirror` offload.
///
/// Format:
/// `job run --repo <repo_name> --check land-verify --git-mirror <mirror_path> --rev <tip_sha> --git-base <base_sha> -- sh -c <cmd>`
pub fn build_fleet_git_mirror_args(req: &VerifyRequest) -> Vec<String> {
    let mirror_str = req.mirror.to_string_lossy().into_owned();
    // `fleet --git-mirror` executes the command inside the worker's checked-out worktree (`$PWD`).
    let cmd = render_verify_cmd(req, ".");
    vec![
        "job".to_owned(),
        "run".to_owned(),
        "--repo".to_owned(),
        req.repo_name.clone(),
        "--check".to_owned(),
        "land-verify".to_owned(),
        "--git-mirror".to_owned(),
        mirror_str,
        "--rev".to_owned(),
        req.tip_sha.clone(),
        "--git-base".to_owned(),
        req.base_sha.clone(),
        "--".to_owned(),
        "sh".to_owned(),
        "-c".to_owned(),
        cmd,
    ]
}

/// Probe whether `fleet_bin` supports `fleet job run --git-mirror`, `--rev`, and `--git-base`.
pub fn fleet_supports_git_mirror(fleet_bin: &Path) -> bool {
    let Ok(out) = Command::new(fleet_bin)
        .args(["job", "run", "--help"])
        .output()
    else {
        return false;
    };
    if !out.status.success() {
        return false;
    }
    let text = format!(
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    text.contains("--git-mirror") && text.contains("--rev") && text.contains("--git-base")
}

/// Resolve whether verification offloads through `fleet --git-mirror` or falls back to local shell.
pub fn resolve_verify_plan(
    req: &VerifyRequest,
    adapter: VerifyAdapterKind,
    fleet_bin: Option<&Path>,
) -> VerifyPlan {
    if adapter == VerifyAdapterKind::Fleet
        && let Some(bin) = fleet_bin
        && fleet_supports_git_mirror(bin)
    {
        return VerifyPlan::FleetGitMirror {
            program: bin.to_path_buf(),
            args: build_fleet_git_mirror_args(req),
            cwd: req.mirror.clone(),
        };
    }
    VerifyPlan::LocalShell
}

fn finish_verify_output(out: &Output, started: Instant) -> VerifyResult {
    let elapsed = started.elapsed().as_secs_f64();
    let combined = format!(
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    VerifyResult {
        exit_code: out.status.code().unwrap_or(1),
        output: combined.trim().to_owned(),
        elapsed_seconds: elapsed,
    }
}

/// Local shell verifier (zero external dependencies; works standalone anywhere).
#[derive(Debug, Default, Clone, Copy)]
pub struct LocalShellVerifier;

impl LocalShellVerifier {
    fn run_local_in_dir(dir: &Path, req: &VerifyRequest) -> Result<VerifyResult> {
        let dir_str = dir.to_string_lossy().into_owned();
        let cmd = render_verify_cmd(req, &dir_str);

        let started = Instant::now();
        let mut proc = Command::new("sh");
        proc.args(["-c", &cmd]).current_dir(dir);
        for (k, _) in std::env::vars() {
            if k.starts_with("GIT_") {
                proc.env_remove(&k);
            }
        }
        if let Some(slot) = req.slot {
            proc.env("LAND_VERIFY_SLOT", slot.to_string());
        }
        if let Some(trace_id) = req.trace_id.as_deref().filter(|s| !s.trim().is_empty()) {
            proc.env("FLEET_TRACE_ID", trace_id);
        }
        let out = proc.output()?;
        Ok(finish_verify_output(&out, started))
    }

    fn execute_with_fleet_bin(
        req: &VerifyRequest,
        adapter: VerifyAdapterKind,
        fleet_bin: Option<&Path>,
    ) -> Result<VerifyResult> {
        match resolve_verify_plan(req, adapter, fleet_bin) {
            VerifyPlan::FleetGitMirror { program, args, cwd } => {
                // `fleet --git-mirror` materializes the worktree on the routed worker, so
                // neither `InPlaceMirror` nor `Ephemeral` creates a local ephemeral worktree.
                let started = Instant::now();
                let mut proc = Command::new(&program);
                proc.args(&args);
                if cwd.is_dir() {
                    proc.current_dir(&cwd);
                }
                for (k, _) in std::env::vars() {
                    if k.starts_with("GIT_") {
                        proc.env_remove(&k);
                    }
                }
                if let Some(slot) = req.slot {
                    proc.env("LAND_VERIFY_SLOT", slot.to_string());
                }
                if let Some(trace_id) = req.trace_id.as_deref().filter(|s| !s.trim().is_empty()) {
                    proc.env("FLEET_TRACE_ID", trace_id);
                }
                let out = proc.output()?;
                Ok(finish_verify_output(&out, started))
            }
            VerifyPlan::LocalShell => match req.worktree_mode {
                WorktreeMode::InPlaceMirror => Self::run_local_in_dir(&req.mirror, req),
                WorktreeMode::Ephemeral => {
                    let wt = EphemeralWorktree::create(&req.mirror, &req.tip_sha, "land-verify-")?;
                    Self::run_local_in_dir(wt.path(), req)
                }
            },
        }
    }
}

impl VerifierPort for LocalShellVerifier {
    fn verify(&self, req: &VerifyRequest) -> Result<VerifyResult> {
        Self::execute_with_fleet_bin(req, VerifyAdapterKind::Local, None)
    }
}

/// Adaptive verifier selecting either `LocalShellVerifier` or optional `fleet job run --git-mirror`.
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
        let fleet_bin = match self.kind {
            VerifyAdapterKind::Local => None,
            VerifyAdapterKind::Fleet => which_bin("fleet"),
        };
        LocalShellVerifier::execute_with_fleet_bin(req, self.kind, fleet_bin.as_deref())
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
        trace_id: Option<&str>,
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
        if let Some(tid) = trace_id.map(str::trim).filter(|s| !s.is_empty()) {
            proc.env("FLEET_TRACE_ID", tid);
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

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    fn write_executable(path: &Path, body: &str) -> std::io::Result<()> {
        std::fs::write(path, body)?;
        let mut perms = std::fs::metadata(path)?.permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(path, perms)
    }

    fn sample_req(mirror: PathBuf, worktree_mode: WorktreeMode) -> VerifyRequest {
        VerifyRequest {
            mirror,
            base_sha: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
            tip_sha: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned(),
            verify_cmd: "fleet gate run --tier land --base {base} --all".to_owned(),
            worktree_mode,
            slot: Some(1),
            repo_name: "demo-repo".to_owned(),
            trace_id: None,
        }
    }

    #[test]
    fn fleet_git_mirror_argv_matches_exact_contract() {
        let mirror = PathBuf::from("/srv/demo-repo/.land/mirror.git");
        let req = VerifyRequest {
            mirror: mirror.clone(),
            base_sha: "1111111111111111111111111111111111111111".to_owned(),
            tip_sha: "2222222222222222222222222222222222222222".to_owned(),
            verify_cmd: "check.sh {base} {head} {worktree} {mirror}".to_owned(),
            worktree_mode: WorktreeMode::Ephemeral,
            slot: None,
            repo_name: "demo-repo".to_owned(),
            trace_id: None,
        };

        let argv = build_fleet_git_mirror_args(&req);
        assert_eq!(
            argv,
            vec![
                "job",
                "run",
                "--repo",
                "demo-repo",
                "--check",
                "land-verify",
                "--git-mirror",
                "/srv/demo-repo/.land/mirror.git",
                "--rev",
                "2222222222222222222222222222222222222222",
                "--git-base",
                "1111111111111111111111111111111111111111",
                "--",
                "sh",
                "-c",
                "check.sh 1111111111111111111111111111111111111111 2222222222222222222222222222222222222222 . /srv/demo-repo/.land/mirror.git",
            ]
        );
        assert!(!argv.iter().any(|a| a == "--workdir"));
    }

    #[test]
    fn fleet_adapter_offloads_with_git_mirror_without_creating_local_worktree()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        // Intentionally NOT a git repo: if `EphemeralWorktree::create` were called, execution would fail.
        let fake_mirror = tmp.path().join("mirror.git");
        std::fs::create_dir_all(&fake_mirror)?;

        let fake_fleet = tmp.path().join("fleet");
        write_executable(
            &fake_fleet,
            "#!/bin/sh\n\
             if [ \"$1\" = \"job\" ] && [ \"$2\" = \"run\" ] && [ \"$3\" = \"--help\" ]; then\n\
               echo 'Options: --git-mirror <PATH> --rev <REV> --git-base <BASE>'\n\
               exit 0\n\
             fi\n\
             printf 'SLOT=%s\\n' \"${LAND_VERIFY_SLOT:-}\"\n\
             for a in \"$@\"; do printf 'ARG:%s\\n' \"$a\"; done\n",
        )?;

        assert!(fleet_supports_git_mirror(&fake_fleet));

        for mode in [WorktreeMode::InPlaceMirror, WorktreeMode::Ephemeral] {
            let req = sample_req(fake_mirror.clone(), mode);
            let plan = resolve_verify_plan(&req, VerifyAdapterKind::Fleet, Some(&fake_fleet));
            assert_eq!(
                plan,
                VerifyPlan::FleetGitMirror {
                    program: fake_fleet.clone(),
                    args: build_fleet_git_mirror_args(&req),
                    cwd: fake_mirror.clone(),
                }
            );

            let res = LocalShellVerifier::execute_with_fleet_bin(
                &req,
                VerifyAdapterKind::Fleet,
                Some(&fake_fleet),
            )?;
            assert_eq!(res.exit_code, 0, "unexpected output: {}", res.output);
            let lines: Vec<&str> = res.output.lines().collect();
            assert_eq!(lines[0], "SLOT=1");
            let recorded_args: Vec<&str> = lines[1..]
                .iter()
                .filter_map(|l| l.strip_prefix("ARG:"))
                .collect();
            let mirror_s = fake_mirror.to_string_lossy().into_owned();
            assert_eq!(
                recorded_args,
                vec![
                    "job",
                    "run",
                    "--repo",
                    "demo-repo",
                    "--check",
                    "land-verify",
                    "--git-mirror",
                    &mirror_s,
                    "--rev",
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                    "--git-base",
                    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "--",
                    "sh",
                    "-c",
                    "fleet gate run --tier land --base aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa --all",
                ]
            );
        }
        Ok(())
    }

    #[test]
    fn fleet_adapter_falls_back_to_local_shell_when_fleet_lacks_git_mirror()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let mirror = tmp.path().join("mirror.git");
        std::fs::create_dir_all(&mirror)?;

        // Legacy `fleet` advertising only `--workdir`, not `--git-mirror`.
        let legacy_fleet = tmp.path().join("fleet-legacy");
        write_executable(
            &legacy_fleet,
            "#!/bin/sh\n\
             if [ \"$1\" = \"job\" ] && [ \"$2\" = \"run\" ] && [ \"$3\" = \"--help\" ]; then\n\
               echo 'Options: --workdir <WORKDIR> --repo <REPO>'\n\
               exit 0\n\
             fi\n\
             echo 'ERROR: legacy fleet --workdir must not be called' >&2\n\
             exit 99\n",
        )?;

        assert!(!fleet_supports_git_mirror(&legacy_fleet));

        let mut req = sample_req(mirror.clone(), WorktreeMode::InPlaceMirror);
        req.verify_cmd = "printf 'local-fallback:%s' '{worktree}'".to_owned();
        assert_eq!(
            resolve_verify_plan(&req, VerifyAdapterKind::Fleet, Some(&legacy_fleet)),
            VerifyPlan::LocalShell
        );

        let res = LocalShellVerifier::execute_with_fleet_bin(
            &req,
            VerifyAdapterKind::Fleet,
            Some(&legacy_fleet),
        )?;
        assert_eq!(res.exit_code, 0, "unexpected output: {}", res.output);
        assert_eq!(res.output, format!("local-fallback:{}", mirror.display()));
        Ok(())
    }

    #[test]
    fn fleet_adapter_strips_ambient_git_env_vars()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let mirror = tmp.path().join("mirror.git");
        std::fs::create_dir_all(&mirror)?;

        let fake_fleet = tmp.path().join("fleet");
        write_executable(
            &fake_fleet,
            "#!/bin/sh\n\
             if [ \"$1\" = \"job\" ] && [ \"$2\" = \"run\" ] && [ \"$3\" = \"--help\" ]; then\n\
               echo 'Options: --git-mirror <PATH> --rev <REV> --git-base <BASE>'\n\
               exit 0\n\
             fi\n\
             printf 'GIT_DIR=%s\\n' \"${GIT_DIR:-unset}\"\n",
        )?;

        let req = sample_req(mirror, WorktreeMode::Ephemeral);
        let res = LocalShellVerifier::execute_with_fleet_bin(
            &req,
            VerifyAdapterKind::Fleet,
            Some(&fake_fleet),
        )?;
        assert_eq!(res.exit_code, 0, "unexpected output: {}", res.output);
        assert_eq!(res.output, "GIT_DIR=unset");
        Ok(())
    }
}
