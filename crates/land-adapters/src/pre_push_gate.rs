//! Optional `repo-guard` pre-push gate adapter invoking the compiled `repo-guard` binary over stdio.

use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

use land_core::domain::Result;
use land_core::ports::{PrePushGatePort, PrePushGateRequest, PrePushGateResult};
use land_core::signal::tail_chars;
use land_git::CliGitAdapter;
use land_git::worktree::EphemeralWorktree;

use crate::which_bin;

/// Optional adapter delegating pre-push checks to the external `repo-guard` CLI over stdio.
/// Gracefully returns `ok: true` when `repo-guard` is not installed on `PATH`.
#[derive(Debug, Default, Clone, Copy)]
pub struct RepoGuardAdapter;

impl RepoGuardAdapter {
    pub fn extract_owner_repo(remote_url: &str) -> Option<String> {
        let trimmed = remote_url.trim().trim_end_matches(".git");
        let path_part = if let Some(rest) = trimmed.strip_prefix("git@github.com:") {
            rest
        } else if let Some((_, rest)) = trimmed.split_once("github.com/") {
            rest
        } else {
            return None;
        };
        let mut parts = path_part.split('/');
        let owner = parts.next()?;
        let repo = parts.next()?;
        if owner.is_empty() || repo.is_empty() {
            return None;
        }
        Some(format!("{owner}/{repo}"))
    }

    fn is_already_enabled(bin: &Path, repo_root: &Path) -> bool {
        let Ok(out) = Command::new(bin)
            .args(["status", "--repo"])
            .arg(repo_root)
            .output()
        else {
            return false;
        };
        if !out.status.success() {
            return false;
        }
        let Ok(val) = serde_json::from_slice::<serde_json::Value>(&out.stdout) else {
            return false;
        };
        val.get("hooks")
            .and_then(|h| h.get("pre-push"))
            .and_then(serde_json::Value::as_str)
            .is_some_and(|s| s.contains("repo-guard"))
    }
}

impl PrePushGatePort for RepoGuardAdapter {
    #[allow(clippy::too_many_lines)]
    fn check_pre_push(&self, req: &PrePushGateRequest) -> Result<PrePushGateResult> {
        let Some(bin) = which_bin("repo-guard") else {
            return Ok(PrePushGateResult {
                ok: true,
                exit_code: 0,
                output: String::new(),
            });
        };

        // Use `--no-checkout` for Private repos (7.9x faster on large mirrors: 93 ms vs 732 ms on 11k files),
        // since `repo-guard hook pre-push` reads git history/blobs directly.
        // For `--strict-public`, use Btrfs O(1) snapshot `EphemeralWorktree` to materialize files cheaply.
        let mut _btrfs_wt: Option<EphemeralWorktree> = None;
        let mut tmp_noco: Option<tempfile::TempDir> = None;
        let wt = if req.strict_public {
            let guard = EphemeralWorktree::create(&req.mirror, &req.tip_sha, "land-repoguard-")?;
            let path = guard.path().to_path_buf();
            _btrfs_wt = Some(guard);
            path
        } else {
            let tmp = tempfile::Builder::new()
                .prefix("land-repoguard-")
                .tempdir()?;
            let path = tmp.path().join("wt");
            let wt_str = path.to_string_lossy().into_owned();
            CliGitAdapter::run_git(
                &req.mirror,
                &[
                    "worktree",
                    "add",
                    "--no-checkout",
                    "--detach",
                    &wt_str,
                    &req.tip_sha,
                ],
            )?;
            tmp_noco = Some(tmp);
            path
        };

        let result = (|| -> Result<PrePushGateResult> {
            let stdin_line = format!(
                "HEAD {} refs/heads/{} {}\n",
                req.tip_sha, req.branch, req.base_sha
            );
            let mut child = Command::new(&bin)
                .args(["hook", "--repo"])
                .arg(&wt)
                .args(["pre-push", "origin", &req.remote_url])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()?;
            if let Some(mut stdin) = child.stdin.take() {
                let _ = stdin.write_all(stdin_line.as_bytes());
            }
            let out = child.wait_with_output()?;
            let rc = out.status.code().unwrap_or(1);
            let combined = format!(
                "{}\n{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            if rc != 0 {
                return Ok(PrePushGateResult {
                    ok: false,
                    exit_code: rc,
                    output: format!(
                        "repo-guard pre-push failed (exit {rc}):\n{}",
                        tail_chars(combined.trim(), 3600)
                    ),
                });
            }

            // For public OSS repos, also enforce `--strict-public` so user-global plugins stay disabled.
            if req.strict_public {
                let strict_out = Command::new(&bin)
                    .args(["check", "--repo"])
                    .arg(&wt)
                    .args(["--mode", "tracked", "--strict-public"])
                    .output()?;
                let strict_rc = strict_out.status.code().unwrap_or(1);
                if strict_rc != 0 {
                    let s_combined = format!(
                        "{}\n{}",
                        String::from_utf8_lossy(&strict_out.stdout),
                        String::from_utf8_lossy(&strict_out.stderr)
                    );
                    return Ok(PrePushGateResult {
                        ok: false,
                        exit_code: strict_rc,
                        output: format!(
                            "repo-guard strict-public failed (exit {strict_rc}):\n{}",
                            tail_chars(s_combined.trim(), 3600)
                        ),
                    });
                }
            }

            Ok(PrePushGateResult {
                ok: true,
                exit_code: 0,
                output: combined.trim().to_owned(),
            })
        })();

        if tmp_noco.is_some() {
            let wt_str = wt.to_string_lossy().into_owned();
            let _ = Command::new("git")
                .arg("-C")
                .arg(&req.mirror)
                .args(["worktree", "remove", "--force", &wt_str])
                .output();
        }
        drop(tmp_noco);
        result
    }

    fn enable_repo(&self, repo_root: &Path, remote_url: &str, public_repo: bool) -> Result<bool> {
        let Some(bin) = which_bin("repo-guard") else {
            return Ok(false);
        };
        if !repo_root.join(".git").exists() {
            return Ok(false);
        }
        if Self::is_already_enabled(&bin, repo_root) {
            return Ok(false);
        }

        // Preserve safety: default private repos to `--profile private` so internal names are not flagged.
        let profile = if public_repo { "candidate" } else { "private" };
        if public_repo && let Some(target) = Self::extract_owner_repo(remote_url) {
            let _ = Command::new(&bin)
                .args(["init", "--repo"])
                .arg(repo_root)
                .args(["--target", &target])
                .output();
        }
        let mut cmd = Command::new(&bin);
        cmd.args(["enable", "--repo"])
            .arg(repo_root)
            .args(["--profile", profile]);
        if !public_repo {
            cmd.arg("--allow-private");
        }
        let out = cmd.output()?;
        Ok(out.status.success())
    }
}

#[cfg(test)]
mod tests {
    use super::RepoGuardAdapter;

    #[test]
    fn extract_owner_repo_supports_any_github_owner() {
        assert_eq!(
            RepoGuardAdapter::extract_owner_repo("git@github.com:acme/shop.git").as_deref(),
            Some("acme/shop")
        );
        assert_eq!(
            RepoGuardAdapter::extract_owner_repo("https://github.com/acme/shop.git").as_deref(),
            Some("acme/shop")
        );
        assert_eq!(
            RepoGuardAdapter::extract_owner_repo("https://github.com/acme/shop").as_deref(),
            Some("acme/shop")
        );
        assert_eq!(
            RepoGuardAdapter::extract_owner_repo("git@github.com:StefMVP/land.git").as_deref(),
            Some("StefMVP/land")
        );
        assert_eq!(
            RepoGuardAdapter::extract_owner_repo("https://gitlab.example.com/acme/shop.git"),
            None
        );
        assert_eq!(
            RepoGuardAdapter::extract_owner_repo("git@github.com:/shop.git"),
            None
        );
    }

    #[test]
    fn public_repo_target_selection_does_not_filter_owner() {
        // Both third-party and first-party GitHub remotes resolve to an owner/repo target.
        for remote in [
            "git@github.com:acme/shop.git",
            "https://github.com/example-org/widget",
            "git@github.com:StefMVP/land.git",
        ] {
            let target = RepoGuardAdapter::extract_owner_repo(remote);
            assert!(
                target.is_some(),
                "expected extracted owner/repo for {remote}"
            );
        }
    }
}
