//! 2-RTT bare-mirror `GitPort` adapter built over the native `git` CLI.

pub mod worktree;

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;

use land_core::domain::{AssemblyReject, BatchAssembly, LandError, Result, Submission};
use land_core::engine::RECEIPT_NOTES_REF;
use land_core::ports::{GitPort, PushOutcome};
use land_core::revert::{LandedCommit, RevertInputs, parse_zero_context_diff};
use land_core::signal::head_chars;
use serde_json::Value;

use crate::worktree::EphemeralWorktree;

/// Real `git` CLI adapter implementing `GitPort` with 2-RTT fetch/push and local parent sync.
#[derive(Debug, Default, Clone, Copy)]
pub struct CliGitAdapter;

impl CliGitAdapter {
    pub fn run_git(repo: &Path, args: &[&str]) -> Result<String> {
        let out = Command::new("git")
            .arg("-C")
            .arg(repo)
            .args(args)
            .output()?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
            let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
            let detail = match (stderr.is_empty(), stdout.is_empty()) {
                (false, false) => format!("{stderr}\n{stdout}"),
                (false, true) => stderr,
                (true, false) => stdout,
                (true, true) => String::new(),
            };
            return Err(LandError::Git(format!(
                "git {} failed ({}): {detail}",
                args.join(" "),
                out.status.code().unwrap_or(-1)
            )));
        }
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
    }

    /// `run_git` with `input` written to stdin from a separate thread (no pipe deadlock).
    fn run_git_stdin(repo: &Path, args: &[&str], input: String) -> Result<String> {
        use std::io::Write as _;
        let mut child = Command::new("git")
            .arg("-C")
            .arg(repo)
            .args(args)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()?;
        let writer = child.stdin.take().map(|mut pipe| {
            std::thread::spawn(move || {
                let _ = pipe.write_all(input.as_bytes());
            })
        });
        let out = child.wait_with_output()?;
        if let Some(handle) = writer {
            let _ = handle.join();
        }
        if !out.status.success() {
            return Err(LandError::Git(format!(
                "git {} failed ({}): {}",
                args.join(" "),
                out.status.code().unwrap_or(-1),
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
    }

    /// Count unpruned `refs/land/*` refs in a bare mirror (for `land doctor`).
    pub fn count_submission_refs(mirror: &Path) -> usize {
        if !mirror.exists() {
            return 0;
        }
        Self::run_git(
            mirror,
            &["for-each-ref", "--format=%(refname)", "refs/land/"],
        )
        .map_or(0, |s| s.lines().filter(|l| !l.trim().is_empty()).count())
    }

    fn commit_message(mirror: &Path, rev: &str) -> Result<String> {
        Self::run_git(mirror, &["log", "-1", "--format=%B", rev])
    }

    fn commit_author(mirror: &Path, rev: &str) -> Result<(String, String)> {
        let out = Self::run_git(mirror, &["log", "-1", "--format=%an%n%ae", rev])?;
        let mut lines = out.lines();
        let name = lines.next().unwrap_or("land-bot").to_owned();
        let email = lines.next().unwrap_or("land-bot@local").to_owned();
        Ok((name, email))
    }

    fn check_cherry_pick_tree(
        mirror: &Path,
        base_rev: &str,
        commit_sha: &str,
    ) -> Result<(Option<String>, String)> {
        let parent = Self::run_git(mirror, &["rev-parse", &format!("{commit_sha}^")])?;
        let out = Command::new("git")
            .arg("-C")
            .arg(mirror)
            .args([
                "merge-tree",
                "--write-tree",
                &format!("--merge-base={parent}"),
                base_rev,
                commit_sha,
            ])
            .output()?;
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        if !out.status.success() {
            let detail = format!("{stdout}\n{stderr}");
            return Ok((None, head_chars(detail.trim(), 1000).to_owned()));
        }
        let tree_sha = stdout.lines().next().unwrap_or("").trim().to_owned();
        if tree_sha.is_empty() {
            return Ok((None, "merge-tree returned empty tree sha".to_owned()));
        }
        Ok((Some(tree_sha), String::new()))
    }

    fn conflict_paths(mirror: &Path, base_rev: &str, commit_sha: &str) -> Result<Vec<String>> {
        let parent = Self::run_git(mirror, &["rev-parse", &format!("{commit_sha}^")])?;
        let out = Command::new("git")
            .arg("-C")
            .arg(mirror)
            .args([
                "merge-tree",
                "--write-tree",
                "--name-only",
                &format!("--merge-base={parent}"),
                base_rev,
                commit_sha,
            ])
            .output()?;
        if out.status.success() {
            return Ok(Vec::new());
        }
        let stdout = String::from_utf8_lossy(&out.stdout);
        let mut paths = Vec::new();
        for line in stdout.lines().skip(1) {
            if line.trim().is_empty() {
                break;
            }
            paths.push(line.trim().to_owned());
        }
        Ok(paths)
    }

    /// Fallback clean 3-way rebase in an ephemeral worktree when `git merge-tree` reports a
    /// trivial context/EOL conflict. Never picks a side (`ours`/`theirs`) and succeeds only when
    /// `git cherry-pick --no-commit` exits 0 with zero unmerged index entries.
    fn try_clean_three_way_rebase(
        mirror: &Path,
        base_rev: &str,
        commit_sha: &str,
    ) -> Result<Option<String>> {
        let wt_guard = EphemeralWorktree::create(mirror, base_rev, "land-rebase-")?;
        let wt = wt_guard.path();
        let cp = Command::new("git")
            .arg("-C")
            .arg(wt)
            .args([
                "cherry-pick",
                "--no-commit",
                "-X",
                "diff-algorithm=patience",
                "-X",
                "ignore-space-at-eol",
                commit_sha,
            ])
            .output()?;
        if !cp.status.success() {
            return Ok(None);
        }
        let unmerged = Self::run_git(wt, &["ls-files", "-u"])?;
        if !unmerged.is_empty() {
            return Ok(None);
        }
        let tree_sha = Self::run_git(wt, &["write-tree"])?;
        if tree_sha.is_empty() {
            return Ok(None);
        }
        Ok(Some(tree_sha))
    }

    fn resolve_generated_conflict(
        mirror: &Path,
        base_rev: &str,
        commit_sha: &str,
        regen_prefixes: &[String],
        regen_cmd: &str,
    ) -> Result<(Option<String>, String)> {
        if regen_prefixes.is_empty() || regen_cmd.trim().is_empty() {
            return Ok((None, String::new()));
        }
        let paths = Self::conflict_paths(mirror, base_rev, commit_sha)?;
        if paths.is_empty()
            || paths
                .iter()
                .any(|p| !regen_prefixes.iter().any(|pref| p.starts_with(pref)))
        {
            return Ok((None, String::new()));
        }
        let wt_guard = EphemeralWorktree::create(mirror, base_rev, "land-regen-")?;
        let wt = wt_guard.path();

        let cp = Command::new("git")
            .arg("-C")
            .arg(wt)
            .args(["cherry-pick", "--no-commit", "-X", "ours", commit_sha])
            .output()?;
        if !cp.status.success() {
            let msg = format!(
                "{}{}",
                String::from_utf8_lossy(&cp.stdout),
                String::from_utf8_lossy(&cp.stderr)
            );
            return Ok((
                None,
                format!(
                    "auto-regen cherry-pick failed: {}",
                    head_chars(msg.trim(), 400)
                ),
            ));
        }
        let rg = Command::new("sh")
            .args(["-c", regen_cmd])
            .current_dir(wt)
            .output()?;
        if !rg.status.success() {
            let msg = format!(
                "{}{}",
                String::from_utf8_lossy(&rg.stdout),
                String::from_utf8_lossy(&rg.stderr)
            );
            return Ok((
                None,
                format!(
                    "auto-regen cmd failed (exit {}): {}",
                    rg.status.code().unwrap_or(-1),
                    head_chars(msg.trim(), 400)
                ),
            ));
        }
        for pref in regen_prefixes {
            let target = pref.trim_end_matches('/');
            if wt.join(target).exists() {
                Self::run_git(wt, &["add", "-A", "--", target])?;
            }
        }
        let tree_sha = Self::run_git(wt, &["write-tree"])?;
        Ok((Some(tree_sha), String::new()))
    }

    fn create_rebased_commit(
        mirror: &Path,
        parent_sha: &str,
        tree_sha: &str,
        original_sha: &str,
    ) -> Result<String> {
        let msg = Self::commit_message(mirror, original_sha)?;
        let (name, email) = Self::commit_author(mirror, original_sha)?;
        Self::run_git(
            mirror,
            &[
                "-c",
                &format!("user.name={name}"),
                "-c",
                &format!("user.email={email}"),
                "commit-tree",
                tree_sha,
                "-p",
                parent_sha,
                "-m",
                &msg,
            ],
        )
    }
}

impl GitPort for CliGitAdapter {
    fn ensure_mirror(&self, mirror_path: &Path, remote_url: &str) -> Result<()> {
        if mirror_path.exists() {
            Self::run_git(mirror_path, &["remote", "set-url", "origin", remote_url])?;
        } else {
            if let Some(parent) = mirror_path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let out = Command::new("git")
                .args(["clone", "--bare", remote_url])
                .arg(mirror_path)
                .output()?;
            if !out.status.success() {
                return Err(LandError::Git(format!(
                    "git clone --bare failed: {}",
                    String::from_utf8_lossy(&out.stderr).trim()
                )));
            }
        }
        Ok(())
    }

    /// 1-RTT combined fetch of target branch + receipt notes (falls back to branch-only if remote has no notes yet).
    fn fetch_target(&self, mirror: &Path, branch: &str) -> Result<String> {
        let branch_spec = format!("+refs/heads/{branch}:refs/heads/{branch}");
        let notes_spec = format!("+{RECEIPT_NOTES_REF}:{RECEIPT_NOTES_REF}");
        let combined = Command::new("git")
            .arg("-C")
            .arg(mirror)
            .args(["fetch", "origin", &branch_spec, &notes_spec])
            .output()?;
        if !combined.status.success() {
            // Remote may not have refs/notes/land-receipts yet; fetch the branch alone cleanly.
            Self::run_git(mirror, &["fetch", "origin", &branch_spec])?;
        }
        Self::run_git(mirror, &["rev-parse", &format!("refs/heads/{branch}")])
    }

    fn tree_of(&self, mirror: &Path, rev: &str) -> Result<String> {
        Self::run_git(mirror, &["rev-parse", &format!("{rev}^{{tree}}")])
    }

    fn assemble_batch(
        &self,
        mirror: &Path,
        base_sha: &str,
        submissions: &[Submission],
        regen_prefixes: &[String],
        regen_cmd: &str,
    ) -> Result<BatchAssembly> {
        let mut current = base_sha.to_owned();
        let mut applied_ids = Vec::new();
        let mut landed_shas = BTreeMap::new();
        let mut rejected = Vec::new();

        for sub in submissions {
            let (mut tree_sha, mut err) =
                Self::check_cherry_pick_tree(mirror, &current, &sub.commit_sha)?;
            if tree_sha.is_none()
                && let Ok(Some(rebased_tree)) =
                    Self::try_clean_three_way_rebase(mirror, &current, &sub.commit_sha)
            {
                tree_sha = Some(rebased_tree);
                err.clear();
            }
            if tree_sha.is_none() && !regen_prefixes.is_empty() && !regen_cmd.trim().is_empty() {
                let (regen_tree, regen_err) = Self::resolve_generated_conflict(
                    mirror,
                    &current,
                    &sub.commit_sha,
                    regen_prefixes,
                    regen_cmd,
                )?;
                if regen_tree.is_some() {
                    tree_sha = regen_tree;
                    err.clear();
                } else if !regen_err.is_empty() {
                    err = format!("{err}\n{regen_err}");
                }
            }
            let Some(tree) = tree_sha else {
                rejected.push((sub.id, AssemblyReject::MergeConflict(err)));
                continue;
            };
            if tree == self.tree_of(mirror, &current)? {
                rejected.push((sub.id, AssemblyReject::NoChanges));
                continue;
            }
            let new_commit = Self::create_rebased_commit(mirror, &current, &tree, &sub.commit_sha)?;
            current.clone_from(&new_commit);
            applied_ids.push(sub.id);
            landed_shas.insert(sub.id, new_commit);
        }

        Ok(BatchAssembly {
            base_sha: base_sha.to_owned(),
            tip_sha: current,
            applied_ids,
            landed_shas,
            rejected,
        })
    }

    fn apply_autofix(
        &self,
        mirror: &Path,
        base_sha: &str,
        tip_sha: &str,
        autofix_cmd: &str,
        trace_id: Option<&str>,
    ) -> Result<(String, bool, String)> {
        if autofix_cmd.trim().is_empty() {
            return Ok((tip_sha.to_owned(), false, String::new()));
        }
        let wt_guard = EphemeralWorktree::create(mirror, tip_sha, "land-autofix-")?;
        let wt = wt_guard.path();
        let wt_str = wt.to_string_lossy().into_owned();

        let cmd = autofix_cmd
            .replace("{base}", base_sha)
            .replace("{head}", tip_sha)
            .replace("{worktree}", &wt_str)
            .replace("{mirror}", &mirror.to_string_lossy());
        let mut proc_cmd = Command::new("sh");
        proc_cmd.args(["-c", &cmd]).current_dir(wt);
        if let Some(tid) = trace_id.map(str::trim).filter(|s| !s.is_empty()) {
            proc_cmd.env("FLEET_TRACE_ID", tid);
        }
        let proc = proc_cmd.output()?;
        if !proc.status.success() {
            let out = format!(
                "{}\n{}",
                String::from_utf8_lossy(&proc.stdout),
                String::from_utf8_lossy(&proc.stderr)
            );
            return Ok((
                tip_sha.to_owned(),
                false,
                head_chars(out.trim(), 1000).to_owned(),
            ));
        }
        let status = Self::run_git(wt, &["status", "--porcelain"])?;
        if status.is_empty() {
            return Ok((tip_sha.to_owned(), false, String::new()));
        }
        Self::run_git(wt, &["add", "-A"])?;
        let new_tree = Self::run_git(wt, &["write-tree"])?;
        let old_tree = self.tree_of(mirror, tip_sha)?;
        if new_tree == old_tree {
            return Ok((tip_sha.to_owned(), false, String::new()));
        }
        let new_commit = Self::run_git(
            mirror,
            &[
                "-c",
                "user.name=land-bot",
                "-c",
                "user.email=land-bot@local",
                "commit-tree",
                &new_tree,
                "-p",
                tip_sha,
                "-m",
                "chore(land): deterministic pre-verify autofix",
            ],
        )?;
        Ok((new_commit, true, head_chars(&status, 500).to_owned()))
    }

    fn attach_receipt_note(
        &self,
        mirror: &Path,
        notes_ref: &str,
        commit_sha: &str,
        receipt: &Value,
    ) -> Result<()> {
        let payload = serde_json::to_string_pretty(receipt)?;
        let _ = Self::run_git(
            mirror,
            &[
                "-c",
                "user.name=land-bot",
                "-c",
                "user.email=land-bot@local",
                "notes",
                &format!("--ref={notes_ref}"),
                "add",
                "-f",
                "-m",
                &payload,
                commit_sha,
            ],
        )?;
        Ok(())
    }

    fn read_receipt_note(
        &self,
        mirror: &Path,
        notes_ref: &str,
        commit_sha: &str,
    ) -> Result<Option<Value>> {
        let out = Command::new("git")
            .arg("-C")
            .arg(mirror)
            .args(["notes", &format!("--ref={notes_ref}"), "show", commit_sha])
            .output()?;
        if !out.status.success() {
            return Ok(None);
        }
        let val: Value = serde_json::from_slice(&out.stdout)?;
        Ok(Some(val))
    }

    /// 1-RTT atomic push of branch (with lease) + receipt notes.
    /// Falls back to branch-then-notes if the remote rejects atomic notes updates.
    fn push_landed(
        &self,
        mirror: &Path,
        branch: &str,
        expected_base_sha: &str,
        tip_sha: &str,
    ) -> Result<PushOutcome> {
        let lease = format!("--force-with-lease=refs/heads/{branch}:{expected_base_sha}");
        let branch_refspec = format!("{tip_sha}:refs/heads/{branch}");
        let notes_refspec = format!("{RECEIPT_NOTES_REF}:{RECEIPT_NOTES_REF}");

        let atomic = Self::run_git(
            mirror,
            &[
                "push",
                "--atomic",
                "--no-verify",
                &lease,
                "origin",
                &branch_refspec,
                &notes_refspec,
            ],
        );
        match atomic {
            Ok(_) => {
                // Keep local mirror branch ref synced too so local parent sync has zero network RTT.
                let _ = Self::run_git(
                    mirror,
                    &["update-ref", &format!("refs/heads/{branch}"), tip_sha],
                );
                Ok(PushOutcome::Pushed)
            }
            Err(LandError::Git(msg)) => {
                let low = msg.to_ascii_lowercase();
                if is_stale_branch_msg(&low) && !low.contains("land-receipts") {
                    return Ok(PushOutcome::StaleBase(msg));
                }
                // Fallback: push branch first (with lease), then notes best-effort.
                match Self::run_git(
                    mirror,
                    &["push", "--no-verify", &lease, "origin", &branch_refspec],
                ) {
                    Ok(_) => {
                        let _ = Self::run_git(
                            mirror,
                            &["update-ref", &format!("refs/heads/{branch}"), tip_sha],
                        );
                        let _ = Self::run_git(
                            mirror,
                            &["push", "--no-verify", "origin", &notes_refspec],
                        );
                        Ok(PushOutcome::Pushed)
                    }
                    Err(LandError::Git(branch_err)) => {
                        if is_stale_branch_msg(&branch_err.to_ascii_lowercase()) {
                            Ok(PushOutcome::StaleBase(branch_err))
                        } else {
                            Err(LandError::Git(branch_err))
                        }
                    }
                    Err(other) => Err(other),
                }
            }
            Err(other) => Err(other),
        }
    }

    /// Zero-network-RTT parent checkout sync directly from local bare `mirror.git`.
    fn sync_parent_checkout(&self, checkout: &Path, mirror: &Path, branch: &str) -> Result<()> {
        if !checkout.join(".git").exists() {
            return Ok(());
        }
        let Ok(cur_branch) = Self::run_git(checkout, &["rev-parse", "--abbrev-ref", "HEAD"]) else {
            return Ok(());
        };
        if cur_branch != branch {
            return Ok(());
        }
        let Ok(dirty) = Self::run_git(checkout, &["status", "--porcelain"]) else {
            return Ok(());
        };
        if !dirty.is_empty() {
            return Ok(());
        }
        // Fetch locally from mirror.git into origin/<branch> (no GitHub round-trip!).
        let mirror_str = mirror.to_string_lossy().into_owned();
        let refspec = format!("+refs/heads/{branch}:refs/remotes/origin/{branch}");
        if Self::run_git(checkout, &["fetch", "-q", &mirror_str, &refspec]).is_err() {
            return Ok(());
        }
        let target = format!("origin/{branch}");
        if Self::run_git(checkout, &["merge", "--ff-only", "-q", &target]).is_err()
            && let Ok(cherry) = Self::run_git(checkout, &["cherry", &target, "HEAD"])
        {
            let lines: Vec<&str> = cherry
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .collect();
            if !lines.is_empty() && lines.iter().all(|l| l.starts_with("- ")) {
                let _ = Self::run_git(checkout, &["reset", "--hard", "-q", &target]);
            }
        }
        Ok(())
    }

    fn prune_submission_ref(&self, mirror: &Path, source_ref: &str) -> Result<()> {
        if !source_ref.starts_with("refs/land/sub/") {
            return Ok(());
        }
        let _ = Command::new("git")
            .arg("-C")
            .arg(mirror)
            .args(["update-ref", "-d", source_ref])
            .output();
        Ok(())
    }

    fn push_submission_from_repo(
        &self,
        repo_path: &Path,
        mirror_path: &Path,
        rev: &str,
    ) -> Result<(String, String, String)> {
        let commit_sha = Self::run_git(repo_path, &["rev-parse", rev])?;
        let title = Self::run_git(repo_path, &["log", "-1", "--format=%s", &commit_sha])?;
        let sub_ref = format!("refs/land/sub/{commit_sha}");
        let mirror_str = mirror_path.to_string_lossy().into_owned();
        let refspec = format!("{commit_sha}:{sub_ref}");
        Self::run_git(repo_path, &["push", "--no-verify", &mirror_str, &refspec])?;
        Ok((commit_sha, title, sub_ref))
    }

    fn unlanded_parents(
        &self,
        repo_path: &Path,
        branch: &str,
        commit_sha: &str,
    ) -> Result<Vec<String>> {
        // Best effort: offline, the last fetched origin/<branch> still gives the right answer
        // for commits land itself landed.
        let _ = Self::run_git(repo_path, &["fetch", "-q", "origin", branch]);
        let target = format!("refs/remotes/origin/{branch}");
        if Self::run_git(repo_path, &["rev-parse", "--verify", "-q", &target]).is_err()
            || Self::run_git(
                repo_path,
                &["rev-parse", "--verify", "-q", &format!("{commit_sha}^")],
            )
            .is_err()
        {
            return Ok(Vec::new());
        }
        let out = Self::run_git(
            repo_path,
            &[
                "log",
                "--right-only",
                "--cherry-pick",
                "--format=%h %s",
                &format!("{target}...{commit_sha}^"),
            ],
        )?;
        Ok(out.lines().map(str::to_owned).collect())
    }

    fn squash_onto_base(
        &self,
        repo_path: &Path,
        branch: &str,
        rev: &str,
        message: Option<&str>,
    ) -> Result<String> {
        let tip = Self::run_git(
            repo_path,
            &["rev-parse", "--verify", &format!("{rev}^{{commit}}")],
        )?;
        let target = format!("refs/remotes/origin/{branch}");
        let base = Self::run_git(repo_path, &["merge-base", &target, &tip])?;
        let message = match message.map(str::trim).filter(|m| !m.is_empty()) {
            Some(m) => m.to_owned(),
            None => Self::run_git(repo_path, &["log", "-1", "--format=%B", &tip])?,
        };
        let author = Self::run_git(
            repo_path,
            &[
                "log",
                "-1",
                "--date=raw",
                "--format=%an%x00%ae%x00%ad",
                &tip,
            ],
        )?;
        let mut parts = author.split('\0');
        let (name, email, date) = (
            parts.next().unwrap_or_default(),
            parts.next().unwrap_or_default(),
            parts.next().unwrap_or_default(),
        );
        let tree = format!("{tip}^{{tree}}");
        let out = Command::new("git")
            .arg("-C")
            .arg(repo_path)
            .args(["commit-tree", &tree, "-p", &base, "-m", &message])
            .env("GIT_AUTHOR_NAME", name)
            .env("GIT_AUTHOR_EMAIL", email)
            .env("GIT_AUTHOR_DATE", date)
            .output()?;
        if !out.status.success() {
            return Err(LandError::Git(format!(
                "git commit-tree failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
    }

    fn revert_inputs(
        &self,
        repo_path: &Path,
        commit_sha: &str,
        since: f64,
    ) -> Result<RevertInputs> {
        let message = Self::commit_message(repo_path, commit_sha)?;
        let parent = format!("{commit_sha}^");
        if Self::run_git(repo_path, &["rev-parse", "--verify", "-q", &parent]).is_err() {
            return Ok(RevertInputs {
                message,
                ..RevertInputs::default()
            });
        }
        let diff = Self::run_git(
            repo_path,
            &[
                "-c",
                "core.quotePath=false",
                "diff",
                "-U0",
                "--no-renames",
                "--no-color",
                "--no-ext-diff",
                "--src-prefix=a/",
                "--dst-prefix=b/",
                &parent,
                commit_sha,
            ],
        )?;
        let delta = parse_zero_context_diff(&diff);
        if delta.is_empty() {
            return Ok(RevertInputs {
                message,
                delta,
                recent: Vec::new(),
            });
        }
        // Whole seconds are enough for a 24 h window. git reads `@0` as no date, so the floor is 1.
        #[allow(clippy::cast_possible_truncation)]
        let since_arg = format!("--since=@{}", since.max(1.0) as i64);
        // Paths go through stdin (`--stdin`: revisions, then `--`, then pathspecs) so a commit
        // with tens of thousands of files does not hit the argument length limit.
        let mut stdin = format!("{parent}\n--\n");
        for path in delta.keys() {
            stdin.push_str(path);
            stdin.push('\n');
        }
        let log = Self::run_git_stdin(
            repo_path,
            &[
                "--literal-pathspecs",
                "-c",
                "core.quotePath=false",
                "log",
                "--stdin",
                "--no-merges",
                &since_arg,
                "--format=%x01%H %s",
                "-p",
                "-U0",
                "--no-renames",
                "--no-color",
                "--no-ext-diff",
                "--src-prefix=a/",
                "--dst-prefix=b/",
            ],
            stdin,
        )?;
        let recent = log
            .split('\u{1}')
            .filter_map(|chunk| {
                let (head, body) = chunk.split_once('\n').unwrap_or((chunk, ""));
                let (sha, subject) = head.split_once(' ').unwrap_or((head, ""));
                (!sha.trim().is_empty()).then(|| LandedCommit {
                    sha: sha.trim().to_owned(),
                    subject: subject.trim().to_owned(),
                    delta: parse_zero_context_diff(body),
                })
            })
            .collect();
        Ok(RevertInputs {
            message,
            delta,
            recent,
        })
    }

    fn fetch_ref_from_repo(
        &self,
        mirror_path: &Path,
        repo_path: &Path,
        rev: &str,
    ) -> Result<String> {
        let sha = Self::run_git(repo_path, &["rev-parse", &format!("{rev}^{{commit}}")])?;
        let repo_str = repo_path.to_string_lossy().into_owned();
        let refspec = format!("+{sha}:refs/land-deploy/{sha}");
        Self::run_git(mirror_path, &["fetch", "--no-tags", &repo_str, &refspec])?;
        Ok(sha)
    }
}

fn is_stale_branch_msg(low: &str) -> bool {
    low.contains("stale info")
        || low.contains("non-fast-forward")
        || low.contains("fetch first")
        || low.contains("rejected")
}
