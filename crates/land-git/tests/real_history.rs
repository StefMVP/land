//! Silent-revert guard against a real repository history (a production repo, incident of 2026-12-08).
//!
//! Run: `LAND_REVERT_REPO=<path to the checkout> cargo test -p land-git --test real_history -- --ignored --nocapture`
//! (`LAND_REVERT_SWEEP_DAYS` sets the sweep length, default 7).

#![allow(clippy::print_stderr)]

use std::path::{Path, PathBuf};

use land_core::ports::GitPort;
use land_core::revert::{SILENT_REVERT_WINDOW_SECONDS, SilentRevert, find_silent_reverts};
use land_git::CliGitAdapter;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn repo() -> Result<PathBuf, Box<dyn std::error::Error>> {
    Ok(PathBuf::from(std::env::var("LAND_REVERT_REPO")?))
}

fn git(repo: &Path, args: &[&str]) -> Result<String, Box<dyn std::error::Error>> {
    Ok(CliGitAdapter::run_git(repo, args)?)
}

/// Run the guard as land would have at the commit's own time.
fn check(repo: &Path, sha: &str) -> Result<Vec<SilentRevert>, Box<dyn std::error::Error>> {
    let at: f64 = git(repo, &["log", "-1", "--format=%ct", sha])?.parse()?;
    let inputs = CliGitAdapter.revert_inputs(repo, sha, at - SILENT_REVERT_WINDOW_SECONDS)?;
    Ok(find_silent_reverts(&inputs))
}

fn shas(found: &[SilentRevert]) -> Vec<String> {
    found.iter().map(|r| r.sha[..10].to_owned()).collect()
}

#[test]
#[ignore = "needs LAND_REVERT_REPO pointing at the incident checkout"]
fn real_incident_is_rejected_and_named_reverts_pass() -> TestResult {
    let repo = repo()?;
    // Submission 783 (landed as 17165c805b): stale copies of the 03bc4a3ac9 fix files.
    let found = check(&repo, "014c72f3678aa183a82999af174a350e37f1aed3")?;
    assert_eq!(shas(&found), ["03bc4a3ac9"], "{found:#?}");
    let paths: Vec<&str> = found[0].files.iter().map(|f| f.path.as_str()).collect();
    assert!(
        paths.contains(&"vms/edge_vms/central_review_app.py"),
        "{paths:?}"
    );
    // The landed commit has the same diff and is caught the same way.
    assert_eq!(shas(&check(&repo, "17165c805b")?), ["03bc4a3ac9"]);

    // Intended reverts name their target and pass, as submitted and as landed.
    for sha in [
        "aaa7c92a9206bfc38c3a0a9bfade5144e0d92386", // 6881f7ab8e, Reverts: 490cbd3f15
        "6881f7ab8e",
        "6c42dae890931f06d24d899cdaee428a45815f97", // bcf92ce868, This reverts commit b4819b300e
        "bcf92ce868",
        // The hand restore undoes 17165c805b's stale part and names it in its body.
        "b2eb3de761a8bdfbb358f41607a7a3c7316d111d",
        "62844ec7be",
    ] {
        let found = check(&repo, sha)?;
        assert!(found.is_empty(), "{sha}: {found:#?}");
    }
    Ok(())
}

#[test]
#[ignore = "needs LAND_REVERT_REPO pointing at the incident checkout"]
fn sweep_main_history() -> TestResult {
    let repo = repo()?;
    let days: u32 = std::env::var("LAND_REVERT_SWEEP_DAYS")
        .ok()
        .and_then(|d| d.parse().ok())
        .unwrap_or(7);
    let since = format!("--since={days}.days.ago");
    let log = git(
        &repo,
        &[
            "log",
            "--first-parent",
            "--no-merges",
            "--format=%H %s",
            &since,
            "origin/main",
        ],
    )?;
    let mut flagged = 0;
    let total = log.lines().count();
    for line in log.lines() {
        let (sha, subject) = line.split_once(' ').unwrap_or((line, ""));
        let found = check(&repo, sha)?;
        if found.is_empty() {
            continue;
        }
        flagged += 1;
        eprintln!("FLAG {} {subject}", &sha[..10]);
        for r in &found {
            eprintln!("  reverts {} {}", &r.sha[..10], r.subject);
            for f in &r.files {
                eprintln!("    {} {:?}", f.path, f.counts);
            }
        }
    }
    eprintln!("swept {total} commits, flagged {flagged}");
    Ok(())
}
