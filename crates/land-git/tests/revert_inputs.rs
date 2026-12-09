//! `revert_inputs` against real git: large commits must not fail the submission.

use std::path::Path;
use std::process::Command;

use land_core::ports::GitPort;
use land_core::revert::find_silent_reverts;
use land_git::CliGitAdapter;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn git(dir: &Path, args: &[&str]) -> Result<String, Box<dyn std::error::Error>> {
    let out = Command::new("git").arg("-C").arg(dir).args(args).output()?;
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

#[test]
fn commit_with_50k_paths_and_noprefix_config_is_read() -> TestResult {
    let tmp = tempfile::tempdir()?;
    let repo = tmp.path();
    git(repo, &["init", "-q", "-b", "main"])?;
    git(repo, &["config", "user.name", "T"])?;
    git(repo, &["config", "user.email", "t@local"])?;
    // A user setting that drops the a/ b/ prefixes must not change what land reads.
    git(repo, &["config", "diff.noprefix", "true"])?;
    let before = "a = len(ranges)\nb = count(segments)\nc = 'live'\n";
    let after = "a = raw_count\nb = retained(segments)\nc = 'rebuilt'\nd = 1\n";
    std::fs::create_dir(repo.join("b"))?;
    std::fs::write(repo.join("b/app.py"), before)?;
    git(repo, &["add", "."])?;
    git(repo, &["commit", "-q", "-m", "base"])?;
    std::fs::write(repo.join("b/app.py"), after)?;
    git(repo, &["commit", "-q", "-am", "fix: raw counts"])?;
    let fix = git(repo, &["rev-parse", "HEAD"])?;

    // The stale commit vendors 50k files and puts back the old b/app.py.
    let vendor = repo.join("vendor");
    std::fs::create_dir(&vendor)?;
    for i in 0..50_000 {
        std::fs::write(vendor.join(format!("file-{i:05}.txt")), "x\n")?;
    }
    std::fs::write(repo.join("b/app.py"), before)?;
    git(repo, &["add", "."])?;
    git(repo, &["commit", "-q", "-m", "chore: vendor deps"])?;
    let head = git(repo, &["rev-parse", "HEAD"])?;

    let inputs = CliGitAdapter.revert_inputs(repo, &head, 0.0)?;
    assert_eq!(inputs.delta.len(), 50_001);
    let found = find_silent_reverts(&inputs);
    let shas: Vec<&str> = found.iter().map(|r| r.sha.as_str()).collect();
    assert_eq!(shas, [fix.as_str()]);
    assert_eq!(found[0].files[0].path, "b/app.py");
    Ok(())
}
