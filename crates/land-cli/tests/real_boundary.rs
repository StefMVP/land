//! Real-boundary integration tests spawning the compiled `land` binary against real git repos,
//! real SQLite WAL queues, real `ssh-keygen` Ed25519 receipts, real `landd` Unix sockets, and real `flock`.
#![allow(clippy::panic, clippy::bool_assert_comparison, clippy::too_many_lines)]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

fn land_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_land"))
}

fn run_git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .output()
        .unwrap_or_else(|e| panic!("git {args:?} failed to spawn: {e}"));
    assert!(
        out.status.success(),
        "git {args:?} failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

/// A `land` command that never touches the developer's landd. A missing registry file
/// means "no daemon here", so `init` and `submit` stay local. Tests that need a registry
/// pass `--registry` or override `LAND_REGISTRY`.
fn land_cmd() -> Command {
    let isolated = std::env::temp_dir().join(format!("land-test-{}", std::process::id()));
    let mut cmd = Command::new(land_bin());
    cmd.env("LAND_REGISTRY", isolated.join("repos.toml"))
        .env("LAND_SOCKET", isolated.join("landd.sock"));
    cmd
}

fn run_land(args: &[&str], env: &[(&str, &str)]) -> (i32, String, String) {
    let mut cmd = land_cmd();
    cmd.args(args).env("LAND_DISABLE_NOTIFY", "1");
    for (k, v) in env {
        cmd.env(k, v);
    }
    let out = cmd
        .output()
        .unwrap_or_else(|e| panic!("land {args:?} failed to spawn: {e}"));
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn setup_git_pair(root: &Path, name: &str) -> (PathBuf, PathBuf) {
    let origin = root.join(format!("{name}-origin.git"));
    let wt = root.join(name);
    std::fs::create_dir_all(&origin).ok();
    run_git(&origin, &["init", "--bare", "-b", "main"]);
    let status = Command::new("git")
        .args(["clone"])
        .arg(&origin)
        .arg(&wt)
        .output()
        .is_ok_and(|o| o.status.success());
    assert!(status, "clone failed");
    run_git(&wt, &["config", "user.name", "Test Bot"]);
    run_git(&wt, &["config", "user.email", "test@local"]);
    std::fs::write(wt.join("README.md"), "init\n").ok();
    run_git(&wt, &["add", "README.md"]);
    run_git(&wt, &["commit", "-m", "initial commit"]);
    run_git(&wt, &["push", "-u", "origin", "main"]);
    (origin, wt)
}

fn make_commit(wt: &Path, file: &str, content: &str, msg: &str) -> String {
    std::fs::write(wt.join(file), content).ok();
    run_git(wt, &["add", file]);
    run_git(wt, &["commit", "-m", msg]);
    run_git(wt, &["rev-parse", "HEAD"])
}

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn full_init_idempotency_submit_bisect_receipt_and_ref_pruning() {
    let tmp = tempfile::tempdir()
        .ok()
        .unwrap_or_else(|| std::process::abort());
    let (_origin, wt) = setup_git_pair(tmp.path(), "app");
    let wt_s = wt.to_string_lossy().into_owned();
    let verify = "test ! -f BAD_COMMIT";

    // Pass 1: zero-arg auto-detect init with custom verify_cmd
    let (rc1, out1, err1) = run_land(
        &[
            "init",
            "--repo",
            &wt_s,
            "--verify-cmd",
            verify,
            "--no-gate-init",
        ],
        &[],
    );
    assert_eq!(rc1, 0, "init pass 1 failed: {out1}\n{err1}");
    let v1: Value = serde_json::from_str(&out1).unwrap_or_default();
    assert_eq!(v1["ok"], true);
    assert_eq!(v1["changed"], true);

    // Pass 2: strict idempotency
    let (rc2, out2, _) = run_land(&["init", "--repo", &wt_s, "--no-gate-init"], &[]);
    assert_eq!(rc2, 0);
    let v2: Value = serde_json::from_str(&out2).unwrap_or_default();
    assert_eq!(v2["changed"], false, "expected idempotent 2nd run: {v2}");
    assert_eq!(v2["actions"], serde_json::json!([]));
    assert_eq!(v2["verify_cmd"], verify);

    let state_dir = wt.join(".land");
    let sd_s = state_dir.to_string_lossy().into_owned();

    // Commit the .gitignore added by land init so main checkout is clean for local-mirror auto-sync
    run_git(&wt, &["add", ".gitignore"]);
    run_git(&wt, &["commit", "-m", "ignore .land"]);
    run_git(&wt, &["push", "origin", "main"]);

    // Commit 1 (good), Commit 2 (bad), Commit 3 (good) on separate branches from main
    let base = run_git(&wt, &["rev-parse", "HEAD"]);
    run_git(&wt, &["checkout", "-b", "b1", &base]);
    make_commit(&wt, "good1.txt", "ok1\n", "good 1");
    let (s1, o1, _) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "submit",
            "--repo",
            &wt_s,
            "--ref",
            "HEAD",
        ],
        &[],
    );
    assert_eq!(s1, 0, "submit 1 failed: {o1}");

    run_git(&wt, &["checkout", "-b", "b2", &base]);
    make_commit(&wt, "BAD_COMMIT", "boom\n", "bad 2");
    let (s2, o2, _) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "submit",
            "--repo",
            &wt_s,
            "--ref",
            "HEAD",
        ],
        &[],
    );
    assert_eq!(s2, 0, "submit 2 failed: {o2}");

    run_git(&wt, &["checkout", "-b", "b3", &base]);
    make_commit(&wt, "good3.txt", "ok3\n", "good 3");
    let (s3, o3, _) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "submit",
            "--repo",
            &wt_s,
            "--ref",
            "HEAD",
        ],
        &[],
    );
    assert_eq!(s3, 0, "submit 3 failed: {o3}");

    // Return checkout to clean main so local parent sync runs
    run_git(&wt, &["checkout", "main"]);

    // Drain -> batch of 3 fails -> bisects -> lands 1 & 3, rejects 2
    let (rc_run, out_run, err_run) = run_land(&["--state-dir", &sd_s, "run"], &[]);
    assert_eq!(rc_run, 0, "run failed: {out_run}\n{err_run}");
    let run_v: Value = serde_json::from_str(&out_run).unwrap_or_default();
    assert_eq!(run_v["metrics"]["landed_commits"], 2);
    assert_eq!(run_v["metrics"]["submissions"]["rejected"], 1);

    // Local parent checkout synced directly from local mirror
    assert!(wt.join("good1.txt").is_file());
    assert!(wt.join("good3.txt").is_file());
    assert!(!wt.join("BAD_COMMIT").exists());

    // Ed25519 receipt note verified cleanly
    let tip = run_git(&wt, &["rev-parse", "HEAD"]);
    let (rc_vr, out_vr, _) = run_land(&["--state-dir", &sd_s, "verify-receipt", &tip], &[]);
    assert_eq!(rc_vr, 0, "verify-receipt failed: {out_vr}");
    let vr: Value = serde_json::from_str(&out_vr).unwrap_or_default();
    assert_eq!(vr["ok"], true);

    // Zero stale refs/land/sub/* leaked in mirror.git
    let mirror = state_dir.join("mirror.git");
    let refs = run_git(
        &mirror,
        &["for-each-ref", "--format=%(refname)", "refs/land/"],
    );
    assert!(refs.is_empty(), "expected 0 leaked refs, found:\n{refs}");
}

#[test]
fn cancel_promote_and_fleet_watch_status_json_contract() {
    let tmp = tempfile::tempdir()
        .ok()
        .unwrap_or_else(|| std::process::abort());
    let (_origin, wt) = setup_git_pair(tmp.path(), "ops");
    let wt_s = wt.to_string_lossy().into_owned();
    let (rc, _, _) = run_land(&["init", "--repo", &wt_s, "--no-gate-init"], &[]);
    assert_eq!(rc, 0);
    let sd_s = wt.join(".land").to_string_lossy().into_owned();

    let base = run_git(&wt, &["rev-parse", "HEAD"]);
    run_git(&wt, &["checkout", "-b", "c1", &base]);
    make_commit(&wt, "a.txt", "a\n", "commit a");
    let (_, o1, _) = run_land(&["--state-dir", &sd_s, "submit", "--repo", &wt_s], &[]);
    let id1 = serde_json::from_str::<Value>(&o1).unwrap_or_default()["submission_id"]
        .as_i64()
        .unwrap_or(0);

    run_git(&wt, &["checkout", "-b", "c2", &base]);
    make_commit(&wt, "b.txt", "b\n", "commit b");
    let (_, o2, _) = run_land(&["--state-dir", &sd_s, "submit", "--repo", &wt_s], &[]);
    let id2 = serde_json::from_str::<Value>(&o2).unwrap_or_default()["submission_id"]
        .as_i64()
        .unwrap_or(0);

    // Promote id2 to hotfix
    let (rc_p, out_p, _) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "promote",
            &id2.to_string(),
            "hotfix",
            "--reason",
            "urgent production fix",
        ],
        &[],
    );
    assert_eq!(rc_p, 0, "promote failed: {out_p}");
    let pv: Value = serde_json::from_str(&out_p).unwrap_or_default();
    assert_eq!(pv["priority"], 200);

    // Cancel id1 and verify status + pruned ref
    let (rc_c, out_c, _) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "cancel",
            &id1.to_string(),
            "--reason",
            "superseded",
        ],
        &[],
    );
    assert_eq!(rc_c, 0, "cancel failed: {out_c}");

    // Exact `fleet watch --kind land` wire contract: `land status <id> --json`
    let (rc_st, out_st, _) = run_land(
        &["--state-dir", &sd_s, "status", &id1.to_string(), "--json"],
        &[],
    );
    assert_eq!(rc_st, 0);
    let st: Value = serde_json::from_str(&out_st).unwrap_or_default();
    assert_eq!(st["status"], "cancelled");
}

#[test]
fn multi_repo_landd_instant_wake_top_doctor_and_exclusive_lock() {
    let tmp = tempfile::tempdir()
        .ok()
        .unwrap_or_else(|| std::process::abort());
    let (_o1, wt1) = setup_git_pair(tmp.path(), "repo1");
    let (_o2, wt2) = setup_git_pair(tmp.path(), "repo2");
    let reg = tmp.path().join("repos.toml");
    let sock = tmp.path().join("landd.sock");
    let reg_s = reg.to_string_lossy().into_owned();
    let sock_s = sock.to_string_lossy().into_owned();

    for wt in [&wt1, &wt2] {
        let wt_s = wt.to_string_lossy().into_owned();
        let (rc, out, err) = run_land(
            &[
                "init",
                "--repo",
                &wt_s,
                "--no-gate-init",
                "--register",
                "--batch-coalesce-seconds",
                "0",
                "--registry",
                &reg_s,
                "--socket",
                &sock_s,
            ],
            &[],
        );
        assert_eq!(rc, 0, "init failed: {out}\n{err}");
    }

    // Spawn real multi-repo `land daemon`
    let child = land_cmd()
        .args(["daemon", "--registry", &reg_s, "--socket", &sock_s])
        .env("LAND_DISABLE_NOTIFY", "1")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|e| panic!("failed to spawn land daemon: {e}"));
    let _guard = ChildGuard(child);

    // Wait up to 3s for socket readiness
    let start = Instant::now();
    while !sock.exists() && start.elapsed() < Duration::from_secs(3) {
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(sock.exists(), "landd socket never appeared");

    // Submit a commit to repo1 and verify instant Unix-socket wake lands it quickly
    let base = run_git(&wt1, &["rev-parse", "HEAD"]);
    run_git(&wt1, &["checkout", "-b", "feat", &base]);
    make_commit(&wt1, "fast.txt", "wake\n", "instant wake test");
    run_git(&wt1, &["checkout", "main"]);

    let wt1_s = wt1.to_string_lossy().into_owned();
    let sd1_s = wt1.join(".land").to_string_lossy().into_owned();
    let t0 = Instant::now();
    let (rc_sub, out_sub, err_sub) = run_land(
        &[
            "--state-dir",
            &sd1_s,
            "submit",
            "--repo",
            &wt1_s,
            "--ref",
            "feat",
            "--wait",
            "--poll-seconds",
            "0.1",
            "--timeout",
            "15",
        ],
        &[("LAND_SOCKET", &sock_s)],
    );
    assert_eq!(rc_sub, 0, "submit --wait failed: {out_sub}\n{err_sub}");
    assert!(
        t0.elapsed() < Duration::from_secs(5),
        "expected instant wake landing, took {:?}",
        t0.elapsed()
    );

    // `land doctor` reports online daemon, 2 locked repos, 0 findings
    let (rc_doc, out_doc, _) =
        run_land(&["doctor", "--registry", &reg_s, "--socket", &sock_s], &[]);
    assert_eq!(rc_doc, 0, "doctor reported findings:\n{out_doc}");
    let doc: Value = serde_json::from_str(&out_doc).unwrap_or_default();
    assert_eq!(doc["daemon_online"], true);
    assert_eq!(doc["repos"].as_array().map_or(0, Vec::len), 2);
    assert_eq!(doc["total_findings"], 0);

    // Exclusive flock prevents a second daemon from acquiring repo1
    let (rc_dup, _, _) = run_land(&["--state-dir", &sd1_s, "run", "--daemon"], &[]);
    assert_ne!(rc_dup, 0, "second daemon should fail on exclusive flock");
}

#[test]
fn deploy_crash_recovery_and_zero_build_rollback() {
    let tmp = tempfile::tempdir()
        .ok()
        .unwrap_or_else(|| std::process::abort());
    let (_origin, wt) = setup_git_pair(tmp.path(), "svc");
    let wt_s = wt.to_string_lossy().into_owned();
    let (rc, _, _) = run_land(&["init", "--repo", &wt_s, "--no-gate-init"], &[]);
    assert_eq!(rc, 0);
    let sd = wt.join(".land");
    let sd_s = sd.to_string_lossy().into_owned();

    // Seed a zombie `running` deploy row directly in SQLite (daemon crash reproduction)
    let db = land_core::store::QueueDb::open(&sd.join("queue.db"))
        .unwrap_or_else(|e| panic!("open db: {e}"));
    let _ = db.create_deploy("deadbeef", "staging", None, 1000.0);
    drop(db);

    let sha1 = run_git(&wt, &["rev-parse", "HEAD"]);
    let sha2 = make_commit(&wt, "v2.txt", "v2\n", "release v2");
    run_git(&wt, &["push", "origin", "main"]);
    run_git(
        &sd.join("mirror.git"),
        &["fetch", "origin", "+refs/heads/main:refs/heads/main"],
    );

    let build_cmd =
        r#"printf 'DEPLOY_MANIFEST={"sha":"%s","digest":"sha256:%s"}\n' "{sha}" "{sha}""#;
    let release_cmd = r#"printf 'STAGING_RELEASE={"passing":true,"commit_sha":"%s"}\n' "{sha}""#;

    // Deploy sha1 (also recovers zombie row)
    let (rc1, out1, err1) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "deploy",
            "--env",
            "staging",
            "--sha",
            &sha1,
            "--build-cmd",
            build_cmd,
            "--release-cmd",
            release_cmd,
        ],
        &[],
    );
    assert_eq!(rc1, 0, "deploy 1 failed: {out1}\n{err1}");

    // Verify zombie row was recovered to `interrupted`
    let db2 = land_core::store::QueueDb::open(&sd.join("queue.db"))
        .unwrap_or_else(|e| panic!("open db: {e}"));
    assert_eq!(db2.count_running_deploys().unwrap_or(99), 0);
    drop(db2);

    // Deploy sha2
    let (rc2, out2, _) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "deploy",
            "--env",
            "staging",
            "--sha",
            &sha2,
            "--build-cmd",
            build_cmd,
            "--release-cmd",
            release_cmd,
        ],
        &[],
    );
    assert_eq!(rc2, 0, "deploy 2 failed: {out2}");

    // Zero-build rollback must restore sha1!
    let (rc_rb, out_rb, err_rb) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "rollback",
            "--env",
            "staging",
            "--release-cmd",
            release_cmd,
        ],
        &[],
    );
    assert_eq!(rc_rb, 0, "rollback failed: {out_rb}\n{err_rb}");
    let rb: Value = serde_json::from_str(&out_rb).unwrap_or_default();
    assert_eq!(rb["outcome"], "rolled_back");
    assert_eq!(rb["commit_sha"], sha1);
}

#[test]
fn standalone_works_with_zero_fleet_or_hc_on_path() {
    let tmp = tempfile::tempdir()
        .ok()
        .unwrap_or_else(|| std::process::abort());
    let (_origin, wt) = setup_git_pair(tmp.path(), "standalone");
    let wt_s = wt.to_string_lossy().into_owned();
    let minimal_path = "/usr/bin:/bin";

    let (rc_init, out_init, err_init) = run_land(
        &["init", "--repo", &wt_s, "--verify-adapter", "fleet"],
        &[("PATH", minimal_path)],
    );
    assert_eq!(rc_init, 0, "standalone init failed: {out_init}\n{err_init}");

    make_commit(&wt, "solo.txt", "solo\n", "solo commit");
    let sd_s = wt.join(".land").to_string_lossy().into_owned();
    let (rc_sub, _, _) = run_land(
        &["--state-dir", &sd_s, "submit", "--repo", &wt_s],
        &[("PATH", minimal_path)],
    );
    assert_eq!(rc_sub, 0);

    // Even with verify_adapter=fleet, gracefully falls back to local shell when fleet is absent
    let (rc_run, out_run, err_run) =
        run_land(&["--state-dir", &sd_s, "run"], &[("PATH", minimal_path)]);
    assert_eq!(
        rc_run, 0,
        "standalone fallback run failed: {out_run}\n{err_run}"
    );
    let rv: Value = serde_json::from_str(&out_run).unwrap_or_default();
    assert_eq!(rv["metrics"]["landed_commits"], 1);
}

#[test]
fn btrfs_snapshot_and_standard_ephemeral_worktree_lifecycle() {
    let tmp = tempfile::tempdir()
        .ok()
        .unwrap_or_else(|| std::process::abort());
    let (_origin, wt) = setup_git_pair(tmp.path(), "wt-bench");
    let wt_s = wt.to_string_lossy().into_owned();
    let (rc, _, _) = run_land(&["init", "--repo", &wt_s, "--no-gate-init"], &[]);
    assert_eq!(rc, 0);

    // Confirm `land init` preserves existing `land_ed25519` keypair across re-runs.
    let (re_rc, re_out, _) = run_land(&["init", "--repo", &wt_s, "--no-gate-init"], &[]);
    assert_eq!(re_rc, 0);
    let re_v: Value = serde_json::from_str(&re_out).unwrap_or_default();
    assert!(
        re_v["pub_key"]
            .as_str()
            .unwrap_or("")
            .ends_with("land_ed25519.pub"),
        "expected land_ed25519 key preservation: {re_v}"
    );

    // Exercise EphemeralWorktree on tmpfs (standard fallback).
    let mirror = wt.join(".land/mirror.git");
    let head = run_git(&mirror, &["rev-parse", "refs/heads/main"]);
    let guard = land_git::worktree::EphemeralWorktree::create(&mirror, &head, "land-test-")
        .unwrap_or_else(|e| panic!("ephemeral worktree failed: {e}"));
    let wt_path = guard.path().to_path_buf();
    assert!(wt_path.join("README.md").is_file());
    drop(guard);
    assert!(
        !wt_path.exists(),
        "ephemeral worktree should clean up on drop"
    );

    // Also exercise real Btrfs O(1) snapshot path inside target/ (which lives on Btrfs when workspace is Btrfs).
    let target_tmp = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .map(|r| r.join("target"))
        .and_then(|t| {
            tempfile::Builder::new()
                .prefix("btrfs-wt-")
                .tempdir_in(t)
                .ok()
        });
    if let Some(btmp) = target_tmp {
        let (_bo, bwt) = setup_git_pair(btmp.path(), "btrfs-repo");
        let bwt_s = bwt.to_string_lossy().into_owned();
        assert_eq!(
            run_land(&["init", "--repo", &bwt_s, "--no-gate-init"], &[]).0,
            0
        );
        let bmirror = bwt.join(".land/mirror.git");
        let bhead = run_git(&bmirror, &["rev-parse", "refs/heads/main"]);
        let g1 = land_git::worktree::EphemeralWorktree::create(&bmirror, &bhead, "land-btrfs-")
            .unwrap_or_else(|e| panic!("btrfs ephemeral worktree failed: {e}"));
        let p1 = g1.path().to_path_buf();
        assert!(p1.join("README.md").is_file());
        drop(g1);
        assert!(
            !p1.exists(),
            "btrfs ephemeral worktree should clean up on drop"
        );
    }
}

#[test]
fn repo_guard_pre_push_gate_blocks_secret_and_lands_clean_commit() {
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".to_owned());
    let local_bin = PathBuf::from(&home).join(".local/bin");
    if !local_bin.join("repo-guard").is_file() {
        return;
    }
    let tmp = tempfile::tempdir()
        .ok()
        .unwrap_or_else(|| std::process::abort());
    let (_origin, wt) = setup_git_pair(tmp.path(), "guarded");
    let wt_s = wt.to_string_lossy().into_owned();
    let path_with_rg = format!(
        "{}:{}",
        local_bin.display(),
        std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".to_owned())
    );

    // 1. `land init` enables repo-guard idempotently (with safe private profile by default)
    let (rc1, out1, err1) = run_land(
        &[
            "init",
            "--repo",
            &wt_s,
            "--no-gate-init",
            "--verify-cmd",
            "true",
        ],
        &[("PATH", &path_with_rg)],
    );
    assert_eq!(rc1, 0, "init failed: {out1}\n{err1}");
    let v1: Value = serde_json::from_str(&out1).unwrap_or_default();
    assert!(
        v1["actions"]
            .as_array()
            .is_some_and(|a| a.iter().any(|x| x == "enabled_repo_guard")),
        "expected enabled_repo_guard action: {v1}"
    );

    // Second run must be strictly idempotent
    let (rc2, out2, _) = run_land(
        &["init", "--repo", &wt_s, "--no-gate-init"],
        &[("PATH", &path_with_rg)],
    );
    assert_eq!(rc2, 0);
    let v2: Value = serde_json::from_str(&out2).unwrap_or_default();
    assert_eq!(v2["changed"], false, "expected idempotent 2nd run: {v2}");

    // Commit .gitignore so main is clean
    run_git(&wt, &["add", ".gitignore"]);
    run_git(&wt, &["commit", "--no-verify", "-m", "ignore .land"]);
    run_git(&wt, &["push", "--no-verify", "origin", "main"]);
    let base = run_git(&wt, &["rev-parse", "HEAD"]);
    let sd_s = wt.join(".land").to_string_lossy().into_owned();

    // 2. Submit a commit containing a synthetic GitHub PAT (assembled at runtime so source stays clean)
    run_git(&wt, &["checkout", "-b", "leak", &base]);
    let synthetic_pat = format!("{}{}", "ghp_", "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6Q7r8");
    std::fs::write(wt.join("leak.txt"), format!("token={synthetic_pat}\n")).ok();
    run_git(&wt, &["add", "leak.txt"]);
    run_git(&wt, &["commit", "--no-verify", "-m", "accidental secret"]);
    run_git(&wt, &["checkout", "main"]);
    let (s_leak, o_leak, _) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "submit",
            "--repo",
            &wt_s,
            "--ref",
            "leak",
        ],
        &[("PATH", &path_with_rg)],
    );
    assert_eq!(s_leak, 0, "submit leak failed: {o_leak}");
    let leak_id = serde_json::from_str::<Value>(&o_leak).unwrap_or_default()["submission_id"]
        .as_i64()
        .unwrap_or(0);

    // 3. Submit a clean commit in the same batch -> bisect must reject secret and land clean!
    run_git(&wt, &["checkout", "-b", "clean", &base]);
    make_commit(&wt, "ok.txt", "clean\n", "clean change");
    run_git(&wt, &["checkout", "main"]);
    let (s_ok, o_ok, _) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "submit",
            "--repo",
            &wt_s,
            "--ref",
            "clean",
        ],
        &[("PATH", &path_with_rg)],
    );
    assert_eq!(s_ok, 0, "submit clean failed: {o_ok}");

    let (rc_run, out_run, err_run) =
        run_land(&["--state-dir", &sd_s, "run"], &[("PATH", &path_with_rg)]);
    assert_eq!(rc_run, 0, "run failed: {out_run}\n{err_run}");
    let rv: Value = serde_json::from_str(&out_run).unwrap_or_default();
    assert_eq!(rv["metrics"]["landed_commits"], 1);
    assert_eq!(rv["metrics"]["submissions"]["rejected"], 1);

    let (_, st_out, _) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "status",
            &leak_id.to_string(),
            "--json",
        ],
        &[],
    );
    let st: Value = serde_json::from_str(&st_out).unwrap_or_default();
    assert_eq!(st["status"], "rejected");
    assert!(
        st["reason"]
            .as_str()
            .unwrap_or("")
            .contains("repo-guard pre-push failed"),
        "expected repo-guard error in rejection reason: {st}"
    );
}

#[test]
fn worktree_auto_discovers_state_dir_and_repo_flag_works_consistently() {
    let tmp = tempfile::tempdir()
        .ok()
        .unwrap_or_else(|| std::process::abort());
    let (_origin, main_repo) = setup_git_pair(tmp.path(), "ergo");
    let main_s = main_repo.to_string_lossy().into_owned();

    let (rc_init, out_init, err_init) =
        run_land(&["init", "--repo", &main_s, "--no-gate-init"], &[]);
    assert_eq!(rc_init, 0, "init failed: {out_init}\n{err_init}");

    // Create a linked git worktree OUTSIDE main_repo so only git-common-dir can find main_repo/.land
    let linked_wt = tmp.path().join("linked-wt");
    let linked_s = linked_wt.to_string_lossy().into_owned();
    run_git(
        &main_repo,
        &["worktree", "add", "-b", "wt-branch", &linked_s],
    );
    let linked_sub = linked_wt.join("nested/sub");
    std::fs::create_dir_all(&linked_sub).ok();

    let expected_state = main_repo
        .join(".land")
        .canonicalize()
        .unwrap_or_else(|_| main_repo.join(".land"));

    // 1. Direct API proof: linked worktree and its nested subdir resolve main_repo/.land
    assert_eq!(
        land_core::registry::resolve_state_dir_for_repo(Path::new(".land"), Some(&linked_wt)),
        expected_state
    );
    assert_eq!(
        land_core::registry::resolve_state_dir_for_repo(Path::new(".land"), Some(&linked_sub)),
        expected_state
    );

    // 2. Explicit --state-dir <CUSTOM> is strictly honored even when --repo points at a worktree
    let custom_sd = tmp.path().join("custom-state");
    assert_eq!(
        land_core::registry::resolve_state_dir_for_repo(&custom_sd, Some(&linked_wt)),
        custom_sd
    );

    // 3. Running `land` from inside linked_wt without --state-dir or --repo works seamlessly
    make_commit(&linked_wt, "wt.txt", "from worktree\n", "worktree commit");
    let sub_out = land_cmd()
        .current_dir(&linked_sub)
        .args(["submit"])
        .env("LAND_DISABLE_NOTIFY", "1")
        .output()
        .unwrap_or_else(|e| panic!("submit from worktree subdir failed: {e}"));
    assert!(
        sub_out.status.success(),
        "submit from linked worktree subdir failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&sub_out.stdout),
        String::from_utf8_lossy(&sub_out.stderr)
    );
    let sub_v: Value = serde_json::from_slice(&sub_out.stdout).unwrap_or_default();
    let sub_id = sub_v["submission_id"].as_i64().unwrap_or(0);
    assert!(sub_id > 0, "expected valid submission_id: {sub_v}");

    // 4. Running from an unrelated directory with `--repo <linked_wt>` (no `--state-dir`)
    let run_from_tmp = |args: &[&str]| -> (i32, String, String) {
        let out = land_cmd()
            .current_dir(tmp.path())
            .args(args)
            .env("LAND_DISABLE_NOTIFY", "1")
            .output()
            .unwrap_or_else(|e| panic!("land {args:?} failed to spawn: {e}"));
        (
            out.status.code().unwrap_or(-1),
            String::from_utf8_lossy(&out.stdout).into_owned(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    };

    let (rc_st, out_st, err_st) = run_from_tmp(&["status", "--repo", &linked_s]);
    assert_eq!(rc_st, 0, "status --repo failed: {out_st}\n{err_st}");
    let st_v: Value = serde_json::from_str(&out_st).unwrap_or_default();
    assert_eq!(st_v["recent"].as_array().map_or(0, Vec::len), 1);

    let (rc_met, out_met, err_met) = run_from_tmp(&["metrics", "--repo", &linked_s]);
    assert_eq!(rc_met, 0, "metrics --repo failed: {out_met}\n{err_met}");
    let met_v: Value = serde_json::from_str(&out_met).unwrap_or_default();
    assert_eq!(met_v["submissions"]["queued"], 1);

    let (rc_dep, out_dep, err_dep) = run_from_tmp(&["deploys", "--repo", &linked_s]);
    assert_eq!(rc_dep, 0, "deploys --repo failed: {out_dep}\n{err_dep}");
    let dep_v: Value = serde_json::from_str(&out_dep).unwrap_or_default();
    assert!(dep_v.is_array());

    let id_s = sub_id.to_string();
    let (rc_can, out_can, err_can) = run_from_tmp(&[
        "cancel",
        &id_s,
        "--repo",
        &linked_s,
        "--reason",
        "ergonomics test",
    ]);
    assert_eq!(rc_can, 0, "cancel --repo failed: {out_can}\n{err_can}");
    let can_v: Value = serde_json::from_str(&out_can).unwrap_or_default();
    assert_eq!(can_v["status"], "cancelled");

    // `land wait --help` documents --repo and `land wait <id> --repo <wt>` resolves it
    let (rc_wh, out_wh, _) = run_from_tmp(&["wait", "--help"]);
    assert_eq!(rc_wh, 0);
    assert!(
        out_wh.contains("--repo"),
        "expected --repo in `land wait --help`:\n{out_wh}"
    );
    let (rc_w, out_w, err_w) = run_from_tmp(&[
        "wait",
        &id_s,
        "--repo",
        &linked_s,
        "--timeout",
        "5",
        "--poll-seconds",
        "0.05",
    ]);
    // Cancelled submission is terminal non-landed -> exit code 1 with status=cancelled
    assert_eq!(rc_w, 1, "wait --repo unexpected rc: {out_w}\n{err_w}");
    let w_v: Value = serde_json::from_str(&out_w).unwrap_or_default();
    assert_eq!(w_v["status"], "cancelled");
}

#[test]
fn deploy_failure_first_summary_and_deterministic_env_circuit_breaker() {
    // 1. Verify 10 KB log with mise ERROR at line 3 and Docker push noise at end preserves mise ERROR first
    let mut big_log = String::from(
        "[deploy] starting parallel image builds\n\
         [ui] running bun run build\n\
         mise ERROR Config files in /tmp/deploy-wt/mise.toml are not trusted.\n",
    );
    for i in 0..160 {
        use std::fmt::Write as _;
        let _ = writeln!(
            big_log,
            "#14 pushing layers 0.{i:03}s sha256:abcdef0123456789abcdef0123456789abcdef0123456789"
        );
    }
    assert!(big_log.len() > 10_000, "expected >10 KB log");
    let summary = land_core::signal::format_deploy_failure_summary(&big_log, 4000);
    assert!(summary.chars().count() <= 4000);
    assert!(
        summary.starts_with("mise ERROR Config files in /tmp/deploy-wt/mise.toml are not trusted."),
        "expected mise ERROR preserved at top of summary:\n{}",
        &summary[..summary.len().min(300)]
    );
    assert!(
        summary.contains("#14 pushing layers"),
        "expected tail preserved after signal header"
    );
    assert!(land_core::signal::is_deterministic_env_error(&summary));
    assert!(land_core::signal::is_deterministic_env_error(
        "sh: 1: bun: command not found"
    ));
    assert!(land_core::signal::is_deterministic_env_error(
        "bash: .land/build-images-local.sh: No such file or directory"
    ));
    assert!(!land_core::signal::is_deterministic_env_error(
        "error[E0308]: mismatched types\ntest result: FAILED."
    ));

    // 2. Real-boundary deploy circuit-breaker: deterministic env error stops retries at 1 instead of max_failures=3
    let tmp = tempfile::tempdir()
        .ok()
        .unwrap_or_else(|| std::process::abort());
    let (_origin, wt) = setup_git_pair(tmp.path(), "deploy-cb");
    let wt_s = wt.to_string_lossy().into_owned();
    let (rc_init, out_init, err_init) = run_land(&["init", "--repo", &wt_s, "--no-gate-init"], &[]);
    assert_eq!(rc_init, 0, "init failed: {out_init}\n{err_init}");

    // Land one commit so latest_landed_sha() is populated
    run_git(&wt, &["add", ".gitignore"]);
    run_git(&wt, &["commit", "-m", "ignore .land"]);
    run_git(&wt, &["push", "origin", "main"]);
    let base = run_git(&wt, &["rev-parse", "HEAD"]);
    run_git(&wt, &["checkout", "-b", "dep1", &base]);
    make_commit(&wt, "svc.txt", "v1\n", "deployable commit");
    run_git(&wt, &["checkout", "main"]);

    let (rc_sub, _, _) = run_land(&["submit", "--repo", &wt_s, "--ref", "dep1"], &[]);
    assert_eq!(rc_sub, 0);
    let sd_s = wt.join(".land").to_string_lossy().into_owned();
    let (rc_run, _, _) = run_land(&["--state-dir", &sd_s, "run"], &[]);
    assert_eq!(rc_run, 0);

    // Build script that prints mise ERROR at line 3 + >10 KB Docker push noise and exits 1
    let bad_script = tmp.path().join("fail-mise.sh");
    let counter_file = tmp.path().join("invocations.log");
    std::fs::write(
        &bad_script,
        format!(
            "#!/bin/sh\n\
             echo run >> '{}'\n\
             echo '[deploy] starting'\n\
             echo '[ui] building'\n\
             echo 'mise ERROR Config files in /tmp/deploy-wt/mise.toml are not trusted.' >&2\n\
             i=0; while [ $i -lt 160 ]; do echo \"#14 pushing layers sha256:0123456789abcdef0123456789abcdef0123456789abcdef $i\"; i=$((i+1)); done\n\
             exit 1\n",
            counter_file.display()
        ),
    )
    .ok();
    let build_cmd = format!("sh '{}'", bad_script.display());

    // First deploy attempt: fails once and marks deterministic_env_error=true
    let (rc_d1, out_d1, err_d1) = run_land(
        &[
            "deploy",
            "--repo",
            &wt_s,
            "--env",
            "staging",
            "--max-failures",
            "3",
            "--build-cmd",
            &build_cmd,
        ],
        &[],
    );
    assert_eq!(rc_d1, 1, "expected build_failed: {out_d1}\n{err_d1}");
    let d1: Value = serde_json::from_str(&out_d1).unwrap_or_default();
    assert_eq!(d1["outcome"], "build_failed");
    assert_eq!(d1["deterministic_env_error"], true);

    // Second deploy attempt on the same SHA with max_failures=3 must trip circuit-breaker -> idle!
    let (rc_d2, out_d2, err_d2) = run_land(
        &[
            "deploy",
            "--repo",
            &wt_s,
            "--env",
            "staging",
            "--max-failures",
            "3",
            "--build-cmd",
            &build_cmd,
        ],
        &[],
    );
    assert_eq!(
        rc_d2, 0,
        "expected circuit-breaker idle: {out_d2}\n{err_d2}"
    );
    let d2: Value = serde_json::from_str(&out_d2).unwrap_or_default();
    assert_eq!(d2["outcome"], "idle");

    // Confirm build script ran exactly ONCE (not 3x) and stored summary preserves mise ERROR
    let invocations = std::fs::read_to_string(&counter_file).unwrap_or_default();
    assert_eq!(
        invocations.lines().count(),
        1,
        "expected deterministic env error to stop retries at 1, got:\n{invocations}"
    );
    let (rc_list, out_list, _) = run_land(&["deploys", "--repo", &wt_s], &[]);
    assert_eq!(rc_list, 0);
    let deploys: Value = serde_json::from_str(&out_list).unwrap_or_default();
    let arr = deploys.as_array().cloned().unwrap_or_default();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["status"], "build_failed");
    assert!(
        arr[0]["summary"]
            .as_str()
            .unwrap_or("")
            .starts_with("mise ERROR"),
        "expected failure-first summary stored in SQLite: {}",
        arr[0]
    );
}

/// A repo with land initialized and `.gitignore` pushed. Returns `(wt, state_dir)`.
fn init_land_repo(root: &Path, name: &str) -> (PathBuf, PathBuf) {
    let (_origin, wt) = setup_git_pair(root, name);
    let wt_s = wt.to_string_lossy().into_owned();
    let (rc, out, err) = run_land(&["init", "--repo", &wt_s, "--no-gate-init"], &[]);
    assert_eq!(rc, 0, "init failed: {out}\n{err}");
    run_git(&wt, &["add", ".gitignore"]);
    run_git(&wt, &["commit", "-m", "ignore .land"]);
    run_git(&wt, &["push", "origin", "main"]);
    let sd = wt.join(".land");
    (wt, sd)
}

/// Set keys in `.land/config.json`.
fn patch_config(state_dir: &Path, patch: &Value) {
    let cfg_path = state_dir.join("config.json");
    let mut cfg: Value =
        serde_json::from_str(&std::fs::read_to_string(&cfg_path).unwrap_or_default())
            .unwrap_or_default();
    if let (Some(obj), Some(p)) = (cfg.as_object_mut(), patch.as_object()) {
        for (k, v) in p {
            obj.insert(k.clone(), v.clone());
        }
    }
    std::fs::write(
        &cfg_path,
        serde_json::to_string_pretty(&cfg).unwrap_or_default(),
    )
    .ok();
}

fn write_script(path: &Path, body: &str) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::write(path, body).ok();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).ok();
}

#[test]
fn submit_squashes_branch_with_several_commits_and_shows_the_squashed_sha() {
    let tmp = tempfile::tempdir()
        .ok()
        .unwrap_or_else(|| std::process::abort());
    let (wt, sd) = init_land_repo(tmp.path(), "stack");
    let wt_s = wt.to_string_lossy().into_owned();
    let sd_s = sd.to_string_lossy().into_owned();
    let base = run_git(&wt, &["rev-parse", "origin/main"]);

    // Two commits over the base: land squashes them and keeps the last commit's message.
    run_git(&wt, &["checkout", "-b", "two"]);
    make_commit(&wt, "a.txt", "a\n", "commit a");
    let tip = make_commit(&wt, "b.txt", "b\n", "feat: commit b");
    let (rc, out, err) = run_land(&["--state-dir", &sd_s, "submit", "--repo", &wt_s], &[]);
    assert_eq!(rc, 0, "two-commit branch must queue: {out}\n{err}");
    let v: Value = serde_json::from_str(&out).unwrap_or_default();
    let squashed = v["squashed"]["sha"].as_str().unwrap_or_default().to_owned();
    assert_eq!(
        squashed.len(),
        40,
        "output must show the squashed SHA: {out}"
    );
    assert_eq!(v["squashed"]["commits"], 2, "{out}");
    assert_eq!(v["commit_sha"], squashed.as_str(), "{out}");
    assert!(
        err.contains(&squashed),
        "stderr must name the squashed SHA: {err}"
    );
    let mirror = sd.join("mirror.git");
    let sub_ref = format!("refs/land/sub/{squashed}");
    assert_eq!(run_git(&mirror, &["rev-parse", &sub_ref]), squashed);
    assert_eq!(
        run_git(&wt, &["rev-parse", &format!("{squashed}^{{tree}}")]),
        run_git(&wt, &["rev-parse", &format!("{tip}^{{tree}}")]),
        "squashed tree must equal the branch tip tree"
    );
    assert_eq!(run_git(&wt, &["rev-parse", &format!("{squashed}^")]), base);
    assert_eq!(
        run_git(&wt, &["log", "-1", "--format=%s", &squashed]),
        "feat: commit b"
    );
    // The branch itself is not rewritten.
    assert_eq!(run_git(&wt, &["rev-parse", "HEAD"]), tip);

    // `--message` replaces the message of the squashed commit.
    run_git(&wt, &["checkout", "-b", "three", "main"]);
    make_commit(&wt, "c.txt", "c\n", "wip 1");
    make_commit(&wt, "d.txt", "d\n", "wip 2");
    make_commit(&wt, "e.txt", "e\n", "fix: last");
    let (rc3, out3, err3) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "submit",
            "--repo",
            &wt_s,
            "--message",
            "feat: c, d and e",
        ],
        &[],
    );
    assert_eq!(rc3, 0, "three-commit branch must queue: {out3}\n{err3}");
    let v3: Value = serde_json::from_str(&out3).unwrap_or_default();
    assert_eq!(v3["squashed"]["commits"], 3, "{out3}");
    let sq3 = v3["squashed"]["sha"].as_str().unwrap_or_default();
    assert_eq!(
        run_git(&wt, &["log", "-1", "--format=%B", sq3]),
        "feat: c, d and e"
    );

    // A single commit is not squashed.
    run_git(&wt, &["checkout", "-b", "one", "main"]);
    let one = make_commit(&wt, "f.txt", "f\n", "feat: one");
    let (rc1, out1, err1) = run_land(&["--state-dir", &sd_s, "submit", "--repo", &wt_s], &[]);
    assert_eq!(rc1, 0, "{out1}\n{err1}");
    let v1: Value = serde_json::from_str(&out1).unwrap_or_default();
    assert!(v1["squashed"].is_null(), "{out1}");
    assert_eq!(v1["commit_sha"], one.as_str(), "{out1}");
}

#[test]
fn fleet_pre_submit_runs_the_command_off_the_submitting_host() {
    let tmp = tempfile::tempdir()
        .ok()
        .unwrap_or_else(|| std::process::abort());
    let (wt, sd) = init_land_repo(tmp.path(), "offhost");
    let wt_s = wt.to_string_lossy().into_owned();
    let sd_s = sd.to_string_lossy().into_owned();
    let bin = tmp.path().join("bin");
    std::fs::create_dir_all(&bin).ok();
    let log = tmp.path().join("fleet.log");
    let marker = tmp.path().join("ran-locally");
    // Fake fleet: `route` lists hosts, `job run` records its argv and does not run the command.
    write_script(
        &bin.join("fleet"),
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{log}'\ncase \"$1 $2\" in\n  'job run --help') echo '--git-mirror --rev --git-base --backend'; exit 0;;\nesac\nif [ \"$1\" = route ]; then echo mini9; exit 0; fi\nif [ \"$1\" = job ]; then echo 'remote pre-submit ok'; exit 0; fi\nexit 2\n",
            log = log.display()
        ),
    );
    patch_config(
        &sd,
        &serde_json::json!({
            "pre_submit_cmd": format!("touch {} && echo {{repo}} {{rev}}", marker.display()),
            "pre_submit_adapter": "fleet",
        }),
    );
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    run_git(&wt, &["checkout", "-b", "f"]);
    let sha = make_commit(&wt, "x.txt", "x\n", "feat: x");
    let (rc, out, err) = run_land(
        &["--state-dir", &sd_s, "submit", "--repo", &wt_s],
        &[("PATH", path.as_str()), ("LAND_SELF_HOST", "selfhost")],
    );
    assert_eq!(rc, 0, "fleet pre-submit must pass: {out}\n{err}");
    assert!(
        !marker.exists(),
        "pre_submit_cmd must not run on the submitting host"
    );
    let calls = std::fs::read_to_string(&log).unwrap_or_default();
    let route = calls
        .lines()
        .find(|l| l.starts_with("route"))
        .unwrap_or_default();
    assert!(
        route.contains("--exclude selfhost") && route.contains("--exclude local"),
        "route must exclude the submitting host: {calls}"
    );
    let job = calls
        .lines()
        .find(|l| l.starts_with("job run") && !l.contains("--help"))
        .unwrap_or_default();
    let mirror = sd.join("mirror.git");
    assert!(
        job.contains("--backend mini9")
            && job.contains(&format!("--git-mirror {}", mirror.display()))
            && job.contains(&format!("--rev {sha}"))
            && job.contains(&format!("echo . {sha}")),
        "job must run the command in the fleet checkout of the candidate: {calls}"
    );
}

#[test]
fn pre_submit_waits_for_fleet_capacity_then_fails_clearly_on_timeout() {
    let tmp = tempfile::tempdir()
        .ok()
        .unwrap_or_else(|| std::process::abort());
    let (wt, sd) = init_land_repo(tmp.path(), "capacity");
    let wt_s = wt.to_string_lossy().into_owned();
    let sd_s = sd.to_string_lossy().into_owned();
    let counter = tmp.path().join("attempts");
    let hook = tmp.path().join("pre-submit.sh");
    // Refuse like fleet twice, then pass.
    write_script(
        &hook,
        &format!(
            "#!/bin/sh\necho x >> '{c}'\nn=$(wc -l < '{c}')\nif [ \"$n\" -le 2 ]; then echo 'Error: no backend admitted job (mini1: insufficient cpus)' >&2; exit 1; fi\nexit 0\n",
            c = counter.display()
        ),
    );
    patch_config(
        &sd,
        &serde_json::json!({ "pre_submit_cmd": hook.to_string_lossy() }),
    );
    let env = [
        ("LAND_CAPACITY_WAIT_SECS", "20"),
        ("LAND_CAPACITY_BACKOFF_SECS", "0.05"),
    ];
    run_git(&wt, &["checkout", "-b", "w"]);
    make_commit(&wt, "w.txt", "w\n", "feat: w");
    let (rc, out, err) = run_land(&["--state-dir", &sd_s, "submit", "--repo", &wt_s], &env);
    assert_eq!(rc, 0, "pre-submit must wait for capacity: {out}\n{err}");
    let attempts = std::fs::read_to_string(&counter).unwrap_or_default();
    assert_eq!(attempts.lines().count(), 3, "two refusals then one pass");
    let waits: Vec<&str> = err.lines().filter(|l| l.contains("capacity")).collect();
    assert_eq!(waits.len(), 1, "print exactly one wait line: {err}");

    // A real failure is not retried.
    std::fs::write(&counter, "").ok();
    write_script(
        &hook,
        &format!(
            "#!/bin/sh\necho x >> '{c}'\necho 'pre-submit FAIL: ruff' >&2\nexit 1\n",
            c = counter.display()
        ),
    );
    run_git(&wt, &["checkout", "-b", "r", "main"]);
    make_commit(&wt, "r.txt", "r\n", "feat: r");
    let (rc_r, out_r, _) = run_land(&["--state-dir", &sd_s, "submit", "--repo", &wt_s], &env);
    assert_ne!(rc_r, 0, "{out_r}");
    let attempts_r = std::fs::read_to_string(&counter).unwrap_or_default();
    assert_eq!(attempts_r.lines().count(), 1, "real failure must not retry");

    // Capacity never frees: fail with a clear message at the bound.
    write_script(
        &hook,
        "#!/bin/sh\necho 'Error: no backend admitted job (mini1: insufficient cpus)' >&2\nexit 1\n",
    );
    run_git(&wt, &["checkout", "-b", "t", "main"]);
    make_commit(&wt, "t.txt", "t\n", "feat: t");
    let started = Instant::now();
    let (rc_t, out_t, err_t) = run_land(
        &["--state-dir", &sd_s, "submit", "--repo", &wt_s],
        &[
            ("LAND_CAPACITY_WAIT_SECS", "0.5"),
            ("LAND_CAPACITY_BACKOFF_SECS", "0.05"),
        ],
    );
    assert!(started.elapsed() < Duration::from_secs(15));
    assert_ne!(rc_t, 0, "timeout must fail: {out_t}\n{err_t}");
    let v: Value = serde_json::from_str(&out_t).unwrap_or_default();
    assert_eq!(v["status"], "precheck_failed", "{out_t}");
    let reason = v["reason"].as_str().unwrap_or_default();
    assert!(
        reason.contains("no fleet capacity") && reason.contains("no backend admitted job"),
        "timeout must say why: {reason}"
    );
}

#[test]
fn real_fleet_binary_exit_75_in_flight_wire_contract() {
    use std::os::unix::fs::PermissionsExt;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    let Some(real_fleet) = land_adapters::which_bin("fleet") else {
        // Standalone environments without `fleet` on PATH skip the cross-binary wire check.
        return;
    };
    let tmp = tempfile::tempdir()
        .ok()
        .unwrap_or_else(|| std::process::abort());
    let fleet_db = tmp.path().join("fleet.db");

    // Let the real `fleet` binary initialize its own SQLite schema.
    let init = Command::new(&real_fleet)
        .args(["status", "--json"])
        .env("FLEET_DB", &fleet_db)
        .output()
        .ok()
        .unwrap_or_else(|| std::process::abort());
    assert!(
        init.status.success() || fleet_db.exists(),
        "real fleet failed to initialize FLEET_DB: {}",
        String::from_utf8_lossy(&init.stderr)
    );

    let repo_scope = "contract_repo-12345678";
    let session_id = "t-contract-75";
    let sub_id = 77_i64;
    let event_id = land_core::domain::wake_event_id(
        repo_scope,
        sub_id,
        land_core::domain::SubmissionStatus::Landed,
    );
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
    let live_pid = std::process::id();

    // Seed an active `in-flight` delivery owned by this live process PID.
    let seed = Command::new("python3")
        .args([
            "-c",
            "import sqlite3, sys; db, sid, eid, ts, pid = sys.argv[1:6]; c = sqlite3.connect(db); c.execute('INSERT INTO signal_deliveries(session_id, event_id, state, created_at_ms, updated_at_ms, error, owner_pid) VALUES (?, ?, ?, ?, ?, NULL, ?)', (sid, eid, 'in-flight', int(ts), int(ts), int(pid))); c.commit()",
            &fleet_db.to_string_lossy(),
            session_id,
            &event_id,
            &now_ms.to_string(),
            &live_pid.to_string(),
        ])
        .output()
        .ok()
        .unwrap_or_else(|| std::process::abort());
    assert!(
        seed.status.success(),
        "seed in-flight row failed: {}",
        String::from_utf8_lossy(&seed.stderr)
    );

    // Thin wrapper forwarding to the REAL compiled `fleet` binary with isolated FLEET_DB.
    let fleet_wrapper = tmp.path().join("fleet-real-wrapper");
    std::fs::write(
        &fleet_wrapper,
        format!(
            "#!/bin/sh\nexport FLEET_DB='{}'\nexec '{}' \"$@\"\n",
            fleet_db.display(),
            real_fleet.display()
        ),
    )
    .ok()
    .unwrap_or_else(|| std::process::abort());
    let hc_marker = tmp.path().join("hc-send-called");
    let stub_hc = tmp.path().join("hc");
    std::fs::write(
        &stub_hc,
        format!(
            "#!/bin/sh\nif [ \"$1\" = \"send\" ]; then touch '{}'; fi\nexit 0\n",
            hc_marker.display()
        ),
    )
    .ok()
    .unwrap_or_else(|| std::process::abort());
    for bin in [&fleet_wrapper, &stub_hc] {
        let mut perms = std::fs::metadata(bin)
            .ok()
            .unwrap_or_else(|| std::process::abort())
            .permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(bin, perms)
            .ok()
            .unwrap_or_else(|| std::process::abort());
    }

    let sub = land_core::domain::Submission {
        id: sub_id,
        commit_sha: "deadbeef1234567890".to_owned(),
        source_ref: "refs/land/sub/deadbeef".to_owned(),
        agent: "contract".to_owned(),
        title: "real binary exit 75 check".to_owned(),
        proof_ref: String::new(),
        lane: "default".to_owned(),
        status: land_core::domain::SubmissionStatus::Landed,
        priority: 0,
        batch_id: None,
        landed_sha: Some("abcdef123456".to_owned()),
        reason: None,
        notify_session: session_id.to_owned(),
        notified_at: None,
        notify_attempts: 0,
        notify_after: None,
        notify_abandoned_at: None,
        interrupt_count: 0,
        submitted_at: 1000.0,
        updated_at: 1001.0,
        trace_id: None,
    };

    // 1. Live in-flight claim -> real `fleet signal` exits 75 -> CompositeNotifier returns RetryableFailure without hc send!
    let r1 = land_adapters::notifier::CompositeNotifier::notify_terminal_with_bins(
        repo_scope,
        &sub,
        Some(&fleet_wrapper),
        Some(&stub_hc),
        Duration::from_secs(10),
    );
    assert_eq!(
        r1.outcome,
        land_core::ports::DeliveryOutcome::RetryableFailure,
        "expected RetryableFailure from real fleet exit 75, got {r1:?}"
    );
    assert!(
        !hc_marker.exists(),
        "must never fall back to hc send on real fleet exit 75"
    );

    // 2. Mark delivered -> real `fleet signal` exits 0 -> CompositeNotifier returns Delivered!
    let mark = Command::new("python3")
        .args([
            "-c",
            "import sqlite3, sys; db, sid, eid = sys.argv[1:4]; c = sqlite3.connect(db); c.execute(\"UPDATE signal_deliveries SET state = 'delivered' WHERE session_id = ? AND event_id = ?\", (sid, eid)); c.commit()",
            &fleet_db.to_string_lossy(),
            session_id,
            &event_id,
        ])
        .output()
        .ok()
        .unwrap_or_else(|| std::process::abort());
    assert!(mark.status.success());

    let r2 = land_adapters::notifier::CompositeNotifier::notify_terminal_with_bins(
        repo_scope,
        &sub,
        Some(&fleet_wrapper),
        Some(&stub_hc),
        Duration::from_secs(10),
    );
    assert_eq!(
        r2.outcome,
        land_core::ports::DeliveryOutcome::Delivered,
        "expected Delivered from real fleet exit 0, got {r2:?}"
    );
}
