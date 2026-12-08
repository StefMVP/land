//! Deterministic JSON wire-contract tests for `land status --json`, `land doctor --json`,
//! `land verify-receipt`, and end-to-end `verify_adapter = "fleet"` `--git-mirror` offload.

use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use land_adapters::lock::RepoLock;
use land_core::domain::{DeployStatus, LandConfig};
use land_core::registry::{RepoEntry, RepoRegistry};
use land_core::store::{EnqueueParams, QueueDb};
use serde_json::Value;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn land_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_land"))
}

fn run_git(dir: &Path, args: &[&str]) -> Result<String, Box<dyn std::error::Error>> {
    let out = Command::new("git").arg("-C").arg(dir).args(args).output()?;
    assert!(
        out.status.success(),
        "git {args:?} failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

fn run_land(
    args: &[&str],
    env: &[(&str, &str)],
) -> Result<(i32, String, String), Box<dyn std::error::Error>> {
    let isolated = std::env::temp_dir().join(format!("land-contract-{}", std::process::id()));
    let mut cmd = Command::new(land_bin());
    cmd.args(args)
        .env("LAND_DISABLE_NOTIFY", "1")
        .env("LAND_REGISTRY", isolated.join("repos.toml"))
        .env("LAND_SOCKET", isolated.join("landd.sock"));
    for (k, v) in env {
        cmd.env(k, v);
    }
    let out = cmd.output()?;
    Ok((
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    ))
}

fn setup_git_pair(
    root: &Path,
    name: &str,
) -> Result<(PathBuf, PathBuf), Box<dyn std::error::Error>> {
    let origin = root.join(format!("{name}-origin.git"));
    let wt = root.join(name);
    std::fs::create_dir_all(&origin)?;
    run_git(&origin, &["init", "--bare", "-b", "main"])?;
    let cloned = Command::new("git")
        .args(["clone"])
        .arg(&origin)
        .arg(&wt)
        .output()?;
    assert!(cloned.status.success(), "git clone failed");
    run_git(&wt, &["config", "user.name", "Contract Bot"])?;
    run_git(&wt, &["config", "user.email", "contract@local"])?;
    std::fs::write(wt.join("README.md"), "init\n")?;
    run_git(&wt, &["add", "README.md"])?;
    run_git(&wt, &["commit", "-m", "initial commit"])?;
    run_git(&wt, &["push", "-u", "origin", "main"])?;
    Ok((origin, wt))
}

fn json_keys(value: &Value) -> BTreeSet<&str> {
    value
        .as_object()
        .map(|m| m.keys().map(String::as_str).collect())
        .unwrap_or_default()
}

fn expected_keys<'a>(keys: &[&'a str]) -> BTreeSet<&'a str> {
    keys.iter().copied().collect()
}

fn submission_keys() -> BTreeSet<&'static str> {
    expected_keys(&[
        "agent",
        "batch_id",
        "commit_sha",
        "id",
        "interrupt_count",
        "landed_sha",
        "lane",
        "notified_at",
        "notify_session",
        "priority",
        "proof_ref",
        "reason",
        "source_ref",
        "status",
        "submitted_at",
        "title",
        "updated_at",
    ])
}

fn assert_verify_receipt_contracts(
    tmp: &Path,
    sd_s: &str,
    base_sha: &str,
    landed_sha: &str,
) -> TestResult {
    // Valid signed receipt.
    let (rc_vr, out_vr, err_vr) =
        run_land(&["--state-dir", sd_s, "verify-receipt", landed_sha], &[])?;
    assert_eq!(rc_vr, 0, "verify-receipt failed: {out_vr}\n{err_vr}");
    assert!(!out_vr.trim().contains('\n'));
    let vr: Value = serde_json::from_str(&out_vr)?;
    assert_eq!(
        json_keys(&vr),
        expected_keys(&["batch_id", "ok", "reason", "tree_sha"])
    );
    assert_eq!(vr["ok"], true);
    assert_eq!(vr["reason"], "ok");
    assert!(vr["batch_id"].as_i64().is_some_and(|b| b >= 1));
    assert_eq!(vr["tree_sha"].as_str().map(str::len), Some(40));

    // Missing receipt note on unlanded base commit.
    let (rc_no, out_no, _) = run_land(&["--state-dir", sd_s, "verify-receipt", base_sha], &[])?;
    assert_eq!(rc_no, 1);
    let no_rec: Value = serde_json::from_str(&out_no)?;
    assert_eq!(json_keys(&no_rec), expected_keys(&["error", "ok"]));
    assert_eq!(no_rec["ok"], false);
    assert_eq!(no_rec["error"], "no land receipt note found");

    // Wrong `--pub-key` produces structured invalid receipt failure.
    let wrong_key = tmp.join("other_ed25519");
    let kg = Command::new("ssh-keygen")
        .args(["-q", "-t", "ed25519", "-N", "", "-f"])
        .arg(&wrong_key)
        .output()?;
    assert!(kg.status.success(), "ssh-keygen failed");
    let wrong_pub = format!("{}.pub", wrong_key.display());
    let (rc_bad, out_bad, _) = run_land(
        &[
            "--state-dir",
            sd_s,
            "verify-receipt",
            landed_sha,
            "--pub-key",
            &wrong_pub,
        ],
        &[],
    )?;
    assert_eq!(rc_bad, 1);
    let bad: Value = serde_json::from_str(&out_bad)?;
    assert_eq!(
        json_keys(&bad),
        expected_keys(&["batch_id", "ok", "reason", "tree_sha"])
    );
    assert_eq!(bad["ok"], false);
    assert_ne!(bad["reason"], "ok");
    Ok(())
}

#[test]
fn status_json_and_verify_receipt_json_contracts() -> TestResult {
    let tmp = tempfile::tempdir()?;
    let (_origin, wt) = setup_git_pair(tmp.path(), "contract-app")?;
    let wt_s = wt.to_string_lossy().into_owned();

    let (rc_init, out_init, err_init) = run_land(
        &[
            "init",
            "--repo",
            &wt_s,
            "--verify-cmd",
            "true",
            "--no-gate-init",
        ],
        &[],
    )?;
    assert_eq!(rc_init, 0, "init failed: {out_init}\n{err_init}");

    run_git(&wt, &["add", ".gitignore"])?;
    run_git(&wt, &["commit", "-m", "ignore .land"])?;
    run_git(&wt, &["push", "origin", "main"])?;
    let base_sha = run_git(&wt, &["rev-parse", "HEAD"])?;

    run_git(&wt, &["checkout", "-b", "feat", &base_sha])?;
    std::fs::write(wt.join("hello.txt"), "hello\n")?;
    run_git(&wt, &["add", "hello.txt"])?;
    run_git(&wt, &["commit", "-m", "add hello"])?;
    run_git(&wt, &["checkout", "main"])?;

    let sd_s = wt.join(".land").to_string_lossy().into_owned();
    let (rc_sub, out_sub, err_sub) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "submit",
            "--repo",
            &wt_s,
            "--ref",
            "feat",
        ],
        &[],
    )?;
    assert_eq!(rc_sub, 0, "submit failed: {out_sub}\n{err_sub}");
    let sub_id = serde_json::from_str::<Value>(&out_sub)?["submission_id"]
        .as_i64()
        .unwrap_or(0);
    assert!(sub_id > 0);

    let (rc_run, out_run, err_run) = run_land(&["--state-dir", &sd_s, "run"], &[])?;
    assert_eq!(rc_run, 0, "run failed: {out_run}\n{err_run}");

    // Queue summary `land status --json`.
    let (rc_st, out_st, err_st) = run_land(&["--state-dir", &sd_s, "status", "--json"], &[])?;
    assert_eq!(rc_st, 0, "status --json failed: {out_st}\n{err_st}");
    assert!(!out_st.trim().contains('\n'));
    let st: Value = serde_json::from_str(&out_st)?;
    assert_eq!(json_keys(&st), expected_keys(&["metrics", "recent"]));
    assert_eq!(
        json_keys(&st["metrics"]),
        expected_keys(&[
            "avg_verify_seconds_per_landed",
            "batches",
            "landed_commits",
            "pending_notifications",
            "submissions",
            "total_verify_seconds",
            "verify_runs",
            "verify_runs_saved",
        ])
    );
    assert_eq!(st["metrics"]["landed_commits"], 1);
    assert_eq!(st["metrics"]["submissions"]["landed"], 1);
    assert_eq!(
        json_keys(&st["metrics"]["batches"]["landed"]),
        expected_keys(&["count", "verify_seconds"])
    );
    let recent = st["recent"].as_array().cloned().unwrap_or_default();
    assert_eq!(recent.len(), 1);
    assert_eq!(json_keys(&recent[0]), submission_keys());

    // Single submission `land status <id> --json` and missing-id contract.
    let id_s = sub_id.to_string();
    let (rc_one, out_one, _) = run_land(&["--state-dir", &sd_s, "status", &id_s, "--json"], &[])?;
    assert_eq!(rc_one, 0);
    assert!(!out_one.trim().contains('\n'));
    let one: Value = serde_json::from_str(&out_one)?;
    assert_eq!(json_keys(&one), submission_keys());
    assert_eq!(one["id"], sub_id);
    assert_eq!(one["status"], "landed");
    let landed_sha = one["landed_sha"].as_str().unwrap_or("").to_owned();
    assert_eq!(landed_sha.len(), 40);

    let (rc_miss, out_miss, _) =
        run_land(&["--state-dir", &sd_s, "status", "99999", "--json"], &[])?;
    assert_eq!(rc_miss, 1);
    let miss: Value = serde_json::from_str(&out_miss)?;
    assert_eq!(
        json_keys(&miss),
        expected_keys(&["status", "submission_id"])
    );
    assert_eq!(miss["submission_id"], 99999);
    assert_eq!(miss["status"], "not_found");

    assert_verify_receipt_contracts(tmp.path(), &sd_s, &base_sha, &landed_sha)
}

fn assert_doctor_schema(doc: &Value) {
    assert_eq!(
        json_keys(doc),
        expected_keys(&[
            "adapters",
            "daemon_online",
            "daemon_pid",
            "daemon_uptime_seconds",
            "findings",
            "repos",
            "total_findings",
        ])
    );
    let adapters = doc["adapters"].as_array().cloned().unwrap_or_default();
    assert_eq!(adapters.len(), 5);
    let names: Vec<&str> = adapters.iter().filter_map(|a| a["name"].as_str()).collect();
    assert_eq!(
        names,
        vec!["git", "ssh-keygen", "fleet", "hc", "repo-guard"]
    );
    for a in &adapters {
        assert_eq!(
            json_keys(a),
            expected_keys(&["available", "name", "required"])
        );
    }
    let repos = doc["repos"].as_array().cloned().unwrap_or_default();
    assert_eq!(repos.len(), 1);
    assert_eq!(
        json_keys(&repos[0]),
        expected_keys(&[
            "checks_toml",
            "enabled",
            "findings",
            "landed",
            "locked",
            "name",
            "pending_wakes",
            "queued",
            "rejected",
            "running_deploys",
            "stale_sub_refs",
            "state_dir",
            "verify_adapter",
            "verifying",
        ])
    );
}

fn seed_doctor_failures(
    state_dir: &Path,
    script: &Path,
) -> Result<QueueDb, Box<dyn std::error::Error>> {
    std::fs::write(
        script,
        "#!/bin/sh\nfleet route --json | python3 -c 'not t.get(\"online\") or t.get(\"draining\")'\n",
    )?;
    let cfg_path = state_dir.join("config.json");
    let mut cfg: LandConfig = serde_json::from_str(&std::fs::read_to_string(&cfg_path)?)?;
    cfg.verify_cmd = format!("{} {{base}} {{head}}", script.display());
    std::fs::write(&cfg_path, serde_json::to_string_pretty(&cfg)?)?;

    let db = QueueDb::open(&cfg.db_path)?;
    for i in 1..=12i64 {
        let sha = format!("rev-{i:04}");
        let rf = format!("refs/land/sub/{sha}");
        let id = db.enqueue(&EnqueueParams {
            commit_sha: &sha,
            source_ref: &rf,
            agent: "bot",
            title: "t",
            proof_ref: "",
            lane: "default",
            priority: 0,
            notify_session: "",
            now: 1000.0,
        })?;
        if i <= 4 {
            db.mark_rejected(id, "verify_failed (exit 1): FAIL unit", 1001.0)?;
        } else {
            let mut m = BTreeMap::new();
            m.insert(id, sha);
            db.mark_landed(&[id], &m, 1001.0)?;
        }
    }
    for i in 0..3u32 {
        let did = db.create_deploy(&format!("badsha{i:06}"), "staging", 1000.0)?;
        db.finish_deploy(
            did,
            DeployStatus::ReleaseFailed,
            None,
            Some(1.0),
            None,
            None,
            "release failed",
            1002.0,
        )?;
    }
    Ok(db)
}

fn clear_doctor_failures(db: &QueueDb, script: &Path) -> TestResult {
    std::fs::write(
        script,
        "#!/bin/sh\nfleet route --json | python3 -c 't.get(\"availability\") == \"online\"'\n",
    )?;
    for i in 13..=20i64 {
        let sha = format!("rev-{i:04}");
        let rf = format!("refs/land/sub/{sha}");
        let id = db.enqueue(&EnqueueParams {
            commit_sha: &sha,
            source_ref: &rf,
            agent: "bot",
            title: "t",
            proof_ref: "",
            lane: "default",
            priority: 0,
            notify_session: "",
            now: 1010.0,
        })?;
        let mut m = BTreeMap::new();
        m.insert(id, sha);
        db.mark_landed(&[id], &m, 1011.0)?;
    }
    let ok_did = db.create_deploy("goodsha00001", "staging", 1020.0)?;
    db.finish_deploy(
        ok_did,
        DeployStatus::Succeeded,
        None,
        Some(1.0),
        Some(1.0),
        None,
        "ok",
        1022.0,
    )?;
    Ok(())
}

#[test]
fn doctor_json_contract_and_new_findings_end_to_end() -> TestResult {
    let tmp = tempfile::tempdir()?;
    let (_origin, wt) = setup_git_pair(tmp.path(), "doc-app")?;
    let wt_s = wt.to_string_lossy().into_owned();
    let reg_path = tmp.path().join("repos.toml");
    let sock_path = tmp.path().join("landd.sock");
    let xdg_dir = tmp.path().join("xdg");
    std::fs::create_dir_all(&xdg_dir)?;

    let (rc_init, out_init, err_init) = run_land(
        &[
            "init",
            "--repo",
            &wt_s,
            "--verify-cmd",
            "true",
            "--no-gate-init",
        ],
        &[],
    )?;
    assert_eq!(rc_init, 0, "init failed: {out_init}\n{err_init}");

    let state_dir = wt.join(".land");
    let _lock = RepoLock::try_acquire(&state_dir)?;
    let mut reg = RepoRegistry::default();
    reg.upsert(RepoEntry {
        name: "doc-app".to_owned(),
        repo_path: wt.clone(),
        state_dir: state_dir.clone(),
        enabled: true,
        poll_seconds_ms: 2000,
    });
    reg.save(&reg_path)?;

    let reg_s = reg_path.to_string_lossy().into_owned();
    let sock_s = sock_path.to_string_lossy().into_owned();
    let xdg_s = xdg_dir.to_string_lossy().into_owned();
    let doc_args = [
        "doctor",
        "--json",
        "--registry",
        &reg_s,
        "--socket",
        &sock_s,
    ];
    let doc_env = [("XDG_CONFIG_HOME", xdg_s.as_str())];

    let (rc_ok, out_ok, err_ok) = run_land(&doc_args, &doc_env)?;
    assert_eq!(rc_ok, 0, "expected clean doctor: {out_ok}\n{err_ok}");
    let doc: Value = serde_json::from_str(&out_ok)?;
    assert_doctor_schema(&doc);
    assert_eq!(doc["total_findings"], 0);
    assert_eq!(doc["findings"], serde_json::json!([]));
    assert_eq!(doc["repos"][0]["findings"], serde_json::json!([]));

    let script = state_dir.join("verify-local.sh");
    let db = seed_doctor_failures(&state_dir, &script)?;
    let (rc_bad, out_bad, _) = run_land(&doc_args, &doc_env)?;
    assert_eq!(rc_bad, 1, "expected doctor findings: {out_bad}");
    let bad_doc: Value = serde_json::from_str(&out_bad)?;
    assert_doctor_schema(&bad_doc);
    assert_eq!(bad_doc["total_findings"], 3, "{bad_doc}");
    let r_findings: Vec<String> = bad_doc["repos"][0]["findings"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    assert!(r_findings.iter().any(|f| f.contains("4/12 (33.3%)")));
    assert!(r_findings.iter().any(|f| f.contains("stale fleet route")));
    assert!(
        r_findings
            .iter()
            .any(|f| f.contains("3 consecutive failures"))
    );

    clear_doctor_failures(&db, &script)?;
    let (rc_fixed, out_fixed, err_fixed) = run_land(&doc_args, &doc_env)?;
    assert_eq!(
        rc_fixed, 0,
        "expected fixed doctor to pass: {out_fixed}\n{err_fixed}"
    );
    let fixed_doc: Value = serde_json::from_str(&out_fixed)?;
    assert_eq!(fixed_doc["total_findings"], 0);
    Ok(())
}

#[test]
fn verify_adapter_fleet_cli_end_to_end_uses_git_mirror_argv() -> TestResult {
    let tmp = tempfile::tempdir()?;
    let (_origin, wt) = setup_git_pair(tmp.path(), "fleet-e2e")?;
    let wt_s = wt.to_string_lossy().into_owned();

    let fake_bin_dir = tmp.path().join("bin");
    std::fs::create_dir_all(&fake_bin_dir)?;
    let argv_log = tmp.path().join("fleet-argv.log");
    let fake_fleet = fake_bin_dir.join("fleet");
    std::fs::write(
        &fake_fleet,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"job\" ] && [ \"$2\" = \"run\" ] && [ \"$3\" = \"--help\" ]; then\n\
               echo 'Options: --git-mirror <PATH> --rev <REV> --git-base <BASE>'\n\
               exit 0\n\
             fi\n\
             : > '{}'\n\
             for a in \"$@\"; do printf '%s\\n' \"$a\" >> '{}'; done\n\
             exit 0\n",
            argv_log.display(),
            argv_log.display()
        ),
    )?;
    let mut perms = std::fs::metadata(&fake_fleet)?.permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_fleet, perms)?;

    let test_path = format!("{}:/usr/bin:/bin", fake_bin_dir.display());
    let verify_cmd = "fleet gate run --tier land --base {base} --all";
    let (rc_init, out_init, err_init) = run_land(
        &[
            "init",
            "--repo",
            &wt_s,
            "--verify-adapter",
            "fleet",
            "--verify-cmd",
            verify_cmd,
            "--no-gate-init",
        ],
        &[("PATH", &test_path)],
    )?;
    assert_eq!(rc_init, 0, "init failed: {out_init}\n{err_init}");

    run_git(&wt, &["add", ".gitignore"])?;
    run_git(&wt, &["commit", "-m", "ignore .land"])?;
    run_git(&wt, &["push", "origin", "main"])?;
    let base_sha = run_git(&wt, &["rev-parse", "HEAD"])?;

    run_git(&wt, &["checkout", "-b", "offload", &base_sha])?;
    std::fs::write(wt.join("offload.txt"), "ok\n")?;
    run_git(&wt, &["add", "offload.txt"])?;
    run_git(&wt, &["commit", "-m", "offload commit"])?;
    run_git(&wt, &["checkout", "main"])?;

    let sd = wt.join(".land");
    let sd_s = sd.to_string_lossy().into_owned();
    let (rc_sub, out_sub, err_sub) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "submit",
            "--repo",
            &wt_s,
            "--ref",
            "offload",
        ],
        &[("PATH", &test_path)],
    )?;
    assert_eq!(rc_sub, 0, "submit failed: {out_sub}\n{err_sub}");

    let (rc_run, out_run, err_run) =
        run_land(&["--state-dir", &sd_s, "run"], &[("PATH", &test_path)])?;
    assert_eq!(rc_run, 0, "run failed: {out_run}\n{err_run}");

    let landed_tip = run_git(&wt, &["rev-parse", "HEAD"])?;
    let recorded: Vec<String> = std::fs::read_to_string(&argv_log)?
        .lines()
        .map(str::to_owned)
        .collect();
    let mirror_s = sd.join("mirror.git").to_string_lossy().into_owned();
    assert_eq!(
        recorded,
        vec![
            "job",
            "run",
            "--repo",
            "fleet-e2e",
            "--check",
            "land-verify",
            "--git-mirror",
            &mirror_s,
            "--rev",
            &landed_tip,
            "--git-base",
            &base_sha,
            "--",
            "sh",
            "-c",
            &format!("fleet gate run --tier land --base {base_sha} --all"),
        ]
    );
    Ok(())
}
