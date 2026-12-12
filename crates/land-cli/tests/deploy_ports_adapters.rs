//! Real-boundary tests for `land` multi-environment deploy ports and plug-and-play adapters:
//! - OS `flock` contention with holder PID/SHA reporting (`FileDeployLockAdapter`)
//! - Pre-release `Command` gates (`Pass` / `Block` / `NeedsApproval`) + post-release real `TcpListener` `HttpProbe`
//! - Multi-environment declarative config, zero-build `--promote-from`, zero-build `rollback`, and `GithubCommitStatusPublisher`
//! - `CargoReleaseBuilder` isolated mirror build + immutable artifact stash + preflight
//! - `SystemdBinaryReleaser` atomic install + symlink + real `/proc/$pid/exe` SHA256 verification + automatic `.prev` rollback
//! - `SshManifestReleaser` allowlist filtering, transient retry, and closed `SshReleaseFailure` classification

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use land_adapters::deploy_binary::{CargoReleaseBuilder, SystemdBinaryReleaser, sha256_file};
use land_adapters::deploy_lock::FileDeployLockAdapter;
use land_adapters::deploy_ssh_manifest::SshManifestReleaser;
use land_core::domain::{
    BuilderSpec, CargoBuildMode, DeployEnvConfig, DeployLockSpec, GatePhase, GateSpec, LandConfig,
    ProofPublisherSpec, ReleaserSpec, SshTransport, SystemdScope,
};
use land_core::ports::{BuilderPort, DeployLockPort, LockAcquireOutcome, ReleaserPort};
use serde_json::{Value, json};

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
    let isolated = std::env::temp_dir().join(format!("land-deploy-ports-{}", std::process::id()));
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
    run_git(&wt, &["config", "user.name", "Deploy Tester"])?;
    run_git(&wt, &["config", "user.email", "deploy@local"])?;
    std::fs::write(wt.join("README.md"), "init\n")?;
    run_git(&wt, &["add", "README.md"])?;
    run_git(&wt, &["commit", "-m", "initial commit"])?;
    run_git(&wt, &["push", "-u", "origin", "main"])?;
    Ok((origin, wt))
}

fn write_executable(path: &Path, content: &str) -> TestResult {
    std::fs::write(path, content)?;
    let mut perms = std::fs::metadata(path)?.permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(path, perms)?;
    Ok(())
}

#[test]
fn file_deploy_lock_reports_holder_and_unblocks_on_drop() -> TestResult {
    let tmp = tempfile::tempdir()?;
    let lock = FileDeployLockAdapter::new(tmp.path().to_path_buf(), None);

    let first = lock.acquire("staging", "abcdef1234567890", 0)?;
    let guard = match first {
        LockAcquireOutcome::Acquired(g) => g,
        LockAcquireOutcome::Busy { holder, .. } => {
            return Err(format!("expected first acquire to succeed, got busy: {holder}").into());
        }
    };

    let second = lock.acquire("staging", "999999999999", 0)?;
    match second {
        LockAcquireOutcome::Busy { holder, .. } => {
            let pid_tok = format!("pid={}", std::process::id());
            assert!(holder.contains(&pid_tok), "missing holder pid: {holder}");
            assert!(holder.contains("env=staging"), "missing env: {holder}");
            assert!(
                holder.contains("sha=abcdef123456"),
                "missing holder sha: {holder}"
            );
        }
        LockAcquireOutcome::Acquired(_) => {
            return Err("expected second acquire while lock held to report Busy".into());
        }
    }

    drop(guard);

    let third = lock.acquire("staging", "999999999999", 0)?;
    assert!(
        matches!(third, LockAcquireOutcome::Acquired(_)),
        "expected acquire after drop to succeed, got {third:?}"
    );
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn multi_env_declarative_deploy_gates_promote_rollback_and_proof_publisher() -> TestResult {
    let tmp = tempfile::tempdir()?;
    let (_origin, wt) = setup_git_pair(tmp.path(), "multi-env-app")?;
    let wt_s = wt.to_string_lossy().into_owned();
    let sd = wt.join(".land");
    let sd_s = sd.to_string_lossy().into_owned();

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

    // Land v1 and v2 into queue.db.
    run_git(&wt, &["checkout", "-b", "v1", &base_sha])?;
    std::fs::write(wt.join("version.txt"), "v1\n")?;
    run_git(&wt, &["add", "version.txt"])?;
    run_git(&wt, &["commit", "-m", "release v1"])?;
    let (rc, out, err) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "submit",
            "--repo",
            &wt_s,
            "--ref",
            "v1",
        ],
        &[],
    )?;
    assert_eq!(rc, 0, "submit v1 failed: {out}\n{err}");
    let (rc, out, err) = run_land(&["--state-dir", &sd_s, "run"], &[])?;
    assert_eq!(rc, 0, "run v1 failed: {out}\n{err}");
    let v1_sha = run_git(&wt, &["rev-parse", "origin/main"])?;

    run_git(&wt, &["checkout", "-b", "v2", &v1_sha])?;
    std::fs::write(wt.join("version.txt"), "v2\n")?;
    run_git(&wt, &["add", "version.txt"])?;
    run_git(&wt, &["commit", "-m", "release v2"])?;
    run_git(&wt, &["checkout", "main"])?;
    let (rc, out, err) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "submit",
            "--repo",
            &wt_s,
            "--ref",
            "v2",
        ],
        &[],
    )?;
    assert_eq!(rc, 0, "submit v2 failed: {out}\n{err}");
    let (rc, out, err) = run_land(&["--state-dir", &sd_s, "run"], &[])?;
    assert_eq!(rc, 0, "run v2 failed: {out}\n{err}");
    let v2_sha = run_git(&wt, &["rev-parse", "origin/main"])?;

    // Real local TCP HTTP server for post-release HttpProbe gate.
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    listener.set_nonblocking(true)?;
    let stop_http = Arc::new(AtomicBool::new(false));
    let http_healthy = Arc::new(AtomicBool::new(false));
    let stop_clone = Arc::clone(&stop_http);
    let healthy_clone = Arc::clone(&http_healthy);
    let http_thread = thread::spawn(move || {
        while !stop_clone.load(Ordering::Relaxed) {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut req_buf = [0u8; 512];
                let _ = stream.read(&mut req_buf);
                let resp = if healthy_clone.load(Ordering::Relaxed) {
                    "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
                } else {
                    "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\nConnection: close\r\n\r\nfail"
                };
                let _ = stream.write_all(resp.as_bytes());
            } else {
                thread::sleep(std::time::Duration::from_millis(10));
            }
        }
    });

    // Real fake `gh` CLI recording commit status publications.
    let fake_bin_dir = tmp.path().join("bin");
    std::fs::create_dir_all(&fake_bin_dir)?;
    let gh_log = tmp.path().join("gh-api.log");
    write_executable(
        &fake_bin_dir.join("gh"),
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nexit 0\n",
            gh_log.display()
        ),
    )?;
    let test_path = format!("{}:/usr/bin:/bin", fake_bin_dir.display());

    // Gate control file to drive Pass / Block / NeedsApproval deterministically.
    let gate_mode_file = tmp.path().join("gate.mode");
    std::fs::write(&gate_mode_file, "block")?;
    let gate_script = tmp.path().join("gate.sh");
    write_executable(
        &gate_script,
        &format!(
            "#!/bin/sh\n\
             mode=$(cat '{}')\n\
             if [ \"$mode\" = 'pass' ]; then exit 0; fi\n\
             if [ \"$mode\" = 'approve' ]; then echo 'NEEDS_APPROVAL: store open until 22:00'; exit 75; fi\n\
             echo 'store window closed'; exit 1\n",
            gate_mode_file.display()
        ),
    )?;

    let prod_manifest_log = tmp.path().join("prod-manifest.json");
    let cfg_path = sd.join("config.json");
    let mut cfg: LandConfig = serde_json::from_str(&std::fs::read_to_string(&cfg_path)?)?;
    let mut envs = BTreeMap::new();
    envs.insert(
        "staging".to_owned(),
        DeployEnvConfig {
            auto: true,
            promote_from: None,
            builder: BuilderSpec::Shell {
                cmd: "printf 'DEPLOY_MANIFEST={\"commit_sha\":\"%s\",\"digest\":\"sha256:%s\"}\\n' '{sha}' '{sha}'".to_owned(),
                timeout_seconds: 60.0,
            },
            releaser: ReleaserSpec::Shell {
                cmd: "cat >/dev/null; printf 'STAGING_RELEASE={\"passing\":true,\"commit_sha\":\"%s\"}\\n' '{sha}'".to_owned(),
                timeout_seconds: 60.0,
            },
            lock: DeployLockSpec::File {
                path: None,
                wait_seconds: 2,
            },
            gates: vec![
                GateSpec::Command {
                    name: "window-check".to_owned(),
                    phase: GatePhase::PreRelease,
                    cmd: gate_script.to_string_lossy().into_owned(),
                    timeout_seconds: 10.0,
                },
                GateSpec::HttpProbe {
                    name: "health-probe".to_owned(),
                    phase: GatePhase::PostRelease,
                    url: format!("http://127.0.0.1:{port}/healthz"),
                    expected_status: 200,
                    timeout_seconds: 5.0,
                },
            ],
            proof_publisher: ProofPublisherSpec::GithubCommitStatus {
                repo: "acme/app".to_owned(),
                context: "staging/dedicated-release".to_owned(),
                description: None,
                target_url: None,
            },
            poll_seconds: 5.0,
            coalesce_seconds: 0.0,
            max_failures: 3,
        },
    );
    envs.insert(
        "production".to_owned(),
        DeployEnvConfig {
            auto: false,
            promote_from: Some("staging".to_owned()),
            builder: BuilderSpec::None,
            releaser: ReleaserSpec::Shell {
                cmd: format!(
                    "cat > '{}'; printf 'PRODUCTION_RELEASE={{\"passing\":true,\"commit_sha\":\"%s\"}}\\n' '{{sha}}'",
                    prod_manifest_log.display()
                ),
                timeout_seconds: 60.0,
            },
            lock: DeployLockSpec::File {
                path: None,
                wait_seconds: 2,
            },
            gates: Vec::new(),
            proof_publisher: ProofPublisherSpec::None,
            poll_seconds: 5.0,
            coalesce_seconds: 0.0,
            max_failures: 3,
        },
    );
    cfg.environments = envs;
    std::fs::write(&cfg_path, serde_json::to_string_pretty(&cfg)?)?;

    // 1. Pre-release gate Block -> exit 75, GateBlocked, no gh status published.
    let (rc_blk, out_blk, _) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "deploy",
            "--env",
            "staging",
            "--sha",
            &v1_sha,
        ],
        &[("PATH", &test_path)],
    )?;
    assert_eq!(rc_blk, 75, "expected exit 75 on gate block: {out_blk}");
    let blk: Value = serde_json::from_str(&out_blk)?;
    assert_eq!(blk["outcome"], "gate_blocked");
    assert_eq!(blk["gate"], "window-check");

    // 2. Pre-release gate NeedsApproval -> exit 75, ApprovalRequired.
    std::fs::write(&gate_mode_file, "approve")?;
    let (rc_app, out_app, _) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "deploy",
            "--env",
            "staging",
            "--sha",
            &v1_sha,
        ],
        &[("PATH", &test_path)],
    )?;
    assert_eq!(
        rc_app, 75,
        "expected exit 75 on approval required: {out_app}"
    );
    let app: Value = serde_json::from_str(&out_app)?;
    assert_eq!(app["outcome"], "approval_required");

    // 3. Pre-release passes, post-release HttpProbe returns 503 -> exit 1, ReleaseFailed.
    std::fs::write(&gate_mode_file, "pass")?;
    let (rc_post, out_post, _) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "deploy",
            "--env",
            "staging",
            "--sha",
            &v1_sha,
        ],
        &[("PATH", &test_path)],
    )?;
    assert_eq!(
        rc_post, 1,
        "expected exit 1 on post-release probe fail: {out_post}"
    );
    let post_ev: Value = serde_json::from_str(&out_post)?;
    assert_eq!(post_ev["outcome"], "release_failed");
    assert_eq!(post_ev["proof"]["post_release_gate"], "health-probe");

    // 4. Post-release HttpProbe returns 200 -> deploy v1 and v2 succeed cleanly, publishing GitHub commit status!
    http_healthy.store(true, Ordering::Relaxed);
    let (rc_v1, out_v1, err_v1) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "deploy",
            "--env",
            "staging",
            "--sha",
            &v1_sha,
        ],
        &[("PATH", &test_path)],
    )?;
    assert_eq!(rc_v1, 0, "staging v1 failed: {out_v1}\n{err_v1}");
    assert_eq!(
        serde_json::from_str::<Value>(&out_v1)?["outcome"],
        "succeeded"
    );

    let (rc_v2, out_v2, err_v2) = run_land(
        &["--state-dir", &sd_s, "deploy", "--env", "staging"],
        &[("PATH", &test_path)],
    )?;
    assert_eq!(rc_v2, 0, "staging v2 failed: {out_v2}\n{err_v2}");
    let v2_ev: Value = serde_json::from_str(&out_v2)?;
    assert_eq!(v2_ev["outcome"], "succeeded");
    assert_eq!(v2_ev["commit_sha"], v2_sha);

    let gh_calls = std::fs::read_to_string(&gh_log)?;
    assert!(
        gh_calls.contains(&format!("repos/acme/app/statuses/{v2_sha}"))
            && gh_calls.contains("context=staging/dedicated-release"),
        "expected gh commit status publish, got: {gh_calls}"
    );

    // 5. Declarative zero-build promote: `land deploy --env production` needs NO --build-cmd/--release-cmd!
    let (rc_prod, out_prod, err_prod) = run_land(
        &["--state-dir", &sd_s, "deploy", "--env", "production"],
        &[("PATH", &test_path)],
    )?;
    assert_eq!(rc_prod, 0, "promote to prod failed: {out_prod}\n{err_prod}");
    let prod_ev: Value = serde_json::from_str(&out_prod)?;
    assert_eq!(prod_ev["outcome"], "promoted");
    assert_eq!(prod_ev["commit_sha"], v2_sha);
    assert_eq!(prod_ev["build_seconds"], 0.0);
    let prod_received: Value = serde_json::from_str(&std::fs::read_to_string(&prod_manifest_log)?)?;
    assert_eq!(prod_received["digest"], format!("sha256:{v2_sha}"));

    // 6. Declarative zero-build rollback: `land rollback --env staging` needs NO --release-cmd!
    let (rc_rb, out_rb, err_rb) = run_land(
        &["--state-dir", &sd_s, "rollback", "--env", "staging"],
        &[("PATH", &test_path)],
    )?;
    assert_eq!(rc_rb, 0, "rollback staging failed: {out_rb}\n{err_rb}");
    let rb_ev: Value = serde_json::from_str(&out_rb)?;
    assert_eq!(rb_ev["outcome"], "rolled_back");
    assert_eq!(rb_ev["commit_sha"], v1_sha);

    stop_http.store(true, Ordering::Relaxed);
    let _ = http_thread.join();
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn systemd_binary_releaser_installs_verifies_proc_exe_and_rolls_back_on_failure() -> TestResult {
    let tmp = tempfile::tempdir()?;
    let install_dir = tmp.path().join("bin-dest");
    std::fs::create_dir_all(&install_dir)?;

    // Use two real ELF binaries with distinct SHA256 digests (`sleep` or `land` + `land-sim`).
    let v1_src = tmp.path().join("artifact-v1");
    let v2_src = tmp.path().join("artifact-v2");
    std::fs::copy(env!("CARGO_BIN_EXE_land"), &v1_src)?;
    let sleep_bin = Path::new("/usr/bin/sleep");
    if sleep_bin.is_file() {
        std::fs::copy(sleep_bin, &v2_src)?;
    } else {
        std::fs::copy("/bin/sleep", &v2_src)?;
    }
    let v1_hash = sha256_file(&v1_src)?;
    let v2_hash = sha256_file(&v2_src)?;
    assert_ne!(v1_hash, v2_hash);

    // 1. Install v1 (no service): atomic install + symlink + SHA256 verification.
    let no_svc_releaser = SystemdBinaryReleaser::new(
        "demo-bin".to_owned(),
        install_dir.to_string_lossy().into_owned(),
        vec!["demo-alias".to_owned()],
        vec!["localhost".to_owned()],
        None,
        None,
        SystemdScope::User,
        0,
        30.0,
    );
    let r1 = no_svc_releaser.release(
        "sha-v1",
        &json!({"binary_path": v1_src, "sha256": v1_hash}),
        None,
    )?;
    assert!(r1.ok, "v1 install failed: {}", r1.output);
    assert_eq!(sha256_file(&install_dir.join("demo-bin"))?, v1_hash);
    assert_eq!(
        std::fs::read_link(install_dir.join("demo-alias"))?,
        PathBuf::from("demo-bin")
    );

    // 2. Fake systemctl on PATH that fails health (reports NRestarts jumping from 0 -> 1).
    let fake_bin = tmp.path().join("fake-systemd");
    std::fs::create_dir_all(&fake_bin)?;
    let pid_file = tmp.path().join("svc.pid");
    let count_file = tmp.path().join("restarts.count");
    let mode_file = tmp.path().join("svc.mode");
    std::fs::write(&mode_file, "unhealthy")?;
    write_executable(
        &fake_bin.join("systemctl"),
        &format!(
            "#!/bin/sh\n\
             mode=$(cat '{mode}')\n\
             shift # --user\n\
             cmd=\"$1\"; shift\n\
             case \"$cmd\" in\n\
               restart)\n\
                 old_pid=$(cat '{pid}' 2>/dev/null || true)\n\
                 if [ -n \"$old_pid\" ] && [ \"$old_pid\" != '0' ]; then kill \"$old_pid\" 2>/dev/null || true; fi\n\
                 echo 0 > '{cnt}'\n\
                 if [ \"$mode\" = 'healthy' ]; then\n\
                   '{bin}' 5 </dev/null >/dev/null 2>&1 &\n\
                   echo $! > '{pid}'\n\
                 else\n\
                   echo 0 > '{pid}'\n\
                 fi\n\
                 exit 0\n\
                 ;;\n\
               is-active)\n\
                 if [ \"$mode\" = 'healthy' ]; then echo active; else echo activating; fi\n\
                 exit 0\n\
                 ;;\n\
               show)\n\
                 if [ \"$2\" = '-p' ] && [ \"$3\" = 'ExecMainPID' ]; then cat '{pid}'; exit 0; fi\n\
                 if [ \"$2\" = '-p' ] && [ \"$3\" = 'NRestarts' ]; then cat '{cnt}'; exit 0; fi\n\
                 exit 0\n\
                 ;;\n\
             esac\n\
             exit 0\n",
            mode = mode_file.display(),
            pid = pid_file.display(),
            cnt = count_file.display(),
            bin = install_dir.join("demo-bin").display(),
        ),
    )?;
    write_executable(
        &fake_bin.join("journalctl"),
        "#!/bin/sh\necho 'fake journal'\n",
    )?;

    // Run unhealthy upgrade to v2 via CLI `land deploy` with custom PATH so we don't mutate process env.
    let orig_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".to_owned());
    let custom_path = format!("{}:{orig_path}", fake_bin.display());
    let (_origin, wt) = setup_git_pair(tmp.path(), "svc-app")?;
    let wt_s = wt.to_string_lossy().into_owned();
    let sd = wt.join(".land");
    let sd_s = sd.to_string_lossy().into_owned();
    let (rc_i, out_i, err_i) = run_land(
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
    assert_eq!(rc_i, 0, "init failed: {out_i}\n{err_i}");

    let cfg_path = sd.join("config.json");
    let mut cfg: LandConfig = serde_json::from_str(&std::fs::read_to_string(&cfg_path)?)?;
    cfg.environments.insert(
        "local".to_owned(),
        DeployEnvConfig {
            auto: false,
            promote_from: None,
            builder: BuilderSpec::Shell {
                cmd: format!(
                    "printf 'DEPLOY_MANIFEST={{\"commit_sha\":\"%s\",\"binary_path\":\"{}\",\"sha256\":\"{}\"}}\\n' '{{sha}}'",
                    v2_src.display(),
                    v2_hash
                ),
                timeout_seconds: 30.0,
            },
            releaser: ReleaserSpec::SystemdBinary {
                binary_name: "demo-bin".to_owned(),
                install_dir: install_dir.to_string_lossy().into_owned(),
                symlinks: vec!["demo-alias".to_owned()],
                hosts: vec!["localhost".to_owned()],
                service: Some("demo.service".to_owned()),
                service_host: Some("localhost".to_owned()),
                service_scope: SystemdScope::User,
                health_seconds: 0,
                timeout_seconds: 30.0,
            },
            lock: DeployLockSpec::File {
                path: None,
                wait_seconds: 2,
            },
            gates: Vec::new(),
            proof_publisher: ProofPublisherSpec::None,
            poll_seconds: 5.0,
            coalesce_seconds: 0.0,
            max_failures: 3,
        },
    );
    std::fs::write(&cfg_path, serde_json::to_string_pretty(&cfg)?)?;

    // Unhealthy deploy must fail AND automatically restore v1_hash from .prev!
    let (rc_fail, out_fail, _) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "deploy",
            "--env",
            "local",
            "--sha",
            "sha-v2-bad",
        ],
        &[("PATH", &custom_path)],
    )?;
    assert_eq!(rc_fail, 1, "expected unhealthy deploy failure: {out_fail}");
    let fail_ev: Value = serde_json::from_str(&out_fail)?;
    assert_eq!(fail_ev["outcome"], "release_failed");
    assert_eq!(fail_ev["proof"]["rolled_back"], true);
    assert_eq!(
        sha256_file(&install_dir.join("demo-bin"))?,
        v1_hash,
        "failed deploy must restore v1 binary from .prev"
    );

    // Healthy deploy launches real ELF binary (sleep 30) so /proc/$pid/exe matches v2_hash!
    std::fs::write(&mode_file, "healthy")?;
    let (rc_ok, out_ok, err_ok) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "deploy",
            "--env",
            "local",
            "--sha",
            "sha-v2-good",
        ],
        &[("PATH", &custom_path)],
    )?;
    if let Ok(pid_txt) = std::fs::read_to_string(&pid_file) {
        let _ = Command::new("kill").arg(pid_txt.trim()).output();
    }
    assert_eq!(
        rc_ok, 0,
        "expected healthy deploy success: {out_ok}\n{err_ok}"
    );
    let ok_ev: Value = serde_json::from_str(&out_ok)?;
    assert_eq!(ok_ev["outcome"], "succeeded");
    assert_eq!(sha256_file(&install_dir.join("demo-bin"))?, v2_hash);
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn ssh_manifest_releaser_filters_images_retries_transient_and_classifies_acl() -> TestResult {
    let tmp = tempfile::tempdir()?;
    let fake_bin = tmp.path().join("fake-ts");
    std::fs::create_dir_all(&fake_bin)?;
    let attempts_file = tmp.path().join("attempts");
    let stdin_capture = tmp.path().join("stdin.json");
    let mode_file = tmp.path().join("mode");
    std::fs::write(&attempts_file, "0")?;
    std::fs::write(&mode_file, "retry_then_pass")?;

    write_executable(
        &fake_bin.join("tailscale"),
        &format!(
            "#!/bin/sh\n\
             n=$(cat '{att}')\n\
             n=$((n + 1))\n\
             echo \"$n\" > '{att}'\n\
             cat > '{cap}'\n\
             mode=$(cat '{mode}')\n\
             if [ \"$mode\" = 'acl' ]; then\n\
               echo 'tailnet policy does not permit ssh' >&2\n\
               exit 1\n\
             fi\n\
             if [ \"$mode\" = 'retry_then_pass' ] && [ \"$n\" -eq 1 ]; then\n\
               echo 'connection reset by peer' >&2\n\
               exit 255\n\
             fi\n\
             printf 'STAGING_RELEASE={{\"passing\":true,\"commit_sha\":\"sha-ssh-1\"}}\\n'\n\
             exit 0\n",
            att = attempts_file.display(),
            cap = stdin_capture.display(),
            mode = mode_file.display(),
        ),
    )?;

    // Run through CLI so PATH is isolated to the child process.
    let (_origin, wt) = setup_git_pair(tmp.path(), "ssh-app")?;
    let wt_s = wt.to_string_lossy().into_owned();
    let sd = wt.join(".land");
    let sd_s = sd.to_string_lossy().into_owned();
    let (rc_i, _, _) = run_land(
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
    assert_eq!(rc_i, 0);

    let cfg_path = sd.join("config.json");
    let mut cfg: LandConfig = serde_json::from_str(&std::fs::read_to_string(&cfg_path)?)?;
    cfg.environments.insert(
        "staging".to_owned(),
        DeployEnvConfig {
            auto: false,
            promote_from: None,
            builder: BuilderSpec::Shell {
                cmd: "printf 'DEPLOY_MANIFEST={\"commit_sha\":\"%s\",\"images\":{\"UI_IMAGE\":\"ui@sha256:1\",\"BE_IMAGE\":\"be@sha256:2\",\"EXTRA\":\"drop\"}}\\n' '{sha}'".to_owned(),
                timeout_seconds: 30.0,
            },
            releaser: ReleaserSpec::SshManifest {
                transport: SshTransport::TailscaleSsh,
                target: "ci-deploy@example-staging".to_owned(),
                command: vec!["release-staging".to_owned()],
                image_keys: vec!["UI_IMAGE".to_owned(), "BE_IMAGE".to_owned()],
                max_attempts: 2,
                retry_sleep_seconds: 0.0,
                timeout_seconds: 30.0,
            },
            lock: DeployLockSpec::None,
            gates: Vec::new(),
            proof_publisher: ProofPublisherSpec::None,
            poll_seconds: 5.0,
            coalesce_seconds: 0.0,
            max_failures: 3,
        },
    );
    std::fs::write(&cfg_path, serde_json::to_string_pretty(&cfg)?)?;

    let orig_path = std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".to_owned());
    let custom_path = format!("{}:{orig_path}", fake_bin.display());

    // 1. Transient failure on attempt 1 retries and succeeds on attempt 2; verifies image allowlist!
    let (rc, out, err) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "deploy",
            "--env",
            "staging",
            "--sha",
            "sha-ssh-1",
        ],
        &[("PATH", &custom_path)],
    )?;
    assert_eq!(rc, 0, "expected retry success: {out}\n{err}");
    assert_eq!(std::fs::read_to_string(&attempts_file)?.trim(), "2");
    let piped: Value = serde_json::from_str(&std::fs::read_to_string(&stdin_capture)?)?;
    assert_eq!(piped["images"]["UI_IMAGE"], "ui@sha256:1");
    assert_eq!(piped["images"]["BE_IMAGE"], "be@sha256:2");
    assert!(
        piped["images"].get("EXTRA").is_none(),
        "EXTRA key should be filtered out"
    );

    // 2. ACL denial fails fast on attempt 1 without retrying and tags failure_kind = acl_denied.
    std::fs::write(&attempts_file, "0")?;
    std::fs::write(&mode_file, "acl")?;
    let (rc_acl, out_acl, _) = run_land(
        &[
            "--state-dir",
            &sd_s,
            "deploy",
            "--env",
            "staging",
            "--sha",
            "sha-ssh-2",
        ],
        &[("PATH", &custom_path)],
    )?;
    assert_eq!(rc_acl, 1);
    assert_eq!(std::fs::read_to_string(&attempts_file)?.trim(), "1");
    let acl_ev: Value = serde_json::from_str(&out_acl)?;
    assert_eq!(acl_ev["proof"]["failure_kind"], "acl_denied");

    // Compile-time check that SshManifestReleaser is directly constructible.
    let _direct = SshManifestReleaser::new(
        SshTransport::Ssh,
        "host".to_owned(),
        vec!["release".to_owned()],
        Vec::new(),
        1,
        0.0,
        10.0,
    );
    Ok(())
}

#[test]
fn cargo_release_builder_builds_from_mirror_stashes_immutable_artifact_and_runs_preflight()
-> TestResult {
    let tmp = tempfile::tempdir()?;
    let (origin, wt) = setup_git_pair(tmp.path(), "mini-rust")?;
    std::fs::write(
        wt.join("Cargo.toml"),
        "[package]\nname = \"miniapp\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
    )?;
    std::fs::create_dir_all(wt.join("src"))?;
    std::fs::write(
        wt.join("src/main.rs"),
        "fn main() { println!(\"miniapp-ok\"); }\n",
    )?;
    run_git(&wt, &["add", "Cargo.toml", "src/main.rs"])?;
    run_git(&wt, &["commit", "-m", "add miniapp"])?;
    run_git(&wt, &["push", "origin", "main"])?;
    let sha = run_git(&wt, &["rev-parse", "HEAD"])?;

    let state_dir = tmp.path().join("state");
    let builder = CargoReleaseBuilder::new(
        state_dir.clone(),
        "miniapp".to_owned(),
        None,
        Vec::new(),
        Some("{bin} | grep -q miniapp-ok".to_owned()),
        None,
        120.0,
    );
    let res = builder.build(&origin, &sha, None)?;
    assert!(res.ok, "cargo release build failed: {}", res.output);
    let manifest = res.manifest.ok_or("missing manifest")?;
    assert_eq!(manifest["commit_sha"], sha);
    assert_eq!(manifest["binary"], "miniapp");
    let art_path = PathBuf::from(
        manifest["binary_path"]
            .as_str()
            .ok_or("missing binary_path")?,
    );
    assert!(
        art_path.is_file(),
        "stashed artifact missing: {}",
        art_path.display()
    );
    assert!(art_path.starts_with(state_dir.join("artifacts")));
    let disk_hash = sha256_file(&art_path)?;
    assert_eq!(manifest["sha256"], disk_hash);
    Ok(())
}

#[test]
fn cargo_release_fleet_mode_roundtrips_config_and_falls_back_cleanly_to_local_when_pinned_local()
-> TestResult {
    let raw = r#"{
        "kind": "cargo_release",
        "binary": "app",
        "features": ["extra"],
        "build_mode": "fleet",
        "build_backend": "worker-2"
    }"#;
    let parsed: BuilderSpec = serde_json::from_str(raw)?;
    match parsed {
        BuilderSpec::CargoRelease {
            binary,
            build_mode,
            build_backend,
            ..
        } => {
            assert_eq!(binary, "app");
            assert_eq!(build_mode, CargoBuildMode::Fleet);
            assert_eq!(build_backend.as_deref(), Some("worker-2"));
        }
        other => return Err(format!("unexpected builder spec: {other:?}").into()),
    }

    // Legacy configs omitting build_mode default cleanly to CargoBuildMode::Local.
    let legacy: BuilderSpec = serde_json::from_str(r#"{"kind":"cargo_release","binary":"land"}"#)?;
    assert!(matches!(
        legacy,
        BuilderSpec::CargoRelease {
            build_mode: CargoBuildMode::Local,
            build_backend: None,
            ..
        }
    ));

    // Explicit local backend under Fleet mode compiles locally from the real mirror without SSH.
    let tmp = tempfile::tempdir()?;
    let (origin, wt) = setup_git_pair(tmp.path(), "mini-fleet-fallback")?;
    std::fs::write(
        wt.join("Cargo.toml"),
        "[package]\nname = \"minifleet\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
    )?;
    std::fs::create_dir_all(wt.join("src"))?;
    std::fs::write(wt.join("src/main.rs"), "fn main() { println!(\"ok\"); }\n")?;
    run_git(&wt, &["add", "Cargo.toml", "src/main.rs"])?;
    run_git(&wt, &["commit", "-m", "init"])?;
    run_git(&wt, &["push", "origin", "main"])?;
    let sha = run_git(&wt, &["rev-parse", "HEAD"])?;

    let state_dir = tmp.path().join("state");
    let builder = CargoReleaseBuilder::new(
        state_dir,
        "minifleet".to_owned(),
        None,
        Vec::new(),
        None,
        None,
        120.0,
    )
    .with_build_mode(CargoBuildMode::Fleet, Some("local".to_owned()));
    let res = builder.build(&origin, &sha, None)?;
    assert!(res.ok, "local fallback build failed: {}", res.output);
    let manifest = res.manifest.ok_or("missing manifest")?;
    assert!(manifest.get("build_host").is_none());
    Ok(())
}
