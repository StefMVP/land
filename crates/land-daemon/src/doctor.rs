//! Cross-repo `land top` and `land doctor` diagnostics.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use land_adapters::lock::RepoLock;
use land_adapters::which_bin;
use land_core::domain::{
    BuilderSpec, LandConfig, ReleaserSpec, Result, SubmissionStatus, resolve_trace_id_from_env,
};
use land_core::ports::GitPort;
use land_core::registry::{RepoEntry, RepoRegistry, load_config};
use land_core::store::QueueDb;
use land_git::CliGitAdapter;
use serde::Serialize;

use crate::ipc::{IpcRequest, IpcResponse, ping_sync};
use crate::lint;

/// Per-repo health and queue snapshot for `land top` / `land doctor`.
#[derive(Debug, Clone, Serialize)]
pub struct RepoHealth {
    pub name: String,
    pub state_dir: PathBuf,
    pub enabled: bool,
    pub locked: bool,
    pub queued: u64,
    pub verifying: u64,
    pub landed: u64,
    pub rejected: u64,
    pub pending_wakes: u64,
    pub running_deploys: u64,
    pub stale_sub_refs: usize,
    pub checks_toml: bool,
    pub verify_adapter: String,
    pub latest_trace_id: Option<String>,
    pub findings: Vec<String>,
}

/// Availability entry for one required or optional external adapter.
#[derive(Debug, Clone, Serialize)]
pub struct AdapterCheck {
    pub name: String,
    pub required: bool,
    pub available: bool,
}

/// Top-level `land doctor` / `land top` report.
#[derive(Debug, Clone, Serialize)]
pub struct DoctorReport {
    pub daemon_online: bool,
    pub daemon_pid: Option<u32>,
    pub daemon_uptime_seconds: Option<u64>,
    pub trace_id: Option<String>,
    pub adapters: Vec<AdapterCheck>,
    pub repos: Vec<RepoHealth>,
    /// Machine-level findings, such as a fragile `landd` unit.
    pub findings: Vec<String>,
    pub total_findings: usize,
}

/// Collect live health across `landd` and every repo in `repos.toml`.
pub fn collect_doctor(registry_path: &Path, socket_path: &Path) -> Result<DoctorReport> {
    let status = ping_sync(socket_path, &IpcRequest::Status);
    let (daemon_online, daemon_pid, daemon_uptime_seconds) = match status {
        Some(IpcResponse::Status {
            pid,
            uptime_seconds,
            ..
        }) => (true, Some(pid), Some(uptime_seconds)),
        Some(IpcResponse::Ok { .. } | IpcResponse::Error { .. }) | None => (false, None, None),
    };

    let adapters = vec![
        AdapterCheck {
            name: "git".to_owned(),
            required: true,
            available: which_bin("git").is_some(),
        },
        AdapterCheck {
            name: "ssh-keygen".to_owned(),
            required: true,
            available: which_bin("ssh-keygen").is_some(),
        },
        AdapterCheck {
            name: "fleet".to_owned(),
            required: false,
            available: which_bin("fleet").is_some(),
        },
        AdapterCheck {
            name: "hc".to_owned(),
            required: false,
            available: which_bin("hc").is_some(),
        },
        AdapterCheck {
            name: "repo-guard".to_owned(),
            required: false,
            available: which_bin("repo-guard").is_some(),
        },
    ];

    let reg = RepoRegistry::load(registry_path)?;
    let mut repos = Vec::new();
    let mut total_findings = 0usize;
    let mut registered_state_dirs: HashSet<PathBuf> = HashSet::new();
    let mut search_roots: Vec<PathBuf> = Vec::new();

    for entry in reg.repos {
        registered_state_dirs.insert(canonical_or_self(&entry.state_dir));
        if let Some(parent) = entry.repo_path.parent() {
            let p = canonical_or_self(parent);
            if !search_roots.contains(&p) {
                search_roots.push(p);
            }
        }
        let health = inspect_repo(entry);
        total_findings += health.findings.len();
        repos.push(health);
    }

    let mut findings: Vec<String> = std::fs::read_to_string(landd_unit_path())
        .ok()
        .and_then(|unit| lint::fragile_service_exec(&unit))
        .into_iter()
        .collect();
    findings.extend(find_unregistered_local_repos(
        &registered_state_dirs,
        &search_roots,
        registry_path,
    ));
    total_findings += findings.len();

    Ok(DoctorReport {
        daemon_online,
        daemon_pid,
        daemon_uptime_seconds,
        trace_id: resolve_trace_id_from_env(),
        adapters,
        repos,
        findings,
        total_findings,
    })
}

fn scan_fleet_route_scripts(cfg: &LandConfig, state_dir: &Path) -> Vec<String> {
    let mut findings = Vec::new();
    let mut fields: Vec<(String, &str)> = vec![
        ("verify_cmd".to_owned(), &cfg.verify_cmd),
        ("pre_submit_cmd".to_owned(), &cfg.pre_submit_cmd),
    ];
    if let Some(deploy) = &cfg.deploy {
        fields.push(("deploy.build_cmd".to_owned(), &deploy.build_cmd));
    }
    for (env_name, env_cfg) in &cfg.environments {
        if let BuilderSpec::Shell { cmd, .. } = &env_cfg.builder {
            fields.push((format!("environments.{env_name}.builder.cmd"), cmd));
        }
        if let ReleaserSpec::Shell { cmd, .. } = &env_cfg.releaser {
            fields.push((format!("environments.{env_name}.releaser.cmd"), cmd));
        }
    }
    for (field, cmd) in fields {
        for script_path in lint::extract_land_script_paths(cmd, state_dir) {
            let Ok(content) = std::fs::read_to_string(&script_path) else {
                continue;
            };
            let script_name = script_path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("script");
            if let Some(finding) = lint::stale_fleet_route_parser(&field, script_name, &content) {
                findings.push(finding);
            }
        }
    }
    findings
}

#[allow(clippy::too_many_lines)]
fn inspect_repo(entry: RepoEntry) -> RepoHealth {
    let mut findings = Vec::new();
    let locked = RepoLock::is_locked(&entry.state_dir);
    if entry.enabled && !locked {
        findings.push("no active daemon lock on .land/daemon.lock".to_owned());
    }
    let checks_path = entry.repo_path.join("checks.toml");
    let checks_toml = checks_path.is_file();

    let (
        queued,
        verifying,
        landed,
        rejected,
        pending_wakes,
        running_deploys,
        stale_sub_refs,
        verify_adapter,
        latest_trace_id,
    ) = match load_config(&entry.state_dir) {
        Ok(cfg) => {
            if let Ok(text) = std::fs::read_to_string(&checks_path) {
                findings.extend(lint::checks_without_install(
                    &text,
                    &cfg.verify_cmd,
                    cfg.no_ephemeral_worktree,
                ));
            }
            let verify_scripts: Vec<String> =
                lint::extract_land_script_paths(&cfg.verify_cmd, &entry.state_dir)
                    .into_iter()
                    .filter_map(|p| std::fs::read_to_string(p).ok())
                    .collect();
            if let Some(bypass) = lint::verify_bypasses_fleet_gate(
                checks_toml,
                &cfg.verify_cmd,
                &verify_scripts,
                cfg.allow_verify_bypass_gate,
            ) {
                findings.push(bypass);
            }
            findings.extend(scan_fleet_route_scripts(&cfg, &entry.state_dir));

            let stale_refs = CliGitAdapter::count_submission_refs(&cfg.mirror_path);
            if stale_refs > 50 {
                findings.push(format!("{stale_refs} unpruned refs/land/* in mirror.git"));
            }
            let adapter_str = format!("{:?}", cfg.verify_adapter).to_ascii_lowercase();
            match QueueDb::open(&cfg.db_path) {
                Ok(db) => {
                    let metrics = db.metrics().ok();
                    let queued_n = metrics
                        .as_ref()
                        .and_then(|x| x.submissions.get(SubmissionStatus::Queued.as_str()))
                        .copied()
                        .unwrap_or(0);
                    let verifying_n = metrics
                        .as_ref()
                        .and_then(|x| x.submissions.get(SubmissionStatus::Verifying.as_str()))
                        .copied()
                        .unwrap_or(0);
                    let landed_n = metrics.as_ref().map_or(0, |x| x.landed_commits);
                    let rejected_n = metrics
                        .as_ref()
                        .and_then(|x| x.submissions.get(SubmissionStatus::Rejected.as_str()))
                        .copied()
                        .unwrap_or(0);
                    let pending_w = metrics.as_ref().map_or(0, |x| x.pending_notifications);
                    let running_d = db.count_running_deploys().unwrap_or(0);
                    if running_d > 0 && !locked {
                        findings.push(format!("{running_d} zombie running deploy rows"));
                    }
                    if verifying_n > 0 && !locked {
                        findings.push(format!("{verifying_n} stuck verifying submissions"));
                    }
                    let now = unix_now();
                    let queued_at: Vec<f64> = db
                        .next_queued(10_000, None, &[])
                        .unwrap_or_default()
                        .iter()
                        .map(|s| s.submitted_at)
                        .collect();
                    findings.extend(lint::stalled_queue(now, &queued_at, verifying_n));
                    let wakes_at: Vec<f64> = db
                        .pending_notifications()
                        .unwrap_or_default()
                        .iter()
                        .map(|s| s.updated_at)
                        .collect();
                    findings.extend(lint::stalled_wakes(now, &wakes_at));

                    if let Ok(recent_subs) = db.list_submissions(lint::REJECT_RATE_WINDOW)
                        && let Some(finding) = lint::high_rejection_rate(&recent_subs)
                    {
                        findings.push(finding);
                    }
                    if let Ok(recent_deploys) = db.list_deploys(50) {
                        findings.extend(lint::consecutive_deploy_failures(&recent_deploys));
                    }

                    let latest_trace = db.latest_trace_id().ok().flatten();

                    (
                        queued_n,
                        verifying_n,
                        landed_n,
                        rejected_n,
                        pending_w,
                        running_d,
                        stale_refs,
                        adapter_str,
                        latest_trace,
                    )
                }
                Err(e) => {
                    findings.push(format!("cannot open queue.db: {e}"));
                    (0, 0, 0, 0, 0, 0, stale_refs, adapter_str, None)
                }
            }
        }
        Err(e) => {
            findings.push(format!("missing/invalid config.json: {e}"));
            (0, 0, 0, 0, 0, 0, 0, "unknown".to_owned(), None)
        }
    };

    RepoHealth {
        name: entry.name,
        state_dir: entry.state_dir,
        enabled: entry.enabled,
        locked,
        queued,
        verifying,
        landed,
        rejected,
        pending_wakes,
        running_deploys,
        stale_sub_refs,
        checks_toml,
        verify_adapter,
        latest_trace_id,
        findings,
    }
}

fn canonical_or_self(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

fn find_unregistered_local_repos(
    registered_state_dirs: &HashSet<PathBuf>,
    search_roots: &[PathBuf],
    registry_path: &Path,
) -> Vec<String> {
    let mut discovered: Vec<PathBuf> = Vec::new();
    let mut seen_state_dirs: HashSet<PathBuf> = HashSet::new();

    for root in search_roots {
        let Ok(entries) = std::fs::read_dir(root) else {
            continue;
        };
        for ent in entries.flatten() {
            let repo_dir = ent.path();
            if !repo_dir.is_dir() {
                continue;
            }
            let name = ent.file_name();
            let name_str = name.to_string_lossy();
            if name_str.starts_with('.')
                || matches!(
                    name_str.as_ref(),
                    "_archive" | "target" | "node_modules" | "dist" | "build"
                )
            {
                continue;
            }
            let state_dir = repo_dir.join(".land");
            if state_dir.join("config.json").is_file() {
                let canon = canonical_or_self(&state_dir);
                if !registered_state_dirs.contains(&canon) && seen_state_dirs.insert(canon) {
                    discovered.push(repo_dir);
                }
            }
        }
    }

    discovered.sort();
    discovered
        .into_iter()
        .map(|repo_dir| {
            format!(
                "unregistered local land repo: {} has .land/config.json but is missing from {} (run `land init --repo {} --register`)",
                repo_dir.display(),
                registry_path.display(),
                repo_dir.display(),
            )
        })
        .collect()
}

fn unix_now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

fn landd_unit_path() -> PathBuf {
    let config = std::env::var("XDG_CONFIG_HOME")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .map_or_else(
            || PathBuf::from(std::env::var("HOME").unwrap_or_default()).join(".config"),
            PathBuf::from,
        );
    config.join("systemd/user/landd.service")
}

/// Safely prune stale `refs/land/sub/*` refs across all registered mirrors (never touches queued/verifying refs).
pub fn prune_stale_refs(registry_path: &Path) -> Result<usize> {
    let reg = RepoRegistry::load(registry_path)?;
    let mut pruned = 0usize;
    for entry in reg.repos {
        let Ok(cfg) = load_config(&entry.state_dir) else {
            continue;
        };
        if !cfg.mirror_path.exists() {
            continue;
        }
        let active: HashSet<String> = QueueDb::open(&cfg.db_path)
            .ok()
            .and_then(|db| db.list_submissions(500).ok())
            .map(|subs| {
                subs.into_iter()
                    .filter(|s| !s.status.is_terminal())
                    .map(|s| s.source_ref)
                    .collect()
            })
            .unwrap_or_default();
        let Ok(raw) = CliGitAdapter::run_git(
            &cfg.mirror_path,
            &["for-each-ref", "--format=%(refname)", "refs/land/sub/"],
        ) else {
            continue;
        };
        for ref_name in raw.lines().map(str::trim).filter(|l| !l.is_empty()) {
            if !active.contains(ref_name) {
                let _ = CliGitAdapter.prune_submission_ref(&cfg.mirror_path, ref_name);
                pruned += 1;
            }
        }
    }
    Ok(pruned)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use land_core::domain::{DeployConfig, DeployStatus, PrePushGateMode, VerifyAdapterKind};
    use land_core::store::EnqueueParams;

    use super::*;

    fn write_fixture_repo(
        root: &Path,
        verify_cmd: String,
        pre_submit_cmd: String,
        deploy_build_cmd: Option<String>,
    ) -> std::result::Result<(RepoEntry, QueueDb, RepoLock), Box<dyn std::error::Error>> {
        let repo_path = root.join("app");
        let state_dir = repo_path.join(".land");
        std::fs::create_dir_all(&state_dir)?;
        let db_path = state_dir.join("queue.db");
        let cfg = LandConfig {
            mirror_path: state_dir.join("mirror.git"),
            remote_url: "git@github.com:acme/app.git".to_owned(),
            branch: "main".to_owned(),
            db_path: db_path.clone(),
            signing_key_path: state_dir.join("land_ed25519"),
            max_batch: 6,
            verify_cmd,
            pre_submit_cmd,
            autofix_cmd: String::new(),
            batch_coalesce_seconds: 0.0,
            burst_coalesce_seconds: 0.0,
            max_interrupts: 3,
            regen_prefixes: Vec::new(),
            regen_cmd: String::new(),
            no_ephemeral_worktree: false,
            parallel_bisect: false,
            speculative_pipeline: false,
            verify_adapter: VerifyAdapterKind::Local,
            pre_submit_adapter: VerifyAdapterKind::Local,
            pre_push_gate: PrePushGateMode::Private,
            allow_verify_bypass_gate: false,
            deploy: deploy_build_cmd.map(|build_cmd| DeployConfig {
                env: "staging".to_owned(),
                build_cmd,
                release_cmd: String::new(),
                poll_seconds: 5.0,
                coalesce_seconds: 0.0,
                max_failures: 3,
                build_timeout: 600.0,
            }),
            environments: BTreeMap::new(),
        };
        std::fs::write(
            state_dir.join("config.json"),
            serde_json::to_string_pretty(&cfg)?,
        )?;
        let db = QueueDb::open(&db_path)?;
        let lock = RepoLock::try_acquire(&state_dir)?;
        let entry = RepoEntry {
            name: "app".to_owned(),
            repo_path,
            state_dir,
            enabled: true,
            poll_seconds_ms: 2000,
        };
        Ok((entry, db, lock))
    }

    #[test]
    fn doctor_flags_high_rejection_rate_and_passes_when_healthy()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let (entry, db, _lock) =
            write_fixture_repo(tmp.path(), "true".to_owned(), String::new(), None)?;

        // Seed 12 submissions: 4 rejected (33.3% > 25%), 8 landed.
        for i in 1..=12i64 {
            let sha = format!("sha-{i:04}");
            let rf = format!("refs/land/sub/{sha}");
            let id = db.enqueue(&EnqueueParams {
                commit_sha: &sha,
                source_ref: &rf,
                agent: "test",
                title: "change",
                proof_ref: "",
                lane: "default",
                priority: 0,
                notify_session: "",
                trace_id: None,
                now: 1000.0,
            })?;
            if i <= 4 {
                let reason = if i <= 3 {
                    "verify_failed (exit 1): FAIL rust-clippy"
                } else {
                    "merge_conflict: Cargo.toml"
                };
                db.mark_rejected(id, reason, 1001.0)?;
            } else {
                let mut map = BTreeMap::new();
                map.insert(id, sha);
                db.mark_landed(&[id], &map, 1001.0)?;
            }
        }

        let broken = inspect_repo(entry.clone());
        assert_eq!(broken.findings.len(), 1, "{:?}", broken.findings);
        assert!(
            broken.findings[0].contains("4/12 (33.3%)")
                && broken.findings[0].contains("FAIL rust-clippy"),
            "{}",
            broken.findings[0]
        );

        // Land 8 more submissions so window of 20 has 4/20 = 20.0% <= 25% -> passes cleanly.
        for i in 13..=20i64 {
            let sha = format!("sha-{i:04}");
            let rf = format!("refs/land/sub/{sha}");
            let id = db.enqueue(&EnqueueParams {
                commit_sha: &sha,
                source_ref: &rf,
                agent: "test",
                title: "good",
                proof_ref: "",
                lane: "default",
                priority: 0,
                notify_session: "",
                trace_id: None,
                now: 1010.0,
            })?;
            let mut map = BTreeMap::new();
            map.insert(id, sha);
            db.mark_landed(&[id], &map, 1011.0)?;
        }

        let fixed = inspect_repo(entry);
        assert!(
            fixed.findings.is_empty(),
            "expected healthy repo after recovery: {:?}",
            fixed.findings
        );
        Ok(())
    }

    #[test]
    fn doctor_flags_stale_fleet_route_parsers_across_verify_presubmit_and_deploy_scripts()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let state_dir = tmp.path().join("app/.land");
        std::fs::create_dir_all(&state_dir)?;
        let verify_sh = state_dir.join("verify-local.sh");
        let pre_sh = state_dir.join("pre-submit.sh");
        let build_sh = state_dir.join("build-images.sh");

        let broken_script = "#!/bin/sh\n\
            fleet route --json | python3 -c 't.get(\"online\") or t.get(\"draining\")'\n";
        std::fs::write(&verify_sh, broken_script)?;
        std::fs::write(&pre_sh, broken_script)?;
        std::fs::write(&build_sh, broken_script)?;

        let (entry, _db, _lock) = write_fixture_repo(
            tmp.path(),
            format!("{} {{base}} {{head}}", verify_sh.display()),
            format!("{} {{repo}} {{rev}}", pre_sh.display()),
            Some(format!("{} {{sha}} {{mirror}}", build_sh.display())),
        )?;

        let broken = inspect_repo(entry.clone());
        assert_eq!(broken.findings.len(), 3, "{:?}", broken.findings);
        assert!(
            broken
                .findings
                .iter()
                .any(|f| f.contains("verify_cmd script verify-local.sh"))
        );
        assert!(
            broken
                .findings
                .iter()
                .any(|f| f.contains("pre_submit_cmd script pre-submit.sh"))
        );
        assert!(
            broken
                .findings
                .iter()
                .any(|f| f.contains("deploy.build_cmd script build-images.sh"))
        );

        let fixed_script = "#!/bin/sh\n\
            fleet route --json | python3 -c 't.get(\"availability\") == \"online\"'\n";
        std::fs::write(&verify_sh, fixed_script)?;
        std::fs::write(&pre_sh, fixed_script)?;
        std::fs::write(&build_sh, fixed_script)?;

        let fixed = inspect_repo(entry);
        assert!(
            fixed.findings.is_empty(),
            "expected 0 findings after migrating scripts to availability: {:?}",
            fixed.findings
        );
        Ok(())
    }

    #[test]
    fn doctor_flags_three_consecutive_deploy_failures_and_clears_after_success()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let (entry, db, _lock) =
            write_fixture_repo(tmp.path(), "true".to_owned(), String::new(), None)?;

        for (idx, status) in [
            DeployStatus::BuildFailed,
            DeployStatus::ReleaseFailed,
            DeployStatus::ReleaseFailed,
        ]
        .into_iter()
        .enumerate()
        {
            let sha = format!("deadbeef{idx:04}");
            let did = db.create_deploy(&sha, "staging", None, 1000.0)?;
            db.finish_deploy(
                did,
                status,
                None,
                Some(1.0),
                None,
                None,
                "deploy failed",
                1005.0,
            )?;
        }

        let broken = inspect_repo(entry.clone());
        assert_eq!(broken.findings.len(), 1, "{:?}", broken.findings);
        assert!(
            broken.findings[0].contains("deploy env 'staging' has 3 consecutive failures"),
            "{}",
            broken.findings[0]
        );

        let ok_id = db.create_deploy("cafebabe0001", "staging", None, 1020.0)?;
        db.finish_deploy(
            ok_id,
            DeployStatus::Succeeded,
            None,
            Some(1.0),
            Some(1.0),
            None,
            "ok",
            1025.0,
        )?;

        let fixed = inspect_repo(entry);
        assert!(
            fixed.findings.is_empty(),
            "expected 0 findings after succeeded deploy: {:?}",
            fixed.findings
        );
        Ok(())
    }

    #[test]
    fn doctor_flags_checks_toml_bypass_and_unregistered_sibling_repo()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let (entry, _db, _lock) = write_fixture_repo(
            tmp.path(),
            "bash scripts/custom.sh".to_owned(),
            String::new(),
            None,
        )?;
        std::fs::write(entry.repo_path.join("checks.toml"), "presets = []\n")?;

        let bypass = inspect_repo(entry.clone());
        assert!(
            bypass
                .findings
                .iter()
                .any(|f| f.contains("bypasses `fleet gate`")),
            "expected bypass finding, got: {:?}",
            bypass.findings
        );

        // Create an unregistered sibling repo with .land/config.json.
        let orphan_land = tmp.path().join("orphan-repo/.land");
        std::fs::create_dir_all(&orphan_land)?;
        std::fs::write(orphan_land.join("config.json"), "{}\n")?;

        // Also create an _archive repo that must be ignored.
        let archived = tmp.path().join("_archive/old/.land");
        std::fs::create_dir_all(&archived)?;
        std::fs::write(archived.join("config.json"), "{}\n")?;

        let reg_path = tmp.path().join("repos.toml");
        let mut reg = RepoRegistry::default();
        reg.upsert(entry.clone());
        reg.save(&reg_path)?;

        let report = collect_doctor(&reg_path, &tmp.path().join("missing.sock"))?;
        assert!(
            report
                .findings
                .iter()
                .any(|f| f.contains("unregistered local land repo") && f.contains("orphan-repo")),
            "expected unregistered orphan-repo finding, got: {:?}",
            report.findings
        );
        assert!(
            !report.findings.iter().any(|f| f.contains("_archive")),
            "must ignore _archive dirs: {:?}",
            report.findings
        );
        Ok(())
    }
}
