//! Cross-repo `land top` and `land doctor` diagnostics.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use land_adapters::lock::RepoLock;
use land_adapters::which_bin;
use land_core::domain::{Result, SubmissionStatus};
use land_core::ports::GitPort;
use land_core::registry::{RepoRegistry, load_config};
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

    for entry in reg.repos {
        let mut findings = Vec::new();
        let locked = RepoLock::is_locked(&entry.state_dir);
        if entry.enabled && !locked {
            findings.push("no active daemon lock on .land/daemon.lock".to_owned());
        }
        let checks_path = entry.repo_path.join("checks.toml");
        let checks_toml = checks_path.is_file();
        if let (Ok(text), Ok(cfg)) = (
            std::fs::read_to_string(&checks_path),
            load_config(&entry.state_dir),
        ) {
            findings.extend(lint::checks_without_install(
                &text,
                &cfg.verify_cmd,
                cfg.no_ephemeral_worktree,
            ));
        }

        let (
            queued,
            verifying,
            landed,
            rejected,
            pending_wakes,
            running_deploys,
            stale_sub_refs,
            verify_adapter,
        ) = match load_config(&entry.state_dir) {
            Ok(cfg) => {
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
                        (
                            queued_n,
                            verifying_n,
                            landed_n,
                            rejected_n,
                            pending_w,
                            running_d,
                            stale_refs,
                            adapter_str,
                        )
                    }
                    Err(e) => {
                        findings.push(format!("cannot open queue.db: {e}"));
                        (0, 0, 0, 0, 0, 0, stale_refs, adapter_str)
                    }
                }
            }
            Err(e) => {
                findings.push(format!("missing/invalid config.json: {e}"));
                (0, 0, 0, 0, 0, 0, 0, "unknown".to_owned())
            }
        };

        total_findings += findings.len();
        repos.push(RepoHealth {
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
            findings,
        });
    }

    let findings: Vec<String> = std::fs::read_to_string(landd_unit_path())
        .ok()
        .and_then(|unit| lint::fragile_service_exec(&unit))
        .into_iter()
        .collect();
    total_findings += findings.len();

    Ok(DoctorReport {
        daemon_online,
        daemon_pid,
        daemon_uptime_seconds,
        adapters,
        repos,
        findings,
        total_findings,
    })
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
