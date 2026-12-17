//! Idempotent, self-healing `land init`: repo config, optional `fleet gate` bootstrap, `repos.toml`, and `landd.service`.

use std::path::{Path, PathBuf};
use std::process::Command;

use land_adapters::gate_bootstrap::FleetGateBootstrapAdapter;
use land_adapters::pre_push_gate::RepoGuardAdapter;
use land_adapters::signer::SshKeygenSigner;
use land_adapters::which_bin;
use land_core::domain::{LandConfig, LandError, PrePushGateMode, Result, VerifyAdapterKind};
use land_core::ports::{
    GateBootstrapPort, GitPort, NoopGateBootstrap, PrePushGatePort, ReceiptSignerPort,
};
use land_core::registry::{RepoEntry, RepoRegistry};
use land_core::store::QueueDb;
use land_git::CliGitAdapter;
use serde::Serialize;

use crate::ipc::{IpcRequest, ping_sync};

pub const DEFAULT_VERIFY_CMD: &str = "fleet gate run --tier land --base {base} --all";
pub const DEFAULT_PRE_SUBMIT_CMD: &str =
    "cd {repo} && if [ -f checks.toml ]; then fleet gate run --tier pre-submit; fi";

/// Registration mode for `land init`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum DaemonInstallMode {
    #[default]
    LocalOnly,
    RegisterInLandd,
    RegisterAndInstallService,
}

/// Options for `init_or_repair_land`.
#[derive(Debug, Default, Clone)]
pub struct InitOptions {
    pub repo: Option<PathBuf>,
    pub state_dir: Option<PathBuf>,
    pub remote: Option<String>,
    pub branch: Option<String>,
    pub max_batch: Option<usize>,
    pub verify_cmd: Option<String>,
    pub pre_submit_cmd: Option<String>,
    pub batch_coalesce_seconds: Option<f64>,
    pub burst_coalesce_seconds: Option<f64>,
    pub verify_adapter: Option<VerifyAdapterKind>,
    pub no_gate_init: bool,
    pub no_pre_submit: bool,
    pub pre_push_gate: Option<PrePushGateMode>,
    pub daemon_mode: DaemonInstallMode,
    pub registry_path: Option<PathBuf>,
    pub socket_path: Option<PathBuf>,
}

/// Whether a repository contains a `checks.toml` check graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChecksGraphState {
    Present,
    Absent,
}

impl ChecksGraphState {
    pub const fn is_present(self) -> bool {
        match self {
            Self::Present => true,
            Self::Absent => false,
        }
    }
}

impl Serialize for ChecksGraphState {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_bool(self.is_present())
    }
}

/// Explicit daemon registration outcome (makes `registered: false` with `service: Some(...)` unrepresentable).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DaemonRegistration {
    LocalOnly,
    Registered,
    ServiceInstalled(String),
}

impl Serialize for DaemonRegistration {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("DaemonRegistration", 2)?;
        match self {
            Self::LocalOnly => {
                state.serialize_field("registered", &false)?;
                state.serialize_field("service", &None::<&str>)?;
            }
            Self::Registered => {
                state.serialize_field("registered", &true)?;
                state.serialize_field("service", &None::<&str>)?;
            }
            Self::ServiceInstalled(svc) => {
                state.serialize_field("registered", &true)?;
                state.serialize_field("service", &Some(svc.as_str()))?;
            }
        }
        state.end()
    }
}

/// JSON summary returned by `land init`.
#[derive(Debug, Clone, Serialize)]
pub struct InitSummary {
    pub ok: bool,
    pub changed: bool,
    pub actions: Vec<String>,
    pub repo: PathBuf,
    pub state_dir: PathBuf,
    pub branch: String,
    pub remote_url: String,
    pub verify_cmd: String,
    pub pre_submit_cmd: String,
    pub batch_coalesce_seconds: f64,
    pub burst_coalesce_seconds: f64,
    pub verify_adapter: VerifyAdapterKind,
    pub config: PathBuf,
    pub pub_key: PathBuf,
    pub checks_toml: ChecksGraphState,
    #[serde(flatten)]
    pub daemon: DaemonRegistration,
}

fn detect_repo_root(start: &Path) -> Option<PathBuf> {
    CliGitAdapter::run_git(start, &["rev-parse", "--show-toplevel"])
        .ok()
        .map(PathBuf::from)
}

fn detect_remote(repo_root: &Path) -> Option<String> {
    CliGitAdapter::run_git(repo_root, &["remote", "get-url", "origin"]).ok()
}

fn detect_branch(repo_root: &Path) -> String {
    if let Ok(sym) = CliGitAdapter::run_git(
        repo_root,
        &["symbolic-ref", "--short", "refs/remotes/origin/HEAD"],
    ) && let Some(b) = sym.strip_prefix("origin/")
        && !b.is_empty()
    {
        return b.to_owned();
    }
    if let Ok(b) = CliGitAdapter::run_git(repo_root, &["rev-parse", "--abbrev-ref", "HEAD"])
        && !b.is_empty()
        && b != "HEAD"
    {
        return b;
    }
    "main".to_owned()
}

fn has_checks_toml(repo_root: &Path, branch: &str) -> bool {
    if repo_root.join("checks.toml").is_file() {
        return true;
    }
    if !repo_root.join(".git").exists() {
        return false;
    }
    Command::new("git")
        .arg("-C")
        .arg(repo_root)
        .args(["cat-file", "-e", &format!("origin/{branch}:checks.toml")])
        .output()
        .is_ok_and(|o| o.status.success())
}

fn ensure_gitignore(repo_root: &Path) -> Result<bool> {
    if !repo_root.join(".git").exists() {
        return Ok(false);
    }
    let ignored = Command::new("git")
        .arg("-C")
        .arg(repo_root)
        .args(["check-ignore", "-q", ".land"])
        .output()
        .is_ok_and(|o| o.status.success());
    if ignored {
        return Ok(false);
    }
    let gi = repo_root.join(".gitignore");
    let mut existing = if gi.is_file() {
        std::fs::read_to_string(&gi)?
    } else {
        String::new()
    };
    if existing
        .lines()
        .any(|l| matches!(l.trim(), ".land" | ".land/" | "/.land" | "/.land/"))
    {
        return Ok(false);
    }
    if !existing.is_empty() && !existing.ends_with('\n') {
        existing.push('\n');
    }
    existing.push_str(".land/\n");
    std::fs::write(&gi, existing)?;
    Ok(true)
}

fn install_landd_service(registry_path: &Path, socket_path: &Path) -> Result<(bool, String)> {
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".to_owned());
    let unit_dir = PathBuf::from(&home).join(".config/systemd/user");
    std::fs::create_dir_all(&unit_dir)?;
    let unit_path = unit_dir.join("landd.service");
    let land_bin =
        std::env::current_exe().unwrap_or_else(|_| PathBuf::from(&home).join(".local/bin/land"));

    // No Environment=PATH: the unit inherits the user manager PATH (environment.d), so it
    // sees the same tools as a login shell.
    let desired = format!(
        "[Unit]\n\
         Description=Land multi-repo merge queue and deploy daemon\n\
         After=network-online.target\n\
         \n\
         [Service]\n\
         Type=simple\n\
         ExecStart={} daemon --registry {} --socket {}\n\
         Restart=always\n\
         RestartSec=3\n\
         KillMode=control-group\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n",
        land_bin.display(),
        registry_path.display(),
        socket_path.display(),
    );

    let prev = std::fs::read_to_string(&unit_path).ok();
    let unit_changed = prev.as_deref() != Some(desired.as_str());
    if unit_changed {
        std::fs::write(&unit_path, &desired)?;
        let _ = Command::new("systemctl")
            .args(["--user", "daemon-reload"])
            .output();
    }
    let enabled = Command::new("systemctl")
        .args(["--user", "is-enabled", "landd.service"])
        .output()
        .is_ok_and(|o| o.status.success());
    let active = Command::new("systemctl")
        .args(["--user", "is-active", "landd.service"])
        .output()
        .is_ok_and(|o| o.status.success());

    let mut changed = unit_changed;
    if !enabled {
        let _ = Command::new("systemctl")
            .args(["--user", "enable", "landd.service"])
            .output();
        changed = true;
    }
    if unit_changed || !active {
        let _ = Command::new("systemctl")
            .args(["--user", "restart", "landd.service"])
            .output();
        changed = true;
    }
    Ok((changed, "landd.service".to_owned()))
}

/// Idempotently initialize or self-heal a repository's `.land` setup.
pub fn init_or_repair_land(opts: &InitOptions) -> Result<InitSummary> {
    init_or_repair_land_inner(opts, which_bin("fleet").is_some())
}

#[allow(clippy::too_many_lines)]
fn init_or_repair_land_inner(opts: &InitOptions, fleet_available: bool) -> Result<InitSummary> {
    let mut actions = Vec::new();
    let cwd = std::env::current_dir()?;

    let repo_root = if let Some(r) = &opts.repo {
        detect_repo_root(r).unwrap_or_else(|| r.clone())
    } else if let Some(sd) = &opts.state_dir {
        sd.parent().map_or_else(|| cwd.clone(), Path::to_path_buf)
    } else {
        detect_repo_root(&cwd).unwrap_or(cwd)
    };

    let state_dir = opts
        .state_dir
        .clone()
        .unwrap_or_else(|| repo_root.join(".land"));
    std::fs::create_dir_all(&state_dir)?;

    let cfg_path = state_dir.join("config.json");
    let existing: Option<LandConfig> = if cfg_path.is_file() {
        std::fs::read_to_string(&cfg_path)
            .ok()
            .and_then(|raw| serde_json::from_str(&raw).ok())
    } else {
        None
    };

    let remote_url = opts
        .remote
        .clone()
        .or_else(|| {
            existing
                .as_ref()
                .map(|c| c.remote_url.clone())
                .filter(|s| !s.is_empty())
        })
        .or_else(|| detect_remote(&repo_root))
        .ok_or_else(|| {
            LandError::InvalidArg(
                "could not detect git remote 'origin'; pass --remote <url>".to_owned(),
            )
        })?;

    let branch = opts
        .branch
        .clone()
        .or_else(|| {
            existing
                .as_ref()
                .map(|c| c.branch.clone())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| detect_branch(&repo_root));

    if ensure_gitignore(&repo_root)? {
        actions.push("added_gitignore_land".to_owned());
    }

    let mut checks_present = has_checks_toml(&repo_root, &branch);
    if !checks_present && !opts.no_gate_init && repo_root.join(".git").exists() {
        let bootstrapper: Box<dyn GateBootstrapPort> = if opts.no_gate_init {
            Box::new(NoopGateBootstrap)
        } else {
            Box::new(FleetGateBootstrapAdapter)
        };
        if bootstrapper.scaffold_gate(&repo_root)? {
            checks_present = true;
            actions.push("scaffolded_fleet_gate".to_owned());
        }
    }

    let mirror_path = state_dir.join("mirror.git");
    let db_path = state_dir.join("queue.db");
    let signing_key_path = if state_dir.join("land_ed25519").is_file() {
        state_dir.join("land_ed25519")
    } else if let Some(prev) = existing
        .as_ref()
        .map(|c| c.signing_key_path.clone())
        .filter(|p| p.starts_with(&state_dir) && p.is_file())
    {
        prev
    } else {
        state_dir.join("land_ed25519")
    };

    let existing_verify = existing
        .as_ref()
        .map(|c| c.verify_cmd.trim().to_owned())
        .unwrap_or_default();
    let is_placeholder_verify = existing_verify.is_empty() || existing_verify == "true";

    let can_wire_fleet_gate = checks_present && fleet_available;
    let verify_cmd = if let Some(v) = &opts.verify_cmd {
        v.clone()
    } else if !is_placeholder_verify {
        existing_verify
    } else if can_wire_fleet_gate {
        actions.push("wired_fleet_gate_verify".to_owned());
        DEFAULT_VERIFY_CMD.to_owned()
    } else {
        "true".to_owned()
    };

    let pre_submit_cmd = if opts.no_pre_submit {
        String::new()
    } else if let Some(p) = &opts.pre_submit_cmd {
        p.clone()
    } else if let Some(prev) = existing
        .as_ref()
        .filter(|c| !c.pre_submit_cmd.trim().is_empty())
    {
        prev.pre_submit_cmd.clone()
    } else if can_wire_fleet_gate {
        actions.push("wired_fleet_gate_pre_submit".to_owned());
        DEFAULT_PRE_SUBMIT_CMD.to_owned()
    } else {
        String::new()
    };

    let register_daemon = matches!(
        opts.daemon_mode,
        DaemonInstallMode::RegisterInLandd | DaemonInstallMode::RegisterAndInstallService
    );
    let install_service = matches!(
        opts.daemon_mode,
        DaemonInstallMode::RegisterAndInstallService
    );

    let batch_coalesce_seconds = if let Some(c) = opts.batch_coalesce_seconds {
        c.max(0.0)
    } else if let Some(prev) = &existing {
        if prev.batch_coalesce_seconds > 0.0 {
            prev.batch_coalesce_seconds
        } else if register_daemon {
            3.0
        } else {
            0.0
        }
    } else if register_daemon {
        3.0
    } else {
        0.0
    };

    let verify_adapter = opts
        .verify_adapter
        .or_else(|| existing.as_ref().map(|c| c.verify_adapter))
        .unwrap_or_else(|| {
            if fleet_available && verify_cmd.starts_with("fleet gate ") {
                VerifyAdapterKind::Fleet
            } else {
                VerifyAdapterKind::Local
            }
        });

    let pre_push_gate = opts
        .pre_push_gate
        .or_else(|| existing.as_ref().map(|c| c.pre_push_gate))
        .unwrap_or(PrePushGateMode::Private);

    match pre_push_gate {
        PrePushGateMode::Disabled => {}
        PrePushGateMode::Private | PrePushGateMode::StrictPublic => {
            let is_public = pre_push_gate == PrePushGateMode::StrictPublic;
            if RepoGuardAdapter.enable_repo(&repo_root, &remote_url, is_public)? {
                actions.push("enabled_repo_guard".to_owned());
            }
        }
    }

    let burst_coalesce_seconds = if let Some(b) = opts.burst_coalesce_seconds {
        b.max(0.0)
    } else if let Some(prev) = &existing {
        if prev.burst_coalesce_seconds > 0.0 {
            prev.burst_coalesce_seconds
        } else if batch_coalesce_seconds > 0.0 && register_daemon {
            (batch_coalesce_seconds * 2.5).min(15.0)
        } else {
            0.0
        }
    } else if batch_coalesce_seconds > 0.0 {
        (batch_coalesce_seconds * 2.5).min(15.0)
    } else {
        0.0
    };

    let desired = LandConfig {
        mirror_path: mirror_path.clone(),
        remote_url: remote_url.clone(),
        branch: branch.clone(),
        db_path: db_path.clone(),
        signing_key_path: signing_key_path.clone(),
        max_batch: opts
            .max_batch
            .or_else(|| existing.as_ref().map(|c| c.max_batch))
            .unwrap_or(6),
        verify_cmd: verify_cmd.clone(),
        pre_submit_cmd: pre_submit_cmd.clone(),
        autofix_cmd: existing
            .as_ref()
            .map(|c| c.autofix_cmd.clone())
            .unwrap_or_default(),
        batch_coalesce_seconds,
        burst_coalesce_seconds,
        max_interrupts: existing.as_ref().map_or(3, |c| c.max_interrupts),
        regen_prefixes: existing
            .as_ref()
            .map(|c| c.regen_prefixes.clone())
            .unwrap_or_default(),
        regen_cmd: existing
            .as_ref()
            .map(|c| c.regen_cmd.clone())
            .unwrap_or_default(),
        no_ephemeral_worktree: existing.as_ref().is_some_and(|c| c.no_ephemeral_worktree),
        parallel_bisect: existing.as_ref().is_some_and(|c| c.parallel_bisect),
        speculative_pipeline: existing.as_ref().is_some_and(|c| c.speculative_pipeline),
        verify_adapter,
        pre_submit_adapter: existing
            .as_ref()
            .map(|c| c.pre_submit_adapter)
            .unwrap_or_default(),
        pre_push_gate,
        allow_verify_bypass_gate: existing
            .as_ref()
            .is_some_and(|c| c.allow_verify_bypass_gate),
        deploy: existing.as_ref().and_then(|c| c.deploy.clone()),
        environments: existing
            .as_ref()
            .map(|c| c.environments.clone())
            .unwrap_or_default(),
    };

    if existing.as_ref() != Some(&desired) {
        let rendered = format!("{}\n", serde_json::to_string_pretty(&desired)?);
        std::fs::write(&cfg_path, rendered)?;
        actions.push(if existing.is_some() {
            "repaired_config".to_owned()
        } else {
            "created_config".to_owned()
        });
    }

    let mirror_existed = mirror_path.exists();
    let mirror_origin_before = if mirror_existed {
        CliGitAdapter::run_git(&mirror_path, &["remote", "get-url", "origin"]).ok()
    } else {
        None
    };
    CliGitAdapter.ensure_mirror(&mirror_path, &remote_url)?;
    if !mirror_existed {
        actions.push("cloned_mirror".to_owned());
    } else if mirror_origin_before.as_deref() != Some(remote_url.as_str()) {
        actions.push("repaired_mirror_origin".to_owned());
    }

    let key_existed = signing_key_path.exists();
    let (_, pub_key) = SshKeygenSigner.ensure_signing_key(&signing_key_path)?;
    if !key_existed {
        actions.push("generated_signing_key".to_owned());
    }

    let db_existed = db_path.exists();
    let _db = QueueDb::open(&db_path)?;
    if !db_existed {
        actions.push("initialized_queue_db".to_owned());
    }

    let reg_path = opts
        .registry_path
        .clone()
        .unwrap_or_else(RepoRegistry::default_path);
    let sock_path = opts
        .socket_path
        .clone()
        .unwrap_or_else(RepoRegistry::default_socket_path);
    let mut registered = false;
    if register_daemon {
        let mut reg = RepoRegistry::load(&reg_path)?;
        let name = repo_root
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("repo")
            .to_owned();
        if reg.upsert(RepoEntry {
            name,
            repo_path: repo_root.clone(),
            state_dir: state_dir.clone(),
            enabled: true,
            poll_seconds_ms: 2000,
        }) {
            reg.save(&reg_path)?;
            actions.push("registered_in_landd".to_owned());
        }
        registered = true;
        if ping_sync(&sock_path, &IpcRequest::Reload).is_some() {
            // Live landd picked up any new repo without restart.
        }
    }

    let service = if install_service {
        let (svc_changed, svc_name) = install_landd_service(&reg_path, &sock_path)?;
        if svc_changed {
            actions.push(format!("updated_service:{svc_name}"));
        }
        Some(svc_name)
    } else {
        None
    };

    let daemon = match (registered, service) {
        (true, Some(svc)) => DaemonRegistration::ServiceInstalled(svc),
        (true, None) => DaemonRegistration::Registered,
        (false, _) => DaemonRegistration::LocalOnly,
    };

    Ok(InitSummary {
        ok: true,
        changed: !actions.is_empty(),
        actions,
        repo: repo_root,
        state_dir,
        branch,
        remote_url,
        verify_cmd,
        pre_submit_cmd,
        batch_coalesce_seconds,
        burst_coalesce_seconds,
        verify_adapter,
        config: cfg_path,
        pub_key,
        checks_toml: if checks_present {
            ChecksGraphState::Present
        } else {
            ChecksGraphState::Absent
        },
        daemon,
    })
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::process::Command;

    use super::{
        ChecksGraphState, DaemonInstallMode, DaemonRegistration, InitOptions,
        init_or_repair_land_inner,
    };
    use land_core::domain::PrePushGateMode;

    fn make_temp_git_repo() -> (tempfile::TempDir, std::path::PathBuf, std::path::PathBuf) {
        let tmp = tempfile::tempdir().expect("tempdir");
        let bare = tmp.path().join("origin.git");
        let work = tmp.path().join("work");
        assert!(
            Command::new("git")
                .args(["init", "--bare", "--initial-branch=main"])
                .arg(&bare)
                .status()
                .expect("git init bare")
                .success()
        );
        assert!(
            Command::new("git")
                .args(["clone"])
                .arg(&bare)
                .arg(&work)
                .status()
                .expect("git clone")
                .success()
        );
        assert!(
            Command::new("git")
                .arg("-C")
                .arg(&work)
                .args(["config", "user.email", "test@example.com"])
                .status()
                .expect("git config email")
                .success()
        );
        assert!(
            Command::new("git")
                .arg("-C")
                .arg(&work)
                .args(["config", "user.name", "Test User"])
                .status()
                .expect("git config name")
                .success()
        );
        std::fs::write(work.join("checks.toml"), "presets = []\n").expect("write checks.toml");
        assert!(
            Command::new("git")
                .arg("-C")
                .arg(&work)
                .args(["add", "checks.toml"])
                .status()
                .expect("git add")
                .success()
        );
        assert!(
            Command::new("git")
                .arg("-C")
                .arg(&work)
                .args(["commit", "-m", "initial"])
                .status()
                .expect("git commit")
                .success()
        );
        assert!(
            Command::new("git")
                .arg("-C")
                .arg(&work)
                .args(["push", "-u", "origin", "main"])
                .status()
                .expect("git push")
                .success()
        );
        (tmp, bare, work)
    }

    #[test]
    fn checks_toml_without_fleet_keeps_standalone_defaults() {
        let (_tmp, _bare, work) = make_temp_git_repo();
        let opts = InitOptions {
            repo: Some(work),
            no_gate_init: true,
            pre_push_gate: Some(PrePushGateMode::Disabled),
            daemon_mode: DaemonInstallMode::LocalOnly,
            ..InitOptions::default()
        };
        let summary = init_or_repair_land_inner(&opts, false).expect("init without fleet");
        assert_eq!(summary.checks_toml, ChecksGraphState::Present);
        assert_eq!(summary.verify_cmd, "true");
        assert_eq!(summary.pre_submit_cmd, "");
        assert_eq!(
            summary.verify_adapter,
            land_core::domain::VerifyAdapterKind::Local
        );
        assert_eq!(summary.daemon, DaemonRegistration::LocalOnly);
        assert!(
            !summary
                .actions
                .iter()
                .any(|a| a.starts_with("wired_fleet_gate_")),
            "must not wire fleet gate when fleet binary is absent"
        );

        let rendered = serde_json::to_value(&summary).expect("serialize summary");
        assert_eq!(rendered["checks_toml"], serde_json::json!(true));
        assert_eq!(rendered["registered"], serde_json::json!(false));
        assert_eq!(rendered["service"], serde_json::Value::Null);
    }

    #[test]
    fn checks_toml_with_fleet_wires_fleet_gate_defaults() {
        let (_tmp, _bare, work) = make_temp_git_repo();
        let opts = InitOptions {
            repo: Some(work),
            no_gate_init: true,
            pre_push_gate: Some(PrePushGateMode::Disabled),
            daemon_mode: DaemonInstallMode::LocalOnly,
            ..InitOptions::default()
        };
        let summary = init_or_repair_land_inner(&opts, true).expect("init with fleet");
        assert_eq!(summary.checks_toml, ChecksGraphState::Present);
        assert!(summary.verify_cmd.starts_with("fleet gate run --tier land"));
        assert_eq!(
            summary.verify_adapter,
            land_core::domain::VerifyAdapterKind::Fleet
        );
        assert!(
            summary
                .pre_submit_cmd
                .contains("fleet gate run --tier pre-submit")
        );
        let disk_cfg: land_core::domain::LandConfig =
            serde_json::from_str(&std::fs::read_to_string(&summary.config).expect("read config"))
                .expect("parse config");
        assert_eq!(disk_cfg.verify_cmd, summary.verify_cmd);
        assert_eq!(disk_cfg.pre_submit_cmd, summary.pre_submit_cmd);
        assert_eq!(
            disk_cfg.verify_adapter,
            land_core::domain::VerifyAdapterKind::Fleet
        );
    }
}
