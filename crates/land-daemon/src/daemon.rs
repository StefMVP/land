//! Single multi-repo async `landd` daemon with instant Unix-socket wakeup, `flock`, and integrated deploy actors.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use land_adapters::deploy_factory::build_deploy_engine;
use land_adapters::lock::RepoLock;
use land_adapters::notifier::CompositeNotifier;
use land_adapters::pre_push_gate::RepoGuardAdapter;
use land_adapters::signer::SshKeygenSigner;
use land_adapters::verifier::{AdaptiveVerifier, ShellPreSubmitAdapter};
use land_core::domain::{DeployEnvConfig, DeployEvent, LandConfig, StepEvent};
use land_core::engine::LandEngine;
use land_core::ports::{ClockPort, SystemClock};
use land_core::registry::{RepoEntry, RepoRegistry, load_config};
use land_git::CliGitAdapter;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;
use tokio::sync::{Mutex, Notify, watch};
use tracing::{error, info, warn};

use crate::ipc::{ActorSnapshot, IpcRequest, IpcResponse};

struct RunningActor {
    entry: RepoEntry,
    wake: Arc<Notify>,
    deploy_enabled: bool,
    stop_tx: watch::Sender<bool>,
}

/// Multi-repo `landd` daemon managing all enabled repos in `repos.toml`.
pub struct LandDaemon {
    registry_path: PathBuf,
    socket_path: PathBuf,
    started: Instant,
    actors: Arc<Mutex<BTreeMap<PathBuf, RunningActor>>>,
}

impl std::fmt::Debug for LandDaemon {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LandDaemon")
            .field("registry_path", &self.registry_path)
            .field("socket_path", &self.socket_path)
            .finish_non_exhaustive()
    }
}

impl LandDaemon {
    pub fn new(registry_path: PathBuf, socket_path: PathBuf) -> Self {
        Self {
            registry_path,
            socket_path,
            started: Instant::now(),
            actors: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    async fn sync_registry(&self) -> Result<usize> {
        let reg = RepoRegistry::load(&self.registry_path)
            .with_context(|| format!("load registry {}", self.registry_path.display()))?;
        let mut desired: BTreeMap<PathBuf, RepoEntry> = BTreeMap::new();
        for entry in reg.repos {
            if entry.enabled && entry.state_dir.join("config.json").is_file() {
                desired.insert(entry.state_dir.clone(), entry);
            }
        }

        let mut map = self.actors.lock().await;
        // Stop actors removed or disabled in registry.
        let to_remove: Vec<PathBuf> = map
            .keys()
            .filter(|k| !desired.contains_key(*k))
            .cloned()
            .collect();
        for key in to_remove {
            if let Some(actor) = map.remove(&key) {
                let _ = actor.stop_tx.send(true);
                info!(repo = %actor.entry.name, "stopped removed repo actor");
            }
        }

        // Spawn actors for newly registered repos.
        for (state_dir, entry) in desired {
            if map.contains_key(&state_dir) {
                continue;
            }
            let deploy_enabled = load_config(&state_dir)
                .is_ok_and(|c| c.effective_environments().values().any(|e| e.auto));
            let wake = Arc::new(Notify::new());
            let (stop_tx, stop_rx) = watch::channel(false);
            let actor_entry = entry.clone();
            let actor_wake = Arc::clone(&wake);
            tokio::spawn(async move {
                run_repo_actor(actor_entry, actor_wake, stop_rx).await;
            });
            map.insert(
                state_dir,
                RunningActor {
                    entry,
                    wake,
                    deploy_enabled,
                    stop_tx,
                },
            );
        }
        Ok(map.len())
    }

    /// Run `landd` until `SIGINT` or `SIGTERM`.
    pub async fn run(self: Arc<Self>) -> Result<()> {
        if let Some(parent) = self.socket_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if self.socket_path.exists() {
            let _ = std::fs::remove_file(&self.socket_path);
        }
        let listener = UnixListener::bind(&self.socket_path)
            .with_context(|| format!("bind unix socket {}", self.socket_path.display()))?;

        let count = self.sync_registry().await?;
        info!(
            socket = %self.socket_path.display(),
            registry = %self.registry_path.display(),
            repos = count,
            "landd started"
        );

        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let mut reload_interval = tokio::time::interval(Duration::from_secs(30));

        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    info!("landd received SIGINT, shutting down");
                    break;
                }
                _ = sigterm.recv() => {
                    info!("landd received SIGTERM, shutting down");
                    break;
                }
                _ = reload_interval.tick() => {
                    if let Err(err) = self.sync_registry().await {
                        warn!(error = %err, "periodic registry reload failed");
                    }
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _)) => {
                            let daemon = Arc::clone(&self);
                            tokio::spawn(async move {
                                handle_ipc(daemon, stream).await;
                            });
                        }
                        Err(err) => {
                            warn!(error = %err, "unix socket accept error");
                        }
                    }
                }
            }
        }

        // Stop all actors cleanly.
        {
            let map = self.actors.lock().await;
            for actor in map.values() {
                let _ = actor.stop_tx.send(true);
            }
        }
        let _ = std::fs::remove_file(&self.socket_path);
        Ok(())
    }
}

async fn handle_ipc(daemon: Arc<LandDaemon>, stream: tokio::net::UnixStream) {
    let (reader, mut writer) = stream.into_split();
    let mut line = String::new();
    let mut br = BufReader::new(reader);
    if br.read_line(&mut line).await.is_err() {
        return;
    }
    let resp = match serde_json::from_str::<IpcRequest>(line.trim()) {
        Ok(IpcRequest::Wake { state_dir }) => {
            let map = daemon.actors.lock().await;
            if let Some(actor) = map.get(&state_dir) {
                actor.wake.notify_one();
                IpcResponse::Ok {
                    detail: format!("woke {}", actor.entry.name),
                }
            } else {
                drop(map);
                // Repo may have just been added to repos.toml; reload and wake.
                let _ = daemon.sync_registry().await;
                let map2 = daemon.actors.lock().await;
                if let Some(actor) = map2.get(&state_dir) {
                    actor.wake.notify_one();
                    IpcResponse::Ok {
                        detail: format!("reloaded_and_woke {}", actor.entry.name),
                    }
                } else {
                    IpcResponse::Error {
                        message: format!("repo not registered: {}", state_dir.display()),
                    }
                }
            }
        }
        Ok(IpcRequest::Reload) => match daemon.sync_registry().await {
            Ok(n) => IpcResponse::Ok {
                detail: format!("reloaded ({n} active repos)"),
            },
            Err(e) => IpcResponse::Error {
                message: e.to_string(),
            },
        },
        Ok(IpcRequest::Status) => {
            let map = daemon.actors.lock().await;
            let actors = map
                .values()
                .map(|a| ActorSnapshot {
                    name: a.entry.name.clone(),
                    state_dir: a.entry.state_dir.clone(),
                    locked: RepoLock::is_locked(&a.entry.state_dir),
                    deploy_enabled: a.deploy_enabled,
                })
                .collect();
            IpcResponse::Status {
                pid: std::process::id(),
                uptime_seconds: daemon.started.elapsed().as_secs(),
                actors,
            }
        }
        Err(e) => IpcResponse::Error {
            message: format!("invalid request: {e}"),
        },
    };
    if let Ok(mut out) = serde_json::to_string(&resp) {
        out.push('\n');
        let _ = writer.write_all(out.as_bytes()).await;
    }
}

#[allow(clippy::too_many_lines)]
async fn run_repo_actor(entry: RepoEntry, wake: Arc<Notify>, mut stop_rx: watch::Receiver<bool>) {
    let poll = Duration::from_millis(entry.poll_seconds_ms.max(500));
    let lock = match RepoLock::try_acquire(&entry.state_dir) {
        Ok(l) => l,
        Err(err) => {
            warn!(repo = %entry.name, error = %err, "skipping actor: lock held");
            return;
        }
    };

    // Startup crash recovery (batches + deploys).
    let state_dir_init = entry.state_dir.clone();
    let init_cfg =
        tokio::task::spawn_blocking(move || -> Result<Vec<(String, DeployEnvConfig)>> {
            let cfg = load_config(&state_dir_init)?;
            let auto_envs: Vec<(String, DeployEnvConfig)> = cfg
                .effective_environments()
                .into_iter()
                .filter(|(_, e)| e.auto)
                .collect();
            let verifier = AdaptiveVerifier::new(cfg.verify_adapter);
            let engine = LandEngine::new(
                cfg,
                CliGitAdapter,
                verifier,
                ShellPreSubmitAdapter::default(),
                SshKeygenSigner,
                CompositeNotifier,
                SystemClock,
            )?;
            let tripped = engine.recover_in_flight()?;
            if !tripped.is_empty() {
                info!(
                    tripped = tripped.len(),
                    "circuit breaker tripped on startup recovery"
                );
            }
            let recovered_deploys = engine.db.recover_in_flight_deploys(engine.clock.now())?;
            if recovered_deploys > 0 {
                info!(recovered_deploys, "marked interrupted deploys on startup");
            }
            Ok(auto_envs)
        })
        .await;

    let mut deploy_notifies: Vec<Arc<Notify>> = Vec::new();
    if let Ok(Ok(auto_envs)) = init_cfg {
        for (env_name, env_cfg) in auto_envs {
            let d_state = entry.state_dir.clone();
            let d_name = entry.name.clone();
            let d_notify = Arc::new(Notify::new());
            deploy_notifies.push(Arc::clone(&d_notify));
            let d_stop = stop_rx.clone();
            tokio::spawn(async move {
                run_deploy_actor(d_name, d_state, env_name, env_cfg, d_notify, d_stop).await;
            });
        }
    }

    info!(repo = %entry.name, state_dir = %entry.state_dir.display(), "repo actor active");

    loop {
        if *stop_rx.borrow() {
            break;
        }
        let sd = entry.state_dir.clone();
        let tick = tokio::task::spawn_blocking(move || -> Result<(Option<StepEvent>, f64)> {
            let cfg = load_config(&sd)?;
            let verifier = AdaptiveVerifier::new(cfg.verify_adapter);
            let engine = LandEngine::new(
                cfg,
                CliGitAdapter,
                verifier,
                ShellPreSubmitAdapter::default(),
                SshKeygenSigner,
                CompositeNotifier,
                SystemClock,
            )?
            .with_pre_push_gate(Arc::new(RepoGuardAdapter));
            let _ = engine.flush_notifications()?;
            let wait_s = engine.coalesce_wait(None)?;
            if wait_s > 0.0 {
                return Ok((None, wait_s));
            }
            let ev = engine.step(None)?;
            Ok((ev, 0.0))
        })
        .await;

        let sleep_dur = match tick {
            Ok(Ok((Some(ev), _))) => {
                let landed = matches!(
                    ev,
                    StepEvent::Landed { .. }
                        | StepEvent::PipelinedLanded { .. }
                        | StepEvent::PipelinedPartial { .. }
                        | StepEvent::ParallelBisected { .. }
                );
                if landed {
                    for notify in &deploy_notifies {
                        notify.notify_one();
                    }
                }
                if let Ok(line) = serde_json::to_string(&ev) {
                    info!(repo = %entry.name, event = %line, "land step");
                }
                continue;
            }
            Ok(Ok((None, wait_s))) if wait_s > 0.0 => {
                Duration::from_secs_f64(wait_s.min(poll.as_secs_f64()))
            }
            Ok(Ok((None, _))) => poll,
            Ok(Err(err)) => {
                error!(repo = %entry.name, error = %err, "repo actor step failed");
                poll
            }
            Err(err) => {
                error!(repo = %entry.name, error = %err, "repo actor join error");
                poll
            }
        };

        tokio::select! {
            _ = stop_rx.changed() => break,
            () = wake.notified() => {}
            () = tokio::time::sleep(sleep_dur) => {}
        }
    }

    drop(lock);
}

#[allow(clippy::too_many_lines)]
async fn run_deploy_actor(
    repo_name: String,
    state_dir: PathBuf,
    env_name: String,
    initial_cfg: DeployEnvConfig,
    notify: Arc<Notify>,
    mut stop_rx: watch::Receiver<bool>,
) {
    let mut consecutive_failures = 0u32;

    loop {
        if *stop_rx.borrow() {
            break;
        }
        let active_cfg = load_config(&state_dir)
            .ok()
            .and_then(|c| c.resolve_environment(&env_name))
            .unwrap_or_else(|| initial_cfg.clone());
        let poll = Duration::from_secs_f64(active_cfg.poll_seconds.max(1.0));
        if !active_cfg.auto {
            tokio::select! {
                _ = stop_rx.changed() => break,
                () = notify.notified() => {}
                () = tokio::time::sleep(poll) => {}
            }
            continue;
        }

        if active_cfg.coalesce_seconds > 0.0 && active_cfg.promote_from.is_none() {
            wait_deploy_coalesce(
                &state_dir,
                &env_name,
                active_cfg.coalesce_seconds,
                &notify,
                &mut stop_rx,
            )
            .await;
            if *stop_rx.borrow() {
                break;
            }
        }

        let sd = state_dir.clone();
        let env_for_tick = env_name.clone();
        let cfg_clone = active_cfg.clone();
        let step_res = tokio::task::spawn_blocking(move || {
            let land_cfg = load_config(&sd)?;
            let engine = build_deploy_engine(land_cfg, &sd, &cfg_clone)?;
            if let Some(from_env) = &cfg_clone.promote_from {
                let Some(upstream) = engine.db.latest_deploy(from_env)? else {
                    return Ok::<_, land_core::domain::LandError>(None);
                };
                if upstream.status != land_core::domain::DeployStatus::Succeeded {
                    return Ok(None);
                }
                if engine
                    .db
                    .latest_deploy(&env_for_tick)?
                    .is_some_and(|d| d.commit_sha == upstream.commit_sha)
                {
                    return Ok(None);
                }
                if cfg_clone.max_failures > 0
                    && engine
                        .db
                        .failure_count_for_sha(&upstream.commit_sha, &env_for_tick)?
                        >= cfg_clone.max_failures
                {
                    return Ok(None);
                }
                let ev = engine.promote(&upstream.commit_sha, from_env, &env_for_tick)?;
                return Ok(Some(ev));
            }
            let ev = engine.step(&env_for_tick, None, cfg_clone.max_failures, 1, |s| {
                std::thread::sleep(Duration::from_secs_f64(s));
            })?;
            Ok::<_, land_core::domain::LandError>(ev)
        })
        .await;

        let sleep_dur = match step_res {
            Ok(Ok(Some(ev))) => {
                if let DeployEvent::BuildFailed {
                    deploy_id,
                    ref commit_sha,
                    ref env,
                    deterministic_env_error: true,
                    ..
                } = ev
                {
                    warn!(
                        repo = %repo_name,
                        deploy_id,
                        env = %env,
                        commit_sha = %commit_sha,
                        "deploy circuit-breaker tripped on deterministic env/config error; suppressing retries for this SHA"
                    );
                }
                if let Ok(line) = serde_json::to_string(&ev) {
                    info!(repo = %repo_name, env = %env_name, event = %line, "deploy step");
                }
                match ev {
                    DeployEvent::BuildFailed { .. } | DeployEvent::ReleaseFailed { .. } => {
                        consecutive_failures = consecutive_failures.saturating_add(1);
                        let exp = consecutive_failures.saturating_sub(1).min(5);
                        let backoff =
                            (active_cfg.poll_seconds.max(30.0) * f64::from(1u32 << exp)).min(600.0);
                        Duration::from_secs_f64(backoff)
                    }
                    DeployEvent::LockBusy { .. }
                    | DeployEvent::GateBlocked { .. }
                    | DeployEvent::ApprovalRequired { .. } => {
                        // Back off cleanly without burning failure budget.
                        Duration::from_secs_f64(active_cfg.poll_seconds.clamp(30.0, 120.0))
                    }
                    DeployEvent::ShadowBuilt { .. }
                    | DeployEvent::Succeeded { .. }
                    | DeployEvent::Promoted { .. }
                    | DeployEvent::RolledBack { .. } => {
                        consecutive_failures = 0;
                        poll
                    }
                }
            }
            Ok(Ok(None)) => {
                consecutive_failures = 0;
                poll
            }
            Ok(Err(err)) => {
                error!(repo = %repo_name, env = %env_name, error = %err, "deploy actor error");
                poll
            }
            Err(err) => {
                error!(repo = %repo_name, env = %env_name, error = %err, "deploy actor join error");
                poll
            }
        };

        tokio::select! {
            _ = stop_rx.changed() => break,
            () = notify.notified() => {
                consecutive_failures = 0;
            }
            () = tokio::time::sleep(sleep_dur) => {}
        }
    }
}

async fn wait_deploy_coalesce(
    state_dir: &Path,
    env_name: &str,
    window: f64,
    notify: &Arc<Notify>,
    stop_rx: &mut watch::Receiver<bool>,
) {
    if window <= 0.0 {
        return;
    }
    let check_latest = |sd: &Path, env: &str| -> Option<(String, bool)> {
        let cfg = load_config(sd).ok()?;
        let db = land_core::store::QueueDb::open(&cfg.db_path).ok()?;
        let latest = db.latest_landed_sha().ok()??;
        let already = db
            .latest_deploy(env)
            .ok()
            .flatten()
            .is_some_and(|d| d.commit_sha == latest);
        Some((latest, already))
    };

    let Some((mut seen, already)) = check_latest(state_dir, env_name) else {
        return;
    };
    if already {
        return;
    }

    let max_total = Duration::from_secs_f64(window * 2.0);
    let quiet_target = Duration::from_secs_f64(window);
    let start = Instant::now();
    let mut last_change = Instant::now();

    while start.elapsed() < max_total && last_change.elapsed() < quiet_target {
        let rem_quiet = quiet_target.saturating_sub(last_change.elapsed());
        let rem_total = max_total.saturating_sub(start.elapsed());
        let wait = rem_quiet.min(rem_total).min(Duration::from_secs(1));
        tokio::select! {
            _ = stop_rx.changed() => return,
            () = notify.notified() => {}
            () = tokio::time::sleep(wait) => {}
        }
        if let Some((cur, _)) = check_latest(state_dir, env_name)
            && cur != seen
        {
            seen = cur;
            last_change = Instant::now();
        }
    }
}

/// Run single-repo daemon mode (100% backward-compatible with `land run --daemon`).
pub async fn run_single_repo_daemon(
    state_dir: PathBuf,
    cfg_overrides: LandConfig,
    poll_seconds: f64,
    on_event: impl Fn(&StepEvent) + Send + Sync + 'static,
) -> Result<()> {
    let _lock = RepoLock::try_acquire(&state_dir)?;
    let verifier = AdaptiveVerifier::new(cfg_overrides.verify_adapter);
    let engine = LandEngine::new(
        cfg_overrides,
        CliGitAdapter,
        verifier,
        ShellPreSubmitAdapter::default(),
        SshKeygenSigner,
        CompositeNotifier,
        SystemClock,
    )?
    .with_pre_push_gate(Arc::new(RepoGuardAdapter));
    let tripped = engine.recover_in_flight()?;
    if !tripped.is_empty() {
        let ev = StepEvent::CircuitBreaker {
            rejected_ids: tripped.into_iter().map(|s| s.id).collect(),
        };
        on_event(&ev);
    }

    let poll = Duration::from_secs_f64(poll_seconds.max(0.2));
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;

    loop {
        let _ = engine.flush_notifications()?;
        let wait_s = engine.coalesce_wait(None)?;
        if wait_s > 0.0 {
            let d = Duration::from_secs_f64(wait_s.min(poll.as_secs_f64()));
            tokio::select! {
                _ = tokio::signal::ctrl_c() => break,
                _ = sigterm.recv() => break,
                () = tokio::time::sleep(d) => continue,
            }
        }
        if let Some(ev) = engine.step(None)? {
            on_event(&ev);
            continue;
        }
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = sigterm.recv() => break,
            () = tokio::time::sleep(poll) => {}
        }
    }
    Ok(())
}
