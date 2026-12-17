//! `land` CLI: PR-less speculative batch merge queue, multi-repo `landd` daemon, deploy, and rollback.

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use clap::{Parser, Subcommand, ValueEnum};
use land_adapters::deploy_factory::build_deploy_engine;
use land_adapters::notifier::{CompositeNotifier, current_notify_session};
use land_adapters::pre_push_gate::RepoGuardAdapter;
use land_adapters::signer::SshKeygenSigner;
use land_adapters::verifier::{AdaptiveVerifier, ShellPreSubmitAdapter};
use land_core::domain::{
    BuilderSpec, DeployEnvConfig, DeployEvent, DeployLockSpec, LandError, PrePushGateMode,
    PriorityTier, ProofPublisherSpec, ReleaserSpec, SubmissionStatus, VerifyAdapterKind,
    resolve_trace_id_from_env,
};
use land_core::engine::{LandEngine, RECEIPT_NOTES_REF, SubmitOptions};
use land_core::ports::{ClockPort, GitPort, ReceiptSignerPort, SystemClock};
use land_core::registry::{
    Registration, RepoRegistry, ensure_registered, is_default_state_dir, load_config,
    resolve_state_dir, resolve_state_dir_for_repo,
};
use land_daemon::daemon::{LandDaemon, run_single_repo_daemon};
use land_daemon::doctor::{collect_doctor, prune_stale_refs};
use land_daemon::init_repo::{DaemonInstallMode, InitOptions, init_or_repair_land};
use land_daemon::ipc::{IpcRequest, ping_sync};
use land_git::CliGitAdapter;
use serde::Serialize;
use serde_json::json;

#[derive(Debug, Parser)]
#[command(
    name = "land",
    version,
    about = "PR-less trunk-based speculative batch merge queue and coalescing deploy daemon"
)]
struct Cli {
    /// Queue state directory
    #[arg(long, default_value = ".land", global = true)]
    state_dir: PathBuf,

    /// Emit compact JSON (accepted globally for compatibility with `fleet watch`)
    #[arg(long, global = true)]
    json: bool,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum AdapterArg {
    Local,
    Fleet,
}

impl From<AdapterArg> for VerifyAdapterKind {
    fn from(v: AdapterArg) -> Self {
        match v {
            AdapterArg::Local => Self::Local,
            AdapterArg::Fleet => Self::Fleet,
        }
    }
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Idempotently initialize or self-heal a repo's .land queue, optional gate config, and daemon registration
    Init {
        #[arg(long)]
        repo: Option<PathBuf>,
        #[arg(long)]
        remote: Option<String>,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        max_batch: Option<usize>,
        #[arg(long)]
        verify_cmd: Option<String>,
        #[arg(long)]
        pre_submit_cmd: Option<String>,
        #[arg(long)]
        batch_coalesce_seconds: Option<f64>,
        #[arg(long)]
        burst_coalesce_seconds: Option<f64>,
        #[arg(long, value_enum)]
        verify_adapter: Option<AdapterArg>,
        #[arg(long)]
        no_gate_init: bool,
        #[arg(long)]
        no_pre_submit: bool,
        #[arg(long)]
        public: bool,
        /// Register in the landd registry. This is the default when the registry file exists.
        #[arg(long)]
        register: bool,
        #[arg(long)]
        install_service: bool,
        /// Do not register with landd, even when this machine runs it.
        #[arg(long, conflicts_with_all = ["register", "install_service"])]
        local_only: bool,
        #[arg(long)]
        registry: Option<PathBuf>,
        #[arg(long)]
        socket: Option<PathBuf>,
    },
    /// Submit a commit to the land queue
    Submit {
        #[arg(long, default_value = ".")]
        repo: PathBuf,
        #[arg(long = "ref", default_value = "HEAD")]
        rev: String,
        #[arg(long, default_value = "agent")]
        agent: String,
        #[arg(long, default_value = "")]
        proof: String,
        #[arg(long, default_value = "default")]
        lane: String,
        #[arg(long)]
        skip_precheck: bool,
        #[arg(long)]
        notify_session: Option<String>,
        #[arg(long)]
        no_notify: bool,
        #[arg(long)]
        wait: bool,
        #[arg(long, default_value_t = 600.0)]
        timeout: f64,
        #[arg(long, default_value_t = 2.0)]
        poll_seconds: f64,
        /// Message for the squashed commit when the ref has more than one commit over the
        /// branch (default: the last commit's message).
        #[arg(long)]
        message: Option<String>,
    },
    /// Show one submission or recent queue status
    Status {
        submission_id: Option<i64>,
        #[arg(long)]
        repo: Option<PathBuf>,
        #[arg(long, default_value_t = 15)]
        limit: usize,
    },
    /// Wait for a submission to land, reject, or cancel
    Wait {
        submission_id: i64,
        #[arg(long)]
        repo: Option<PathBuf>,
        #[arg(long, default_value_t = 600.0)]
        timeout: f64,
        #[arg(long, default_value_t = 2.0)]
        poll_seconds: f64,
    },
    /// Cancel a queued submission and prune its mirror ref
    Cancel {
        submission_id: i64,
        #[arg(long)]
        repo: Option<PathBuf>,
        #[arg(long, default_value = "cancelled by operator")]
        reason: String,
    },
    /// Drain queued batches or run as a single-repo daemon
    Run {
        #[arg(long)]
        daemon: bool,
        #[arg(long, default_value_t = 2.0)]
        poll_seconds: f64,
        #[arg(long)]
        max_batch: Option<usize>,
        #[arg(long)]
        verify_cmd: Option<String>,
        #[arg(long)]
        batch_coalesce_seconds: Option<f64>,
        #[arg(long)]
        burst_coalesce_seconds: Option<f64>,
    },
    /// Run the single multi-repo async `landd` daemon
    Daemon {
        #[arg(long)]
        registry: Option<PathBuf>,
        #[arg(long)]
        socket: Option<PathBuf>,
    },
    /// Show measured batch throughput metrics
    Metrics {
        #[arg(long)]
        repo: Option<PathBuf>,
    },
    /// Promote a queued submission to a higher priority tier
    Promote {
        submission_id: i64,
        tier: String,
        #[arg(long)]
        reason: String,
    },
    /// Build immutable digests and release latest landed SHA (or promote verified manifest across environments)
    Deploy {
        #[arg(long, default_value = "staging")]
        env: String,
        /// Promote a verified manifest from another environment with 0s build time
        #[arg(long)]
        promote_from: Option<String>,
        #[arg(long)]
        sha: Option<String>,
        #[arg(long, default_value = ".")]
        repo: PathBuf,
        #[arg(long = "ref")]
        rev: Option<String>,
        #[arg(long)]
        build_cmd: Option<String>,
        #[arg(long)]
        release_cmd: Option<String>,
        #[arg(long)]
        daemon: bool,
        #[arg(long)]
        poll_seconds: Option<f64>,
        #[arg(long)]
        coalesce_seconds: Option<f64>,
        #[arg(long)]
        max_failures: Option<u32>,
        #[arg(long)]
        build_timeout: Option<f64>,
    },
    /// List recent land deploy receipts
    Deploys {
        #[arg(long)]
        repo: Option<PathBuf>,
        #[arg(long)]
        env: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
    /// Zero-build rollback to the previous succeeded digest manifest in an environment
    Rollback {
        #[arg(long, default_value = "staging")]
        env: String,
        #[arg(long)]
        repo: Option<PathBuf>,
        #[arg(long)]
        release_cmd: Option<String>,
        #[arg(long)]
        to_sha: Option<String>,
    },
    /// Verify Ed25519 land receipt and tree hash for a commit
    VerifyReceipt {
        #[arg(default_value = "HEAD")]
        rev: String,
        #[arg(long)]
        pub_key: Option<PathBuf>,
    },
    /// Live cross-repo queue and daemon overview
    Top {
        #[arg(long)]
        registry: Option<PathBuf>,
        #[arg(long)]
        socket: Option<PathBuf>,
    },
    /// Check daemon health, locks, stale mirror refs, and optional adapters across all repos
    Doctor {
        #[arg(long)]
        registry: Option<PathBuf>,
        #[arg(long)]
        socket: Option<PathBuf>,
        /// Prune stale terminal `refs/land/sub/*` refs across registered mirrors
        #[arg(long)]
        fix: bool,
    },
}

fn emit_pretty<T: Serialize>(value: &T) {
    if let Ok(text) = serde_json::to_string_pretty(value) {
        let mut out = io::stdout().lock();
        let _ = writeln!(out, "{text}");
    }
}

fn emit_compact<T: Serialize>(value: &T) {
    if let Ok(text) = serde_json::to_string(value) {
        let mut out = io::stdout().lock();
        let _ = writeln!(out, "{text}");
    }
}

fn emit_err<T: Serialize>(value: &T) {
    if let Ok(text) = serde_json::to_string(value) {
        let mut err = io::stderr().lock();
        let _ = writeln!(err, "{text}");
    }
}

fn emit_line(line: &str) {
    let mut out = io::stdout().lock();
    let _ = writeln!(out, "{line}");
}

fn build_engine(
    state_dir: &Path,
) -> land_core::domain::Result<
    LandEngine<
        CliGitAdapter,
        AdaptiveVerifier,
        ShellPreSubmitAdapter,
        SshKeygenSigner,
        CompositeNotifier,
        SystemClock,
    >,
> {
    let cfg = load_config(state_dir)?;
    let verifier = AdaptiveVerifier::new(cfg.verify_adapter);
    let pre_submit = ShellPreSubmitAdapter::new(cfg.pre_submit_adapter);
    LandEngine::new(
        cfg,
        CliGitAdapter,
        verifier,
        pre_submit,
        SshKeygenSigner,
        CompositeNotifier,
        SystemClock,
    )
    .map(|e| e.with_pre_push_gate(Arc::new(RepoGuardAdapter)))
}

fn wait_for_submission(state_dir: &Path, sub_id: i64, timeout: f64, poll: f64) -> Result<u8> {
    let engine = build_engine(state_dir)?;
    let deadline = Instant::now() + Duration::from_secs_f64(timeout.max(0.1));
    let sleep_dur = Duration::from_secs_f64(poll.max(0.05));
    loop {
        let Some(row) = engine.db.get_submission(sub_id)? else {
            emit_compact(&json!({"submission_id": sub_id, "status": "not_found"}));
            return Ok(1);
        };
        if row.status.is_terminal() {
            emit_compact(&json!({
                "submission_id": sub_id,
                "status": row.status.as_str(),
                "landed_sha": row.landed_sha,
                "reason": row.reason.unwrap_or_default(),
            }));
            return Ok(u8::from(row.status != SubmissionStatus::Landed));
        }
        if Instant::now() >= deadline {
            emit_compact(&json!({
                "submission_id": sub_id,
                "status": row.status.as_str(),
                "timeout": true,
            }));
            return Ok(124);
        }
        std::thread::sleep(sleep_dur);
    }
}

#[allow(clippy::too_many_lines)]
fn run_cli(cli: Cli) -> Result<u8> {
    match cli.command {
        Commands::Init {
            repo,
            remote,
            branch,
            max_batch,
            verify_cmd,
            pre_submit_cmd,
            batch_coalesce_seconds,
            burst_coalesce_seconds,
            verify_adapter,
            no_gate_init,
            no_pre_submit,
            public,
            register,
            install_service,
            local_only,
            registry,
            socket,
        } => {
            let explicit_state = if is_default_state_dir(&cli.state_dir) {
                None
            } else {
                Some(resolve_state_dir(&cli.state_dir))
            };
            let daemon_mode = if install_service {
                DaemonInstallMode::RegisterAndInstallService
            } else if register
                || (!local_only
                    && registry
                        .clone()
                        .unwrap_or_else(RepoRegistry::default_path)
                        .is_file())
            {
                // A repo that this machine's landd does not know never drains.
                DaemonInstallMode::RegisterInLandd
            } else {
                DaemonInstallMode::LocalOnly
            };
            let opts = InitOptions {
                repo,
                state_dir: explicit_state,
                remote,
                branch,
                max_batch,
                verify_cmd,
                pre_submit_cmd,
                batch_coalesce_seconds,
                burst_coalesce_seconds,
                verify_adapter: verify_adapter.map(Into::into),
                no_gate_init,
                no_pre_submit,
                pre_push_gate: public.then_some(PrePushGateMode::StrictPublic),
                daemon_mode,
                registry_path: registry,
                socket_path: socket,
            };
            match init_or_repair_land(&opts) {
                Ok(summary) => {
                    emit_pretty(&summary);
                    Ok(0)
                }
                Err(err) => {
                    emit_compact(&json!({"ok": false, "error": err.to_string()}));
                    Ok(2)
                }
            }
        }
        Commands::Submit {
            repo,
            rev,
            agent,
            proof,
            lane,
            skip_precheck,
            notify_session,
            no_notify,
            wait,
            timeout,
            poll_seconds,
            message,
        } => {
            let resolved_state = resolve_state_dir_for_repo(&cli.state_dir, Some(&repo));
            let engine = build_engine(&resolved_state)?;
            let session = if wait || no_notify {
                String::new()
            } else {
                notify_session.unwrap_or_else(current_notify_session)
            };
            let trace_id = resolve_trace_id_from_env();
            let opts = SubmitOptions {
                rev: &rev,
                agent: &agent,
                proof_ref: &proof,
                lane: &lane,
                skip_precheck,
                notify_session: &session,
                set_waiting_label: !wait,
                trace_id: trace_id.as_deref(),
                message: message.as_deref(),
            };
            let repo_abs = if repo.is_absolute() {
                repo
            } else {
                std::env::current_dir()?.join(repo)
            };
            let outcome = match engine.submit_from_repo(&repo_abs, &opts) {
                Ok(outcome) => outcome,
                Err(LandError::PreSubmitFailed { exit_code, output }) => {
                    emit_compact(&json!({
                        "status": "precheck_failed",
                        "exit_code": exit_code,
                        "reason": output,
                    }));
                    let code = u8::try_from(exit_code).unwrap_or(1);
                    return Ok(if code == 0 { 1 } else { code });
                }
                Err(e) => return Err(e.into()),
            };
            let sub_id = outcome.id;
            if let Some(s) = &outcome.squashed {
                let _ = writeln!(
                    io::stderr(),
                    "land: squashed {} commits into {} (the branch is unchanged)",
                    s.commits,
                    s.sha
                );
            }

            // A queue missing from the landd registry never drains: register it now.
            let daemon = ensure_registered(&RepoRegistry::default_path(), &resolved_state)
                .unwrap_or(Registration::NoDaemon);
            if daemon == Registration::Added {
                let _ = ping_sync(&RepoRegistry::default_socket_path(), &IpcRequest::Reload);
            }

            // Instant wakeup ping to multi-repo landd if online (graceful no-op if offline).
            let _ = ping_sync(
                &RepoRegistry::default_socket_path(),
                &IpcRequest::Wake {
                    state_dir: resolved_state.clone(),
                },
            );

            if wait {
                return wait_for_submission(&resolved_state, sub_id, timeout, poll_seconds);
            }
            let row = engine.db.get_submission(sub_id)?;
            let ns = row
                .as_ref()
                .map(|r| r.notify_session.clone())
                .unwrap_or_default();
            let stored_trace = row.and_then(|r| r.trace_id);
            let mut out = json!({
                "submission_id": sub_id,
                "status": "queued",
                "notify_session": ns,
                "trace_id": stored_trace,
                "daemon": daemon.as_str(),
                "commit_sha": outcome.commit_sha,
                "squashed": outcome
                    .squashed
                    .as_ref()
                    .map(|s| json!({"sha": s.sha, "commits": s.commits})),
            });
            if daemon == Registration::NoDaemon {
                out["hint"] = json!("no landd on this machine: run `land run` to drain the queue");
            }
            emit_compact(&out);
            Ok(0)
        }
        Commands::Status {
            submission_id,
            repo,
            limit,
        } => {
            let resolved_state = resolve_state_dir_for_repo(&cli.state_dir, repo.as_deref());
            let engine = build_engine(&resolved_state)?;
            if let Some(id) = submission_id {
                let Some(row) = engine.db.get_submission(id)? else {
                    emit_compact(&json!({"submission_id": id, "status": "not_found"}));
                    return Ok(1);
                };
                if cli.json {
                    emit_compact(&row);
                } else {
                    emit_pretty(&row);
                }
                return Ok(0);
            }
            let payload = json!({
                "metrics": engine.db.metrics()?,
                "recent": engine.db.list_submissions(limit)?,
            });
            if cli.json {
                emit_compact(&payload);
            } else {
                emit_pretty(&payload);
            }
            Ok(0)
        }
        Commands::Wait {
            submission_id,
            repo,
            timeout,
            poll_seconds,
        } => {
            let resolved_state = resolve_state_dir_for_repo(&cli.state_dir, repo.as_deref());
            wait_for_submission(&resolved_state, submission_id, timeout, poll_seconds)
        }
        Commands::Cancel {
            submission_id,
            repo,
            reason,
        } => {
            let resolved_state = resolve_state_dir_for_repo(&cli.state_dir, repo.as_deref());
            let engine = build_engine(&resolved_state)?;
            match engine.cancel(submission_id, &reason) {
                Ok(sub) => {
                    let _ = ping_sync(
                        &RepoRegistry::default_socket_path(),
                        &IpcRequest::Wake {
                            state_dir: resolved_state,
                        },
                    );
                    emit_compact(&json!({
                        "submission_id": sub.id,
                        "status": sub.status.as_str(),
                        "reason": sub.reason.unwrap_or_default(),
                    }));
                    Ok(0)
                }
                Err(e) => {
                    emit_err(&json!({"ok": false, "error": e.to_string()}));
                    Ok(2)
                }
            }
        }
        Commands::Run {
            daemon,
            poll_seconds,
            max_batch,
            verify_cmd,
            batch_coalesce_seconds,
            burst_coalesce_seconds,
        } => {
            let resolved_state = resolve_state_dir(&cli.state_dir);
            let mut cfg = load_config(&resolved_state)?;
            if let Some(mb) = max_batch {
                cfg.max_batch = mb;
            }
            if let Some(vc) = verify_cmd {
                cfg.verify_cmd = vc;
            }
            if let Some(bc) = batch_coalesce_seconds {
                cfg.batch_coalesce_seconds = bc.max(0.0);
            }
            if let Some(br) = burst_coalesce_seconds {
                cfg.burst_coalesce_seconds = br.max(0.0);
            }
            if daemon {
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()?;
                rt.block_on(run_single_repo_daemon(
                    resolved_state,
                    cfg,
                    poll_seconds,
                    emit_compact,
                ))?;
                return Ok(0);
            }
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
            let events = engine.drain(100)?;
            emit_pretty(&json!({
                "events": events,
                "metrics": engine.db.metrics()?,
            }));
            Ok(0)
        }
        Commands::Daemon { registry, socket } => {
            tracing_subscriber::fmt()
                .with_env_filter(
                    tracing_subscriber::EnvFilter::try_from_default_env()
                        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
                )
                .with_writer(io::stderr)
                .init();
            let reg_path = registry.unwrap_or_else(RepoRegistry::default_path);
            let sock_path = socket.unwrap_or_else(RepoRegistry::default_socket_path);
            let daemon = Arc::new(LandDaemon::new(reg_path, sock_path));
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            rt.block_on(daemon.run())?;
            Ok(0)
        }
        Commands::Metrics { repo } => {
            let resolved_state = resolve_state_dir_for_repo(&cli.state_dir, repo.as_deref());
            let engine = build_engine(&resolved_state)?;
            emit_pretty(&engine.db.metrics()?);
            Ok(0)
        }
        Commands::Promote {
            submission_id,
            tier,
            reason,
        } => {
            let resolved_state = resolve_state_dir(&cli.state_dir);
            let engine = build_engine(&resolved_state)?;
            let parsed = match PriorityTier::from_str(&tier) {
                Ok(t) => t,
                Err(e) => {
                    emit_err(&json!({"ok": false, "error": e.to_string()}));
                    return Ok(2);
                }
            };
            match engine
                .db
                .promote(submission_id, parsed, &reason, engine.clock.now())
            {
                Ok(res) => {
                    let _ = ping_sync(
                        &RepoRegistry::default_socket_path(),
                        &IpcRequest::Wake {
                            state_dir: resolved_state,
                        },
                    );
                    emit_compact(&res);
                    Ok(0)
                }
                Err(e) => {
                    emit_err(&json!({"ok": false, "error": e.to_string()}));
                    Ok(2)
                }
            }
        }
        Commands::Deploy {
            env,
            promote_from,
            sha,
            repo,
            rev,
            build_cmd,
            release_cmd,
            daemon,
            poll_seconds,
            coalesce_seconds,
            max_failures,
            build_timeout,
        } => {
            let resolved_state = resolve_state_dir_for_repo(&cli.state_dir, Some(&repo));
            let cfg = load_config(&resolved_state)?;
            let mut env_cfg = cfg
                .resolve_environment(&env)
                .unwrap_or_else(|| DeployEnvConfig {
                    auto: false,
                    promote_from: None,
                    builder: BuilderSpec::None,
                    releaser: ReleaserSpec::Shadow,
                    lock: DeployLockSpec::default(),
                    gates: Vec::new(),
                    proof_publisher: ProofPublisherSpec::None,
                    poll_seconds: 5.0,
                    coalesce_seconds: 0.0,
                    max_failures: 3,
                });

            let cli_build_override = build_cmd.is_some();
            if let Some(cmd) = build_cmd {
                env_cfg.builder = BuilderSpec::Shell {
                    cmd,
                    timeout_seconds: build_timeout.unwrap_or(1800.0),
                };
            } else if let Some(timeout) = build_timeout {
                match &mut env_cfg.builder {
                    BuilderSpec::Shell {
                        timeout_seconds, ..
                    }
                    | BuilderSpec::CargoRelease {
                        timeout_seconds, ..
                    } => *timeout_seconds = timeout,
                    BuilderSpec::None => {}
                }
            }
            if let Some(cmd) = release_cmd {
                env_cfg.releaser = if cmd.trim().is_empty() {
                    ReleaserSpec::Shadow
                } else {
                    ReleaserSpec::Shell {
                        cmd,
                        timeout_seconds: 600.0,
                    }
                };
            }
            let effective_promote_from = if let Some(from) = promote_from {
                env_cfg.promote_from = Some(from.clone());
                Some(from)
            } else if !cli_build_override {
                env_cfg.promote_from.clone()
            } else {
                None
            };
            let poll_s = poll_seconds.unwrap_or(env_cfg.poll_seconds);
            let coalesce_s = coalesce_seconds.unwrap_or(env_cfg.coalesce_seconds);
            let max_fail = max_failures.unwrap_or(env_cfg.max_failures);

            let eng = build_deploy_engine(cfg, &resolved_state, &env_cfg)?;
            let _ = eng.recover_in_flight()?;

            if daemon {
                if rev.is_some() {
                    emit_err(
                        &json!({"ok": false, "error": "--ref cannot be combined with --daemon"}),
                    );
                    return Ok(2);
                }
                if effective_promote_from.is_none() && matches!(env_cfg.builder, BuilderSpec::None)
                {
                    emit_err(&json!({
                        "ok": false,
                        "error": format!("environment '{env}' has no builder configured; configure environments.{env}.builder or pass --build-cmd")
                    }));
                    return Ok(2);
                }
                let mut consecutive_failures = 0u32;
                let poll = Duration::from_secs_f64(poll_s.max(0.2));
                loop {
                    if coalesce_s > 0.0
                        && effective_promote_from.is_none()
                        && let Some(mut seen) = eng.db.latest_landed_sha()?
                    {
                        let already = eng
                            .db
                            .latest_deploy(&env)?
                            .is_some_and(|d| d.commit_sha == seen);
                        if !already {
                            let start = Instant::now();
                            let mut last = Instant::now();
                            let win = Duration::from_secs_f64(coalesce_s);
                            let max_w = Duration::from_secs_f64(coalesce_s * 2.0);
                            while start.elapsed() < max_w && last.elapsed() < win {
                                std::thread::sleep(Duration::from_millis(250));
                                if let Some(cur) = eng.db.latest_landed_sha()?
                                    && cur != seen
                                {
                                    seen = cur;
                                    last = Instant::now();
                                }
                            }
                        }
                    }
                    let next_ev = if let Some(ref from_env) = effective_promote_from {
                        if let Some(upstream) = eng.db.latest_deploy(from_env)?
                            && upstream.status == land_core::domain::DeployStatus::Succeeded
                            && eng
                                .db
                                .latest_deploy(&env)?
                                .is_none_or(|d| d.commit_sha != upstream.commit_sha)
                        {
                            Some(eng.promote(&upstream.commit_sha, from_env, &env)?)
                        } else {
                            None
                        }
                    } else {
                        eng.step(&env, None, max_fail, 1, |s| {
                            std::thread::sleep(Duration::from_secs_f64(s));
                        })?
                    };
                    if let Some(ev) = next_ev {
                        emit_compact(&ev);
                        let failed_sha = match &ev {
                            DeployEvent::BuildFailed { commit_sha, .. }
                            | DeployEvent::ReleaseFailed { commit_sha, .. } => {
                                Some(commit_sha.clone())
                            }
                            DeployEvent::LockBusy { .. }
                            | DeployEvent::GateBlocked { .. }
                            | DeployEvent::ApprovalRequired { .. }
                            | DeployEvent::ShadowBuilt { .. }
                            | DeployEvent::Succeeded { .. }
                            | DeployEvent::Promoted { .. }
                            | DeployEvent::RolledBack { .. } => None,
                        };
                        if let Some(fsha) = failed_sha {
                            consecutive_failures = consecutive_failures.saturating_add(1);
                            let exp = consecutive_failures.saturating_sub(1).min(5);
                            let backoff = (poll_s.max(30.0) * f64::from(1u32 << exp)).min(600.0);
                            let end = Instant::now() + Duration::from_secs_f64(backoff);
                            while Instant::now() < end {
                                std::thread::sleep(poll.min(Duration::from_secs(2)));
                                if let Some(latest) = eng.db.latest_landed_sha()?
                                    && latest != fsha
                                {
                                    consecutive_failures = 0;
                                    break;
                                }
                            }
                        } else {
                            consecutive_failures = 0;
                            if matches!(
                                ev,
                                DeployEvent::LockBusy { .. }
                                    | DeployEvent::GateBlocked { .. }
                                    | DeployEvent::ApprovalRequired { .. }
                            ) {
                                std::thread::sleep(Duration::from_secs_f64(poll_s.max(5.0)));
                            }
                        }
                    } else {
                        consecutive_failures = 0;
                        std::thread::sleep(poll);
                    }
                }
            }

            let target = if let Some(r) = rev {
                let repo_abs = if repo.is_absolute() {
                    repo
                } else {
                    std::env::current_dir()?.join(repo)
                };
                Some(eng.fetch_ref_from_repo(&repo_abs, &r)?)
            } else {
                sha
            };

            if let Some(from_env) = effective_promote_from {
                let promote_sha = if let Some(s) = target {
                    s
                } else if let Some(upstream) = eng.db.latest_deploy(&from_env)? {
                    upstream.commit_sha
                } else {
                    emit_err(&json!({
                        "ok": false,
                        "error": format!("no verified {from_env} deploy found to promote to {env}")
                    }));
                    return Ok(2);
                };
                match eng.promote(&promote_sha, &from_env, &env) {
                    Ok(ev) => {
                        emit_compact(&ev);
                        return Ok(deploy_event_exit_code(&ev));
                    }
                    Err(e) => {
                        emit_err(&json!({"ok": false, "error": e.to_string()}));
                        return Ok(2);
                    }
                }
            }

            if matches!(env_cfg.builder, BuilderSpec::None) {
                emit_err(&json!({
                    "ok": false,
                    "error": format!("environment '{env}' has no builder configured; configure environments.{env}.builder in .land/config.json or pass --build-cmd")
                }));
                return Ok(2);
            }

            let ev = eng.step(&env, target.as_deref(), max_fail, 1, |s| {
                std::thread::sleep(Duration::from_secs_f64(s));
            })?;
            match ev {
                None => {
                    emit_compact(&json!({"outcome": "idle"}));
                    Ok(0)
                }
                Some(e) => {
                    emit_compact(&e);
                    Ok(deploy_event_exit_code(&e))
                }
            }
        }
        Commands::Deploys { repo, env, limit } => {
            let resolved_state = resolve_state_dir_for_repo(&cli.state_dir, repo.as_deref());
            let engine = build_engine(&resolved_state)?;
            let mut deploys = engine.db.list_deploys(limit)?;
            if let Some(env_filter) = env {
                deploys.retain(|d| d.env == env_filter);
            }
            emit_pretty(&deploys);
            Ok(0)
        }
        Commands::Rollback {
            env,
            repo,
            release_cmd,
            to_sha,
        } => {
            let resolved_state = resolve_state_dir_for_repo(&cli.state_dir, repo.as_deref());
            let cfg = load_config(&resolved_state)?;
            let mut env_cfg = cfg
                .resolve_environment(&env)
                .unwrap_or_else(|| DeployEnvConfig {
                    auto: false,
                    promote_from: None,
                    builder: BuilderSpec::None,
                    releaser: ReleaserSpec::Shadow,
                    lock: DeployLockSpec::default(),
                    gates: Vec::new(),
                    proof_publisher: ProofPublisherSpec::None,
                    poll_seconds: 5.0,
                    coalesce_seconds: 0.0,
                    max_failures: 3,
                });
            if let Some(cmd) = release_cmd {
                env_cfg.releaser = ReleaserSpec::Shell {
                    cmd,
                    timeout_seconds: 600.0,
                };
            }
            let eng = build_deploy_engine(cfg, &resolved_state, &env_cfg)?;
            match eng.rollback(&env, to_sha.as_deref()) {
                Ok(ev) => {
                    emit_compact(&ev);
                    Ok(deploy_event_exit_code(&ev))
                }
                Err(e) => {
                    emit_err(&json!({"ok": false, "error": e.to_string()}));
                    Ok(2)
                }
            }
        }
        Commands::VerifyReceipt { rev, pub_key } => {
            let cfg = load_config(&cli.state_dir)?;
            let pub_path = pub_key.unwrap_or_else(|| {
                PathBuf::from(format!("{}.pub", cfg.signing_key_path.display()))
            });
            let Some(rec) =
                CliGitAdapter.read_receipt_note(&cfg.mirror_path, RECEIPT_NOTES_REF, &rev)?
            else {
                emit_compact(&json!({"ok": false, "error": "no land receipt note found"}));
                return Ok(1);
            };
            let expected_tree = CliGitAdapter.tree_of(&cfg.mirror_path, &rev)?;
            let (ok, reason) =
                SshKeygenSigner.verify_receipt(&rec, &pub_path, Some(&expected_tree))?;
            emit_compact(&json!({
                "ok": ok,
                "reason": reason,
                "tree_sha": expected_tree,
                "batch_id": rec.get("batch_id"),
            }));
            Ok(u8::from(!ok))
        }
        Commands::Top { registry, socket } => {
            let reg = registry.unwrap_or_else(RepoRegistry::default_path);
            let sock = socket.unwrap_or_else(RepoRegistry::default_socket_path);
            let report = collect_doctor(&reg, &sock)?;
            if cli.json {
                emit_pretty(&report);
            } else {
                let d_state = if report.daemon_online {
                    format!(
                        "online (pid {}, up {}s)",
                        report.daemon_pid.unwrap_or(0),
                        report.daemon_uptime_seconds.unwrap_or(0)
                    )
                } else {
                    "offline".to_owned()
                };
                emit_line(&format!(
                    "landd: {d_state} | repos: {} | findings: {}",
                    report.repos.len(),
                    report.total_findings
                ));
                emit_line(&format!(
                    "{:<18} {:<6} {:>6} {:>6} {:>7} {:>6} {:>6} {:<8}",
                    "REPO", "LOCK", "QUEUE", "VERIF", "LANDED", "REJ", "REFS", "ADAPTER"
                ));
                for r in &report.repos {
                    emit_line(&format!(
                        "{:<18} {:<6} {:>6} {:>6} {:>7} {:>6} {:>6} {:<8}",
                        r.name,
                        if r.locked { "ok" } else { "none" },
                        r.queued,
                        r.verifying,
                        r.landed,
                        r.rejected,
                        r.stale_sub_refs,
                        r.verify_adapter,
                    ));
                }
            }
            Ok(0)
        }
        Commands::Doctor {
            registry,
            socket,
            fix,
        } => {
            let reg = registry.unwrap_or_else(RepoRegistry::default_path);
            let sock = socket.unwrap_or_else(RepoRegistry::default_socket_path);
            if fix {
                let _ = prune_stale_refs(&reg)?;
            }
            let report = collect_doctor(&reg, &sock)?;
            emit_pretty(&report);
            Ok(u8::from(report.total_findings > 0))
        }
    }
}

fn deploy_event_exit_code(ev: &DeployEvent) -> u8 {
    match ev {
        DeployEvent::Succeeded { .. }
        | DeployEvent::ShadowBuilt { .. }
        | DeployEvent::Promoted { .. }
        | DeployEvent::RolledBack { .. } => 0,
        DeployEvent::LockBusy { .. }
        | DeployEvent::GateBlocked { .. }
        | DeployEvent::ApprovalRequired { .. } => 75,
        DeployEvent::BuildFailed { .. } | DeployEvent::ReleaseFailed { .. } => 1,
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run_cli(cli) {
        Ok(code) => ExitCode::from(code),
        Err(err) => {
            emit_err(&json!({"ok": false, "error": err.to_string()}));
            ExitCode::from(1)
        }
    }
}
