//! Explicit closed state machines and domain models for `land`.

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Core domain error type.
#[derive(Debug, Error)]
pub enum LandError {
    #[error("database error: {0}")]
    Db(#[from] rusqlite::Error),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("toml error: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("git error: {0}")]
    Git(String),
    #[error("stale base: {0}")]
    StaleBase(String),
    #[error("pre-submit failed (exit {exit_code}): {output}")]
    PreSubmitFailed { exit_code: i32, output: String },
    #[error("invalid argument: {0}")]
    InvalidArg(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("adapter error: {0}")]
    Adapter(String),
}

pub type Result<T> = std::result::Result<T, LandError>;

/// Closed submission lifecycle state (mirrors `LandQueue.tla` plus explicit `Cancelled`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubmissionStatus {
    Queued,
    Verifying,
    Landed,
    Rejected,
    Cancelled,
}

impl SubmissionStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Verifying => "verifying",
            Self::Landed => "landed",
            Self::Rejected => "rejected",
            Self::Cancelled => "cancelled",
        }
    }

    pub const fn is_terminal(self) -> bool {
        match self {
            Self::Landed | Self::Rejected | Self::Cancelled => true,
            Self::Queued | Self::Verifying => false,
        }
    }
}

impl fmt::Display for SubmissionStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SubmissionStatus {
    type Err = LandError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "queued" => Ok(Self::Queued),
            "verifying" => Ok(Self::Verifying),
            "landed" => Ok(Self::Landed),
            "rejected" => Ok(Self::Rejected),
            "cancelled" => Ok(Self::Cancelled),
            other => Err(LandError::InvalidArg(format!(
                "unknown submission status: {other}"
            ))),
        }
    }
}

/// Closed batch verification lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchStatus {
    Verifying,
    Landed,
    Failed,
    StaleBase,
    Interrupted,
}

impl BatchStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Verifying => "verifying",
            Self::Landed => "landed",
            Self::Failed => "failed",
            Self::StaleBase => "stale_base",
            Self::Interrupted => "interrupted",
        }
    }
}

impl fmt::Display for BatchStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for BatchStatus {
    type Err = LandError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "verifying" => Ok(Self::Verifying),
            "landed" => Ok(Self::Landed),
            "failed" => Ok(Self::Failed),
            "stale_base" => Ok(Self::StaleBase),
            "interrupted" => Ok(Self::Interrupted),
            other => Err(LandError::InvalidArg(format!(
                "unknown batch status: {other}"
            ))),
        }
    }
}

/// Closed deploy lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeployStatus {
    Running,
    Succeeded,
    ShadowBuilt,
    Blocked,
    BuildFailed,
    ReleaseFailed,
    Interrupted,
}

impl DeployStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::ShadowBuilt => "shadow_built",
            Self::Blocked => "blocked",
            Self::BuildFailed => "build_failed",
            Self::ReleaseFailed => "release_failed",
            Self::Interrupted => "interrupted",
        }
    }

    pub const fn is_failure(self) -> bool {
        match self {
            Self::BuildFailed | Self::ReleaseFailed | Self::Interrupted => true,
            Self::Running | Self::Succeeded | Self::ShadowBuilt | Self::Blocked => false,
        }
    }
}

impl fmt::Display for DeployStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for DeployStatus {
    type Err = LandError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "running" => Ok(Self::Running),
            "succeeded" => Ok(Self::Succeeded),
            "shadow_built" => Ok(Self::ShadowBuilt),
            "blocked" => Ok(Self::Blocked),
            "build_failed" => Ok(Self::BuildFailed),
            "release_failed" => Ok(Self::ReleaseFailed),
            "interrupted" => Ok(Self::Interrupted),
            other => Err(LandError::InvalidArg(format!(
                "unknown deploy status: {other}"
            ))),
        }
    }
}

/// Explicit 4-tier priority model (isolated per 100-point band so bisect stays within tier).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PriorityTier {
    Normal,
    Deploy,
    Hotfix,
    EmergencyDeploy,
}

impl PriorityTier {
    pub const fn priority_value(self) -> i64 {
        match self {
            Self::Normal => 0,
            Self::Deploy => 100,
            Self::Hotfix => 200,
            Self::EmergencyDeploy => 300,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Deploy => "deploy",
            Self::Hotfix => "hotfix",
            Self::EmergencyDeploy => "emergency-deploy",
        }
    }
}

impl FromStr for PriorityTier {
    type Err = LandError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "normal" => Ok(Self::Normal),
            "deploy" => Ok(Self::Deploy),
            "hotfix" => Ok(Self::Hotfix),
            "emergency-deploy" => Ok(Self::EmergencyDeploy),
            other => Err(LandError::InvalidArg(format!(
                "unknown tier '{other}'; choose normal, deploy, hotfix, or emergency-deploy"
            ))),
        }
    }
}

/// Which optional verifier adapter executes `verify_cmd`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerifyAdapterKind {
    /// Local shell subprocess (zero external coupling).
    #[default]
    Local,
    /// Optional `fleet job run` lease wrapper (falls back to `Local` if `fleet` is absent).
    Fleet,
}

/// Ephemeral worktree execution mode for verification.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorktreeMode {
    /// Materialize an isolated ephemeral worktree per verification run (default).
    #[default]
    Ephemeral,
    /// Run verification directly inside the bare mirror directory.
    InPlaceMirror,
}

/// Bisect strategy when a multi-commit batch fails verification.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BisectMode {
    /// Requeue left and right halves sequentially (default).
    #[default]
    Sequential,
    /// Verify left and right halves concurrently across two slots.
    Parallel,
}

/// Batch verification pipeline execution mode.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PipelineMode {
    /// Verify one batch at a time (default).
    #[default]
    Serial,
    /// Speculatively verify the next batch stacked on top of the current batch.
    Speculative,
}

/// Explicit pre-push security/policy gate mode (`repo-guard` adapter).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrePushGateMode {
    /// Disable `repo-guard` pre-push gate for this repo.
    Disabled,
    /// Private repo policy (default: runs `repo-guard hook pre-push`, preserves user-global plugins).
    #[default]
    Private,
    /// Public OSS policy (runs `repo-guard hook pre-push` + `--strict-public`, disabling global plugins).
    StrictPublic,
}

/// Optional integrated post-land deploy worker configuration inside `.land/config.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeployConfig {
    #[serde(default = "default_env")]
    pub env: String,
    pub build_cmd: String,
    #[serde(default)]
    pub release_cmd: String,
    #[serde(default = "default_deploy_poll")]
    pub poll_seconds: f64,
    #[serde(default)]
    pub coalesce_seconds: f64,
    #[serde(default = "default_max_failures")]
    pub max_failures: u32,
    #[serde(default = "default_build_timeout")]
    pub build_timeout: f64,
}

/// Systemd unit scope for [`ReleaserSpec::SystemdBinary`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SystemdScope {
    #[default]
    User,
    System,
}

/// SSH transport for [`ReleaserSpec::SshManifest`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SshTransport {
    #[default]
    Ssh,
    TailscaleSsh,
}

/// Phase at which a deploy gate is evaluated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GatePhase {
    PreRelease,
    PostRelease,
}

impl GatePhase {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PreRelease => "pre_release",
            Self::PostRelease => "post_release",
        }
    }
}

/// Explicit closed decision returned by a deploy gate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum GateDecision {
    Pass,
    Block { gate: String, reason: String },
    NeedsApproval { gate: String, reason: String },
}

/// Explicit outcome of publishing an external deploy proof (e.g. GitHub commit status).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ProofPublishOutcome {
    Skipped,
    Published { target: String },
    Failed { detail: String },
}

/// Execution location for `BuilderSpec::CargoRelease`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CargoBuildMode {
    /// Compile the release binary on the local host.
    #[default]
    Local,
    /// Offload release compilation to a primary remote Fleet host,
    /// falling back to local compilation only when no remote host is available.
    Fleet,
}

/// Tagged builder configuration for a deploy environment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BuilderSpec {
    /// Run a shell command template (`{sha}`, `{mirror}`) printing `DEPLOY_MANIFEST=<json>`.
    Shell {
        cmd: String,
        #[serde(default = "default_build_timeout")]
        timeout_seconds: f64,
    },
    /// Build a Rust release binary from an isolated commit checkout, hash it with SHA256,
    /// stash an immutable artifact copy for zero-build rollback/promote, and run optional preflight.
    CargoRelease {
        binary: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        package: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        features: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        preflight_cmd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target_dir: Option<PathBuf>,
        #[serde(default = "default_build_timeout")]
        timeout_seconds: f64,
        #[serde(default)]
        build_mode: CargoBuildMode,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        build_backend: Option<String>,
    },
    /// No build step (for promote-only environments reusing an upstream manifest).
    None,
}

/// Tagged releaser configuration for a deploy environment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReleaserSpec {
    /// Shadow build only (no release step).
    Shadow,
    /// Shell command template (`{sha}`) accepting manifest JSON on stdin and printing proof JSON.
    Shell {
        cmd: String,
        #[serde(default = "default_release_timeout")]
        timeout_seconds: f64,
    },
    /// Atomic binary install (`.new` -> bin with `.prev` backup) across local/SSH hosts,
    /// optional systemd restart + exe-SHA256 / `NRestarts` health hold, and automatic rollback.
    SystemdBinary {
        binary_name: String,
        #[serde(default = "default_install_dir")]
        install_dir: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        symlinks: Vec<String>,
        hosts: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        service: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        service_host: Option<String>,
        #[serde(default)]
        service_scope: SystemdScope,
        #[serde(default = "default_health_seconds")]
        health_seconds: u64,
        #[serde(default = "default_release_timeout")]
        timeout_seconds: f64,
    },
    /// Pipe manifest JSON (optionally filtered to `image_keys`) over `ssh` or `tailscale ssh`
    /// and verify structured release proof JSON.
    SshManifest {
        #[serde(default)]
        transport: SshTransport,
        target: String,
        command: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        image_keys: Vec<String>,
        #[serde(default = "default_ssh_attempts")]
        max_attempts: u32,
        #[serde(default = "default_ssh_retry_sleep")]
        retry_sleep_seconds: f64,
        #[serde(default = "default_ssh_timeout")]
        timeout_seconds: f64,
    },
}

/// Per-environment mutual exclusion lock configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DeployLockSpec {
    /// No deploy lock.
    None,
    /// Exclusive OS file lock (`flock`) with holder PID/SHA metadata and bounded wait.
    File {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        path: Option<PathBuf>,
        #[serde(default = "default_lock_wait_seconds")]
        wait_seconds: u64,
    },
}

impl Default for DeployLockSpec {
    fn default() -> Self {
        Self::File {
            path: None,
            wait_seconds: default_lock_wait_seconds(),
        }
    }
}

/// Composable pre-release / post-release gate specification.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum GateSpec {
    /// Shell command gate (`{sha}`, `{env}`). Exit 0 = `Pass`, exit 75 = `NeedsApproval`, else `Block`.
    Command {
        name: String,
        #[serde(default = "default_pre_release_phase")]
        phase: GatePhase,
        cmd: String,
        #[serde(default = "default_gate_timeout")]
        timeout_seconds: f64,
    },
    /// HTTP(S) probe gate expecting `expected_status`.
    HttpProbe {
        name: String,
        #[serde(default = "default_post_release_phase")]
        phase: GatePhase,
        url: String,
        #[serde(default = "default_http_status")]
        expected_status: u16,
        #[serde(default = "default_gate_timeout")]
        timeout_seconds: f64,
    },
}

/// Optional external proof publisher called after a verified release succeeds.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ProofPublisherSpec {
    #[default]
    None,
    /// Post a GitHub commit status via `gh api repos/<repo>/statuses/<sha>`.
    GithubCommitStatus {
        repo: String,
        context: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target_url: Option<String>,
    },
}

/// Declarative configuration for one named deploy environment in `.land/config.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeployEnvConfig {
    /// When `true`, `landd` auto-deploys newly landed commits to this environment.
    #[serde(default = "default_true_bool")]
    pub auto: bool,
    /// Optional upstream environment to promote verified immutable manifests from with 0s build time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub promote_from: Option<String>,
    #[serde(default = "default_builder_none")]
    pub builder: BuilderSpec,
    #[serde(default = "default_releaser_shadow")]
    pub releaser: ReleaserSpec,
    #[serde(default)]
    pub lock: DeployLockSpec,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gates: Vec<GateSpec>,
    #[serde(default)]
    pub proof_publisher: ProofPublisherSpec,
    #[serde(default = "default_deploy_poll")]
    pub poll_seconds: f64,
    #[serde(default)]
    pub coalesce_seconds: f64,
    #[serde(default = "default_max_failures")]
    pub max_failures: u32,
}

impl DeployEnvConfig {
    /// Convert a legacy single-environment [`DeployConfig`] into an explicit [`DeployEnvConfig`].
    pub fn from_legacy(cfg: &DeployConfig) -> Self {
        let releaser = if cfg.release_cmd.trim().is_empty() {
            ReleaserSpec::Shadow
        } else {
            ReleaserSpec::Shell {
                cmd: cfg.release_cmd.clone(),
                timeout_seconds: default_release_timeout(),
            }
        };
        Self {
            auto: true,
            promote_from: None,
            builder: BuilderSpec::Shell {
                cmd: cfg.build_cmd.clone(),
                timeout_seconds: cfg.build_timeout,
            },
            releaser,
            lock: DeployLockSpec::default(),
            gates: Vec::new(),
            proof_publisher: ProofPublisherSpec::None,
            poll_seconds: cfg.poll_seconds,
            coalesce_seconds: cfg.coalesce_seconds,
            max_failures: cfg.max_failures,
        }
    }
}

fn default_env() -> String {
    "staging".to_owned()
}
const fn default_true_bool() -> bool {
    true
}
const fn default_builder_none() -> BuilderSpec {
    BuilderSpec::None
}
const fn default_releaser_shadow() -> ReleaserSpec {
    ReleaserSpec::Shadow
}
const fn default_deploy_poll() -> f64 {
    5.0
}
const fn default_max_failures() -> u32 {
    3
}
const fn default_build_timeout() -> f64 {
    1800.0
}
const fn default_release_timeout() -> f64 {
    600.0
}
fn default_install_dir() -> String {
    "$HOME/.local/bin".to_owned()
}
const fn default_health_seconds() -> u64 {
    15
}
const fn default_ssh_attempts() -> u32 {
    2
}
const fn default_ssh_retry_sleep() -> f64 {
    5.0
}
const fn default_ssh_timeout() -> f64 {
    300.0
}
const fn default_lock_wait_seconds() -> u64 {
    360
}
const fn default_pre_release_phase() -> GatePhase {
    GatePhase::PreRelease
}
const fn default_post_release_phase() -> GatePhase {
    GatePhase::PostRelease
}
const fn default_gate_timeout() -> f64 {
    30.0
}
const fn default_http_status() -> u16 {
    200
}
const fn default_max_batch() -> usize {
    6
}
const fn default_max_interrupts() -> u32 {
    3
}
fn default_verify_cmd() -> String {
    "true".to_owned()
}

/// Repo `.land/config.json` (backward-compatible with Python `land`).
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LandConfig {
    pub mirror_path: PathBuf,
    pub remote_url: String,
    pub branch: String,
    pub db_path: PathBuf,
    pub signing_key_path: PathBuf,
    #[serde(default = "default_max_batch")]
    pub max_batch: usize,
    #[serde(default = "default_verify_cmd")]
    pub verify_cmd: String,
    #[serde(default)]
    pub pre_submit_cmd: String,
    #[serde(default)]
    pub autofix_cmd: String,
    #[serde(default)]
    pub batch_coalesce_seconds: f64,
    #[serde(default)]
    pub burst_coalesce_seconds: f64,
    #[serde(default = "default_max_interrupts")]
    pub max_interrupts: u32,
    #[serde(default)]
    pub regen_prefixes: Vec<String>,
    #[serde(default)]
    pub regen_cmd: String,
    #[serde(default)]
    pub no_ephemeral_worktree: bool,
    #[serde(default)]
    pub parallel_bisect: bool,
    #[serde(default)]
    pub speculative_pipeline: bool,
    #[serde(default)]
    pub verify_adapter: VerifyAdapterKind,
    /// `fleet` runs `pre_submit_cmd` in a `fleet job` on another host, never on the submitting host.
    #[serde(default)]
    pub pre_submit_adapter: VerifyAdapterKind,
    #[serde(default)]
    pub pre_push_gate: PrePushGateMode,
    #[serde(default)]
    pub allow_verify_bypass_gate: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deploy: Option<DeployConfig>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub environments: BTreeMap<String, DeployEnvConfig>,
}

impl LandConfig {
    /// Resolve all configured deploy environments (explicit `environments` map plus legacy `deploy`
    /// fallback when its `env` name is not overridden in `environments`).
    pub fn effective_environments(&self) -> BTreeMap<String, DeployEnvConfig> {
        let mut envs = self.environments.clone();
        if let Some(legacy) = &self.deploy {
            envs.entry(legacy.env.clone())
                .or_insert_with(|| DeployEnvConfig::from_legacy(legacy));
        }
        envs
    }

    /// Resolve one named deploy environment from `environments` or the legacy `deploy` block.
    pub fn resolve_environment(&self, env: &str) -> Option<DeployEnvConfig> {
        if let Some(cfg) = self.environments.get(env) {
            return Some(cfg.clone());
        }
        self.deploy
            .as_ref()
            .filter(|d| d.env == env)
            .map(DeployEnvConfig::from_legacy)
    }

    /// Explicit verification worktree mode derived from the backward-compatible config key.
    pub const fn worktree_mode(&self) -> WorktreeMode {
        if self.no_ephemeral_worktree {
            WorktreeMode::InPlaceMirror
        } else {
            WorktreeMode::Ephemeral
        }
    }

    /// Explicit bisect strategy derived from the backward-compatible config key.
    pub const fn bisect_mode(&self) -> BisectMode {
        if self.parallel_bisect {
            BisectMode::Parallel
        } else {
            BisectMode::Sequential
        }
    }

    /// Explicit pipeline mode derived from the backward-compatible config key.
    pub const fn pipeline_mode(&self) -> PipelineMode {
        if self.speculative_pipeline {
            PipelineMode::Speculative
        } else {
            PipelineMode::Serial
        }
    }
}

/// Backoff delays (in seconds) after each retryable wake delivery failure (1-based attempt).
pub const NOTIFY_BACKOFF_SCHEDULE_SECONDS: &[f64] = &[30.0, 60.0, 120.0, 300.0];

/// Maximum number of wake delivery attempts before a notification is abandoned permanently.
pub const MAX_NOTIFY_ATTEMPTS: u32 = 5;

/// Explicit closed state machine for terminal wake notification delivery.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum NotifyState {
    Pending,
    Backoff { attempts: u32, next_attempt_at: f64 },
    Delivered { notified_at: f64 },
    Abandoned { attempts: u32, abandoned_at: f64 },
}

impl NotifyState {
    /// Backoff delay in seconds after the `attempt`-th retryable failure (`attempt >= 1`).
    #[must_use]
    pub fn backoff_seconds_for_attempt(attempt: u32) -> f64 {
        let idx = usize::try_from(attempt.saturating_sub(1)).unwrap_or(0);
        NOTIFY_BACKOFF_SCHEDULE_SECONDS
            .get(idx)
            .or_else(|| NOTIFY_BACKOFF_SCHEDULE_SECONDS.last())
            .copied()
            .unwrap_or(300.0)
    }

    /// True if a delivery attempt is due at `now`.
    #[must_use]
    pub fn is_due(self, now: f64) -> bool {
        match self {
            Self::Pending => true,
            Self::Backoff {
                next_attempt_at, ..
            } => now >= next_attempt_at,
            Self::Delivered { .. } | Self::Abandoned { .. } => false,
        }
    }

    /// Advance the delivery state machine given a delivery attempt outcome at `now`.
    #[must_use]
    pub fn transition(self, delivered_or_gone: bool, now: f64) -> Self {
        match self {
            Self::Delivered { .. } | Self::Abandoned { .. } => self,
            Self::Pending => Self::apply_attempt(0, delivered_or_gone, now),
            Self::Backoff { attempts, .. } => Self::apply_attempt(attempts, delivered_or_gone, now),
        }
    }

    fn apply_attempt(prev_attempts: u32, delivered_or_gone: bool, now: f64) -> Self {
        if delivered_or_gone {
            return Self::Delivered { notified_at: now };
        }
        let attempts = prev_attempts.saturating_add(1);
        if attempts >= MAX_NOTIFY_ATTEMPTS {
            Self::Abandoned {
                attempts,
                abandoned_at: now,
            }
        } else {
            let delay = Self::backoff_seconds_for_attempt(attempts);
            Self::Backoff {
                attempts,
                next_attempt_at: now + delay,
            }
        }
    }
}

/// Build a stable, CLI-safe repo scope token (`<slug>-<hash8>`) from repo name and queue DB path.
#[must_use]
pub fn repo_notify_scope(repo_name: &str, db_path: &std::path::Path) -> String {
    let slug: String = repo_name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .take(24)
        .collect();
    let slug = slug.trim_matches('-');
    let slug = if slug.is_empty() { "repo" } else { slug };
    let full_hash = crate::signal::sha256_short(&db_path.to_string_lossy());
    let short_hash = &full_hash[..8.min(full_hash.len())];
    format!("{slug}-{short_hash}")
}

/// Build a deterministic repo-scoped wake event ID for `fleet signal --event-id`.
#[must_use]
pub fn wake_event_id(repo_scope: &str, sub_id: i64, status: SubmissionStatus) -> String {
    let scope = repo_scope.trim();
    let scope = if scope.is_empty() { "repo" } else { scope };
    format!("land:{scope}:{sub_id}:{status}")
}

/// One queued/verifying/terminal submission row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Submission {
    pub id: i64,
    pub commit_sha: String,
    pub source_ref: String,
    pub agent: String,
    pub title: String,
    pub proof_ref: String,
    pub lane: String,
    pub status: SubmissionStatus,
    pub priority: i64,
    pub batch_id: Option<i64>,
    pub landed_sha: Option<String>,
    pub reason: Option<String>,
    pub notify_session: String,
    pub notified_at: Option<f64>,
    #[serde(default, skip_serializing)]
    pub notify_attempts: u32,
    #[serde(default, skip_serializing)]
    pub notify_after: Option<f64>,
    #[serde(default, skip_serializing)]
    pub notify_abandoned_at: Option<f64>,
    pub interrupt_count: u32,
    pub submitted_at: f64,
    pub updated_at: f64,
    pub trace_id: Option<String>,
}

impl Submission {
    /// Derive the explicit notification delivery state from persisted submission columns.
    #[must_use]
    pub fn notify_state(&self) -> NotifyState {
        if let Some(notified_at) = self.notified_at {
            NotifyState::Delivered { notified_at }
        } else if let Some(abandoned_at) = self.notify_abandoned_at {
            NotifyState::Abandoned {
                attempts: self.notify_attempts,
                abandoned_at,
            }
        } else if self.notify_attempts > 0 || self.notify_after.is_some() {
            NotifyState::Backoff {
                attempts: self.notify_attempts,
                next_attempt_at: self.notify_after.unwrap_or(0.0),
            }
        } else {
            NotifyState::Pending
        }
    }
}

/// One verification batch row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Batch {
    pub id: i64,
    pub base_sha: String,
    pub tip_sha: Option<String>,
    pub submission_ids: Vec<i64>,
    pub status: BatchStatus,
    pub verify_seconds: Option<f64>,
    pub exit_code: Option<i32>,
    pub summary: Option<String>,
    pub created_at: f64,
    pub finished_at: Option<f64>,
    pub trace_id: Option<String>,
}

/// One post-land deploy row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Deploy {
    pub id: i64,
    pub commit_sha: String,
    pub env: String,
    pub status: DeployStatus,
    pub manifest_json: Option<String>,
    pub build_seconds: Option<f64>,
    pub release_seconds: Option<f64>,
    pub receipt_json: Option<String>,
    pub summary: Option<String>,
    pub created_at: f64,
    pub finished_at: Option<f64>,
    pub trace_id: Option<String>,
}

/// Why assembly could not apply a submission onto the batch tip.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssemblyReject {
    /// The commit does not apply cleanly; the detail names the conflicting paths.
    MergeConflict(String),
    /// The commit applies but changes nothing: its changes are already on the branch.
    NoChanges,
}

impl AssemblyReject {
    /// Rejection reason stored on the submission and sent to its session.
    #[must_use]
    pub fn reason(&self, branch: &str) -> String {
        match self {
            Self::MergeConflict(detail) => format!("merge_conflict: {detail}"),
            Self::NoChanges => format!(
                "no_changes: its changes are already on {branch}, so landing it would add an empty commit; deliver against the commit already on {branch}"
            ),
        }
    }
}

/// Result of in-memory linear rebase assembly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchAssembly {
    pub base_sha: String,
    pub tip_sha: String,
    pub applied_ids: Vec<i64>,
    pub landed_shas: BTreeMap<i64, String>,
    pub rejected: Vec<(i64, AssemblyReject)>,
}

/// Aggregated batch status summary inside `QueueMetrics`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BatchMetricBucket {
    pub count: u64,
    pub verify_seconds: f64,
}

/// Throughput metrics returned by `land metrics` and `land status`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueueMetrics {
    pub submissions: BTreeMap<String, u64>,
    pub batches: BTreeMap<String, BatchMetricBucket>,
    pub landed_commits: u64,
    pub verify_runs: u64,
    pub verify_runs_saved: u64,
    pub total_verify_seconds: f64,
    pub avg_verify_seconds_per_landed: f64,
    pub pending_notifications: u64,
}

/// Outcome of a single `LandEngine::step()` cycle.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum StepEvent {
    AllConflicted {
        rejected_ids: Vec<i64>,
    },
    Landed {
        batch_id: i64,
        landed_ids: Vec<i64>,
        tip_sha: String,
        tree_sha: String,
        verify_seconds: f64,
        conflicted_ids: Vec<i64>,
    },
    Rejected {
        batch_id: i64,
        rejected_id: i64,
        exit_code: i32,
        verify_seconds: f64,
    },
    Bisected {
        batch_id: i64,
        left_ids: Vec<i64>,
        right_ids: Vec<i64>,
        verify_seconds: f64,
    },
    ParallelBisected {
        batch_id: i64,
        left_batch_id: i64,
        right_batch_id: i64,
        landed_ids: Vec<i64>,
        rejected_ids: Vec<i64>,
        requeued_ids: Vec<i64>,
        conflicted_ids: Vec<i64>,
        verify_seconds: f64,
    },
    PipelinedLanded {
        batch_a_id: i64,
        batch_b_id: i64,
        landed_ids: Vec<i64>,
        tip_sha: String,
        tree_sha: String,
        verify_seconds: f64,
        conflicted_ids: Vec<i64>,
    },
    PipelinedPartial {
        batch_a_id: i64,
        batch_b_id: i64,
        landed_ids: Vec<i64>,
        rejected_ids: Vec<i64>,
        requeued_ids: Vec<i64>,
        tip_sha: Option<String>,
        tree_sha: Option<String>,
        error: String,
        verify_seconds: f64,
        conflicted_ids: Vec<i64>,
    },
    PipelinedAFailed {
        batch_a_id: i64,
        batch_b_id: i64,
        rejected_ids: Vec<i64>,
        requeued_ids: Vec<i64>,
        verify_seconds: f64,
        conflicted_ids: Vec<i64>,
    },
    StaleBaseRequeued {
        batch_id: i64,
        error: String,
    },
    CircuitBreaker {
        rejected_ids: Vec<i64>,
    },
}

/// Outcome of a single `DeployEngine::step()`, `promote()`, or `rollback()`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum DeployEvent {
    LockBusy {
        commit_sha: String,
        env: String,
        holder: String,
        waited_seconds: f64,
    },
    GateBlocked {
        deploy_id: i64,
        commit_sha: String,
        env: String,
        phase: GatePhase,
        gate: String,
        reason: String,
    },
    ApprovalRequired {
        deploy_id: i64,
        commit_sha: String,
        env: String,
        phase: GatePhase,
        gate: String,
        reason: String,
    },
    BuildFailed {
        deploy_id: i64,
        commit_sha: String,
        env: String,
        build_seconds: f64,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        deterministic_env_error: bool,
    },
    ShadowBuilt {
        deploy_id: i64,
        commit_sha: String,
        env: String,
        build_seconds: f64,
        manifest: serde_json::Value,
    },
    ReleaseFailed {
        deploy_id: i64,
        commit_sha: String,
        env: String,
        build_seconds: f64,
        release_seconds: f64,
        proof: serde_json::Value,
    },
    Succeeded {
        deploy_id: i64,
        commit_sha: String,
        env: String,
        build_seconds: f64,
        release_seconds: f64,
        manifest: serde_json::Value,
    },
    Promoted {
        deploy_id: i64,
        commit_sha: String,
        env: String,
        build_seconds: f64,
        release_seconds: f64,
        manifest: serde_json::Value,
    },
    RolledBack {
        deploy_id: i64,
        commit_sha: String,
        env: String,
        release_seconds: f64,
        manifest: serde_json::Value,
    },
}

/// Round to 3 decimal places for JSON parity with Python `land`.
pub fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

/// Canonical tier cap for bisect/requeue priority clamping within a 100-point band.
pub const fn tier_cap(priority: i64) -> i64 {
    (priority / 100) * 100 + 99
}

/// Resolve unified `FLEET_TRACE_ID` from explicit value or derive cleanly from `HC_TERMINAL_ID`.
/// Returns `None` only when both are unset or blank.
pub fn resolve_trace_id(
    fleet_trace_id: Option<&str>,
    hc_terminal_id: Option<&str>,
) -> Option<String> {
    if let Some(tid) = fleet_trace_id.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(tid.to_owned());
    }
    hc_terminal_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|id| {
            if id.starts_with("hc-") {
                id.to_owned()
            } else {
                format!("hc-{id}")
            }
        })
}

/// Capture unified `FLEET_TRACE_ID` from the process environment (falling back to `HC_TERMINAL_ID`).
pub fn resolve_trace_id_from_env() -> Option<String> {
    resolve_trace_id(
        std::env::var("FLEET_TRACE_ID").ok().as_deref(),
        std::env::var("HC_TERMINAL_ID").ok().as_deref(),
    )
}

/// True when a commit subject marks unfinished work (empty, `wip`, or a `fixup!`/`squash!`/`amend!`
/// autosquash marker). Land keeps the subject on the branch, so such a commit must not be submitted.
#[must_use]
pub fn is_placeholder_subject(subject: &str) -> bool {
    let s = subject.trim().to_ascii_lowercase();
    let first = s.split([' ', ':', '(']).next().unwrap_or_default();
    s.is_empty()
        || first == "wip"
        || ["fixup!", "squash!", "amend!"]
            .iter()
            .any(|marker| s.starts_with(marker))
}

/// Deterministically join unique non-empty trace IDs across a batch's submissions.
pub fn join_trace_ids<'a>(ids: impl IntoIterator<Item = Option<&'a str>>) -> Option<String> {
    let mut unique: Vec<&str> = Vec::new();
    for raw in ids.into_iter().flatten() {
        for part in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            if !unique.contains(&part) {
                unique.push(part);
            }
        }
    }
    if unique.is_empty() {
        None
    } else {
        Some(unique.join(","))
    }
}

#[cfg(test)]
mod placeholder_subject_tests {
    use super::is_placeholder_subject;

    #[test]
    fn placeholder_subjects_are_refused_and_real_ones_pass() {
        for refused in [
            "wip",
            "WIP",
            " wip ",
            "wip: store fix",
            "WIP(store) half",
            "fixup! fix(store): x",
            "squash! a",
            "amend! b",
            "",
        ] {
            assert!(
                is_placeholder_subject(refused),
                "{refused:?} should be refused"
            );
        }
        for allowed in [
            "fix(store): wipe stale rows",
            "wipe the cache",
            "feat: add wip detector",
            "docs: fixup! examples",
        ] {
            assert!(!is_placeholder_subject(allowed), "{allowed:?} should pass");
        }
    }

    #[test]
    fn notify_state_exponential_backoff_and_abandonment() {
        use super::{MAX_NOTIFY_ATTEMPTS, NotifyState};

        let mut state = NotifyState::Pending;
        assert!(state.is_due(1000.0));

        let expected_delays = [30.0, 60.0, 120.0, 300.0];
        let mut now = 1000.0;
        for (i, delay) in expected_delays.iter().enumerate() {
            let attempt = u32::try_from(i + 1).unwrap_or(0);
            state = state.transition(false, now);
            assert_eq!(
                state,
                NotifyState::Backoff {
                    attempts: attempt,
                    next_attempt_at: now + delay,
                }
            );
            assert!(!state.is_due(now + delay - 0.1));
            assert!(state.is_due(now + delay));
            now += delay;
        }

        // 5th failure exhausts MAX_NOTIFY_ATTEMPTS and abandons permanently.
        state = state.transition(false, now);
        assert_eq!(
            state,
            NotifyState::Abandoned {
                attempts: MAX_NOTIFY_ATTEMPTS,
                abandoned_at: now,
            }
        );
        assert!(!state.is_due(now + 1_000_000.0));
        // Further transitions are idempotent no-ops.
        assert_eq!(state.transition(true, now + 10.0), state);

        // Delivery on the final (5th) attempt transitions cleanly to Delivered.
        let before_last = NotifyState::Backoff {
            attempts: MAX_NOTIFY_ATTEMPTS - 1,
            next_attempt_at: 2000.0,
        };
        assert_eq!(
            before_last.transition(true, 2005.0),
            NotifyState::Delivered {
                notified_at: 2005.0
            }
        );
    }

    #[test]
    fn wake_event_id_is_deterministic_and_repo_scoped() {
        use std::path::Path;

        use super::{SubmissionStatus, repo_notify_scope, wake_event_id};

        let scope_a = repo_notify_scope("repo_alpha", Path::new("/w/repo_alpha/.land/queue.db"));
        let scope_b = repo_notify_scope("repo_beta", Path::new("/w/repo_beta/.land/queue.db"));
        let id_a1 = wake_event_id(&scope_a, 58, SubmissionStatus::Landed);
        let id_a2 = wake_event_id(&scope_a, 58, SubmissionStatus::Landed);
        let id_b = wake_event_id(&scope_b, 58, SubmissionStatus::Landed);
        let id_a_rej = wake_event_id(&scope_a, 58, SubmissionStatus::Rejected);

        assert_eq!(id_a1, id_a2);
        assert_ne!(id_a1, id_b);
        assert_ne!(id_a1, id_a_rej);
        assert!(id_a1.starts_with("land:repo_alpha-"));
        assert!(id_a1.ends_with(":58:landed"));
    }
}
