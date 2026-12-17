//! Hexagonal Ports (traits) isolating `land-core` from `git`, `fleet`, `hc`, shell, and wall clock.

use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::domain::{
    BatchAssembly, GateDecision, GatePhase, ProofPublishOutcome, Result, Submission, WorktreeMode,
};

/// Clock source (real system time in prod, injected deterministic clock in simulations).
pub trait ClockPort: Send + Sync {
    fn now(&self) -> f64;
}

/// Real wall-clock implementation.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl ClockPort for SystemClock {
    fn now(&self) -> f64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0.0, |d| d.as_secs_f64())
    }
}

/// Result of pushing a landed tip to remote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PushOutcome {
    Pushed,
    StaleBase(String),
}

/// Git bare-mirror and local checkout operations.
pub trait GitPort: Send + Sync {
    fn ensure_mirror(&self, mirror_path: &Path, remote_url: &str) -> Result<()>;

    /// Fetch target branch and receipt notes (ideally in 1 combined round-trip) and return branch SHA.
    fn fetch_target(&self, mirror: &Path, branch: &str) -> Result<String>;

    fn tree_of(&self, mirror: &Path, rev: &str) -> Result<String>;

    fn assemble_batch(
        &self,
        mirror: &Path,
        base_sha: &str,
        submissions: &[Submission],
        regen_prefixes: &[String],
        regen_cmd: &str,
    ) -> Result<BatchAssembly>;

    fn apply_autofix(
        &self,
        mirror: &Path,
        base_sha: &str,
        tip_sha: &str,
        autofix_cmd: &str,
        trace_id: Option<&str>,
    ) -> Result<(String, bool, String)>;

    fn attach_receipt_note(
        &self,
        mirror: &Path,
        notes_ref: &str,
        commit_sha: &str,
        receipt: &Value,
    ) -> Result<()>;

    fn read_receipt_note(
        &self,
        mirror: &Path,
        notes_ref: &str,
        commit_sha: &str,
    ) -> Result<Option<Value>>;

    /// Atomically push target branch with lease + receipt notes (ideally in 1 round-trip).
    fn push_landed(
        &self,
        mirror: &Path,
        branch: &str,
        expected_base_sha: &str,
        tip_sha: &str,
    ) -> Result<PushOutcome>;

    /// Fast-forward clean parent checkout from local mirror (0 network round-trips).
    fn sync_parent_checkout(&self, checkout: &Path, mirror: &Path, branch: &str) -> Result<()>;

    /// Delete stale `refs/land/sub/<sha>` ref from mirror after submission reaches terminal state.
    fn prune_submission_ref(&self, mirror: &Path, source_ref: &str) -> Result<()>;

    /// Resolve `rev` in working repo, push into mirror under `refs/land/sub/<sha>`, return `(sha, title, ref)`.
    fn push_submission_from_repo(
        &self,
        repo_path: &Path,
        mirror_path: &Path,
        rev: &str,
    ) -> Result<(String, String, String)>;

    /// Commits below `commit_sha` that are not on `origin/<branch>` (patch-equivalent ones count as
    /// landed), as `"<short> <subject>"`. Land applies only `commit_sha`, so these would be dropped.
    fn unlanded_parents(
        &self,
        repo_path: &Path,
        branch: &str,
        commit_sha: &str,
    ) -> Result<Vec<String>>;

    /// Write one commit with the tree of `rev` on top of `merge-base(origin/<branch>, rev)`.
    /// It keeps the author of `rev` and uses `message`, or else the full message of `rev`.
    /// It changes no refs. Returns the new SHA.
    fn squash_onto_base(
        &self,
        repo_path: &Path,
        branch: &str,
        rev: &str,
        message: Option<&str>,
    ) -> Result<String>;

    /// Inputs for the silent-revert guard: the message and `commit^..commit` line changes of
    /// `commit_sha` in `repo_path`, plus the non-merge commits in `commit^`'s history committed at
    /// or after `since` (Unix seconds) that touch the same paths. A root commit has none.
    fn revert_inputs(
        &self,
        repo_path: &Path,
        commit_sha: &str,
        since: f64,
    ) -> Result<crate::revert::RevertInputs>;

    /// Fetch arbitrary local ref into mirror without touching the target branch (for feature deploys).
    fn fetch_ref_from_repo(
        &self,
        mirror_path: &Path,
        repo_path: &Path,
        rev: &str,
    ) -> Result<String>;
}

/// Request passed to `VerifierPort::verify`.
#[derive(Debug, Clone)]
pub struct VerifyRequest {
    pub mirror: PathBuf,
    pub base_sha: String,
    pub tip_sha: String,
    pub verify_cmd: String,
    pub worktree_mode: WorktreeMode,
    pub slot: Option<u8>,
    pub repo_name: String,
    pub trace_id: Option<String>,
}

/// Output of `VerifierPort::verify`.
#[derive(Debug, Clone)]
pub struct VerifyResult {
    pub exit_code: i32,
    pub output: String,
    pub elapsed_seconds: f64,
}

/// Executes verification checks for an assembled batch (local shell OR optional `fleet` lease).
pub trait VerifierPort: Send + Sync {
    fn verify(&self, req: &VerifyRequest) -> Result<VerifyResult>;
}

/// Output of fast local pre-submit check.
#[derive(Debug, Clone)]
pub struct PreSubmitResult {
    pub exit_code: i32,
    pub output: String,
}

/// Runs fast local pre-submit check before entering the serialized queue.
pub trait PreSubmitPort: Send + Sync {
    fn run_pre_submit(
        &self,
        repo_path: &Path,
        cmd_template: &str,
        commit_sha: &str,
        branch: &str,
        mirror_path: &Path,
        trace_id: Option<&str>,
    ) -> Result<PreSubmitResult>;
}

/// Signs and verifies Ed25519 receipts (OpenSSH `SSHSIG` wire-compatible by default).
pub trait ReceiptSignerPort: Send + Sync {
    fn ensure_signing_key(&self, key_path: &Path) -> Result<(PathBuf, PathBuf)>;
    fn sign_receipt(&self, payload: &Value, key_path: &Path) -> Result<Value>;
    fn verify_receipt(
        &self,
        receipt: &Value,
        pub_key_path: &Path,
        expected_tree_sha: Option<&str>,
    ) -> Result<(bool, String)>;
}

/// Explicit terminal notification outcome (makes delivered + `permanent_gone` unrepresentable).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryOutcome {
    Delivered,
    PermanentGone,
    RetryableFailure,
}

impl DeliveryOutcome {
    pub const fn should_mark_notified(self) -> bool {
        match self {
            Self::Delivered | Self::PermanentGone => true,
            Self::RetryableFailure => false,
        }
    }
}

/// Terminal notification result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotificationResult {
    pub outcome: DeliveryOutcome,
    pub detail: String,
}

/// Optional terminal wait-label and wake callback port (`fleet signal`, `hc`, or no-op).
pub trait NotifierPort: Send + Sync {
    fn set_waiting(&self, session_id: &str, sub_id: i64) -> bool;
    fn clear_waiting(&self, session_id: &str, sub_id: i64) -> bool;
    fn notify_terminal(&self, repo_scope: &str, submission: &Submission) -> NotificationResult;
}

/// Output of a deploy build step.
#[derive(Debug, Clone)]
pub struct BuildResult {
    pub ok: bool,
    pub manifest: Option<Value>,
    pub output: String,
}

/// Builds immutable release artifacts/digests for a landed commit.
pub trait BuilderPort: Send + Sync {
    fn build(&self, mirror: &Path, commit_sha: &str, trace_id: Option<&str>)
    -> Result<BuildResult>;
}

/// Output of a deploy release step.
#[derive(Debug, Clone)]
pub struct ReleaseResult {
    pub ok: bool,
    pub proof: Value,
    pub output: String,
}

/// Releases an immutable digest manifest to a target environment.
pub trait ReleaserPort: Send + Sync {
    fn release(
        &self,
        commit_sha: &str,
        manifest: &Value,
        trace_id: Option<&str>,
    ) -> Result<ReleaseResult>;
}

/// Active exclusive per-environment deploy lock guard; releases the lock when dropped.
pub trait DeployLockGuard: Send + std::fmt::Debug {}

/// Explicit outcome of trying to acquire a per-environment deploy lock.
#[derive(Debug)]
pub enum LockAcquireOutcome {
    Acquired(Box<dyn DeployLockGuard>),
    Busy { holder: String, waited_seconds: f64 },
}

/// Per-environment mutual exclusion lock port (file lock or in-memory simulation lock).
pub trait DeployLockPort: Send + Sync {
    fn acquire(&self, env: &str, commit_sha: &str, wait_seconds: u64)
    -> Result<LockAcquireOutcome>;
}

/// Context passed into [`DeployGatePort::evaluate`].
#[derive(Debug, Clone)]
pub struct GateContext<'a> {
    pub env: &'a str,
    pub commit_sha: &'a str,
    pub phase: GatePhase,
    pub manifest: &'a Value,
    pub trace_id: Option<&'a str>,
}

/// Composable pre-release / post-release deploy gate port.
pub trait DeployGatePort: Send + Sync {
    fn evaluate(&self, ctx: &GateContext<'_>) -> Result<GateDecision>;
}

/// Optional external deploy proof publisher invoked after a verified release succeeds.
pub trait ProofPublisherPort: Send + Sync {
    fn publish(
        &self,
        env: &str,
        commit_sha: &str,
        proof: &Value,
        trace_id: Option<&str>,
    ) -> ProofPublishOutcome;
}

#[derive(Debug)]
struct NoopDeployLockGuard;

impl DeployLockGuard for NoopDeployLockGuard {}

/// No-op deploy lock (default when lock port is not attached).
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopDeployLock;

impl DeployLockPort for NoopDeployLock {
    fn acquire(
        &self,
        _env: &str,
        _commit_sha: &str,
        _wait_seconds: u64,
    ) -> Result<LockAcquireOutcome> {
        Ok(LockAcquireOutcome::Acquired(Box::new(NoopDeployLockGuard)))
    }
}

/// No-op deploy gate returning [`GateDecision::Pass`].
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopDeployGate;

impl DeployGatePort for NoopDeployGate {
    fn evaluate(&self, _ctx: &GateContext<'_>) -> Result<GateDecision> {
        Ok(GateDecision::Pass)
    }
}

/// No-op proof publisher returning [`ProofPublishOutcome::Skipped`].
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopProofPublisher;

impl ProofPublisherPort for NoopProofPublisher {
    fn publish(
        &self,
        _env: &str,
        _commit_sha: &str,
        _proof: &Value,
        _trace_id: Option<&str>,
    ) -> ProofPublishOutcome {
        ProofPublishOutcome::Skipped
    }
}

/// Optional check-graph bootstrap port (`fleet gate init --write` when installed, or no-op).
pub trait GateBootstrapPort: Send + Sync {
    fn scaffold_gate(&self, repo_root: &Path) -> Result<bool>;
}

/// Request passed to `PrePushGatePort::check_pre_push`.
#[derive(Debug, Clone)]
pub struct PrePushGateRequest {
    pub mirror: PathBuf,
    pub remote_url: String,
    pub branch: String,
    pub base_sha: String,
    pub tip_sha: String,
    pub strict_public: bool,
}

/// Output of `PrePushGatePort::check_pre_push`.
#[derive(Debug, Clone)]
pub struct PrePushGateResult {
    pub ok: bool,
    pub exit_code: i32,
    pub output: String,
}

/// Optional pre-push security/policy gate port (`repo-guard` over stdio, or no-op when absent).
pub trait PrePushGatePort: Send + Sync {
    /// Run pre-push policy checks on the assembled batch `base_sha..tip_sha`.
    fn check_pre_push(&self, req: &PrePushGateRequest) -> Result<PrePushGateResult>;

    /// Idempotently configure repo-level pre-push hooks during `land init`.
    /// Returns `true` if hooks/config were newly enabled or repaired.
    fn enable_repo(&self, repo_root: &Path, remote_url: &str, public_repo: bool) -> Result<bool>;
}

/// No-op pre-push gate when `repo-guard` is absent, disabled, or in deterministic simulations.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopPrePushGate;

impl PrePushGatePort for NoopPrePushGate {
    fn check_pre_push(&self, _req: &PrePushGateRequest) -> Result<PrePushGateResult> {
        Ok(PrePushGateResult {
            ok: true,
            exit_code: 0,
            output: String::new(),
        })
    }

    fn enable_repo(
        &self,
        _repo_root: &Path,
        _remote_url: &str,
        _public_repo: bool,
    ) -> Result<bool> {
        Ok(false)
    }
}

/// No-op notifier for standalone/headless use or `--no-notify`.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopNotifier;

impl NotifierPort for NoopNotifier {
    fn set_waiting(&self, _session_id: &str, _sub_id: i64) -> bool {
        false
    }

    fn clear_waiting(&self, _session_id: &str, _sub_id: i64) -> bool {
        false
    }

    fn notify_terminal(&self, _repo_scope: &str, _submission: &Submission) -> NotificationResult {
        NotificationResult {
            outcome: DeliveryOutcome::Delivered,
            detail: "noop".to_owned(),
        }
    }
}

/// No-op gate bootstrap when `fleet` is not used or `--no-gate-init` is passed.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopGateBootstrap;

impl GateBootstrapPort for NoopGateBootstrap {
    fn scaffold_gate(&self, _repo_root: &Path) -> Result<bool> {
        Ok(false)
    }
}
