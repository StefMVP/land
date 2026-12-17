//! Deterministic seeded simulator for `sim-check` covering `land-core` state machines and invariants.
//!
//! Scenarios:
//! - `lifecycle`: crash recovery, circuit breaker, idempotent wake, no double-land, cancel, ref pruning
//! - `coalesce`: burst coalescing batching, starvation cap, high-priority bypass
//! - `deploy`: deploy crash recovery, max-failure cap, zero-build rollback to previous manifest

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Arc, Mutex};

use clap::{Parser, ValueEnum};
use land_core::deploy::DeployEngine;
use land_core::domain::{
    AssemblyReject, BatchAssembly, DeployEvent, DeployStatus, GateDecision, GatePhase, LandConfig,
    MAX_NOTIFY_ATTEMPTS, NotifyState, PrePushGateMode, PriorityTier, ProofPublishOutcome, Result,
    StepEvent, Submission, SubmissionStatus, VerifyAdapterKind, wake_event_id,
};
use land_core::engine::LandEngine;
use land_core::ports::{
    BuildResult, BuilderPort, ClockPort, DeliveryOutcome, DeployGatePort, DeployLockGuard,
    DeployLockPort, GateContext, GitPort, LockAcquireOutcome, NotificationResult, NotifierPort,
    PrePushGatePort, PrePushGateRequest, PrePushGateResult, PreSubmitPort, PreSubmitResult,
    ProofPublisherPort, PushOutcome, ReceiptSignerPort, ReleaseResult, ReleaserPort, VerifierPort,
    VerifyRequest, VerifyResult,
};
use land_core::store::EnqueueParams;
use serde_json::{Value, json};

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Scenario {
    Lifecycle,
    Coalesce,
    BurstConflict,
    Deploy,
    Pipeline,
    PrePushGate,
    WakeBackoff,
}

#[derive(Debug, Parser)]
struct Args {
    #[arg(long, value_enum)]
    scenario: Scenario,
    #[arg(long)]
    seed: u64,
}

struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1))
    }
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn range(&mut self, bound: u64) -> u64 {
        if bound == 0 {
            0
        } else {
            self.next_u64() % bound
        }
    }
}

fn emit(v: &Value) {
    if let Ok(s) = serde_json::to_string(v) {
        let mut out = io::stdout().lock();
        let _ = writeln!(out, "{s}");
    }
}

fn fail_invariant(name: &str, detail: &str) -> u8 {
    emit(&json!({"event": "invariant", "name": name, "detail": detail}));
    1
}

#[derive(Debug)]
struct SimClock(Mutex<f64>);
impl SimClock {
    fn new(t: f64) -> Self {
        Self(Mutex::new(t))
    }
    fn set(&self, t: f64) {
        if let Ok(mut g) = self.0.lock() {
            *g = t;
        }
    }
    fn advance(&self, dt: f64) {
        if let Ok(mut g) = self.0.lock() {
            *g += dt;
        }
    }
}
impl ClockPort for SimClock {
    fn now(&self) -> f64 {
        self.0.lock().map_or(0.0, |g| *g)
    }
}

#[derive(Debug, Default)]
struct SimGitState {
    branch_sha: String,
    active_refs: BTreeSet<String>,
    notes: BTreeMap<String, Value>,
    conflict_shas: BTreeSet<String>,
    next_commit: u64,
}

#[derive(Debug)]
struct SimGit(Mutex<SimGitState>);
impl SimGit {
    fn new(conflict_shas: BTreeSet<String>) -> Self {
        Self(Mutex::new(SimGitState {
            branch_sha: "base0000".to_owned(),
            active_refs: BTreeSet::new(),
            notes: BTreeMap::new(),
            conflict_shas,
            next_commit: 1,
        }))
    }
    fn active_ref_count(&self) -> usize {
        self.0.lock().map_or(0, |g| g.active_refs.len())
    }
    fn add_ref(&self, r: &str) {
        if let Ok(mut g) = self.0.lock() {
            g.active_refs.insert(r.to_owned());
        }
    }
}

impl GitPort for &SimGit {
    fn ensure_mirror(&self, _m: &Path, _u: &str) -> Result<()> {
        Ok(())
    }
    fn fetch_target(&self, _m: &Path, _b: &str) -> Result<String> {
        Ok(self
            .0
            .lock()
            .map_or_else(|_| String::new(), |g| g.branch_sha.clone()))
    }
    fn tree_of(&self, _m: &Path, rev: &str) -> Result<String> {
        Ok(format!("tree-{rev}"))
    }
    fn assemble_batch(
        &self,
        _m: &Path,
        base_sha: &str,
        subs: &[Submission],
        _rp: &[String],
        _rc: &str,
    ) -> Result<BatchAssembly> {
        let mut applied_ids = Vec::new();
        let mut landed_shas = BTreeMap::new();
        let mut rejected = Vec::new();
        let mut tip = base_sha.to_owned();
        if let Ok(mut g) = self.0.lock() {
            for s in subs {
                if g.conflict_shas.contains(&s.commit_sha) {
                    rejected.push((
                        s.id,
                        AssemblyReject::MergeConflict("simulated conflict".to_owned()),
                    ));
                    continue;
                }
                g.next_commit += 1;
                tip = format!("{tip}+{}-c{}", s.commit_sha, g.next_commit);
                applied_ids.push(s.id);
                landed_shas.insert(s.id, tip.clone());
            }
        }
        Ok(BatchAssembly {
            base_sha: base_sha.to_owned(),
            tip_sha: tip,
            applied_ids,
            landed_shas,
            rejected,
        })
    }
    fn apply_autofix(
        &self,
        _m: &Path,
        _b: &str,
        tip: &str,
        _c: &str,
        _t: Option<&str>,
    ) -> Result<(String, bool, String)> {
        Ok((tip.to_owned(), false, String::new()))
    }
    fn attach_receipt_note(&self, _m: &Path, _nr: &str, sha: &str, rec: &Value) -> Result<()> {
        if let Ok(mut g) = self.0.lock() {
            g.notes.insert(sha.to_owned(), rec.clone());
        }
        Ok(())
    }
    fn read_receipt_note(&self, _m: &Path, _nr: &str, sha: &str) -> Result<Option<Value>> {
        Ok(self.0.lock().ok().and_then(|g| g.notes.get(sha).cloned()))
    }
    fn push_landed(&self, _m: &Path, _b: &str, expected: &str, tip: &str) -> Result<PushOutcome> {
        if let Ok(mut g) = self.0.lock() {
            if g.branch_sha != expected {
                return Ok(PushOutcome::StaleBase("stale".to_owned()));
            }
            tip.clone_into(&mut g.branch_sha);
        }
        Ok(PushOutcome::Pushed)
    }
    fn sync_parent_checkout(&self, _c: &Path, _m: &Path, _b: &str) -> Result<()> {
        Ok(())
    }
    fn prune_submission_ref(&self, _m: &Path, source_ref: &str) -> Result<()> {
        if let Ok(mut g) = self.0.lock() {
            g.active_refs.remove(source_ref);
        }
        Ok(())
    }
    fn push_submission_from_repo(
        &self,
        _r: &Path,
        _m: &Path,
        rev: &str,
    ) -> Result<(String, String, String)> {
        let rf = format!("refs/land/sub/{rev}");
        self.add_ref(&rf);
        Ok((rev.to_owned(), format!("title {rev}"), rf))
    }
    fn unlanded_parents(&self, _r: &Path, _b: &str, _c: &str) -> Result<Vec<String>> {
        Ok(Vec::new())
    }
    fn squash_onto_base(&self, _r: &Path, _b: &str, rev: &str, _m: Option<&str>) -> Result<String> {
        Ok(rev.to_owned())
    }
    fn revert_inputs(
        &self,
        _r: &Path,
        _c: &str,
        _since: f64,
    ) -> Result<land_core::revert::RevertInputs> {
        Ok(land_core::revert::RevertInputs::default())
    }
    fn fetch_ref_from_repo(&self, _m: &Path, _r: &Path, rev: &str) -> Result<String> {
        Ok(rev.to_owned())
    }
}

#[derive(Debug)]
struct SimVerifier {
    bad_markers: BTreeSet<String>,
    runs: Mutex<u64>,
}
impl VerifierPort for &SimVerifier {
    fn verify(&self, req: &VerifyRequest) -> Result<VerifyResult> {
        if let Ok(mut r) = self.runs.lock() {
            *r += 1;
        }
        let bad = self.bad_markers.iter().any(|m| req.tip_sha.contains(m));
        Ok(VerifyResult {
            exit_code: i32::from(bad),
            output: if bad {
                "FAIL simulated bad commit".to_owned()
            } else {
                "PASS".to_owned()
            },
            elapsed_seconds: 0.1,
        })
    }
}

#[derive(Debug, Default)]
struct SimPreSubmit;
impl PreSubmitPort for SimPreSubmit {
    fn run_pre_submit(
        &self,
        _r: &Path,
        _c: &str,
        _s: &str,
        _b: &str,
        _m: &Path,
        _t: Option<&str>,
    ) -> Result<PreSubmitResult> {
        Ok(PreSubmitResult {
            exit_code: 0,
            output: String::new(),
        })
    }
}

#[derive(Debug, Default)]
struct SimSigner;
impl ReceiptSignerPort for SimSigner {
    fn ensure_signing_key(&self, k: &Path) -> Result<(PathBuf, PathBuf)> {
        Ok((
            k.to_path_buf(),
            PathBuf::from(format!("{}.pub", k.display())),
        ))
    }
    fn sign_receipt(&self, payload: &Value, _k: &Path) -> Result<Value> {
        let mut p = payload.clone();
        if let Some(m) = p.as_object_mut() {
            m.insert("signature".to_owned(), json!("SIM-ED25519-OK"));
        }
        Ok(p)
    }
    fn verify_receipt(&self, r: &Value, _p: &Path, _t: Option<&str>) -> Result<(bool, String)> {
        Ok((r.get("signature").is_some(), "ok".to_owned()))
    }
}

#[derive(Debug, Default)]
struct SimNotifier {
    wakes: Mutex<BTreeMap<i64, u32>>,
}
impl NotifierPort for &SimNotifier {
    fn set_waiting(&self, _s: &str, _id: i64) -> bool {
        true
    }
    fn clear_waiting(&self, _s: &str, _id: i64) -> bool {
        true
    }
    fn notify_terminal(&self, _repo_scope: &str, sub: &Submission) -> NotificationResult {
        if let Ok(mut w) = self.wakes.lock() {
            *w.entry(sub.id).or_insert(0) += 1;
        }
        NotificationResult {
            outcome: DeliveryOutcome::Delivered,
            detail: "sim".to_owned(),
        }
    }
}

/// A terminal that stays busy: the first `fail_remaining` wakes time out (retryable).
#[derive(Debug, Default)]
struct BusyNotifier {
    fail_remaining: Mutex<u32>,
    attempts: Mutex<BTreeMap<i64, u32>>,
    event_ids: Mutex<BTreeMap<i64, Vec<String>>>,
}
impl NotifierPort for &BusyNotifier {
    fn set_waiting(&self, _s: &str, _id: i64) -> bool {
        true
    }
    fn clear_waiting(&self, _s: &str, _id: i64) -> bool {
        true
    }
    fn notify_terminal(&self, repo_scope: &str, sub: &Submission) -> NotificationResult {
        if let Ok(mut a) = self.attempts.lock() {
            *a.entry(sub.id).or_insert(0) += 1;
        }
        if let Ok(mut evs) = self.event_ids.lock() {
            evs.entry(sub.id)
                .or_default()
                .push(wake_event_id(repo_scope, sub.id, sub.status));
        }
        let busy = self.fail_remaining.lock().is_ok_and(|mut left| {
            if *left > 0 {
                *left -= 1;
                true
            } else {
                false
            }
        });
        NotificationResult {
            outcome: if busy {
                DeliveryOutcome::RetryableFailure
            } else {
                DeliveryOutcome::Delivered
            },
            detail: if busy { "timed out" } else { "sim" }.to_owned(),
        }
    }
}

impl ClockPort for &SimClock {
    fn now(&self) -> f64 {
        ClockPort::now(*self)
    }
}

fn make_cfg(dir: &Path, coalesce: f64) -> LandConfig {
    LandConfig {
        mirror_path: dir.join("mirror.git"),
        remote_url: "sim://origin".to_owned(),
        branch: "main".to_owned(),
        db_path: dir.join("queue.db"),
        signing_key_path: dir.join("signing_key"),
        max_batch: 6,
        verify_cmd: "sim".to_owned(),
        pre_submit_cmd: String::new(),
        autofix_cmd: String::new(),
        batch_coalesce_seconds: coalesce,
        burst_coalesce_seconds: 0.0,
        max_interrupts: 3,
        regen_prefixes: Vec::new(),
        regen_cmd: String::new(),
        no_ephemeral_worktree: true,
        parallel_bisect: false,
        speculative_pipeline: false,
        verify_adapter: VerifyAdapterKind::Local,
        pre_submit_adapter: VerifyAdapterKind::Local,
        pre_push_gate: PrePushGateMode::Disabled,
        allow_verify_bypass_gate: false,
        deploy: None,
        environments: BTreeMap::new(),
    }
}

#[allow(clippy::too_many_lines)]
fn run_lifecycle(seed: u64) -> u8 {
    let mut rng = Rng::new(seed);
    let Ok(tmp) = tempfile::tempdir() else {
        return 2;
    };
    let clock = SimClock::new(1000.0);
    let git = SimGit::new(BTreeSet::from(["conflict1".to_owned()]));
    let verifier = SimVerifier {
        bad_markers: BTreeSet::from(["bad1".to_owned()]),
        runs: Mutex::new(0),
    };
    let notifier = SimNotifier::default();
    let cfg = make_cfg(tmp.path(), 0.0);

    let Ok(engine) = LandEngine::new(
        cfg,
        &git,
        &verifier,
        SimPreSubmit,
        SimSigner,
        &notifier,
        &clock,
    ) else {
        return 2;
    };

    // Enqueue a mix of good, bad, conflicting, cancelled, and crash-looping submissions.
    let count = 4 + rng.range(4);
    let mut all_ids = Vec::new();
    for i in 0..count {
        let sha = match i {
            1 => "bad1".to_owned(),
            2 => "conflict1".to_owned(),
            _ => format!("good-{seed}-{i}"),
        };
        let rf = format!("refs/land/sub/{sha}");
        git.add_ref(&rf);
        let Ok(id) = engine.db.enqueue(&EnqueueParams {
            commit_sha: &sha,
            source_ref: &rf,
            agent: "sim",
            title: &sha,
            proof_ref: "",
            lane: "default",
            priority: 0,
            notify_session: "sess-1",
            trace_id: None,
            now: clock.now(),
        }) else {
            return 2;
        };
        all_ids.push(id);
        clock.advance(0.1);
    }

    // Cancel the last submission before processing.
    if let Some(&cancel_id) = all_ids.last() {
        let _ = engine.cancel(cancel_id, "sim cancel");
    }

    // Simulate 3 daemon crashes on the first submission to prove circuit breaker trips at max_interrupts=3.
    let crash_id = all_ids[0];
    for crash_round in 0..3 {
        let _ = engine
            .db
            .create_batch("base0000", "tip-crash", &[crash_id], None, clock.now());
        clock.advance(1.0);
        let Ok(tripped) = engine.recover_in_flight() else {
            return 2;
        };
        emit(&json!({"event": "recover", "round": crash_round + 1, "tripped": tripped.len()}));
    }
    let Ok(Some(after_crash)) = engine.db.get_submission(crash_id) else {
        return 2;
    };
    if after_crash.status != SubmissionStatus::Rejected {
        return fail_invariant(
            "circuit_breaker_trips_at_max_interrupts",
            &format!(
                "expected rejected after 3 interrupts, got {}",
                after_crash.status
            ),
        );
    }

    // Drain remaining queue.
    if engine.drain(50).is_err() {
        return 2;
    }

    // Invariant: every submission reached terminal state & was notified exactly once.
    let wakes = notifier.wakes.lock().map(|g| g.clone()).unwrap_or_default();
    for &id in &all_ids {
        let Ok(Some(sub)) = engine.db.get_submission(id) else {
            return 2;
        };
        if !sub.status.is_terminal() {
            return fail_invariant("all_terminal", &format!("sub {id} stuck in {}", sub.status));
        }
        let w = wakes.get(&id).copied().unwrap_or(0);
        if w != 1 {
            return fail_invariant(
                "exact_once_wake",
                &format!("sub {id} received {w} wakes (expected 1)"),
            );
        }
    }

    // Invariant: all submission refs were pruned after reaching terminal state.
    if git.active_ref_count() != 0 {
        return fail_invariant(
            "no_stale_submission_refs",
            &format!("{} stale refs left after drain", git.active_ref_count()),
        );
    }

    emit(&json!({"event": "pass", "scenario": "lifecycle", "seed": seed, "subs": all_ids.len()}));
    0
}

/// A busy terminal must not cost a wake attempt on every daemon tick: after a retryable
/// failure the engine persists exponential backoff (`30s -> 60s -> 120s -> 300s`) across
/// fresh `LandEngine` instances, reuses one deterministic repo-scoped `--event-id`, delivers
/// once when the terminal clears, and abandons permanently after `MAX_NOTIFY_ATTEMPTS`.
#[allow(clippy::too_many_lines)]
fn run_wake_backoff(seed: u64) -> u8 {
    let mut rng = Rng::new(seed);
    let Ok(tmp) = tempfile::tempdir() else {
        return 2;
    };
    let clock = SimClock::new(5000.0);
    let git = SimGit::new(BTreeSet::new());
    let verifier = SimVerifier {
        bad_markers: BTreeSet::new(),
        runs: Mutex::new(0),
    };
    // 1..=4 busy rounds so the final attempt succeeds before MAX_NOTIFY_ATTEMPTS (5).
    let busy_rounds = 1 + u32::try_from(rng.range(4)).unwrap_or(0);
    let notifier = BusyNotifier {
        fail_remaining: Mutex::new(busy_rounds),
        attempts: Mutex::new(BTreeMap::new()),
        event_ids: Mutex::new(BTreeMap::new()),
    };
    let Ok(engine) = LandEngine::new(
        make_cfg(tmp.path(), 0.0),
        &git,
        &verifier,
        SimPreSubmit,
        SimSigner,
        &notifier,
        &clock,
    ) else {
        return 2;
    };
    let sha = format!("good-wake-{seed}");
    let rf = format!("refs/land/sub/{sha}");
    git.add_ref(&rf);
    let Ok(id) = engine.db.enqueue(&EnqueueParams {
        commit_sha: &sha,
        source_ref: &rf,
        agent: "sim",
        title: &sha,
        proof_ref: "",
        lane: "default",
        priority: 0,
        notify_session: "busy-session",
        trace_id: None,
        now: clock.now(),
    }) else {
        return 2;
    };
    if engine.drain(10).is_err() {
        return 2;
    }

    let attempts = |n: &BusyNotifier, sub_id: i64| {
        n.attempts
            .lock()
            .map_or(0, |a| a.get(&sub_id).copied().unwrap_or(0))
    };
    if attempts(&notifier, id) != 1 {
        return fail_invariant(
            "wake_backoff_limits_attempts",
            &format!(
                "{} wake attempts during one drain (expected 1)",
                attempts(&notifier, id)
            ),
        );
    }
    for round in 1..=busy_rounds {
        let delay = NotifyState::backoff_seconds_for_attempt(round);
        let before = attempts(&notifier, id);
        let step_s = 2.0;
        let mut elapsed = 0.0;
        while elapsed + step_s < delay {
            clock.advance(step_s);
            elapsed += step_s;
            let Ok(tick_engine) = LandEngine::new(
                make_cfg(tmp.path(), 0.0),
                &git,
                &verifier,
                SimPreSubmit,
                SimSigner,
                &notifier,
                &clock,
            ) else {
                return 2;
            };
            if tick_engine.flush_notifications().is_err() {
                return 2;
            }
        }
        if attempts(&notifier, id) != before {
            return fail_invariant(
                "wake_backoff_limits_attempts",
                &format!(
                    "round {round} (delay {delay}s): {} attempts inside backoff window (expected {before})",
                    attempts(&notifier, id)
                ),
            );
        }
        // Advance just past the exponential backoff boundary.
        clock.advance((delay - elapsed) + 0.5);
        let Ok(tick_engine) = LandEngine::new(
            make_cfg(tmp.path(), 0.0),
            &git,
            &verifier,
            SimPreSubmit,
            SimSigner,
            &notifier,
            &clock,
        ) else {
            return 2;
        };
        if tick_engine.flush_notifications().is_err() {
            return 2;
        }
        if attempts(&notifier, id) != before + 1 {
            return fail_invariant(
                "wake_retries_after_backoff",
                &format!(
                    "round {round}: expected {} attempts after {delay}s backoff, got {}",
                    before + 1,
                    attempts(&notifier, id)
                ),
            );
        }
    }

    let Ok(Some(sub)) = engine.db.get_submission(id) else {
        return 2;
    };
    if !matches!(sub.notify_state(), NotifyState::Delivered { .. }) || sub.notified_at.is_none() {
        return fail_invariant("wake_delivered_after_busy", "wake never marked delivered");
    }
    let total = attempts(&notifier, id);
    if total != busy_rounds + 1 {
        return fail_invariant(
            "wake_attempts_bounded",
            &format!(
                "{total} attempts for {busy_rounds} busy rounds (expected {})",
                busy_rounds + 1
            ),
        );
    }
    let ev_ids = notifier
        .event_ids
        .lock()
        .map(|m| m.get(&id).cloned().unwrap_or_default())
        .unwrap_or_default();
    let unique_ev_ids: BTreeSet<&String> = ev_ids.iter().collect();
    if unique_ev_ids.len() != 1
        || !ev_ids[0].starts_with("land:")
        || !ev_ids[0].ends_with(":landed")
    {
        return fail_invariant(
            "wake_event_id_deterministic",
            &format!("expected 1 deterministic repo-scoped event_id, got {ev_ids:?}"),
        );
    }

    // Second submission against a permanently dead transport: must cap at MAX_NOTIFY_ATTEMPTS
    // and transition to Abandoned so it never retries again.
    let dead_notifier = BusyNotifier {
        fail_remaining: Mutex::new(100),
        attempts: Mutex::new(BTreeMap::new()),
        event_ids: Mutex::new(BTreeMap::new()),
    };
    let Ok(dead_engine) = LandEngine::new(
        make_cfg(tmp.path(), 0.0),
        &git,
        &verifier,
        SimPreSubmit,
        SimSigner,
        &dead_notifier,
        &clock,
    ) else {
        return 2;
    };
    let sha2 = format!("dead-wake-{seed}");
    let rf2 = format!("refs/land/sub/{sha2}");
    git.add_ref(&rf2);
    let Ok(id2) = dead_engine.db.enqueue(&EnqueueParams {
        commit_sha: &sha2,
        source_ref: &rf2,
        agent: "sim",
        title: &sha2,
        proof_ref: "",
        lane: "default",
        priority: 0,
        notify_session: "dead-session",
        trace_id: None,
        now: clock.now(),
    }) else {
        return 2;
    };
    if dead_engine.drain(10).is_err() {
        return 2;
    }
    for round in 1..MAX_NOTIFY_ATTEMPTS {
        clock.advance(NotifyState::backoff_seconds_for_attempt(round) + 1.0);
        let Ok(tick_engine) = LandEngine::new(
            make_cfg(tmp.path(), 0.0),
            &git,
            &verifier,
            SimPreSubmit,
            SimSigner,
            &dead_notifier,
            &clock,
        ) else {
            return 2;
        };
        if tick_engine.flush_notifications().is_err() {
            return 2;
        }
    }
    // Even after a long time and many flushes, abandoned wakes must never retry again.
    for _ in 0..10 {
        clock.advance(1000.0);
        let Ok(tick_engine) = LandEngine::new(
            make_cfg(tmp.path(), 0.0),
            &git,
            &verifier,
            SimPreSubmit,
            SimSigner,
            &dead_notifier,
            &clock,
        ) else {
            return 2;
        };
        if tick_engine.flush_notifications().is_err() {
            return 2;
        }
    }
    let Ok(Some(sub2)) = dead_engine.db.get_submission(id2) else {
        return 2;
    };
    if !matches!(
        sub2.notify_state(),
        NotifyState::Abandoned { attempts, .. } if attempts == MAX_NOTIFY_ATTEMPTS
    ) {
        return fail_invariant(
            "wake_abandoned_at_retry_cap",
            &format!(
                "expected Abandoned({MAX_NOTIFY_ATTEMPTS}), got {:?}",
                sub2.notify_state()
            ),
        );
    }
    if attempts(&dead_notifier, id2) != MAX_NOTIFY_ATTEMPTS {
        return fail_invariant(
            "wake_retry_cap_enforced",
            &format!(
                "expected exactly {MAX_NOTIFY_ATTEMPTS} attempts before abandon, got {}",
                attempts(&dead_notifier, id2)
            ),
        );
    }
    if dead_engine
        .db
        .pending_notifications()
        .map_or(true, |p| !p.is_empty())
    {
        return fail_invariant(
            "abandoned_not_pending",
            "abandoned notification still returned by pending_notifications",
        );
    }

    // Scoped waiting= ownership guard: must only match `land:<id>` and preserve concurrent watches.
    let own_json = format!(r#"{{"labels":{{"waiting":"land:{id}"}}}}"#);
    let other_job_json = r#"{"labels":{"waiting":"job:run-42"}}"#;
    let other_land_json = format!(r#"{{"labels":{{"waiting":"land:{}"}}}}"#, id + 1);
    if land_adapters::notifier::inspect_wait_label_ownership(&own_json, id)
        != land_adapters::notifier::WaitLabelOwnership::MatchesOwn
    {
        return fail_invariant(
            "scoped_wait_label_missed_own_owner",
            "expected MatchesOwn for land:<id>",
        );
    }
    if land_adapters::notifier::inspect_wait_label_ownership(other_job_json, id)
        != land_adapters::notifier::WaitLabelOwnership::OwnedByOther
        || land_adapters::notifier::inspect_wait_label_ownership(&other_land_json, id)
            != land_adapters::notifier::WaitLabelOwnership::OwnedByOther
    {
        return fail_invariant(
            "scoped_wait_label_clobbered_other_owner",
            "unrelated waiting= label was misclassified as owned by this submission",
        );
    }

    emit(
        &json!({"event": "pass", "scenario": "wake-backoff", "seed": seed, "busy_rounds": busy_rounds}),
    );
    0
}

fn run_coalesce(seed: u64) -> u8 {
    let mut rng = Rng::new(seed);
    let Ok(tmp) = tempfile::tempdir() else {
        return 2;
    };
    let clock = SimClock::new(2000.0);
    let git = SimGit::new(BTreeSet::new());
    let verifier = SimVerifier {
        bad_markers: BTreeSet::new(),
        runs: Mutex::new(0),
    };
    let notifier = SimNotifier::default();
    let cfg = make_cfg(tmp.path(), 3.0);

    let Ok(engine) = LandEngine::new(
        cfg,
        &git,
        &verifier,
        SimPreSubmit,
        SimSigner,
        &notifier,
        &clock,
    ) else {
        return 2;
    };

    // Wave of 4 staggered commits arriving 0.5s apart -> must coalesce into 1 verify run!
    for i in 0..4 {
        let sha = format!("wave-{seed}-{i}");
        let rf = format!("refs/land/sub/{sha}");
        git.add_ref(&rf);
        let _ = engine.db.enqueue(&EnqueueParams {
            commit_sha: &sha,
            source_ref: &rf,
            agent: "sim",
            title: &sha,
            proof_ref: "",
            lane: "default",
            priority: 0,
            notify_session: "",
            trace_id: None,
            now: clock.now(),
        });
        let Ok(w) = engine.coalesce_wait(None) else {
            return 2;
        };
        if i < 3 && w <= 0.0 {
            return fail_invariant(
                "burst_waits_for_coalesce_window",
                &format!("expected positive coalesce wait on arrival {i}, got {w}"),
            );
        }
        clock.advance(0.5);
    }

    // Starvation cap check: advancing past 2 * window (6.0s from oldest) must seal immediately even if new commits trickle in.
    let jitter = f64::from(u32::try_from(rng.range(10)).unwrap_or(0)) * 0.01;
    clock.set(2006.2 + jitter);
    let Ok(w_cap) = engine.coalesce_wait(None) else {
        return 2;
    };
    if w_cap > 0.0 {
        return fail_invariant(
            "coalesce_starvation_cap",
            &format!("expected 0.0 after 2x window, got {w_cap}"),
        );
    }

    if engine.drain(20).is_err() {
        return 2;
    }
    let runs = verifier.runs.lock().map_or(99, |g| *g);
    if runs != 1 {
        return fail_invariant(
            "burst_batched_into_single_verify",
            &format!("expected 1 verify run for 4-commit burst, got {runs}"),
        );
    }

    // High-priority hotfix must bypass coalesce wait immediately.
    let _ = engine.db.enqueue(&EnqueueParams {
        commit_sha: "hotfix-sha",
        source_ref: "refs/land/sub/hotfix-sha",
        agent: "sim",
        title: "hotfix",
        proof_ref: "",
        lane: "default",
        priority: PriorityTier::Hotfix.priority_value(),
        notify_session: "",
        trace_id: None,
        now: clock.now(),
    });
    let Ok(w_prio) = engine.coalesce_wait(None) else {
        return 2;
    };
    if w_prio > 0.0 {
        return fail_invariant(
            "priority_bypasses_coalesce",
            &format!("expected 0.0 wait for hotfix, got {w_prio}"),
        );
    }

    emit(&json!({"event": "pass", "scenario": "coalesce", "seed": seed, "verify_runs": runs}));
    0
}

#[derive(Debug)]
struct SimBuilder;
impl BuilderPort for SimBuilder {
    fn build(&self, _m: &Path, sha: &str, _t: Option<&str>) -> Result<BuildResult> {
        Ok(BuildResult {
            ok: true,
            manifest: Some(json!({"sha": sha, "digest": format!("sha256:{sha}")})),
            output: "built".to_owned(),
        })
    }
}

#[derive(Debug)]
struct SimReleaser;
impl ReleaserPort for SimReleaser {
    fn release(&self, sha: &str, manifest: &Value, _t: Option<&str>) -> Result<ReleaseResult> {
        Ok(ReleaseResult {
            ok: true,
            proof: json!({"passing": true, "commit_sha": sha, "manifest": manifest}),
            output: "released".to_owned(),
        })
    }
}

#[derive(Debug)]
struct SimLockGuard;
impl DeployLockGuard for SimLockGuard {}

#[derive(Debug, Default)]
struct SimDeployLock {
    busy_env: Mutex<Option<String>>,
}
impl DeployLockPort for SimDeployLock {
    fn acquire(
        &self,
        env: &str,
        _commit_sha: &str,
        _wait_seconds: u64,
    ) -> Result<LockAcquireOutcome> {
        let busy = self
            .busy_env
            .lock()
            .ok()
            .and_then(|g| g.clone())
            .is_some_and(|b| b == env);
        if busy {
            Ok(LockAcquireOutcome::Busy {
                holder: format!("pid=4242 env={env} sha=other"),
                waited_seconds: 1.0,
            })
        } else {
            Ok(LockAcquireOutcome::Acquired(Box::new(SimLockGuard)))
        }
    }
}

#[derive(Debug, Default)]
struct SimDeployGate {
    blocked_pre_env: Mutex<Option<String>>,
}
impl DeployGatePort for SimDeployGate {
    fn evaluate(&self, ctx: &GateContext<'_>) -> Result<GateDecision> {
        if ctx.phase == GatePhase::PreRelease {
            let blocked = self
                .blocked_pre_env
                .lock()
                .ok()
                .and_then(|g| g.clone())
                .is_some_and(|b| b == ctx.env);
            if blocked {
                return Ok(GateDecision::Block {
                    gate: "store-hours".to_owned(),
                    reason: "store open".to_owned(),
                });
            }
        }
        Ok(GateDecision::Pass)
    }
}

#[derive(Debug, Default)]
struct SimProofPublisher {
    published: Mutex<Vec<(String, String)>>,
}
impl ProofPublisherPort for SimProofPublisher {
    fn publish(
        &self,
        env: &str,
        commit_sha: &str,
        _proof: &Value,
        _trace_id: Option<&str>,
    ) -> ProofPublishOutcome {
        if let Ok(mut list) = self.published.lock() {
            list.push((env.to_owned(), commit_sha.to_owned()));
        }
        ProofPublishOutcome::Published {
            target: format!("{env}:{commit_sha}"),
        }
    }
}

#[allow(clippy::too_many_lines)]
fn run_deploy(seed: u64) -> u8 {
    let Ok(tmp) = tempfile::tempdir() else {
        return 2;
    };
    let clock = SimClock::new(3000.0);
    let git = SimGit::new(BTreeSet::new());
    let cfg = make_cfg(tmp.path(), 0.0);
    let lock = Arc::new(SimDeployLock::default());
    let gate = Arc::new(SimDeployGate::default());
    let publisher = Arc::new(SimProofPublisher::default());
    let Ok(eng) = DeployEngine::new(cfg, &git, SimBuilder, Some(SimReleaser), SimSigner, &clock)
        .map(|e| {
            e.with_lock(Arc::clone(&lock) as Arc<dyn DeployLockPort>, 1)
                .with_gate(Arc::clone(&gate) as Arc<dyn DeployGatePort>)
                .with_proof_publisher(Arc::clone(&publisher) as Arc<dyn ProofPublisherPort>)
        })
    else {
        return 2;
    };

    // Simulate a crashed zombie `running` deploy row before restart.
    let Ok(zombie_id) = eng
        .db
        .create_deploy("crashed-sha", "staging", None, clock.now())
    else {
        return 2;
    };
    clock.advance(5.0);
    let Ok(recovered) = eng.recover_in_flight() else {
        return 2;
    };
    if recovered != 1 || eng.db.count_running_deploys().unwrap_or(99) != 0 {
        return fail_invariant(
            "deploy_crash_recovery",
            &format!("zombie deploy {zombie_id} not marked interrupted (recovered={recovered})"),
        );
    }

    let sha1 = format!("v1-{seed}");
    let sha2 = format!("v2-{seed}");

    // Lock busy must return LockBusy without burning failure budget.
    if let Ok(mut b) = lock.busy_env.lock() {
        *b = Some("staging".to_owned());
    }
    let Ok(Some(DeployEvent::LockBusy { .. })) = eng.step("staging", Some(&sha1), 3, 0, |_| {})
    else {
        return fail_invariant("deploy_lock_busy", "expected LockBusy while lock held");
    };
    if eng.db.failure_count_for_sha(&sha1, "staging").unwrap_or(99) != 0 {
        return fail_invariant(
            "lock_busy_does_not_burn_failures",
            "LockBusy incremented failure count",
        );
    }
    if let Ok(mut b) = lock.busy_env.lock() {
        *b = None;
    }

    // Pre-release gate block records DeployStatus::Blocked and does not burn failure budget.
    if let Ok(mut g) = gate.blocked_pre_env.lock() {
        *g = Some("staging".to_owned());
    }
    let Ok(Some(DeployEvent::GateBlocked { .. })) = eng.step("staging", Some(&sha1), 3, 0, |_| {})
    else {
        return fail_invariant("deploy_gate_blocked", "expected GateBlocked");
    };
    if eng.db.failure_count_for_sha(&sha1, "staging").unwrap_or(99) != 0 {
        return fail_invariant(
            "gate_blocked_does_not_burn_failures",
            "GateBlocked incremented failure count",
        );
    }
    if let Ok(mut g) = gate.blocked_pre_env.lock() {
        *g = None;
    }

    // Deploy SHA-1 then SHA-2 to staging, promote SHA-2 to production (0s build), then rollback staging to SHA-1.
    let Ok(Some(DeployEvent::Succeeded { .. })) = eng.step("staging", Some(&sha1), 3, 0, |_| {})
    else {
        return fail_invariant("deploy_v1_succeeded", "v1 failed");
    };
    clock.advance(1.0);
    let Ok(Some(DeployEvent::Succeeded { .. })) = eng.step("staging", Some(&sha2), 3, 0, |_| {})
    else {
        return fail_invariant("deploy_v2_succeeded", "v2 failed");
    };
    clock.advance(1.0);
    match eng.promote(&sha2, "staging", "production") {
        Ok(DeployEvent::Promoted {
            commit_sha,
            env,
            build_seconds,
            manifest,
            ..
        }) => {
            if commit_sha != sha2
                || env != "production"
                || build_seconds != 0.0
                || manifest.get("sha").and_then(Value::as_str) != Some(sha2.as_str())
            {
                return fail_invariant(
                    "promote_reuses_manifest_zero_build",
                    "promoted event mismatch",
                );
            }
        }
        other => {
            return fail_invariant(
                "promote_reuses_manifest_zero_build",
                &format!("unexpected promote outcome: {other:?}"),
            );
        }
    }
    clock.advance(1.0);
    match eng.rollback("staging", None) {
        Ok(DeployEvent::RolledBack {
            commit_sha,
            manifest,
            ..
        }) => {
            if commit_sha != sha1
                || manifest.get("sha").and_then(Value::as_str) != Some(sha1.as_str())
            {
                return fail_invariant(
                    "rollback_restores_previous_manifest",
                    &format!("expected rollback to {sha1}, got {commit_sha}"),
                );
            }
        }
        other => {
            return fail_invariant(
                "rollback_restores_previous_manifest",
                &format!("unexpected rollback outcome: {other:?}"),
            );
        }
    }

    let Ok(Some(latest)) = eng.db.latest_deploy("staging") else {
        return 2;
    };
    if latest.status != DeployStatus::Succeeded || latest.commit_sha != sha1 {
        return fail_invariant("latest_deploy_matches_rollback", "latest deploy mismatch");
    }
    let published_count = publisher.published.lock().map_or(0, |p| p.len());
    if published_count != 4 {
        return fail_invariant(
            "proof_publisher_invoked_on_each_release",
            &format!("expected 4 published proofs, got {published_count}"),
        );
    }

    emit(&json!({"event": "pass", "scenario": "deploy", "seed": seed}));
    0
}

#[derive(Debug)]
struct SimPrePushGate {
    blocked_markers: BTreeSet<String>,
}
impl PrePushGatePort for SimPrePushGate {
    fn check_pre_push(&self, req: &PrePushGateRequest) -> Result<PrePushGateResult> {
        let blocked = self.blocked_markers.iter().any(|m| req.tip_sha.contains(m));
        if blocked {
            Ok(PrePushGateResult {
                ok: false,
                exit_code: 1,
                output: "repo-guard pre-push failed: simulated leaked secret".to_owned(),
            })
        } else {
            Ok(PrePushGateResult {
                ok: true,
                exit_code: 0,
                output: String::new(),
            })
        }
    }

    fn enable_repo(&self, _r: &Path, _u: &str, _p: bool) -> Result<bool> {
        Ok(false)
    }
}

#[allow(clippy::too_many_lines)]
fn run_pipeline(seed: u64) -> u8 {
    let mut rng = Rng::new(seed);
    let Ok(tmp) = tempfile::tempdir() else {
        return 2;
    };
    let clock = SimClock::new(4000.0);
    let git = SimGit::new(BTreeSet::new());
    let verifier = SimVerifier {
        bad_markers: BTreeSet::from(["bad-a".to_owned()]),
        runs: Mutex::new(0),
    };
    let notifier = SimNotifier::default();
    let mut cfg = make_cfg(tmp.path(), 0.0);
    cfg.max_batch = 2;
    cfg.speculative_pipeline = true;
    cfg.parallel_bisect = true;

    let Ok(engine) = LandEngine::new(
        cfg,
        &git,
        &verifier,
        SimPreSubmit,
        SimSigner,
        &notifier,
        &clock,
    ) else {
        return 2;
    };

    // Enqueue 4 commits: Batch A contains 1 good + 1 bad, Batch B contains 2 good commits.
    let bad_pos = usize::try_from(rng.range(2)).unwrap_or(0);
    let mut all_ids = Vec::new();
    let mut bad_id = 0i64;
    for i in 0..4usize {
        let sha = if i == bad_pos {
            "bad-a".to_owned()
        } else {
            format!("pipe-{seed}-{i}")
        };
        let rf = format!("refs/land/sub/{sha}");
        git.add_ref(&rf);
        let Ok(id) = engine.db.enqueue(&EnqueueParams {
            commit_sha: &sha,
            source_ref: &rf,
            agent: "sim",
            title: &sha,
            proof_ref: "",
            lane: "default",
            priority: 0,
            notify_session: "sess-pipe",
            trace_id: None,
            now: clock.now(),
        }) else {
            return 2;
        };
        if i == bad_pos {
            bad_id = id;
        }
        all_ids.push(id);
        clock.advance(0.1);
    }

    // First step must run speculative pipeline and invalidate Batch B because Batch A failed.
    let Ok(Some(StepEvent::PipelinedAFailed { requeued_ids, .. })) = engine.step(None) else {
        return fail_invariant(
            "pipeline_a_fail_invalidates_b",
            "expected PipelinedAFailed on first speculative step",
        );
    };
    if requeued_ids.len() < 4 {
        return fail_invariant(
            "pipeline_requeues_b_on_a_fail",
            &format!(
                "expected all 4 submissions requeued, got {}",
                requeued_ids.len()
            ),
        );
    }

    // Immediately after PipelinedAFailed, every requeued submission (including Batch B) must be back in `queued` (never orphaned in `verifying`).
    for &id in &all_ids {
        let Ok(Some(sub)) = engine.db.get_submission(id) else {
            return 2;
        };
        if sub.status != SubmissionStatus::Queued {
            return fail_invariant(
                "pipeline_b_status_queued_after_invalidation",
                &format!(
                    "sub {id} left in {} after PipelinedAFailed (expected queued)",
                    sub.status
                ),
            );
        }
    }

    // Drain remaining queue: bad-a must be rejected, all 3 good commits (including Batch B) must land.
    if engine.drain(50).is_err() {
        return 2;
    }

    for &id in &all_ids {
        let Ok(Some(sub)) = engine.db.get_submission(id) else {
            return 2;
        };
        let expected = if id == bad_id {
            SubmissionStatus::Rejected
        } else {
            SubmissionStatus::Landed
        };
        if sub.status != expected {
            return fail_invariant(
                "pipeline_final_states",
                &format!("sub {id} expected {expected}, got {}", sub.status),
            );
        }
    }

    if git.active_ref_count() != 0 {
        return fail_invariant(
            "pipeline_no_stale_refs",
            &format!("{} stale refs left after drain", git.active_ref_count()),
        );
    }

    emit(&json!({"event": "pass", "scenario": "pipeline", "seed": seed}));
    0
}

fn run_pre_push_gate(seed: u64) -> u8 {
    let mut rng = Rng::new(seed);
    let Ok(tmp) = tempfile::tempdir() else {
        return 2;
    };
    let clock = SimClock::new(5000.0);
    let git = SimGit::new(BTreeSet::new());
    let verifier = SimVerifier {
        bad_markers: BTreeSet::new(),
        runs: Mutex::new(0),
    };
    let notifier = SimNotifier::default();
    let mut cfg = make_cfg(tmp.path(), 0.0);
    cfg.pre_push_gate = PrePushGateMode::StrictPublic;

    let gate = Arc::new(SimPrePushGate {
        blocked_markers: BTreeSet::from(["secret1".to_owned()]),
    });

    let Ok(engine) = LandEngine::new(
        cfg,
        &git,
        &verifier,
        SimPreSubmit,
        SimSigner,
        &notifier,
        &clock,
    )
    .map(|e| e.with_pre_push_gate(gate)) else {
        return 2;
    };

    let total = 3 + usize::try_from(rng.range(3)).unwrap_or(0);
    let secret_idx = usize::try_from(rng.range(total as u64)).unwrap_or(0);
    let mut all_ids = Vec::new();
    let mut secret_id = 0i64;
    for i in 0..total {
        let sha = if i == secret_idx {
            "secret1".to_owned()
        } else {
            format!("clean-{seed}-{i}")
        };
        let rf = format!("refs/land/sub/{sha}");
        git.add_ref(&rf);
        let Ok(id) = engine.db.enqueue(&EnqueueParams {
            commit_sha: &sha,
            source_ref: &rf,
            agent: "sim",
            title: &sha,
            proof_ref: "",
            lane: "default",
            priority: 0,
            notify_session: "sess-gate",
            trace_id: None,
            now: clock.now(),
        }) else {
            return 2;
        };
        if i == secret_idx {
            secret_id = id;
        }
        all_ids.push(id);
        clock.advance(0.1);
    }

    if engine.drain(50).is_err() {
        return 2;
    }

    for &id in &all_ids {
        let Ok(Some(sub)) = engine.db.get_submission(id) else {
            return 2;
        };
        let expected = if id == secret_id {
            SubmissionStatus::Rejected
        } else {
            SubmissionStatus::Landed
        };
        if sub.status != expected {
            return fail_invariant(
                "prepush_gate_blocks_secret",
                &format!("sub {id} expected {expected}, got {}", sub.status),
            );
        }
    }

    if git.active_ref_count() != 0 {
        return fail_invariant(
            "prepush_gate_no_stale_refs",
            &format!("{} stale refs left after drain", git.active_ref_count()),
        );
    }

    emit(&json!({"event": "pass", "scenario": "pre-push-gate", "seed": seed}));
    0
}

/// Adaptive burst batching + conflict isolation:
/// Concurrent arrivals inside `burst_coalesce_seconds` coalesce into a single batch,
/// and a single conflicting submission is rejected without rejecting its clean siblings.
#[allow(clippy::too_many_lines)]
fn run_burst_conflict(seed: u64) -> u8 {
    let mut rng = Rng::new(seed);
    let Ok(tmp) = tempfile::tempdir() else {
        return 2;
    };
    let clock = SimClock::new(6000.0);
    let conflict_sha = format!("conflict-burst-{seed}");
    let git = SimGit::new(BTreeSet::from([conflict_sha.clone()]));
    let verifier = SimVerifier {
        bad_markers: BTreeSet::new(),
        runs: Mutex::new(0),
    };
    let notifier = SimNotifier::default();
    let mut cfg = make_cfg(tmp.path(), 3.0);
    cfg.burst_coalesce_seconds = 7.5;

    let Ok(engine) = LandEngine::new(
        cfg,
        &git,
        &verifier,
        SimPreSubmit,
        SimSigner,
        &notifier,
        &clock,
    ) else {
        return 2;
    };

    let total = 4usize;
    let conflict_pos = 1 + usize::try_from(rng.range(2)).unwrap_or(0); // middle position (1 or 2)
    let mut all_ids = Vec::new();
    let mut conflict_id = 0i64;
    for i in 0..total {
        let sha = if i == conflict_pos {
            conflict_sha.clone()
        } else {
            format!("clean-burst-{seed}-{i}")
        };
        let rf = format!("refs/land/sub/{sha}");
        git.add_ref(&rf);
        let trace = format!("tr-burst-{seed}-{i}");
        let Ok(id) = engine.db.enqueue(&EnqueueParams {
            commit_sha: &sha,
            source_ref: &rf,
            agent: "sim",
            title: &sha,
            proof_ref: "",
            lane: "default",
            priority: 0,
            notify_session: "sess-burst",
            trace_id: Some(&trace),
            now: clock.now(),
        }) else {
            return 2;
        };
        if i == conflict_pos {
            conflict_id = id;
        }
        all_ids.push(id);

        let Ok(wait) = engine.coalesce_wait(None) else {
            return 2;
        };
        if i == 0 && (wait - 3.0).abs() > 1e-6 {
            return fail_invariant(
                "burst_base_window_single",
                &format!("expected 3.0s base wait for first arrival, got {wait}"),
            );
        }
        if i == 1 && wait <= 3.0 {
            return fail_invariant(
                "burst_widens_on_concurrent_arrival",
                &format!("expected adaptive burst wait > 3.0s on 2nd arrival, got {wait}"),
            );
        }
        clock.advance(2.0);
    }

    // Advance past burst window so the whole 4-commit wave seals into 1 batch.
    clock.advance(8.0);
    let Ok(wait_done) = engine.coalesce_wait(None) else {
        return 2;
    };
    if wait_done > 0.0 {
        return fail_invariant(
            "burst_seals_after_window",
            &format!("expected 0.0 wait after burst window, got {wait_done}"),
        );
    }

    let Ok(Some(ev)) = engine.step(None) else {
        return fail_invariant("burst_step_produces_event", "expected step event");
    };
    match ev {
        StepEvent::Landed {
            landed_ids,
            conflicted_ids,
            ..
        } => {
            if conflicted_ids != vec![conflict_id] {
                return fail_invariant(
                    "conflict_isolates_only_offender",
                    &format!("expected conflicted_ids=[{conflict_id}], got {conflicted_ids:?}"),
                );
            }
            let expected_landed: Vec<i64> = all_ids
                .iter()
                .copied()
                .filter(|id| *id != conflict_id)
                .collect();
            if landed_ids != expected_landed {
                return fail_invariant(
                    "conflict_isolates_only_offender",
                    &format!(
                        "expected clean siblings {expected_landed:?} to land, got {landed_ids:?}"
                    ),
                );
            }
        }
        other => {
            return fail_invariant(
                "conflict_isolates_only_offender",
                &format!("expected StepEvent::Landed with clean siblings, got {other:?}"),
            );
        }
    }

    let runs = verifier.runs.lock().map_or(99, |g| *g);
    if runs != 1 {
        return fail_invariant(
            "burst_coalesce_batches_wave",
            &format!("expected 1 verify run for 4-commit burst wave, got {runs}"),
        );
    }

    let wakes = notifier.wakes.lock().map(|g| g.clone()).unwrap_or_default();
    for &id in &all_ids {
        let Ok(Some(sub)) = engine.db.get_submission(id) else {
            return 2;
        };
        let expected = if id == conflict_id {
            SubmissionStatus::Rejected
        } else {
            SubmissionStatus::Landed
        };
        if sub.status != expected {
            return fail_invariant(
                "conflict_isolates_only_offender",
                &format!("sub {id} expected {expected}, got {}", sub.status),
            );
        }
        let w = wakes.get(&id).copied().unwrap_or(0);
        if w != 1 {
            return fail_invariant(
                "conflict_isolation_exact_once_wake",
                &format!("sub {id} received {w} wakes (expected 1)"),
            );
        }
    }

    if git.active_ref_count() != 0 {
        return fail_invariant(
            "conflict_isolation_prunes_all_refs",
            &format!(
                "{} stale refs left after conflict isolation",
                git.active_ref_count()
            ),
        );
    }

    emit(
        &json!({"event": "pass", "scenario": "burst-conflict", "seed": seed, "verify_runs": runs}),
    );
    0
}

fn main() -> ExitCode {
    let args = Args::parse();
    let code = match args.scenario {
        Scenario::Lifecycle => run_lifecycle(args.seed),
        Scenario::Coalesce => run_coalesce(args.seed),
        Scenario::BurstConflict => run_burst_conflict(args.seed),
        Scenario::Deploy => run_deploy(args.seed),
        Scenario::Pipeline => run_pipeline(args.seed),
        Scenario::PrePushGate => run_pre_push_gate(args.seed),
        Scenario::WakeBackoff => run_wake_backoff(args.seed),
    };
    ExitCode::from(code)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adaptive_coalescing_keeps_idle_single_commit_fast_and_batches_bursts()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let clock = SimClock::new(1000.0);
        let git = SimGit::new(BTreeSet::new());
        let verifier = SimVerifier {
            bad_markers: BTreeSet::new(),
            runs: Mutex::new(0),
        };
        let notifier = SimNotifier::default();
        let mut cfg = make_cfg(tmp.path(), 2.0); // base_window=2s
        cfg.burst_coalesce_seconds = 5.0; // explicit adaptive burst window (land init default)
        let engine = LandEngine::new(
            cfg,
            &git,
            &verifier,
            SimPreSubmit,
            SimSigner,
            &notifier,
            &clock,
        )?;

        // 1. Single idle commit waits only base_window (2.0s), keeping single-commit latency fast.
        git.add_ref("refs/land/sub/single");
        let s1 = engine.db.enqueue(&EnqueueParams {
            commit_sha: "sha-single",
            source_ref: "refs/land/sub/single",
            agent: "a1",
            title: "single",
            proof_ref: "",
            lane: "default",
            priority: 0,
            notify_session: "",
            trace_id: None,
            now: clock.now(),
        })?;
        assert!((engine.coalesce_wait(None)? - 2.0).abs() < 1e-6);
        clock.advance(2.1);
        assert_eq!(engine.coalesce_wait(None)?, 0.0);
        let _ = engine.step(None)?;
        assert_eq!(
            engine.db.get_submission(s1)?.map(|s| s.status),
            Some(SubmissionStatus::Landed)
        );

        // 2. Concurrent burst (4 commits spaced 1.5s apart): adaptive window widens to 5.0s
        //    once queued.len() >= 2, coalescing all 4 into 1 batch with verify_runs_saved >= 3.
        for i in 0..4 {
            let sha = format!("sha-burst-{i}");
            let r = format!("refs/land/sub/burst-{i}");
            git.add_ref(&r);
            let _ = engine.db.enqueue(&EnqueueParams {
                commit_sha: &sha,
                source_ref: &r,
                agent: "a1",
                title: "burst",
                proof_ref: "",
                lane: "default",
                priority: 0,
                notify_session: "",
                trace_id: None,
                now: clock.now(),
            })?;
            if i == 1 {
                // With 2 queued, adaptive window must exceed base_window (2.0s).
                let wait = engine.coalesce_wait(None)?;
                assert!(
                    wait > 2.0,
                    "expected adaptive burst wait > 2.0s, got {wait}"
                );
            }
            clock.advance(1.5);
        }
        clock.advance(6.0);
        assert_eq!(engine.coalesce_wait(None)?, 0.0);
        let _ = engine.step(None)?;

        let metrics = engine.db.metrics()?;
        assert!(
            metrics.verify_runs_saved >= 3,
            "expected verify_runs_saved >= 3 for 4-commit burst, got {}",
            metrics.verify_runs_saved
        );
        Ok(())
    }
}
