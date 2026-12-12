//! Pure lint rules for `land doctor`: queue liveness, wake delivery, rejection rate,
//! stale `fleet route --json` parsers, consecutive deploy failures, `checks.toml`
//! commands that cannot run in a fresh verify worktree, and a fragile `landd` unit.
//!
//! Each rule takes plain values and returns human findings, so tests need no daemon
//! or database.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use land_core::domain::{Deploy, DeployStatus, Submission, SubmissionStatus};
use land_core::signal::{head_chars, is_boilerplate};

/// Queued work older than this, with no batch running, is a stalled queue.
pub const STALL_SECONDS: f64 = 600.0;

/// Undelivered terminal wakes older than this point to a busy or gone terminal.
pub const WAKE_STALL_SECONDS: f64 = 600.0;

/// Minimum recent submissions required before flagging a high rejection rate.
pub const REJECT_RATE_MIN_SAMPLES: usize = 10;

/// Number of recent submissions inspected for rejection rate.
pub const REJECT_RATE_WINDOW: usize = 20;

/// Minimum consecutive failed deploys (`build_failed` or `release_failed`) to flag.
pub const CONSECUTIVE_DEPLOY_FAILURES: usize = 3;

fn minutes(seconds: f64) -> u64 {
    // Truncation is the intent: the finding reports whole minutes.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let m = (seconds.max(0.0) / 60.0) as u64;
    m
}

/// Queued submissions that wait past [`STALL_SECONDS`] while nothing verifies.
pub fn stalled_queue(now: f64, queued_submitted_at: &[f64], verifying: u64) -> Option<String> {
    if verifying > 0 {
        return None;
    }
    let oldest = queued_submitted_at.iter().copied().reduce(f64::min)?;
    let age = now - oldest;
    (age > STALL_SECONDS).then(|| {
        format!(
            "{} queued submission(s), oldest {}m, and no batch running: check that landd lists this repo and its actor is not blocked",
            queued_submitted_at.len(),
            minutes(age)
        )
    })
}

/// Terminal wakes that stay undelivered past [`WAKE_STALL_SECONDS`].
pub fn stalled_wakes(now: f64, pending_updated_at: &[f64]) -> Option<String> {
    let oldest = pending_updated_at.iter().copied().reduce(f64::min)?;
    let age = now - oldest;
    (age > WAKE_STALL_SECONDS).then(|| {
        format!(
            "{} terminal wake(s) undelivered for {}m: the notify session is busy or gone",
            pending_updated_at.len(),
            minutes(age)
        )
    })
}

fn normalize_rejection_reason(reason: Option<&str>) -> String {
    let raw = reason.unwrap_or("").trim();
    if raw.is_empty() {
        return "unknown".to_owned();
    }
    let chosen = raw
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty() && !is_boilerplate(line) && !line.starts_with("log: "))
        .or_else(|| raw.lines().map(str::trim).find(|line| !line.is_empty()))
        .unwrap_or("unknown");
    head_chars(chosen, 100).to_owned()
}

/// Flag a repo when at least [`REJECT_RATE_MIN_SAMPLES`] recent submissions exist
/// and strictly more than 25% of the latest [`REJECT_RATE_WINDOW`] were rejected.
///
/// `recent` must be ordered newest-first; only the first [`REJECT_RATE_WINDOW`] entries are inspected.
pub fn high_rejection_rate(recent: &[Submission]) -> Option<String> {
    let window = &recent[..recent.len().min(REJECT_RATE_WINDOW)];
    let total = window.len();
    if total < REJECT_RATE_MIN_SAMPLES {
        return None;
    }
    let rejected: Vec<&Submission> = window
        .iter()
        .filter(|s| s.status == SubmissionStatus::Rejected)
        .collect();
    let rejected_count = rejected.len();
    // Exact integer comparison for rejected / total > 25%.
    if rejected_count * 4 <= total {
        return None;
    }

    let mut counts: BTreeMap<String, usize> = BTreeMap::new();
    for sub in &rejected {
        let label = normalize_rejection_reason(sub.reason.as_deref());
        *counts.entry(label).or_insert(0) += 1;
    }
    let top_reason = counts
        .into_iter()
        .max_by(|(a_reason, a_cnt), (b_reason, b_cnt)| {
            a_cnt.cmp(b_cnt).then_with(|| b_reason.cmp(a_reason))
        })
        .map_or_else(|| "unknown".to_owned(), |(reason, _)| reason);

    #[allow(clippy::cast_precision_loss)]
    let pct = (rejected_count as f64 * 100.0) / (total as f64);
    Some(format!(
        "high rejection rate: {rejected_count}/{total} ({pct:.1}%) of last {total} submissions rejected; top reason: {top_reason}"
    ))
}

const STALE_FLEET_ROUTE_PATTERNS: [&str; 6] = [
    ".get(\"online\")",
    ".get('online')",
    ".get(\"draining\")",
    ".get('draining')",
    ".telemetry.online",
    ".telemetry.draining",
];

const STALE_FLEET_ROUTE_INDEX_PATTERNS: [&str; 4] = [
    "[\"online\"]",
    "['online']",
    "[\"draining\"]",
    "['draining']",
];

/// Detect stale `fleet route --json` parsers reading `online` / `draining` fields
/// that broke when `fleet` switched telemetry to `availability`.
pub fn stale_fleet_route_parser(field: &str, script_name: &str, content: &str) -> Option<String> {
    let code_lines: Vec<&str> = content
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .collect();
    let uses_fleet_route = code_lines.iter().any(|l| l.contains("fleet route"));

    let mut matched: Vec<&'static str> = Vec::new();
    for pat in STALE_FLEET_ROUTE_PATTERNS {
        if code_lines.iter().any(|l| l.contains(pat)) {
            matched.push(pat);
        }
    }
    if uses_fleet_route {
        for pat in STALE_FLEET_ROUTE_INDEX_PATTERNS {
            if code_lines.iter().any(|l| l.contains(pat)) {
                matched.push(pat);
            }
        }
    }
    if matched.is_empty() {
        return None;
    }
    Some(format!(
        "{field} script {script_name} parses stale fleet route fields ({}); use telemetry.availability instead",
        matched.join(", ")
    ))
}

fn is_inside_dir(path: &Path, dir: &Path) -> bool {
    if path.starts_with(dir) {
        return true;
    }
    matches!(
        (std::fs::canonicalize(path), std::fs::canonicalize(dir)),
        (Ok(p), Ok(d)) if p.starts_with(&d)
    )
}

/// Extract existing local script file paths under `state_dir` (`.land/`) referenced by a command string.
pub fn extract_land_script_paths(cmd: &str, state_dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for raw in cmd.split_whitespace() {
        let tok = raw.trim_matches(|c: char| matches!(c, '\'' | '"' | ';' | '(' | ')' | '&' | '|'));
        if tok.is_empty() || tok.contains('{') || tok.contains('}') {
            continue;
        }
        let candidate = if let Some(rel) = tok
            .strip_prefix("./.land/")
            .or_else(|| tok.strip_prefix(".land/"))
        {
            state_dir.join(rel)
        } else {
            let p = Path::new(tok);
            if p.is_absolute() {
                p.to_path_buf()
            } else {
                continue;
            }
        };
        if candidate.is_file() && is_inside_dir(&candidate, state_dir) && !out.contains(&candidate)
        {
            out.push(candidate);
        }
    }
    out
}

/// Flag any deploy environment whose latest [`CONSECUTIVE_DEPLOY_FAILURES`] or more
/// completed deploys failed (`build_failed` or `release_failed`).
///
/// `deploys` must be ordered newest-first. Leading `running` rows are ignored so an
/// in-progress retry does not mask an active failure streak.
pub fn consecutive_deploy_failures(deploys: &[Deploy]) -> Vec<String> {
    let mut by_env: BTreeMap<&str, Vec<&Deploy>> = BTreeMap::new();
    for d in deploys {
        by_env.entry(d.env.as_str()).or_default().push(d);
    }
    let mut out = Vec::new();
    for (env, rows) in by_env {
        let streak: Vec<&Deploy> = rows
            .into_iter()
            .skip_while(|d| d.status == DeployStatus::Running)
            .take_while(|d| {
                matches!(
                    d.status,
                    DeployStatus::BuildFailed | DeployStatus::ReleaseFailed
                )
            })
            .collect();
        if streak.len() >= CONSECUTIVE_DEPLOY_FAILURES
            && let Some(latest) = streak.first()
        {
            let sha_short = head_chars(&latest.commit_sha, 12);
            let detail = latest
                .summary
                .as_deref()
                .and_then(|s| s.lines().map(str::trim).find(|l| !l.is_empty()))
                .map_or_else(String::new, |line| format!(": {}", head_chars(line, 80)));
            out.push(format!(
                "deploy env '{env}' has {} consecutive failures (latest: {} on {sha_short}{detail})",
                streak.len(),
                latest.status
            ));
        }
    }
    out
}

const SCRIPT_RUNNERS: [&str; 6] = [
    "bun run", "npm run", "pnpm run", "yarn run", "npx ", "bunx ",
];
const INSTALLERS: [&str; 6] = [
    "bun install",
    "npm install",
    "npm ci",
    "pnpm install",
    "yarn install",
    "yarn --frozen",
];

/// `checks.toml` land-tier checks that run package scripts but never install packages.
///
/// land verifies each batch in a fresh worktree, so `node_modules` is missing there even
/// when the developer checkout has it. The command then fails with exit 127. A repo whose
/// `verify_cmd` installs or links packages first, or that verifies in place
/// (`no_ephemeral_worktree`), is safe.
pub fn checks_without_install(
    checks_toml: &str,
    verify_cmd: &str,
    no_ephemeral_worktree: bool,
) -> Vec<String> {
    if no_ephemeral_worktree
        || verify_cmd.contains("node_modules")
        || INSTALLERS.iter().any(|i| verify_cmd.contains(i))
    {
        return Vec::new();
    }
    let Ok(doc) = checks_toml.parse::<toml::Table>() else {
        return vec!["checks.toml does not parse as TOML".to_owned()];
    };
    let Some(checks) = doc.get("check").and_then(toml::Value::as_table) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (name, check) in checks {
        let tier = check
            .get("tier")
            .and_then(toml::Value::as_str)
            .unwrap_or("");
        if tier != "land" {
            continue;
        }
        let run = check.get("run").and_then(toml::Value::as_str).unwrap_or("");
        let runs_script = SCRIPT_RUNNERS.iter().any(|r| run.contains(r));
        let installs = INSTALLERS.iter().any(|i| run.contains(i));
        if runs_script && !installs {
            out.push(format!(
                "checks.toml check.{name} runs a package script without an install step; land verifies in a fresh worktree with no node_modules (add `bun install &&` or equivalent)"
            ));
        }
    }
    out
}

/// Flag repos that have a `checks.toml` check graph but whose `verify_cmd` (and any
/// `.land/` script it invokes) bypasses `fleet gate`, unless `allow_verify_bypass_gate`
/// is explicitly enabled in `.land/config.json`.
pub fn verify_bypasses_fleet_gate(
    checks_toml_exists: bool,
    verify_cmd: &str,
    script_contents: &[String],
    allow_bypass: bool,
) -> Option<String> {
    if !checks_toml_exists || allow_bypass {
        return None;
    }
    let uses_gate_in_cmd = verify_cmd.contains("fleet gate");
    let uses_gate_in_script = script_contents.iter().any(|body| {
        body.lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .any(|l| l.contains("fleet gate"))
    });
    if uses_gate_in_cmd || uses_gate_in_script {
        return None;
    }
    Some(
        "checks.toml exists but verify_cmd bypasses `fleet gate`; wire verify_cmd (or its .land script) to `fleet gate run --tier land` or set `\"allow_verify_bypass_gate\": true` in .land/config.json"
            .to_owned(),
    )
}

/// A `landd` unit whose `ExecStart` runs a build output inside a source checkout.
///
/// `cargo clean`, a checkout move or a history rewrite removes that file, and the
/// daemon then fails at its next restart.
pub fn fragile_service_exec(unit: &str) -> Option<String> {
    let exec = unit
        .lines()
        .map(str::trim)
        .find_map(|l| l.strip_prefix("ExecStart="))?;
    let bin = exec.split_whitespace().next().unwrap_or("");
    let is_build = |p: &str| p.contains("/target/release/") || p.contains("/target/debug/");
    if is_build(bin) {
        return Some(format!(
            "landd.service runs a build output ({bin}); point ExecStart at an installed binary such as ~/.local/bin/land"
        ));
    }
    // A symlink into a checkout is as fragile as the checkout path itself.
    let resolved = std::fs::canonicalize(bin).ok()?;
    let resolved = resolved.to_string_lossy();
    is_build(&resolved).then(|| {
        format!(
            "landd.service runs {bin}, a link to a build output ({resolved}); install a copy instead of a link"
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn service_binary_linked_into_a_checkout_is_flagged() -> std::io::Result<()> {
        let dir = tempfile::tempdir()?;
        let build = dir.path().join("src/land/target/release");
        std::fs::create_dir_all(&build)?;
        std::fs::write(build.join("land"), "")?;
        let link = dir.path().join("land");
        std::os::unix::fs::symlink(build.join("land"), &link)?;
        let unit = format!("[Service]\nExecStart={} daemon\n", link.display());
        let finding = fragile_service_exec(&unit).unwrap_or_default();
        assert!(finding.contains("a link to a build output"), "{finding}");
        let copy = dir.path().join("copy");
        std::fs::write(&copy, "")?;
        let unit = format!("[Service]\nExecStart={} daemon\n", copy.display());
        assert_eq!(fragile_service_exec(&unit), None);
        Ok(())
    }

    #[test]
    fn queue_stall_needs_age_and_no_running_batch() {
        assert!(stalled_queue(1000.0, &[], 0).is_none());
        assert!(stalled_queue(1000.0, &[900.0], 0).is_none());
        assert!(stalled_queue(2000.0, &[100.0], 1).is_none());
        let finding = stalled_queue(2000.0, &[1500.0, 100.0], 0).unwrap_or_default();
        assert!(finding.starts_with("2 queued submission(s), oldest 31m"));
    }

    #[test]
    fn wake_stall_reports_count_and_age() {
        assert!(stalled_wakes(1000.0, &[]).is_none());
        assert!(stalled_wakes(1000.0, &[700.0]).is_none());
        let finding = stalled_wakes(2000.0, &[800.0]).unwrap_or_default();
        assert!(finding.starts_with("1 terminal wake(s) undelivered for 20m"));
    }

    #[test]
    fn land_check_with_script_and_no_install_is_flagged() {
        let toml = r#"
            [check.web-check]
            tier = "land"
            run = "bun run check && bun run build"

            [check.web-ok]
            tier = "land"
            run = "bun install && bun run check"

            [check.web-local]
            tier = "pre-submit"
            run = "bun run check"

            [check.rust]
            tier = "land"
            run = "cargo test"
        "#;
        let gate = "fleet gate run --tier land --base {base} --all";
        let findings = checks_without_install(toml, gate, false);
        assert_eq!(findings.len(), 1);
        assert!(findings[0].contains("check.web-check"));

        // The verify command prepares packages, or verification runs in place.
        let installs =
            "bash -lc \"cd {worktree} && bun install --frozen-lockfile && fleet gate run\"";
        assert_eq!(
            checks_without_install(toml, installs, false),
            Vec::<String>::new()
        );
        let links = "ln -s /src/ui/node_modules {worktree}/ui/node_modules; fleet gate run";
        assert_eq!(
            checks_without_install(toml, links, false),
            Vec::<String>::new()
        );
        assert_eq!(
            checks_without_install(toml, gate, true),
            Vec::<String>::new()
        );
    }

    #[test]
    fn invalid_checks_toml_is_reported() {
        assert_eq!(checks_without_install("[check", "", false).len(), 1);
    }

    #[test]
    fn service_running_a_checkout_build_is_flagged() {
        let fragile =
            "[Service]\nExecStart=/home/example/src/land/target/release/land daemon --registry r\n";
        assert!(fragile_service_exec(fragile).is_some());
        let stable = "[Service]\nExecStart=/home/example/.local/bin/land daemon --registry r\n";
        assert!(fragile_service_exec(stable).is_none());
        assert!(fragile_service_exec("[Service]\n").is_none());
    }

    fn make_submission(id: i64, status: SubmissionStatus, reason: Option<&str>) -> Submission {
        Submission {
            id,
            commit_sha: format!("sha-{id}"),
            source_ref: format!("refs/land/sub/sha-{id}"),
            agent: "agent".to_owned(),
            title: format!("commit {id}"),
            proof_ref: String::new(),
            lane: "default".to_owned(),
            status,
            priority: 0,
            batch_id: None,
            landed_sha: None,
            reason: reason.map(str::to_owned),
            notify_session: String::new(),
            notified_at: None,
            notify_attempts: 0,
            notify_after: None,
            notify_abandoned_at: None,
            interrupt_count: 0,
            submitted_at: 1000.0,
            updated_at: 1000.0,
            trace_id: None,
        }
    }

    fn make_deploy(id: i64, env: &str, status: DeployStatus, summary: Option<&str>) -> Deploy {
        Deploy {
            id,
            commit_sha: format!("abcdef0123456789{id:04}"),
            env: env.to_owned(),
            status,
            manifest_json: None,
            build_seconds: None,
            release_seconds: None,
            receipt_json: None,
            summary: summary.map(str::to_owned),
            created_at: 1000.0,
            finished_at: Some(1010.0),
            trace_id: None,
        }
    }

    #[test]
    fn high_rejection_rate_flags_over_25_pct_with_exact_rate_and_top_reason() {
        // Fewer than 10 samples must not flag even at 100% rejection.
        let small: Vec<Submission> = (1..=9)
            .map(|i| make_submission(i, SubmissionStatus::Rejected, Some("verify_failed")))
            .collect();
        assert_eq!(high_rejection_rate(&small), None);

        // Exactly 25% (5/20) must pass (threshold is strictly > 25%).
        let at_25: Vec<Submission> = (1..=20)
            .map(|i| {
                let st = if i <= 5 {
                    SubmissionStatus::Rejected
                } else {
                    SubmissionStatus::Landed
                };
                make_submission(i, st, (i <= 5).then_some("verify_failed: lint"))
            })
            .collect();
        assert_eq!(high_rejection_rate(&at_25), None);

        // 6/20 (30.0%) must flag and report exact rate and top reason.
        let mut high = Vec::new();
        for i in 1..=20 {
            let (st, reason) = match i {
                1..=4 => (
                    SubmissionStatus::Rejected,
                    Some("verify_failed (exit 1): FAIL ui types\nlog: /tmp/b.log"),
                ),
                5..=6 => (
                    SubmissionStatus::Rejected,
                    Some("merge_conflict: src/main.rs"),
                ),
                _ => (SubmissionStatus::Landed, None),
            };
            high.push(make_submission(i, st, reason));
        }
        let finding = high_rejection_rate(&high).unwrap_or_default();
        assert!(finding.contains("6/20 (30.0%)"), "{finding}");
        assert!(
            finding.contains("top reason: verify_failed (exit 1): FAIL ui types"),
            "{finding}"
        );
    }

    #[test]
    fn stale_fleet_route_parser_flags_broken_and_passes_availability_schema() {
        let broken = r#"#!/usr/bin/env bash
route_json="$(fleet route --cpus 4 --memory-mb 8192 --json)"
python3 - "$route_json" <<'PY'
for n in data.get("nodes", []):
    t = n.get("telemetry") or {}
    if name in ("lab", "local") or not t.get("online") or t.get("draining"):
        continue
PY
"#;
        let finding =
            stale_fleet_route_parser("verify_cmd", "verify-local.sh", broken).unwrap_or_default();
        assert!(
            finding.contains("verify_cmd script verify-local.sh"),
            "{finding}"
        );
        assert!(finding.contains(".get(\"online\")"), "{finding}");
        assert!(finding.contains(".get(\"draining\")"), "{finding}");
        assert!(finding.contains("availability"), "{finding}");

        let fixed = r#"#!/usr/bin/env bash
# Previously checked t.get("online") and t.get("draining")
route_json="$(fleet route --cpus 4 --memory-mb 8192 --json)"
python3 - "$route_json" <<'PY'
for n in data.get("nodes", []):
    t = n.get("telemetry") or {}
    if name in ("lab", "local") or t.get("availability") != "online":
        continue
PY
"#;
        assert_eq!(
            stale_fleet_route_parser("verify_cmd", "verify-local.sh", fixed),
            None
        );
    }

    #[test]
    fn extract_land_script_paths_finds_only_local_scripts_under_state_dir() -> std::io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let state_dir = tmp.path().join(".land");
        let outside = tmp.path().join("scripts");
        std::fs::create_dir_all(&state_dir)?;
        std::fs::create_dir_all(&outside)?;
        let inside_script = state_dir.join("verify-local.sh");
        let outside_script = outside.join("verify.sh");
        std::fs::write(&inside_script, "#!/bin/sh\n")?;
        std::fs::write(&outside_script, "#!/bin/sh\n")?;

        let abs_cmd = format!("{} {{base}} {{head}} {{worktree}}", inside_script.display());
        assert_eq!(
            extract_land_script_paths(&abs_cmd, &state_dir),
            vec![inside_script.clone()]
        );

        let rel_cmd = "bash .land/verify-local.sh {base} {head}";
        assert_eq!(
            extract_land_script_paths(rel_cmd, &state_dir),
            vec![inside_script]
        );

        let external_cmd = format!("{} {{base}}", outside_script.display());
        assert_eq!(
            extract_land_script_paths(&external_cmd, &state_dir),
            Vec::<PathBuf>::new()
        );
        Ok(())
    }

    #[test]
    fn consecutive_deploy_failures_flags_three_or_more_and_clears_on_success() {
        // Only 2 consecutive failures -> pass.
        let two = vec![
            make_deploy(3, "staging", DeployStatus::BuildFailed, Some("boom")),
            make_deploy(2, "staging", DeployStatus::ReleaseFailed, Some("bad")),
            make_deploy(1, "staging", DeployStatus::Succeeded, Some("ok")),
        ];
        assert_eq!(consecutive_deploy_failures(&two), Vec::<String>::new());

        // 3 consecutive failures (even with an in-progress retry at the head) -> flag.
        let three_with_running = vec![
            make_deploy(5, "staging", DeployStatus::Running, None),
            make_deploy(
                4,
                "staging",
                DeployStatus::ReleaseFailed,
                Some("deploy.yml failed"),
            ),
            make_deploy(3, "staging", DeployStatus::ReleaseFailed, Some("failed")),
            make_deploy(2, "staging", DeployStatus::BuildFailed, Some("build boom")),
            make_deploy(1, "staging", DeployStatus::Succeeded, Some("ok")),
        ];
        let findings = consecutive_deploy_failures(&three_with_running);
        assert_eq!(findings.len(), 1);
        assert!(
            findings[0].contains("deploy env 'staging' has 3 consecutive failures"),
            "{}",
            findings[0]
        );
        assert!(findings[0].contains("release_failed"), "{}", findings[0]);
        assert!(findings[0].contains("deploy.yml failed"), "{}", findings[0]);

        // Once a newer deploy succeeds -> clears completely.
        let recovered = vec![
            make_deploy(6, "staging", DeployStatus::Succeeded, Some("healthy")),
            make_deploy(4, "staging", DeployStatus::ReleaseFailed, Some("failed")),
            make_deploy(3, "staging", DeployStatus::ReleaseFailed, Some("failed")),
            make_deploy(2, "staging", DeployStatus::BuildFailed, Some("build boom")),
        ];
        assert_eq!(
            consecutive_deploy_failures(&recovered),
            Vec::<String>::new()
        );
    }

    #[test]
    fn verify_bypasses_fleet_gate_detects_bypass_and_respects_gate_or_allowlist() {
        // Bypass: checks.toml exists, verify_cmd runs custom script without fleet gate.
        let bypass = verify_bypasses_fleet_gate(
            true,
            "/repo/.land/verify.sh {base} {head}",
            &["#!/usr/bin/env bash\ncargo test\n".to_owned()],
            false,
        );
        assert!(bypass.is_some(), "expected bypass finding");

        // Wired directly in verify_cmd -> pass.
        assert_eq!(
            verify_bypasses_fleet_gate(
                true,
                "fleet gate run --tier land --base {base} --all",
                &[],
                false,
            ),
            None
        );

        // Wired inside .land/verify.sh -> pass.
        assert_eq!(
            verify_bypasses_fleet_gate(
                true,
                "/repo/.land/verify.sh {base} {head}",
                &[
                    "#!/usr/bin/env bash\nfleet gate run --tier land --base \"$1\" --all\n"
                        .to_owned()
                ],
                false,
            ),
            None
        );

        // Explicitly allowlisted -> pass.
        assert_eq!(
            verify_bypasses_fleet_gate(true, "bash scripts/custom.sh", &[], true,),
            None
        );

        // No checks.toml -> pass.
        assert_eq!(
            verify_bypasses_fleet_gate(false, "cargo test", &[], false),
            None
        );
    }
}
