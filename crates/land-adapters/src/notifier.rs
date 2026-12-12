//! Optional terminal wait-label and wake notification adapters (`fleet signal` + `hc`).

use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use land_core::domain::{Submission, SubmissionStatus, wake_event_id};
use land_core::ports::{DeliveryOutcome, NotificationResult, NotifierPort};
use land_core::signal::{format_wake_reason, tail_chars};

use crate::which_bin;

/// Resolve the active notification session ID from environment variables (unless disabled).
pub fn current_notify_session() -> String {
    if let Ok(v) = std::env::var("LAND_DISABLE_NOTIFY")
        && matches!(v.trim(), "1" | "true" | "yes")
    {
        return String::new();
    }
    if let Ok(v) = std::env::var("LAND_NOTIFY_SESSION")
        && !v.trim().is_empty()
    {
        return v.trim().to_owned();
    }
    if let Ok(v) = std::env::var("HC_TERMINAL_ID")
        && !v.trim().is_empty()
    {
        return v.trim().to_owned();
    }
    String::new()
}

/// Upper bound for one wake transport call. Bounded so a truly hung transport cannot stall
/// a repo actor, while giving `hc send` ample time when a terminal is busy or has a draft.
const NOTIFY_TIMEOUT: Duration = Duration::from_secs(30);

/// Exit code for a transport call that hit [`NOTIFY_TIMEOUT`] (same as coreutils `timeout`).
const TIMED_OUT: i32 = 124;

fn run_cmd(bin: &str, args: &[&str]) -> (i32, String) {
    let Some(path) = which_bin(bin) else {
        return (127, format!("{bin} not found"));
    };
    run_path_with_timeout(&path, args, NOTIFY_TIMEOUT)
}

fn run_path_with_timeout(path: &std::path::Path, args: &[&str], limit: Duration) -> (i32, String) {
    let mut child = match Command::new(path)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
    {
        Ok(child) => child,
        Err(e) => return (127, e.to_string()),
    };
    let deadline = Instant::now() + limit;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                return (TIMED_OUT, format!("timed out after {}s", limit.as_secs()));
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(25)),
            Err(e) => return (127, e.to_string()),
        }
    }
    match child.wait_with_output() {
        Ok(out) => {
            let text = format!(
                "{}\n{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            (
                out.status.code().unwrap_or(1),
                tail_chars(text.trim(), 500).to_owned(),
            )
        }
        Err(e) => (127, e.to_string()),
    }
}

fn is_terminal_gone(output: &str) -> bool {
    let low = output.to_ascii_lowercase();
    low.contains("not found")
        || low.contains("no such terminal")
        || low.contains("finished")
        || low.contains("unknown terminal")
        || low.contains("does not exist")
}

/// Composite optional notifier: uses `fleet signal` if `fleet` is present, falls back to `hc send`.
/// Degrades cleanly to no-op if neither binary is installed.
#[derive(Debug, Default, Clone, Copy)]
pub struct CompositeNotifier;

impl CompositeNotifier {
    fn notify_terminal_with_bins(
        repo_scope: &str,
        submission: &Submission,
        fleet_bin: Option<&Path>,
        hc_bin: Option<&Path>,
        timeout: Duration,
    ) -> NotificationResult {
        let session = submission.notify_session.trim();
        if session.is_empty() {
            return NotificationResult {
                outcome: DeliveryOutcome::Delivered,
                detail: "no_session".to_owned(),
            };
        }

        let summary = match submission.status {
            SubmissionStatus::Landed => {
                let sha = submission
                    .landed_sha
                    .as_deref()
                    .unwrap_or("")
                    .chars()
                    .take(12)
                    .collect::<String>();
                format!(
                    "land #{} landed ({sha}): {}",
                    submission.id, submission.title
                )
                .trim()
                .to_owned()
            }
            SubmissionStatus::Rejected
            | SubmissionStatus::Cancelled
            | SubmissionStatus::Queued
            | SubmissionStatus::Verifying => {
                let reason =
                    format_wake_reason(submission.reason.as_deref().unwrap_or("rejected"), 240);
                format!("land #{} {}: {reason}", submission.id, submission.status)
            }
        };

        if let Some(hc_path) = hc_bin {
            let _ = run_path_with_timeout(hc_path, &["label", session, "waiting="], timeout);
        }

        if let Some(fleet_path) = fleet_bin {
            let event_id = wake_event_id(repo_scope, submission.id, submission.status);
            let (rc, out) = run_path_with_timeout(
                fleet_path,
                &[
                    "signal",
                    "--session",
                    session,
                    "--kind",
                    "wake",
                    "--event-id",
                    &event_id,
                    "--detail",
                    &summary,
                ],
                timeout,
            );
            if rc == 0 {
                return NotificationResult {
                    outcome: DeliveryOutcome::Delivered,
                    detail: out,
                };
            }
            if is_terminal_gone(&out) {
                return NotificationResult {
                    outcome: DeliveryOutcome::PermanentGone,
                    detail: out,
                };
            }
            if rc == TIMED_OUT {
                // `fleet signal` may have reached the terminal: return RetryableFailure so the
                // engine backs off and reuses the same `--event-id` instead of sending a second
                // wake through `hc send`.
                return NotificationResult {
                    outcome: DeliveryOutcome::RetryableFailure,
                    detail: out,
                };
            }
        }

        if let Some(hc_path) = hc_bin {
            let (rc, out) = run_path_with_timeout(hc_path, &["send", session, &summary], timeout);
            if rc == 0 {
                return NotificationResult {
                    outcome: DeliveryOutcome::Delivered,
                    detail: out,
                };
            }
            return NotificationResult {
                outcome: if is_terminal_gone(&out) {
                    DeliveryOutcome::PermanentGone
                } else {
                    DeliveryOutcome::RetryableFailure
                },
                detail: out,
            };
        }

        NotificationResult {
            outcome: DeliveryOutcome::RetryableFailure,
            detail: "no_wake_transport".to_owned(),
        }
    }
}

impl NotifierPort for CompositeNotifier {
    fn set_waiting(&self, session_id: &str, sub_id: i64) -> bool {
        let session = session_id.trim();
        if session.is_empty() || which_bin("hc").is_none() {
            return false;
        }
        let label = format!("waiting=land:{sub_id}");
        let (rc, _) = run_cmd("hc", &["label", session, &label]);
        rc == 0
    }

    fn clear_waiting(&self, session_id: &str) -> bool {
        let session = session_id.trim();
        if session.is_empty() || which_bin("hc").is_none() {
            return false;
        }
        let (rc, _) = run_cmd("hc", &["label", session, "waiting="]);
        rc == 0
    }

    fn notify_terminal(&self, repo_scope: &str, submission: &Submission) -> NotificationResult {
        let fleet_bin = which_bin("fleet");
        let hc_bin = which_bin("hc");
        Self::notify_terminal_with_bins(
            repo_scope,
            submission,
            fleet_bin.as_deref(),
            hc_bin.as_deref(),
            NOTIFY_TIMEOUT,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hung_transport_is_killed_at_the_timeout() {
        let start = Instant::now();
        let (rc, out) = run_path_with_timeout(
            std::path::Path::new("/bin/sleep"),
            &["30"],
            Duration::from_millis(200),
        );
        assert_eq!(rc, TIMED_OUT);
        assert!(out.contains("timed out"));
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn fast_transport_returns_exit_code_and_output() {
        let (rc, out) = run_path_with_timeout(
            std::path::Path::new("/bin/sh"),
            &["-c", "echo delivered; exit 3"],
            Duration::from_secs(5),
        );
        assert_eq!(rc, 3);
        assert!(out.contains("delivered"));
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn notify_timeout_is_30s_and_fleet_signal_receives_event_id() {
        use std::os::unix::fs::PermissionsExt;

        assert_eq!(NOTIFY_TIMEOUT, Duration::from_secs(30));

        let tmp = tempfile::tempdir().expect("tempdir");
        let argv_log = tmp.path().join("fleet-signal-argv.log");
        let stub_fleet = tmp.path().join("fleet");
        std::fs::write(
            &stub_fleet,
            format!(
                "#!/bin/sh\n: > '{}'\nfor a in \"$@\"; do printf '%s\\n' \"$a\" >> '{}'; done\nexit 0\n",
                argv_log.display(),
                argv_log.display()
            ),
        )
        .expect("write stub fleet");
        let mut perms = std::fs::metadata(&stub_fleet)
            .expect("metadata")
            .permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&stub_fleet, perms).expect("chmod");

        let sub = Submission {
            id: 58,
            commit_sha: "deadbeef1234567890".to_owned(),
            source_ref: "refs/land/sub/deadbeef".to_owned(),
            agent: "worker".to_owned(),
            title: "fix wake storm".to_owned(),
            proof_ref: String::new(),
            lane: "default".to_owned(),
            status: SubmissionStatus::Landed,
            priority: 0,
            batch_id: Some(7),
            landed_sha: Some("abcdef1234567890".to_owned()),
            reason: None,
            notify_session: "t73z".to_owned(),
            notified_at: None,
            notify_attempts: 0,
            notify_after: None,
            notify_abandoned_at: None,
            interrupt_count: 0,
            submitted_at: 1000.0,
            updated_at: 1001.0,
            trace_id: None,
        };

        let res = CompositeNotifier::notify_terminal_with_bins(
            "repo_alpha-12345678",
            &sub,
            Some(&stub_fleet),
            None,
            Duration::from_secs(5),
        );
        assert_eq!(res.outcome, DeliveryOutcome::Delivered);

        let recorded: Vec<String> = std::fs::read_to_string(&argv_log)
            .expect("read argv log")
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(
            recorded,
            vec![
                "signal",
                "--session",
                "t73z",
                "--kind",
                "wake",
                "--event-id",
                "land:repo_alpha-12345678:58:landed",
                "--detail",
                "land #58 landed (abcdef123456): fix wake storm",
            ]
        );
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn timed_out_fleet_signal_does_not_fallback_to_hc_send() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().expect("tempdir");
        let stub_fleet = tmp.path().join("fleet");
        let hc_marker = tmp.path().join("hc-send-called");
        let stub_hc = tmp.path().join("hc");

        std::fs::write(&stub_fleet, "#!/bin/sh\nsleep 10\n").expect("write stub fleet");
        std::fs::write(
            &stub_hc,
            format!(
                "#!/bin/sh\nif [ \"$1\" = \"send\" ]; then touch '{}'; fi\nexit 0\n",
                hc_marker.display()
            ),
        )
        .expect("write stub hc");
        for bin in [&stub_fleet, &stub_hc] {
            let mut perms = std::fs::metadata(bin).expect("metadata").permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(bin, perms).expect("chmod");
        }

        let sub = Submission {
            id: 58,
            commit_sha: "deadbeef".to_owned(),
            source_ref: "refs/land/sub/deadbeef".to_owned(),
            agent: "worker".to_owned(),
            title: "timeout test".to_owned(),
            proof_ref: String::new(),
            lane: "default".to_owned(),
            status: SubmissionStatus::Landed,
            priority: 0,
            batch_id: None,
            landed_sha: Some("abcdef123456".to_owned()),
            reason: None,
            notify_session: "t73z".to_owned(),
            notified_at: None,
            notify_attempts: 0,
            notify_after: None,
            notify_abandoned_at: None,
            interrupt_count: 0,
            submitted_at: 1000.0,
            updated_at: 1001.0,
            trace_id: None,
        };

        let res = CompositeNotifier::notify_terminal_with_bins(
            "repo_alpha-12345678",
            &sub,
            Some(&stub_fleet),
            Some(&stub_hc),
            Duration::from_millis(150),
        );
        assert_eq!(res.outcome, DeliveryOutcome::RetryableFailure);
        assert!(res.detail.contains("timed out"));
        assert!(
            !hc_marker.exists(),
            "must not fall back to hc send on timeout"
        );
    }
}
