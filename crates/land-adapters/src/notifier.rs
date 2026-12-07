//! Optional terminal wait-label and wake notification adapters (`fleet signal` + `hc`).

use std::process::Command;

use land_core::domain::{Submission, SubmissionStatus};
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

fn run_cmd(bin: &str, args: &[&str]) -> (i32, String) {
    let Some(path) = which_bin(bin) else {
        return (127, format!("{bin} not found"));
    };
    match Command::new(path).args(args).output() {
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

    fn notify_terminal(&self, submission: &Submission) -> NotificationResult {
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

        let _ = self.clear_waiting(session);

        if which_bin("fleet").is_some() {
            let (rc, out) = run_cmd(
                "fleet",
                &[
                    "signal",
                    "--session",
                    session,
                    "--kind",
                    "wake",
                    "--detail",
                    &summary,
                ],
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
        }

        if which_bin("hc").is_some() {
            let (rc, out) = run_cmd("hc", &["send", session, &summary]);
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
