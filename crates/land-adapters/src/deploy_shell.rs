//! Shell builder and releaser adapters with timeout enforcement (zero unsafe code).

use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use land_core::domain::Result;
use land_core::ports::{BuildResult, BuilderPort, ReleaseResult, ReleaserPort};
use land_core::signal::{format_deploy_failure_summary, tail_chars};
use serde_json::{Value, json};

use crate::which_bin;

pub(crate) fn run_with_timeout(
    cmd: &str,
    timeout: Duration,
    stdin_text: Option<&str>,
    trace_id: Option<&str>,
    extra_env: &[(&str, &str)],
) -> Result<(i32, String, String, bool)> {
    // Use `timeout -k 5 <secs>` when available so the entire subprocess tree terminates cleanly with zero `unsafe`.
    let secs = timeout.as_secs().max(1).to_string();
    let mut command = if let Some(timeout_bin) = which_bin("timeout") {
        let mut c = Command::new(timeout_bin);
        c.args(["--kill-after=5", &secs, "sh", "-c", cmd]);
        c
    } else {
        let mut c = Command::new("sh");
        c.args(["-c", cmd]);
        c
    };
    if let Some(tid) = trace_id.map(str::trim).filter(|s| !s.is_empty()) {
        command.env("FLEET_TRACE_ID", tid);
    }
    for (k, v) in extra_env {
        command.env(k, v);
    }
    command
        .stdin(if stdin_text.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let started = Instant::now();
    let mut child = command.spawn()?;
    if let Some(input) = stdin_text
        && let Some(mut stdin) = child.stdin.take()
    {
        let _ = stdin.write_all(input.as_bytes());
    }
    let out = child.wait_with_output()?;
    let rc = out.status.code().unwrap_or(1);
    let timed_out = rc == 124 || (started.elapsed() >= timeout && !out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let mut stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    if timed_out {
        use std::fmt::Write as _;
        let _ = write!(
            stderr,
            "\n[land] command timed out after {}s and was terminated",
            timeout.as_secs()
        );
    }
    Ok((rc, stdout, stderr, timed_out))
}

/// External shell builder parsing `DEPLOY_MANIFEST=<json>` from stdout.
#[derive(Debug, Clone)]
pub struct ShellBuilderAdapter {
    cmd_template: String,
    timeout: Duration,
}

impl ShellBuilderAdapter {
    pub fn new(cmd_template: String, timeout_secs: f64) -> Self {
        let secs = if timeout_secs > 0.0 {
            timeout_secs
        } else {
            1800.0
        };
        Self {
            cmd_template,
            timeout: Duration::from_secs_f64(secs),
        }
    }
}

impl BuilderPort for ShellBuilderAdapter {
    fn build(
        &self,
        mirror: &Path,
        commit_sha: &str,
        trace_id: Option<&str>,
    ) -> Result<BuildResult> {
        let cmd = self
            .cmd_template
            .replace("{sha}", commit_sha)
            .replace("{mirror}", &mirror.to_string_lossy());
        let (rc, stdout, stderr, _) = run_with_timeout(&cmd, self.timeout, None, trace_id, &[])?;
        let mut manifest: Option<Value> = None;
        for line in stdout.lines() {
            if let Some(rest) = line.strip_prefix("DEPLOY_MANIFEST=")
                && let Ok(parsed) = serde_json::from_str::<Value>(rest)
            {
                manifest = Some(parsed);
            }
        }
        let combined = format!("{stdout}\n{stderr}");
        let trimmed = combined.trim();
        let ok = rc == 0 && manifest.as_ref().is_some_and(|v| !v.is_null());
        let output = if ok {
            tail_chars(trimmed, 4000).to_owned()
        } else {
            format_deploy_failure_summary(trimmed, 4000)
        };
        Ok(BuildResult {
            ok,
            manifest,
            output,
        })
    }
}

/// External shell releaser sending manifest JSON on stdin and parsing `STAGING_RELEASE=` / `PRODUCTION_RELEASE=`.
#[derive(Debug, Clone)]
pub struct ShellReleaserAdapter {
    cmd_template: String,
    timeout: Duration,
}

impl ShellReleaserAdapter {
    pub fn new(cmd_template: String, timeout_secs: f64) -> Self {
        let secs = if timeout_secs > 0.0 {
            timeout_secs
        } else {
            600.0
        };
        Self {
            cmd_template,
            timeout: Duration::from_secs_f64(secs),
        }
    }
}

impl ReleaserPort for ShellReleaserAdapter {
    fn release(
        &self,
        commit_sha: &str,
        manifest: &Value,
        trace_id: Option<&str>,
    ) -> Result<ReleaseResult> {
        let cmd = self.cmd_template.replace("{sha}", commit_sha);
        let stdin_json = serde_json::to_string(manifest)?;
        let (rc, stdout, stderr, _) =
            run_with_timeout(&cmd, self.timeout, Some(&stdin_json), trace_id, &[])?;
        let mut proof = json!({});
        for line in stdout.lines() {
            if let Some(rest) = line
                .strip_prefix("STAGING_RELEASE=")
                .or_else(|| line.strip_prefix("PRODUCTION_RELEASE="))
                .or_else(|| line.strip_prefix("DEPLOY_PROOF="))
                && let Ok(parsed) = serde_json::from_str::<Value>(rest)
            {
                proof = parsed;
            }
        }
        let combined = format!("{stdout}\n{stderr}");
        let trimmed = combined.trim();
        let ok = rc == 0;
        let output = if ok {
            tail_chars(trimmed, 4000).to_owned()
        } else {
            format_deploy_failure_summary(trimmed, 4000)
        };
        Ok(ReleaseResult { ok, proof, output })
    }
}
