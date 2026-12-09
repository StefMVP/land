//! Reusable `SshManifestReleaser` adapter piping immutable manifest JSON over `ssh` or `tailscale ssh`.

use std::fmt::Write as _;
use std::io::Write as IoWrite;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use land_core::domain::{LandError, Result, SshTransport};
use land_core::ports::{ReleaseResult, ReleaserPort};
use land_core::signal::{format_deploy_failure_summary, tail_chars};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::which_bin;

/// Closed failure classification for [`SshManifestReleaser`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SshReleaseFailure {
    AclDenied,
    LockTimeout,
    RolledBack,
    TransientTransport,
    InvalidProof,
    RemoteFailed,
}

impl SshReleaseFailure {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AclDenied => "acl_denied",
            Self::LockTimeout => "lock_timeout",
            Self::RolledBack => "rolled_back",
            Self::TransientTransport => "transient_transport",
            Self::InvalidProof => "invalid_proof",
            Self::RemoteFailed => "remote_failed",
        }
    }

    pub const fn is_retryable(self) -> bool {
        match self {
            Self::TransientTransport => true,
            Self::AclDenied
            | Self::LockTimeout
            | Self::RolledBack
            | Self::InvalidProof
            | Self::RemoteFailed => false,
        }
    }
}

/// Filter `manifest` down to `{ commit_sha, images: <allowlisted keys> }` when `image_keys` is non-empty.
pub fn filter_manifest_for_ssh(manifest: &Value, image_keys: &[String]) -> Value {
    if image_keys.is_empty() {
        return manifest.clone();
    }
    let mut filtered_images = Map::new();
    if let Some(images) = manifest.get("images").and_then(Value::as_object) {
        for key in image_keys {
            if let Some(val) = images.get(key) {
                filtered_images.insert(key.clone(), val.clone());
            }
        }
    }
    let mut out = Map::new();
    if let Some(sha) = manifest.get("commit_sha") {
        out.insert("commit_sha".to_owned(), sha.clone());
    }
    out.insert("images".to_owned(), Value::Object(filtered_images));
    Value::Object(out)
}

/// Extract the last `STAGING_RELEASE=`, `PRODUCTION_RELEASE=`, or `DEPLOY_PROOF=` JSON object from stdout.
pub fn parse_release_proof(stdout: &str) -> Option<Value> {
    let mut proof = None;
    for line in stdout.lines() {
        if let Some(rest) = line
            .strip_prefix("STAGING_RELEASE=")
            .or_else(|| line.strip_prefix("PRODUCTION_RELEASE="))
            .or_else(|| line.strip_prefix("DEPLOY_PROOF="))
            && let Ok(parsed) = serde_json::from_str::<Value>(rest)
        {
            proof = Some(parsed);
        }
    }
    proof
}

/// Classify a failed SSH manifest release attempt into an explicit [`SshReleaseFailure`].
pub fn classify_ssh_failure(
    rc: i32,
    stdout: &str,
    stderr: &str,
    has_proof: bool,
) -> SshReleaseFailure {
    let lower = format!("{stdout}\n{stderr}").to_ascii_lowercase();
    if lower.contains("tailnet policy does not permit")
        || lower.contains("permission denied (publickey")
        || lower.contains("acl denied")
    {
        return SshReleaseFailure::AclDenied;
    }
    if lower.contains("rolled back")
        || lower.contains("image pins were restored")
        || lower.contains("rollback")
    {
        return SshReleaseFailure::RolledBack;
    }
    if lower.contains("lock")
        && (lower.contains("timeout") || lower.contains("timed out") || lower.contains("busy"))
    {
        return SshReleaseFailure::LockTimeout;
    }
    if rc == 0 && !has_proof {
        return SshReleaseFailure::InvalidProof;
    }
    if rc == 255
        || rc == 124
        || lower.contains("connection reset")
        || lower.contains("broken pipe")
        || lower.contains("connection timed out")
        || lower.contains("temporary failure")
        || lower.contains("i/o timeout")
        || lower.contains("unexpected eof")
    {
        return SshReleaseFailure::TransientTransport;
    }
    SshReleaseFailure::RemoteFailed
}

/// Pipes immutable manifest JSON on stdin over `ssh` or `tailscale ssh` to a remote command,
/// retries transient transport errors, and validates structured proof JSON.
#[derive(Debug, Clone)]
pub struct SshManifestReleaser {
    transport: SshTransport,
    target: String,
    command: Vec<String>,
    image_keys: Vec<String>,
    max_attempts: u32,
    retry_sleep: Duration,
    timeout: Duration,
}

impl SshManifestReleaser {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        transport: SshTransport,
        target: String,
        command: Vec<String>,
        image_keys: Vec<String>,
        max_attempts: u32,
        retry_sleep_seconds: f64,
        timeout_seconds: f64,
    ) -> Self {
        Self {
            transport,
            target,
            command,
            image_keys,
            max_attempts: max_attempts.max(1),
            retry_sleep: Duration::from_secs_f64(retry_sleep_seconds.max(0.0)),
            timeout: Duration::from_secs_f64(if timeout_seconds > 0.0 {
                timeout_seconds
            } else {
                300.0
            }),
        }
    }

    fn run_once(&self, payload: &str, trace_id: Option<&str>) -> Result<(i32, String, String)> {
        let secs = self.timeout.as_secs().max(1).to_string();
        let (prog, base_args): (std::path::PathBuf, Vec<String>) = match self.transport {
            SshTransport::Ssh => {
                let ssh = which_bin("ssh")
                    .ok_or_else(|| LandError::Adapter("ssh binary not found on PATH".to_owned()))?;
                let mut args = vec![
                    "-o".to_owned(),
                    "BatchMode=yes".to_owned(),
                    self.target.clone(),
                ];
                args.extend(self.command.iter().cloned());
                (ssh, args)
            }
            SshTransport::TailscaleSsh => {
                let ts = which_bin("tailscale").ok_or_else(|| {
                    LandError::Adapter("tailscale binary not found on PATH".to_owned())
                })?;
                let mut args = vec!["ssh".to_owned(), self.target.clone()];
                args.extend(self.command.iter().cloned());
                (ts, args)
            }
        };

        let mut cmd = if let Some(timeout_bin) = which_bin("timeout") {
            let mut c = Command::new(timeout_bin);
            c.args(["--kill-after=5", &secs]);
            c.arg(&prog);
            c.args(&base_args);
            c
        } else {
            let mut c = Command::new(&prog);
            c.args(&base_args);
            c
        };
        if let Some(tid) = trace_id.map(str::trim).filter(|s| !s.is_empty()) {
            cmd.env("FLEET_TRACE_ID", tid);
        }
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let started = Instant::now();
        let mut child = cmd.spawn()?;
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(payload.as_bytes());
            let _ = stdin.write_all(b"\n");
        }
        let out = child.wait_with_output()?;
        let rc = out.status.code().unwrap_or(1);
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let mut stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        if rc == 124 || (started.elapsed() >= self.timeout && !out.status.success()) {
            let _ = write!(
                stderr,
                "\n[land] ssh_manifest timed out after {}s",
                self.timeout.as_secs()
            );
        }
        Ok((rc, stdout, stderr))
    }
}

impl ReleaserPort for SshManifestReleaser {
    fn release(
        &self,
        commit_sha: &str,
        manifest: &Value,
        trace_id: Option<&str>,
    ) -> Result<ReleaseResult> {
        let filtered = filter_manifest_for_ssh(manifest, &self.image_keys);
        let payload = serde_json::to_string(&filtered)?;
        let mut last_output = String::new();
        let mut last_failure = SshReleaseFailure::RemoteFailed;

        for attempt in 1..=self.max_attempts {
            let (rc, stdout, stderr) = self.run_once(&payload, trace_id)?;
            let parsed_proof = parse_release_proof(&stdout);
            let valid_proof = parsed_proof.as_ref().is_some_and(|p| {
                p.get("passing").and_then(Value::as_bool) == Some(true)
                    && p.get("commit_sha").and_then(Value::as_str) == Some(commit_sha)
            });

            let combined = format!("{stdout}\n{stderr}");
            if valid_proof && let Some(proof) = parsed_proof {
                return Ok(ReleaseResult {
                    ok: true,
                    proof,
                    output: tail_chars(combined.trim(), 4000).to_owned(),
                });
            }

            let kind = classify_ssh_failure(rc, &stdout, &stderr, parsed_proof.is_some());
            last_failure = kind;
            last_output = format!(
                "[ssh_manifest] attempt {attempt}/{} failed (kind={}, rc={rc}):\n{}",
                self.max_attempts,
                kind.as_str(),
                combined.trim()
            );
            if !kind.is_retryable() || attempt == self.max_attempts {
                break;
            }
            if !self.retry_sleep.is_zero() {
                std::thread::sleep(self.retry_sleep);
            }
        }

        Ok(ReleaseResult {
            ok: false,
            proof: json!({
                "passing": false,
                "commit_sha": commit_sha,
                "failure_kind": last_failure.as_str(),
                "target": self.target,
            }),
            output: format_deploy_failure_summary(&last_output, 4000),
        })
    }
}
