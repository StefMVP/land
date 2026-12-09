//! External deploy proof publisher adapter (GitHub Commit Status via `gh api`).

use std::process::Command;

use land_core::domain::ProofPublishOutcome;
use land_core::ports::ProofPublisherPort;
use land_core::signal::tail_chars;
use serde_json::Value;

use crate::which_bin;

/// Publishes a `success` GitHub Commit Status via `gh api repos/<repo>/statuses/<sha>`
/// after a verified release succeeds, keeping GitHub Actions promotion gates in sync with direct `land` deploys.
#[derive(Debug, Clone)]
pub struct GithubCommitStatusPublisher {
    repo: String,
    context: String,
    description: Option<String>,
    target_url: Option<String>,
}

impl GithubCommitStatusPublisher {
    pub fn new(
        repo: String,
        context: String,
        description: Option<String>,
        target_url: Option<String>,
    ) -> Self {
        Self {
            repo,
            context,
            description,
            target_url,
        }
    }
}

impl ProofPublisherPort for GithubCommitStatusPublisher {
    fn publish(
        &self,
        env: &str,
        commit_sha: &str,
        proof: &Value,
        trace_id: Option<&str>,
    ) -> ProofPublishOutcome {
        if proof.get("skipped").and_then(Value::as_bool) == Some(true) {
            return ProofPublishOutcome::Skipped;
        }
        let Some(gh_bin) = which_bin("gh") else {
            return ProofPublishOutcome::Failed {
                detail: "gh binary not found on PATH".to_owned(),
            };
        };

        let short_sha: String = commit_sha.chars().take(12).collect();
        let desc = self
            .description
            .clone()
            .unwrap_or_else(|| format!("Verified land deploy to {env} ({short_sha})"));
        let endpoint = format!("repos/{}/statuses/{commit_sha}", self.repo);

        let mut cmd = Command::new(gh_bin);
        cmd.args([
            "api",
            "-X",
            "POST",
            &endpoint,
            "-f",
            "state=success",
            "-f",
            &format!("context={}", self.context),
            "-f",
            &format!("description={desc}"),
        ]);
        if let Some(url) = self
            .target_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            cmd.args(["-f", &format!("target_url={url}")]);
        }
        if let Some(tid) = trace_id.map(str::trim).filter(|s| !s.is_empty()) {
            cmd.env("FLEET_TRACE_ID", tid);
        }

        match cmd.output() {
            Ok(out) if out.status.success() => ProofPublishOutcome::Published {
                target: format!("{}@{}:{}", self.repo, short_sha, self.context),
            },
            Ok(out) => {
                let stderr = String::from_utf8_lossy(&out.stderr);
                let stdout = String::from_utf8_lossy(&out.stdout);
                let detail = tail_chars(format!("{stdout}\n{stderr}").trim(), 400).to_owned();
                ProofPublishOutcome::Failed {
                    detail: if detail.is_empty() {
                        format!("gh api exited {}", out.status.code().unwrap_or(1))
                    } else {
                        detail
                    },
                }
            }
            Err(e) => ProofPublishOutcome::Failed {
                detail: format!("spawn gh api failed: {e}"),
            },
        }
    }
}
