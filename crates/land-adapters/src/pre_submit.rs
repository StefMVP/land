//! Pre-submit adapter: runs `pre_submit_cmd` on this host or in a `fleet job` on another host,
//! and waits with bounded backoff while fleet has no free capacity.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use land_core::domain::{Result, VerifyAdapterKind};
use land_core::ports::{PreSubmitPort, PreSubmitResult};

use crate::which_bin;

/// Fleet prints this when no backend can take a job now.
pub const NO_CAPACITY_MARKER: &str = "no backend admitted job";
/// Default bound on the total wait for fleet capacity.
pub const DEFAULT_CAPACITY_WAIT: Duration = Duration::from_secs(30 * 60);
/// Default first backoff step. Each step doubles, up to `MAX_BACKOFF`.
pub const DEFAULT_FIRST_BACKOFF: Duration = Duration::from_secs(5);
const MAX_BACKOFF: Duration = Duration::from_secs(60);

/// True when a failed run failed only because fleet had no free capacity.
pub fn is_no_capacity(res: &PreSubmitResult) -> bool {
    res.exit_code != 0 && res.output.contains(NO_CAPACITY_MARKER)
}

/// Run `attempt` again while it fails with no fleet capacity, until the slept time reaches
/// `budget`. Calls `notice` once, on the first wait. On timeout, the result says so.
pub fn wait_for_capacity(
    budget: Duration,
    first_backoff: Duration,
    mut attempt: impl FnMut() -> Result<PreSubmitResult>,
    mut sleep: impl FnMut(Duration),
    mut notice: impl FnMut(&str),
) -> Result<PreSubmitResult> {
    let mut waited = Duration::ZERO;
    let mut step = first_backoff.max(Duration::from_millis(1));
    let mut attempts = 0_u32;
    loop {
        let res = attempt()?;
        attempts += 1;
        if !is_no_capacity(&res) {
            return Ok(res);
        }
        if waited >= budget {
            return Ok(PreSubmitResult {
                exit_code: res.exit_code,
                output: format!(
                    "pre-submit: no fleet capacity after waiting {}s ({attempts} attempts). Try again later or run `fleet status`.\n{}",
                    waited.as_secs(),
                    res.output
                ),
            });
        }
        if waited.is_zero() {
            notice(&format!(
                "land: fleet has no free capacity for pre-submit; waiting up to {} min",
                budget.as_secs().div_ceil(60)
            ));
        }
        let nap = step.min(budget.saturating_sub(waited));
        sleep(nap);
        waited += nap;
        step = (step * 2).min(MAX_BACKOFF);
    }
}

fn env_secs(name: &str) -> Option<Duration> {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v >= 0.0)
        .map(Duration::from_secs_f64)
}

/// Short name of this host, as fleet names backends (`LAND_SELF_HOST` overrides it).
fn self_host() -> String {
    if let Ok(h) = std::env::var("LAND_SELF_HOST")
        && !h.trim().is_empty()
    {
        return h.trim().to_owned();
    }
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .ok()
        .and_then(|h| h.trim().split('.').next().map(str::to_owned))
        .unwrap_or_default()
}

fn render(cmd_template: &str, repo: &str, rev: &str, branch: &str, mirror: &Path) -> String {
    cmd_template
        .replace("{repo}", repo)
        .replace("{rev}", rev)
        .replace("{branch}", branch)
        .replace("{mirror}", &mirror.to_string_lossy())
}

fn run(mut proc: Command, trace_id: Option<&str>) -> Result<PreSubmitResult> {
    for (k, _) in std::env::vars() {
        if k.starts_with("GIT_") {
            proc.env_remove(&k);
        }
    }
    if let Some(tid) = trace_id.map(str::trim).filter(|s| !s.is_empty()) {
        proc.env("FLEET_TRACE_ID", tid);
    }
    let out = proc.output()?;
    let combined = format!(
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(PreSubmitResult {
        exit_code: out.status.code().unwrap_or(1),
        output: combined.trim().to_owned(),
    })
}

/// Name fleet records for the repo: the checkout that holds `.land/mirror.git`.
fn repo_name(mirror_path: &Path) -> String {
    mirror_path
        .parent()
        .and_then(Path::parent)
        .and_then(Path::file_name)
        .and_then(|s| s.to_str())
        .unwrap_or("repo")
        .to_owned()
}

/// `fleet` argv that runs the rendered command in a checkout of `rev` on `backend`.
pub fn fleet_pre_submit_args(
    backend: &str,
    mirror_path: &Path,
    rev: &str,
    cmd: &str,
) -> Vec<String> {
    vec![
        "job".to_owned(),
        "run".to_owned(),
        "--repo".to_owned(),
        repo_name(mirror_path),
        "--check".to_owned(),
        "land-pre-submit".to_owned(),
        "--backend".to_owned(),
        backend.to_owned(),
        "--git-mirror".to_owned(),
        mirror_path.to_string_lossy().into_owned(),
        "--rev".to_owned(),
        rev.to_owned(),
        "--".to_owned(),
        "sh".to_owned(),
        "-c".to_owned(),
        cmd.to_owned(),
    ]
}

/// Inputs of one pre-submit run.
#[derive(Clone, Copy)]
struct Call<'a> {
    repo_path: &'a Path,
    cmd_template: &'a str,
    commit_sha: &'a str,
    branch: &'a str,
    mirror_path: &'a Path,
    trace_id: Option<&'a str>,
}

/// Runs `pre_submit_cmd` with `GIT_*` variables removed. `Local` runs it in the repo on this
/// host. `Fleet` runs it in a fleet checkout of the candidate on another host (`{repo}` is `.`).
#[derive(Debug, Default, Clone, Copy)]
pub struct ShellPreSubmitAdapter {
    kind: VerifyAdapterKind,
}

impl ShellPreSubmitAdapter {
    pub const fn new(kind: VerifyAdapterKind) -> Self {
        Self { kind }
    }

    fn run_once(self, fleet: Option<&PathBuf>, call: &Call<'_>) -> Result<PreSubmitResult> {
        let Call {
            repo_path,
            cmd_template,
            commit_sha,
            branch,
            mirror_path,
            trace_id,
        } = *call;
        if self.kind == VerifyAdapterKind::Local {
            let cmd = render(
                cmd_template,
                &repo_path.to_string_lossy(),
                commit_sha,
                branch,
                mirror_path,
            );
            let mut proc = Command::new("sh");
            proc.args(["-c", &cmd]).current_dir(repo_path);
            return run(proc, trace_id);
        }
        let Some(fleet) = fleet else {
            return Ok(PreSubmitResult {
                exit_code: 127,
                output: "pre_submit_adapter is fleet, but `fleet` is not on PATH".to_owned(),
            });
        };
        let me = self_host();
        let mut route = Command::new(fleet);
        route.args(["route", "--hosts-only", "--exclude", "local"]);
        if !me.is_empty() {
            route.args(["--exclude", &me]);
        }
        let routed = run(route, None)?;
        let Some(backend) = routed
            .output
            .lines()
            .map(str::trim)
            .find(|l| !l.is_empty() && *l != me)
            .filter(|_| routed.exit_code == 0)
        else {
            return Ok(PreSubmitResult {
                exit_code: 1,
                output: format!(
                    "{NO_CAPACITY_MARKER} (fleet route found no host other than {me}): {}",
                    routed.output
                ),
            });
        };
        let cmd = render(cmd_template, ".", commit_sha, branch, mirror_path);
        let mut proc = Command::new(fleet);
        proc.args(fleet_pre_submit_args(
            backend,
            mirror_path,
            commit_sha,
            &cmd,
        ))
        .current_dir(mirror_path);
        run(proc, trace_id)
    }
}

impl PreSubmitPort for ShellPreSubmitAdapter {
    fn run_pre_submit(
        &self,
        repo_path: &Path,
        cmd_template: &str,
        commit_sha: &str,
        branch: &str,
        mirror_path: &Path,
        trace_id: Option<&str>,
    ) -> Result<PreSubmitResult> {
        let fleet = match self.kind {
            VerifyAdapterKind::Local => None,
            VerifyAdapterKind::Fleet => which_bin("fleet"),
        };
        let this = *self;
        let call = Call {
            repo_path,
            cmd_template,
            commit_sha,
            branch,
            mirror_path,
            trace_id,
        };
        wait_for_capacity(
            env_secs("LAND_CAPACITY_WAIT_SECS").unwrap_or(DEFAULT_CAPACITY_WAIT),
            env_secs("LAND_CAPACITY_BACKOFF_SECS").unwrap_or(DEFAULT_FIRST_BACKOFF),
            || this.run_once(fleet.as_ref(), &call),
            std::thread::sleep,
            |line| {
                let _ = writeln!(std::io::stderr(), "{line}");
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn res(code: i32, out: &str) -> PreSubmitResult {
        PreSubmitResult {
            exit_code: code,
            output: out.to_owned(),
        }
    }

    #[test]
    fn waits_with_doubling_backoff_and_stops_at_the_first_real_result() {
        let mut outcomes = vec![
            res(1, "no backend admitted job (a)"),
            res(1, "no backend admitted job (b)"),
            res(1, "no backend admitted job (c)"),
            res(0, "ok"),
        ]
        .into_iter();
        let mut sleeps = Vec::new();
        let mut notices = Vec::new();
        let out = wait_for_capacity(
            Duration::from_secs(1800),
            Duration::from_secs(5),
            || Ok(outcomes.next().unwrap_or_else(|| res(9, "extra attempt"))),
            |d| sleeps.push(d.as_secs()),
            |n| notices.push(n.to_owned()),
        );
        assert_eq!(out.ok().map(|r| r.exit_code), Some(0));
        assert_eq!(sleeps, vec![5, 10, 20]);
        assert_eq!(notices.len(), 1);
    }

    #[test]
    fn real_failure_is_returned_at_once() {
        let (mut calls, mut sleeps, mut notices) = (0, 0, 0);
        let out = wait_for_capacity(
            Duration::from_secs(1800),
            Duration::from_secs(5),
            || {
                calls += 1;
                Ok(res(1, "pre-submit FAIL: ruff"))
            },
            |_| sleeps += 1,
            |_| notices += 1,
        );
        assert_eq!((calls, sleeps, notices), (1, 0, 0));
        assert_eq!(out.ok().map(|r| r.exit_code), Some(1));
    }

    #[test]
    fn total_wait_is_bounded_and_the_timeout_says_why() {
        let mut slept = Duration::ZERO;
        let out = wait_for_capacity(
            Duration::from_secs(1800),
            Duration::from_secs(5),
            || Ok(res(1, "no backend admitted job (mini1: cpus)")),
            |d| slept += d,
            |_| {},
        )
        .ok()
        .map(|r| r.output)
        .unwrap_or_default();
        assert_eq!(slept, Duration::from_secs(1800));
        assert!(
            out.contains("no fleet capacity after waiting 1800s"),
            "{out}"
        );
        assert!(
            out.contains("no backend admitted job (mini1: cpus)"),
            "{out}"
        );
    }

    #[test]
    fn fleet_argv_pins_the_backend_and_checks_out_the_candidate() {
        let argv = fleet_pre_submit_args(
            "mini2",
            Path::new("/srv/shop/.land/mirror.git"),
            "abc",
            "bash scripts/pre.sh . abc",
        );
        assert_eq!(
            argv,
            [
                "job",
                "run",
                "--repo",
                "shop",
                "--check",
                "land-pre-submit",
                "--backend",
                "mini2",
                "--git-mirror",
                "/srv/shop/.land/mirror.git",
                "--rev",
                "abc",
                "--",
                "sh",
                "-c",
                "bash scripts/pre.sh . abc",
            ]
        );
    }
}
