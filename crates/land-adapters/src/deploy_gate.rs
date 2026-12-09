//! Composable pre-release and post-release deploy gate adapter (`Command` and `HttpProbe`).

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::process::Command;
use std::time::Duration;

use land_core::domain::{GateDecision, GateSpec, Result};
use land_core::ports::{DeployGatePort, GateContext};
use land_core::signal::tail_chars;

use crate::deploy_shell::run_with_timeout;
use crate::which_bin;

/// Exit code convention indicating that a command gate requires operator approval rather than hard block.
pub const NEEDS_APPROVAL_EXIT_CODE: i32 = 75;

/// Evaluates an ordered list of [`GateSpec`] entries matching the requested [`GatePhase`].
#[derive(Debug, Clone, Default)]
pub struct CompositeDeployGateAdapter {
    gates: Vec<GateSpec>,
}

impl CompositeDeployGateAdapter {
    pub fn new(gates: Vec<GateSpec>) -> Self {
        Self { gates }
    }
}

fn eval_command_gate(
    name: &str,
    cmd_template: &str,
    timeout_seconds: f64,
    ctx: &GateContext<'_>,
) -> Result<GateDecision> {
    let cmd = cmd_template
        .replace("{sha}", ctx.commit_sha)
        .replace("{env}", ctx.env);
    let secs = if timeout_seconds > 0.0 {
        timeout_seconds
    } else {
        30.0
    };
    let (rc, stdout, stderr, timed_out) = run_with_timeout(
        &cmd,
        Duration::from_secs_f64(secs),
        None,
        ctx.trace_id,
        &[
            ("LAND_DEPLOY_ENV", ctx.env),
            ("LAND_DEPLOY_SHA", ctx.commit_sha),
            ("LAND_GATE_PHASE", ctx.phase.as_str()),
        ],
    )?;

    if rc == 0 {
        return Ok(GateDecision::Pass);
    }

    let combined = format!("{stdout}\n{stderr}");
    let trimmed = combined.trim();
    let detail = if trimmed.is_empty() {
        if timed_out {
            format!("gate command timed out after {secs:.0}s")
        } else {
            format!("gate command exited with status {rc}")
        }
    } else {
        tail_chars(trimmed, 800).to_owned()
    };

    if rc == NEEDS_APPROVAL_EXIT_CODE || stdout.trim_start().starts_with("NEEDS_APPROVAL:") {
        let reason = stdout
            .trim_start()
            .strip_prefix("NEEDS_APPROVAL:")
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map_or(detail, str::to_owned);
        return Ok(GateDecision::NeedsApproval {
            gate: name.to_owned(),
            reason,
        });
    }

    Ok(GateDecision::Block {
        gate: name.to_owned(),
        reason: detail,
    })
}

fn probe_http_direct(url: &str, timeout: Duration) -> std::result::Result<u16, String> {
    let rest = url.strip_prefix("http://").ok_or_else(|| {
        "direct probe supports http:// only; install curl for https://".to_owned()
    })?;
    let (host_port, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    let addr_str = if host_port.contains(':') {
        host_port.to_owned()
    } else {
        format!("{host_port}:80")
    };
    let mut addrs = addr_str
        .to_socket_addrs()
        .map_err(|e| format!("resolve {addr_str}: {e}"))?;
    let addr = addrs
        .next()
        .ok_or_else(|| format!("no address resolved for {addr_str}"))?;
    let mut stream =
        TcpStream::connect_timeout(&addr, timeout).map_err(|e| format!("connect {addr}: {e}"))?;
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));
    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: {host_port}\r\nConnection: close\r\nUser-Agent: land-probe\r\n\r\n"
    );
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write request: {e}"))?;
    let mut buf = [0u8; 512];
    let n = stream
        .read(&mut buf)
        .map_err(|e| format!("read response: {e}"))?;
    let head = String::from_utf8_lossy(&buf[..n]);
    let status_line = head.lines().next().unwrap_or("");
    let code_str = status_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| format!("malformed HTTP response: {status_line:?}"))?;
    code_str
        .parse::<u16>()
        .map_err(|e| format!("invalid HTTP status {code_str:?}: {e}"))
}

fn eval_http_probe(
    name: &str,
    url_template: &str,
    expected_status: u16,
    timeout_seconds: f64,
    ctx: &GateContext<'_>,
) -> GateDecision {
    let url = url_template
        .replace("{sha}", ctx.commit_sha)
        .replace("{env}", ctx.env);
    let secs = if timeout_seconds > 0.0 {
        timeout_seconds
    } else {
        15.0
    };
    let timeout = Duration::from_secs_f64(secs);

    let measured = if let Some(curl) = which_bin("curl") {
        let max_time = format!("{:.0}", secs.max(1.0));
        match Command::new(curl)
            .args([
                "-sS",
                "-o",
                "/dev/null",
                "-w",
                "%{http_code}",
                "--max-time",
                &max_time,
                &url,
            ])
            .output()
        {
            Ok(out) if out.status.success() => {
                let code_s = String::from_utf8_lossy(&out.stdout).trim().to_owned();
                code_s
                    .parse::<u16>()
                    .map_err(|_| format!("non-numeric curl status: {code_s:?}"))
            }
            Ok(out) => {
                let err = String::from_utf8_lossy(&out.stderr).trim().to_owned();
                Err(if err.is_empty() {
                    format!("curl exited {}", out.status.code().unwrap_or(1))
                } else {
                    err
                })
            }
            Err(e) => Err(format!("spawn curl: {e}")),
        }
    } else {
        probe_http_direct(&url, timeout)
    };

    match measured {
        Ok(code) if code == expected_status => GateDecision::Pass,
        Ok(code) => GateDecision::Block {
            gate: name.to_owned(),
            reason: format!("HTTP probe {url} returned {code}, expected {expected_status}"),
        },
        Err(err) => GateDecision::Block {
            gate: name.to_owned(),
            reason: format!("HTTP probe {url} failed: {err}"),
        },
    }
}

impl DeployGatePort for CompositeDeployGateAdapter {
    fn evaluate(&self, ctx: &GateContext<'_>) -> Result<GateDecision> {
        for spec in &self.gates {
            let decision = match spec {
                GateSpec::Command {
                    name,
                    phase,
                    cmd,
                    timeout_seconds,
                } => {
                    if *phase != ctx.phase {
                        continue;
                    }
                    eval_command_gate(name, cmd, *timeout_seconds, ctx)?
                }
                GateSpec::HttpProbe {
                    name,
                    phase,
                    url,
                    expected_status,
                    timeout_seconds,
                } => {
                    if *phase != ctx.phase {
                        continue;
                    }
                    eval_http_probe(name, url, *expected_status, *timeout_seconds, ctx)
                }
            };
            if decision != GateDecision::Pass {
                return Ok(decision);
            }
        }
        Ok(GateDecision::Pass)
    }
}
