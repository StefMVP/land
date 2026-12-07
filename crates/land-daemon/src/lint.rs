//! Pure lint rules for `land doctor`: queue liveness, wake delivery, `checks.toml`
//! commands that cannot run in a fresh verify worktree, and a fragile `landd` unit.
//!
//! Each rule takes plain values and returns human findings, so tests need no daemon,
//! database or filesystem.

/// Queued work older than this, with no batch running, is a stalled queue.
pub const STALL_SECONDS: f64 = 600.0;

/// Undelivered terminal wakes older than this point to a busy or gone terminal.
pub const WAKE_STALL_SECONDS: f64 = 600.0;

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
}
