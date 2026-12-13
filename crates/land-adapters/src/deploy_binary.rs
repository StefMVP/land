//! Reusable `CargoReleaseBuilder` and `SystemdBinaryReleaser` adapters for host binary deploys.
//!
//! Covers single-host (`land`) and multi-host (`fleet`) atomic binary rollouts with SHA256
//! artifact stashing (enabling zero-build `land rollback` / `promote`), optional preflight,
//! systemd restart + `/proc/$pid/exe` SHA256 + `NRestarts` stability hold, and automatic rollback.

use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::Read;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use fs2::FileExt as _;
use land_core::domain::{CargoBuildMode, LandError, Result, SystemdScope};
use land_core::ports::{BuildResult, BuilderPort, ReleaseResult, ReleaserPort};
use land_core::signal::{format_deploy_failure_summary, tail_chars};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::deploy_shell::run_with_timeout;
use crate::which_bin;

fn shell_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

/// Compute lowercase 64-char SHA256 hex digest of a file on disk without loading it all into RAM.
pub fn sha256_file(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 8 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        let _ = write!(hex, "{b:02x}");
    }
    Ok(hex)
}

fn local_hostname() -> String {
    if let Ok(raw) = fs::read_to_string("/etc/hostname") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return trimmed.to_owned();
        }
    }
    if let Ok(out) = Command::new("hostname").output()
        && out.status.success()
    {
        let s = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        if !s.is_empty() {
            return s;
        }
    }
    std::env::var("HOSTNAME").unwrap_or_default()
}

fn is_local_host(host: &str, local_name: &str) -> bool {
    host == "localhost" || host == "127.0.0.1" || (!local_name.is_empty() && host == local_name)
}

fn expand_local_dir(dir: &str) -> PathBuf {
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".to_owned());
    if dir == "~" || dir == "$HOME" {
        return PathBuf::from(home);
    }
    if let Some(rest) = dir.strip_prefix("~/") {
        return PathBuf::from(home).join(rest);
    }
    if let Some(rest) = dir.strip_prefix("$HOME/") {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(dir)
}

fn remote_dir_expr(dir: &str) -> String {
    if dir == "~" || dir == "$HOME" {
        return "\"$HOME\"".to_owned();
    }
    if let Some(rest) = dir.strip_prefix("~/") {
        return format!("\"$HOME\"/{}", shell_quote(rest));
    }
    if let Some(rest) = dir.strip_prefix("$HOME/") {
        return format!("\"$HOME\"/{}", shell_quote(rest));
    }
    shell_quote(dir)
}

fn remote_scp_dest(host: &str, dir: &str, filename: &str) -> String {
    if dir == "~" || dir == "$HOME" {
        return format!("{host}:{filename}");
    }
    if let Some(rest) = dir.strip_prefix("~/") {
        return format!("{host}:{rest}/{filename}");
    }
    if let Some(rest) = dir.strip_prefix("$HOME/") {
        return format!("{host}:{rest}/{filename}");
    }
    format!("{host}:{dir}/{filename}")
}

struct MirrorWorktreeGuard {
    mirror: PathBuf,
    path: PathBuf,
}

impl Drop for MirrorWorktreeGuard {
    fn drop(&mut self) {
        let _ = Command::new("git")
            .arg("-C")
            .arg(&self.mirror)
            .args(["worktree", "remove", "--force"])
            .arg(&self.path)
            .output();
        let _ = fs::remove_dir_all(&self.path);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ResolvedCargoBuildTarget {
    Local,
    RemoteSsh(String),
}

/// Builds a Cargo release binary from an isolated commit checkout in the mirror, stashes an
/// immutable copy under `<state_dir>/artifacts/` (preserving rollback artifacts), and runs
/// optional preflight checks before returning `DEPLOY_MANIFEST`.
#[derive(Debug, Clone)]
pub struct CargoReleaseBuilder {
    state_dir: PathBuf,
    binary: String,
    package: Option<String>,
    features: Vec<String>,
    preflight_cmd: Option<String>,
    target_dir: Option<PathBuf>,
    timeout: Duration,
    build_mode: CargoBuildMode,
    build_backend: Option<String>,
}

impl CargoReleaseBuilder {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        state_dir: PathBuf,
        binary: String,
        package: Option<String>,
        features: Vec<String>,
        preflight_cmd: Option<String>,
        target_dir: Option<PathBuf>,
        timeout_seconds: f64,
    ) -> Self {
        let secs = if timeout_seconds > 0.0 {
            timeout_seconds
        } else {
            1800.0
        };
        Self {
            state_dir,
            binary,
            package,
            features,
            preflight_cmd,
            target_dir,
            timeout: Duration::from_secs_f64(secs),
            build_mode: CargoBuildMode::Local,
            build_backend: None,
        }
    }

    /// Configures whether release compilation runs locally or offloads to a primary remote Fleet host.
    #[must_use]
    pub fn with_build_mode(
        mut self,
        build_mode: CargoBuildMode,
        build_backend: Option<String>,
    ) -> Self {
        self.build_mode = build_mode;
        self.build_backend = build_backend;
        self
    }

    fn resolve_build_target(&self) -> ResolvedCargoBuildTarget {
        match self.build_mode {
            CargoBuildMode::Local => ResolvedCargoBuildTarget::Local,
            CargoBuildMode::Fleet => {
                let local_name = local_hostname();
                if let Some(explicit) = self
                    .build_backend
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    if !is_local_host(explicit, &local_name) && explicit != "local" {
                        return ResolvedCargoBuildTarget::RemoteSsh(explicit.to_owned());
                    }
                    return ResolvedCargoBuildTarget::Local;
                }
                if let Ok(out) = Command::new("fleet")
                    .args([
                        "route",
                        "--cpus",
                        "6",
                        "--memory-mb",
                        "12288",
                        "--hosts-only",
                        "--exclude",
                        "local",
                    ])
                    .output()
                    && out.status.success()
                {
                    let stdout = String::from_utf8_lossy(&out.stdout);
                    if let Some(host) = stdout
                        .lines()
                        .map(str::trim)
                        .find(|line| !line.is_empty() && !is_local_host(line, &local_name))
                    {
                        return ResolvedCargoBuildTarget::RemoteSsh(host.to_owned());
                    }
                }
                ResolvedCargoBuildTarget::Local
            }
        }
    }

    fn cargo_build_flags(&self) -> String {
        let mut flags = format!("--release --bin {}", shell_quote(&self.binary));
        if let Some(pkg) = self
            .package
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let _ = write!(flags, " -p {}", shell_quote(pkg));
        }
        if !self.features.is_empty() {
            let joined = self.features.join(",");
            let _ = write!(flags, " --features {}", shell_quote(&joined));
        }
        flags
    }

    fn stash_and_preflight(
        &self,
        built_bin: &Path,
        commit_sha: &str,
        build_host: Option<&str>,
        trace_id: Option<&str>,
        mut combined: String,
    ) -> Result<BuildResult> {
        let sha256 = sha256_file(built_bin)?;
        let short_sha: String = commit_sha.chars().take(12).collect();
        let short_hash: String = sha256.chars().take(16).collect();
        let artifacts_dir = self.state_dir.join("artifacts");
        fs::create_dir_all(&artifacts_dir)?;
        let artifact_path = artifacts_dir.join(format!("{}-{short_sha}-{short_hash}", self.binary));
        let tmp_artifact = artifacts_dir.join(format!(
            "{}-{short_sha}-{short_hash}.{}.tmp",
            self.binary,
            std::process::id()
        ));
        fs::copy(built_bin, &tmp_artifact)?;
        let mut perms = fs::metadata(&tmp_artifact)?.permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&tmp_artifact, perms)?;
        fs::rename(&tmp_artifact, &artifact_path)?;

        if let Some(preflight) = self
            .preflight_cmd
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let cmd = preflight
                .replace("{bin}", &shell_quote(&artifact_path.to_string_lossy()))
                .replace("{sha}", commit_sha);
            let (p_rc, p_out, p_err, _) =
                run_with_timeout(&cmd, Duration::from_secs(60), None, trace_id, &[])?;
            let _ = write!(combined, "\n--- preflight ---\n{p_out}\n{p_err}");
            if p_rc != 0 {
                return Ok(BuildResult {
                    ok: false,
                    manifest: None,
                    output: format_deploy_failure_summary(combined.trim(), 4000),
                });
            }
        }

        let mut manifest = json!({
            "commit_sha": commit_sha,
            "binary": self.binary,
            "binary_path": artifact_path,
            "sha256": sha256,
            "features": self.features,
        });
        if let Some(host) = build_host
            && let Some(obj) = manifest.as_object_mut()
        {
            obj.insert("build_host".to_owned(), json!(host));
        }
        Ok(BuildResult {
            ok: true,
            manifest: Some(manifest),
            output: tail_chars(combined.trim(), 4000).to_owned(),
        })
    }

    fn remote_build_script(&self, commit_sha: &str, staged_name: &str) -> String {
        let bin_q = shell_quote(&self.binary);
        let flags = self.cargo_build_flags();
        let sha_q = shell_quote(commit_sha);
        let staged_q = shell_quote(staged_name);
        format!(
            "set -euo pipefail; \
             export PATH=\"$HOME/.local/share/mise/shims:$HOME/.cargo/bin:$HOME/.local/bin:$PATH\"; \
             STATE=\"$HOME/.cache/land-deploy/\"{bin_q}; \
             mkdir -p \"$STATE/target\" \"$STATE/sccache\" \"$STATE/staged\"; \
             export SCCACHE_DIR=\"${{SCCACHE_DIR:-$STATE/sccache}}\"; \
             export SCCACHE_CACHE_SIZE=\"${{SCCACHE_CACHE_SIZE:-20G}}\"; \
             if [ -z \"${{RUSTC_WRAPPER+x}}\" ] && command -v sccache >/dev/null 2>&1; then export RUSTC_WRAPPER=\"sccache\"; fi; \
             exec 9>\"$STATE/build.lock\"; flock -w 300 9; \
             WT=\"$STATE/worktree\"; \
             if [ ! -d \"$WT/.git\" ] && [ ! -f \"$WT/.git\" ]; then \
               rm -rf \"$WT\"; \
               git -C \"$STATE/mirror.git\" worktree prune >/dev/null 2>&1 || true; \
               git -C \"$STATE/mirror.git\" worktree add --quiet --detach \"$WT\" {sha_q}; \
             else \
               git -C \"$WT\" checkout --force --detach {sha_q} >/dev/null 2>&1; \
               git -C \"$WT\" clean -fdx >/dev/null 2>&1; \
             fi; \
             cd \"$WT\"; \
             CARGO_TARGET_DIR=\"$STATE/target\" cargo build {flags}; \
             TMP_STAGED=\"$STATE/staged/.\"{staged_q}\".$$.tmp\"; \
             cp -f \"$STATE/target/release/\"{bin_q} \"$TMP_STAGED\"; \
             chmod 755 \"$TMP_STAGED\"; \
             mv -f \"$TMP_STAGED\" \"$STATE/staged/\"{staged_q}"
        )
    }

    #[allow(clippy::too_many_lines)]
    fn build_remote_ssh(
        &self,
        host: &str,
        mirror: &Path,
        commit_sha: &str,
        trace_id: Option<&str>,
    ) -> Result<BuildResult> {
        let bin_q = shell_quote(&self.binary);
        let init_script = format!(
            "set -eu; STATE=\"$HOME/.cache/land-deploy/\"{bin_q}; \
             mkdir -p \"$STATE/target\" \"$STATE/sccache\" \"$STATE/staged\"; \
             if [ ! -d \"$STATE/mirror.git/objects\" ]; then git init --bare -q \"$STATE/mirror.git\"; fi; \
             printf '%s\\n' \"$HOME\""
        );
        let init_out = Command::new("ssh")
            .args([
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=8",
                host,
                "sh",
                "-c",
                &init_script,
            ])
            .output()?;
        if !init_out.status.success() {
            let err = String::from_utf8_lossy(&init_out.stderr);
            return Ok(BuildResult {
                ok: false,
                manifest: None,
                output: format_deploy_failure_summary(
                    &format!("remote deploy mirror init on {host} failed: {err}"),
                    4000,
                ),
            });
        }
        let remote_home = String::from_utf8_lossy(&init_out.stdout)
            .lines()
            .last()
            .map(str::trim)
            .unwrap_or_default()
            .to_owned();
        if remote_home.is_empty() || !remote_home.starts_with('/') {
            return Ok(BuildResult {
                ok: false,
                manifest: None,
                output: format_deploy_failure_summary(
                    &format!("remote host {host} returned invalid $HOME: '{remote_home}'"),
                    4000,
                ),
            });
        }

        let remote_url = format!(
            "ssh://{host}{remote_home}/.cache/land-deploy/{}/mirror.git",
            self.binary
        );
        let refspec = format!("{commit_sha}:refs/land/deploy/{commit_sha}");
        let push_out = Command::new("git")
            .arg("-C")
            .arg(mirror)
            .args([
                "push",
                "--no-verify",
                "--force",
                "-q",
                &remote_url,
                &refspec,
            ])
            .env(
                "GIT_SSH_COMMAND",
                "ssh -o BatchMode=yes -o ConnectTimeout=8",
            )
            .output()?;
        if !push_out.status.success() {
            let err = String::from_utf8_lossy(&push_out.stderr);
            return Ok(BuildResult {
                ok: false,
                manifest: None,
                output: format_deploy_failure_summary(
                    &format!("git push to {host} mirror failed: {err}"),
                    4000,
                ),
            });
        }

        let short_sha: String = commit_sha.chars().take(12).collect();
        let staged_name = format!("{}-{short_sha}-{}", self.binary, std::process::id());
        let remote_build_script = self.remote_build_script(commit_sha, &staged_name);
        let ssh_cmd = format!(
            "ssh -o BatchMode=yes -o ConnectTimeout=8 -o ServerAliveInterval=15 -o ServerAliveCountMax=3 {} bash -lc {}",
            shell_quote(host),
            shell_quote(&remote_build_script)
        );
        let (rc, stdout, stderr, _) =
            run_with_timeout(&ssh_cmd, self.timeout, None, trace_id, &[])?;
        let combined =
            format!("[land-deploy] remote cargo_release build on {host}\n{stdout}\n{stderr}");
        if rc != 0 {
            return Ok(BuildResult {
                ok: false,
                manifest: None,
                output: format_deploy_failure_summary(combined.trim(), 4000),
            });
        }

        let staging_dir = self.state_dir.join("worktrees");
        fs::create_dir_all(&staging_dir)?;
        let tmp_pull = tempfile::Builder::new()
            .prefix("deploy-pull-")
            .tempdir_in(&staging_dir)?;
        let pulled_bin = tmp_pull.path().join(&self.binary);
        let remote_bin = format!(
            "{host}:{remote_home}/.cache/land-deploy/{}/staged/{staged_name}",
            self.binary
        );
        let scp_out = Command::new("scp")
            .args([
                "-q",
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=8",
                &remote_bin,
            ])
            .arg(&pulled_bin)
            .output()?;
        let cleanup_cmd = format!(
            "rm -f \"$HOME/.cache/land-deploy/\"{bin_q}\"/staged/\"{}",
            shell_quote(&staged_name)
        );
        let _ = Command::new("ssh")
            .args([
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=5",
                host,
                "sh",
                "-c",
                &cleanup_cmd,
            ])
            .output();
        if !scp_out.status.success() || !pulled_bin.is_file() {
            let err = String::from_utf8_lossy(&scp_out.stderr);
            return Ok(BuildResult {
                ok: false,
                manifest: None,
                output: format_deploy_failure_summary(
                    &format!("failed to copy built binary from {remote_bin}: {err}"),
                    4000,
                ),
            });
        }

        self.stash_and_preflight(&pulled_bin, commit_sha, Some(host), trace_id, combined)
    }

    fn build_local(
        &self,
        mirror: &Path,
        commit_sha: &str,
        trace_id: Option<&str>,
    ) -> Result<BuildResult> {
        let worktrees_root = self.state_dir.join("worktrees");
        fs::create_dir_all(&worktrees_root)?;
        let tmp = tempfile::Builder::new()
            .prefix("deploy-cargo-")
            .tempdir_in(&worktrees_root)?;
        let wt_path = tmp.path().join("src");

        let add = Command::new("git")
            .arg("-C")
            .arg(mirror)
            .args(["worktree", "add", "--detach"])
            .arg(&wt_path)
            .arg(commit_sha)
            .output()?;
        if !add.status.success() {
            let err = String::from_utf8_lossy(&add.stderr);
            return Ok(BuildResult {
                ok: false,
                manifest: None,
                output: format_deploy_failure_summary(
                    &format!("git worktree add {commit_sha} failed: {err}"),
                    4000,
                ),
            });
        }
        let _guard = MirrorWorktreeGuard {
            mirror: mirror.to_path_buf(),
            path: wt_path.clone(),
        };

        let target_dir = self
            .target_dir
            .clone()
            .unwrap_or_else(|| self.state_dir.join("deploy-target"));
        fs::create_dir_all(&target_dir)?;
        let lock_file = fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(target_dir.join(".land-build.lock"))?;
        lock_file.lock_exclusive()?;

        let sccache_dir = self.state_dir.join("sccache");
        fs::create_dir_all(&sccache_dir)?;
        let sccache_s = sccache_dir.to_string_lossy().into_owned();
        let mut extra_env: Vec<(&str, &str)> =
            vec![("CARGO_TARGET_DIR", ""), ("SCCACHE_DIR", &sccache_s)];
        if std::env::var_os("RUSTC_WRAPPER").is_none() && which_bin("sccache").is_some() {
            extra_env.push(("RUSTC_WRAPPER", "sccache"));
        }

        let cargo_cmd = format!(
            "cd {} && cargo build {}",
            shell_quote(&wt_path.to_string_lossy()),
            self.cargo_build_flags(),
        );

        let target_s = target_dir.to_string_lossy().into_owned();
        extra_env[0].1 = &target_s;
        let (rc, stdout, stderr, _) =
            run_with_timeout(&cargo_cmd, self.timeout, None, trace_id, &extra_env)?;
        let combined = format!("{stdout}\n{stderr}");
        if rc != 0 {
            return Ok(BuildResult {
                ok: false,
                manifest: None,
                output: format_deploy_failure_summary(combined.trim(), 4000),
            });
        }

        let built_bin = target_dir.join("release").join(&self.binary);
        if !built_bin.is_file() {
            return Ok(BuildResult {
                ok: false,
                manifest: None,
                output: format!(
                    "cargo build succeeded but binary was not found at {}",
                    built_bin.display()
                ),
            });
        }

        self.stash_and_preflight(&built_bin, commit_sha, None, trace_id, combined)
    }
}

impl BuilderPort for CargoReleaseBuilder {
    fn build(
        &self,
        mirror: &Path,
        commit_sha: &str,
        trace_id: Option<&str>,
    ) -> Result<BuildResult> {
        match self.resolve_build_target() {
            ResolvedCargoBuildTarget::Local => self.build_local(mirror, commit_sha, trace_id),
            ResolvedCargoBuildTarget::RemoteSsh(host) => {
                self.build_remote_ssh(&host, mirror, commit_sha, trace_id)
            }
        }
    }
}

/// Atomically installs a SHA256-verified binary onto one or more hosts (`localhost` or SSH),
/// optionally restarts a systemd unit and verifies `/proc/$pid/exe` SHA256 + `NRestarts`
/// stability for `health_seconds`, and rolls back every host from `.prev` on any failure.
#[derive(Debug, Clone)]
pub struct SystemdBinaryReleaser {
    binary_name: String,
    install_dir: String,
    symlinks: Vec<String>,
    hosts: Vec<String>,
    service: Option<String>,
    service_host: Option<String>,
    service_scope: SystemdScope,
    health_seconds: u64,
    timeout: Duration,
}

impl SystemdBinaryReleaser {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        binary_name: String,
        install_dir: String,
        symlinks: Vec<String>,
        hosts: Vec<String>,
        service: Option<String>,
        service_host: Option<String>,
        service_scope: SystemdScope,
        health_seconds: u64,
        timeout_seconds: f64,
    ) -> Self {
        let secs = if timeout_seconds > 0.0 {
            timeout_seconds
        } else {
            600.0
        };
        Self {
            binary_name,
            install_dir,
            symlinks,
            hosts,
            service,
            service_host,
            service_scope,
            health_seconds,
            timeout: Duration::from_secs_f64(secs),
        }
    }

    fn run_on_host(
        &self,
        host: &str,
        local_name: &str,
        script: &str,
        trace_id: Option<&str>,
    ) -> Result<(i32, String, String)> {
        if is_local_host(host, local_name) {
            let (rc, out, err, _) = run_with_timeout(script, self.timeout, None, trace_id, &[])?;
            return Ok((rc, out, err));
        }
        let Some(ssh_bin) = which_bin("ssh") else {
            return Err(LandError::Adapter(format!(
                "ssh binary not found on PATH for remote host {host}"
            )));
        };
        let mut cmd = Command::new(ssh_bin);
        cmd.args(["-o", "BatchMode=yes", host, script]);
        if let Some(tid) = trace_id.map(str::trim).filter(|s| !s.is_empty()) {
            cmd.env("FLEET_TRACE_ID", tid);
        }
        let out = cmd.output()?;
        Ok((
            out.status.code().unwrap_or(1),
            String::from_utf8_lossy(&out.stdout).into_owned(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        ))
    }

    fn install_on_local(
        &self,
        src_bin: &Path,
        want_sha256: &str,
    ) -> std::result::Result<(), String> {
        let dir = expand_local_dir(&self.install_dir);
        fs::create_dir_all(&dir).map_err(|e| format!("create {}: {e}", dir.display()))?;
        let target = dir.join(&self.binary_name);
        let backup = dir.join(format!("{}.prev", self.binary_name));
        let staged = dir.join(format!("{}.new", self.binary_name));

        if target.exists() {
            fs::copy(&target, &backup)
                .map_err(|e| format!("backup {} -> {}: {e}", target.display(), backup.display()))?;
        }
        fs::copy(src_bin, &staged)
            .map_err(|e| format!("stage {} -> {}: {e}", src_bin.display(), staged.display()))?;
        let mut perms = fs::metadata(&staged)
            .map_err(|e| format!("stat {}: {e}", staged.display()))?
            .permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&staged, perms)
            .map_err(|e| format!("chmod {}: {e}", staged.display()))?;
        fs::rename(&staged, &target)
            .map_err(|e| format!("rename {} -> {}: {e}", staged.display(), target.display()))?;

        for alias in &self.symlinks {
            let link_path = dir.join(alias);
            let tmp_link = dir.join(format!(".{alias}.land-tmp.{}", std::process::id()));
            let _ = fs::remove_file(&tmp_link);
            symlink(&self.binary_name, &tmp_link)
                .map_err(|e| format!("symlink {}: {e}", link_path.display()))?;
            fs::rename(&tmp_link, &link_path)
                .map_err(|e| format!("replace symlink {}: {e}", link_path.display()))?;
        }

        let got = sha256_file(&target).map_err(|e| format!("hash {}: {e}", target.display()))?;
        if got != want_sha256 {
            return Err(format!(
                "installed SHA256 mismatch at {}: got {got}, want {want_sha256}",
                target.display()
            ));
        }
        Ok(())
    }

    fn install_on_remote(
        &self,
        host: &str,
        local_name: &str,
        src_bin: &Path,
        want_sha256: &str,
        trace_id: Option<&str>,
    ) -> std::result::Result<(), String> {
        let dir_expr = remote_dir_expr(&self.install_dir);
        let mk = format!("mkdir -p {dir_expr}");
        let (mk_rc, _, mk_err) = self
            .run_on_host(host, local_name, &mk, trace_id)
            .map_err(|e| e.to_string())?;
        if mk_rc != 0 {
            return Err(format!("mkdir on {host} failed: {}", mk_err.trim()));
        }

        let Some(scp_bin) = which_bin("scp") else {
            return Err(format!("scp binary not found on PATH for host {host}"));
        };
        let staged_name = format!("{}.new", self.binary_name);
        let dest = remote_scp_dest(host, &self.install_dir, &staged_name);
        let scp = Command::new(scp_bin)
            .args(["-q", "-o", "BatchMode=yes"])
            .arg(src_bin)
            .arg(&dest)
            .output()
            .map_err(|e| format!("scp to {host} failed: {e}"))?;
        if !scp.status.success() {
            return Err(format!(
                "scp to {host} failed: {}",
                String::from_utf8_lossy(&scp.stderr).trim()
            ));
        }

        let bin_q = shell_quote(&self.binary_name);
        let prev_q = shell_quote(&format!("{}.prev", self.binary_name));
        let new_q = shell_quote(&staged_name);
        let mut script = format!(
            "set -e; cd {dir_expr}; [ -f {bin_q} ] && cp -f {bin_q} {prev_q}; chmod 755 {new_q}; mv -f {new_q} {bin_q}; "
        );
        for alias in &self.symlinks {
            let _ = write!(script, "ln -sfn {bin_q} {}; ", shell_quote(alias));
        }
        let _ = write!(script, "sha256sum {bin_q} | awk '{{print $1}}'");

        let (rc, out, err) = self
            .run_on_host(host, local_name, &script, trace_id)
            .map_err(|e| e.to_string())?;
        if rc != 0 {
            return Err(format!("install on {host} failed: {}", err.trim()));
        }
        let got = out.trim();
        if got != want_sha256 {
            return Err(format!(
                "installed SHA256 mismatch on {host}: got {got}, want {want_sha256}"
            ));
        }
        Ok(())
    }

    fn rollback_hosts(
        &self,
        hosts: &[String],
        local_name: &str,
        service_host: Option<&str>,
        trace_id: Option<&str>,
        logs: &mut String,
    ) {
        for host in hosts {
            if is_local_host(host, local_name) {
                let dir = expand_local_dir(&self.install_dir);
                let target = dir.join(&self.binary_name);
                let backup = dir.join(format!("{}.prev", self.binary_name));
                if backup.is_file() {
                    if let Err(e) = fs::rename(&backup, &target) {
                        let _ = writeln!(logs, "[rollback] {host}: failed restoring .prev: {e}");
                    } else {
                        let _ = writeln!(logs, "[rollback] {host}: restored .prev");
                    }
                }
            } else {
                let dir_expr = remote_dir_expr(&self.install_dir);
                let bin_q = shell_quote(&self.binary_name);
                let prev_q = shell_quote(&format!("{}.prev", self.binary_name));
                let cmd = format!("cd {dir_expr} && [ -f {prev_q} ] && mv -f {prev_q} {bin_q}");
                match self.run_on_host(host, local_name, &cmd, trace_id) {
                    Ok((0, _, _)) => {
                        let _ = writeln!(logs, "[rollback] {host}: restored .prev");
                    }
                    Ok((rc, _, err)) => {
                        let _ = writeln!(logs, "[rollback] {host}: rc={rc} {}", err.trim());
                    }
                    Err(e) => {
                        let _ = writeln!(logs, "[rollback] {host}: {e}");
                    }
                }
            }
        }
        if let (Some(unit), Some(svc_host)) = (&self.service, service_host) {
            let scope = match self.service_scope {
                SystemdScope::User => "--user ",
                SystemdScope::System => "",
            };
            let unit_q = shell_quote(unit);
            let cmd = format!(
                "systemctl {scope}restart {unit_q}; journalctl {scope}-u {unit_q} -n 10 --no-pager || true"
            );
            if let Ok((_, out, err)) = self.run_on_host(svc_host, local_name, &cmd, trace_id) {
                let _ = writeln!(
                    logs,
                    "[rollback] restarted {unit} on {svc_host}\n{out}\n{err}"
                );
            }
        }
    }

    fn verify_service_health(
        &self,
        unit: &str,
        svc_host: &str,
        local_name: &str,
        want_sha256: &str,
        trace_id: Option<&str>,
    ) -> Result<(bool, String)> {
        let scope = match self.service_scope {
            SystemdScope::User => "--user ",
            SystemdScope::System => "",
        };
        let unit_q = shell_quote(unit);
        let want_q = shell_quote(want_sha256);
        let checks = self.health_seconds.max(1);
        let min_ok = (self.health_seconds / 2).max(1);
        let sleep_step = if self.health_seconds == 0 {
            ""
        } else {
            "sleep 1\n"
        };
        let script = format!(
            "set -e\n\
             systemctl {scope}restart {unit_q}\n\
             ok=0\n\
             first=''\n\
             i=0\n\
             while [ \"$i\" -lt {checks} ]; do\n\
               i=$((i + 1))\n\
               {sleep_step}\
               [ \"$(systemctl {scope}is-active {unit_q} 2>/dev/null)\" = 'active' ] || continue\n\
               pid=$(systemctl {scope}show {unit_q} -p ExecMainPID --value 2>/dev/null || true)\n\
               [ -n \"$pid\" ] && [ \"$pid\" != '0' ] || continue\n\
               exe_hash=$(sha256sum \"/proc/$pid/exe\" 2>/dev/null | awk '{{print $1}}')\n\
               [ \"$exe_hash\" = {want_q} ] || continue\n\
               n=$(systemctl {scope}show {unit_q} -p NRestarts --value 2>/dev/null || echo 0)\n\
               if [ -z \"$first\" ]; then first=\"$n\"; fi\n\
               if [ \"$first\" != \"$n\" ]; then echo \"service restarted during health hold ($first -> $n)\" >&2; exit 1; fi\n\
               ok=$((ok + 1))\n\
             done\n\
             if [ \"$ok\" -lt {min_ok} ]; then\n\
               echo \"service health hold failed: ok=$ok < min_ok={min_ok}\" >&2\n\
               exit 1\n\
             fi\n\
             echo \"healthy ok=$ok/{checks} exe=$exe_hash\"\n"
        );
        let (rc, out, err) = self.run_on_host(svc_host, local_name, &script, trace_id)?;
        let combined = format!("{out}\n{err}").trim().to_owned();
        Ok((rc == 0, combined))
    }
    fn resolve_verified_artifact(
        commit_sha: &str,
        manifest: &Value,
    ) -> Result<std::result::Result<(PathBuf, String), ReleaseResult>> {
        let Some(binary_path_str) = manifest.get("binary_path").and_then(Value::as_str) else {
            return Ok(Err(ReleaseResult {
                ok: false,
                proof: json!({
                    "passing": false,
                    "commit_sha": commit_sha,
                    "reason": "manifest missing binary_path",
                }),
                output: "manifest missing binary_path".to_owned(),
            }));
        };
        let Some(want_sha256) = manifest.get("sha256").and_then(Value::as_str) else {
            return Ok(Err(ReleaseResult {
                ok: false,
                proof: json!({
                    "passing": false,
                    "commit_sha": commit_sha,
                    "reason": "manifest missing sha256",
                }),
                output: "manifest missing sha256".to_owned(),
            }));
        };
        let src_bin = PathBuf::from(binary_path_str);
        if !src_bin.is_file() {
            let msg = format!("artifact binary not found at {}", src_bin.display());
            return Ok(Err(ReleaseResult {
                ok: false,
                proof: json!({
                    "passing": false,
                    "commit_sha": commit_sha,
                    "reason": msg,
                }),
                output: msg,
            }));
        }
        let actual_sha256 = sha256_file(&src_bin)?;
        if actual_sha256 != want_sha256 {
            let msg = format!(
                "artifact SHA256 tampered or drifted: got {actual_sha256}, manifest wants {want_sha256}"
            );
            return Ok(Err(ReleaseResult {
                ok: false,
                proof: json!({
                    "passing": false,
                    "commit_sha": commit_sha,
                    "reason": msg,
                }),
                output: msg,
            }));
        }
        Ok(Ok((src_bin, want_sha256.to_owned())))
    }
}

impl ReleaserPort for SystemdBinaryReleaser {
    fn release(
        &self,
        commit_sha: &str,
        manifest: &Value,
        trace_id: Option<&str>,
    ) -> Result<ReleaseResult> {
        if self.hosts.is_empty() {
            return Err(LandError::InvalidArg(
                "systemd_binary releaser requires at least one host".to_owned(),
            ));
        }
        let (src_bin, want_sha256) = match Self::resolve_verified_artifact(commit_sha, manifest)? {
            Ok(pair) => pair,
            Err(failed) => return Ok(failed),
        };

        let local_name = local_hostname();
        let mut logs = String::new();
        let mut installed_hosts: Vec<String> = Vec::new();
        for host in &self.hosts {
            let res = if is_local_host(host, &local_name) {
                self.install_on_local(&src_bin, &want_sha256)
            } else {
                self.install_on_remote(host, &local_name, &src_bin, &want_sha256, trace_id)
            };
            match res {
                Ok(()) => {
                    installed_hosts.push(host.clone());
                    let short_h: String = want_sha256.chars().take(16).collect();
                    let _ = writeln!(logs, "[install] {host}: {} {short_h}", self.binary_name);
                }
                Err(err) => {
                    let _ = writeln!(logs, "[install] {host} FAILED: {err}");
                    self.rollback_hosts(&installed_hosts, &local_name, None, trace_id, &mut logs);
                    return Ok(ReleaseResult {
                        ok: false,
                        proof: json!({
                            "passing": false,
                            "commit_sha": commit_sha,
                            "failed_host": host,
                            "rolled_back": true,
                            "reason": err,
                        }),
                        output: format_deploy_failure_summary(logs.trim(), 4000),
                    });
                }
            }
        }

        let svc_host = self
            .service_host
            .as_deref()
            .or_else(|| self.hosts.first().map(String::as_str));
        if let (Some(unit), Some(host)) = (&self.service, svc_host) {
            let (healthy, detail) =
                self.verify_service_health(unit, host, &local_name, &want_sha256, trace_id)?;
            let _ = writeln!(logs, "[service] {host} {unit}: {detail}");
            if !healthy {
                self.rollback_hosts(
                    &installed_hosts,
                    &local_name,
                    Some(host),
                    trace_id,
                    &mut logs,
                );
                return Ok(ReleaseResult {
                    ok: false,
                    proof: json!({
                        "passing": false,
                        "commit_sha": commit_sha,
                        "service": unit,
                        "service_host": host,
                        "rolled_back": true,
                        "reason": detail,
                    }),
                    output: format_deploy_failure_summary(logs.trim(), 4000),
                });
            }
        }

        Ok(ReleaseResult {
            ok: true,
            proof: json!({
                "passing": true,
                "commit_sha": commit_sha,
                "binary_name": self.binary_name,
                "sha256": want_sha256,
                "hosts": installed_hosts,
                "service": self.service,
                "service_host": svc_host,
            }),
            output: tail_chars(logs.trim(), 4000).to_owned(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_build_target_respects_explicit_mode_and_backend() {
        let base = CargoReleaseBuilder::new(
            PathBuf::from("/tmp/land-test"),
            "app".to_owned(),
            None,
            vec!["extra".to_owned()],
            None,
            None,
            60.0,
        );
        assert_eq!(base.resolve_build_target(), ResolvedCargoBuildTarget::Local);

        let remote = base
            .clone()
            .with_build_mode(CargoBuildMode::Fleet, Some("worker-2".to_owned()));
        assert_eq!(
            remote.resolve_build_target(),
            ResolvedCargoBuildTarget::RemoteSsh("worker-2".to_owned())
        );

        let local_override = base
            .clone()
            .with_build_mode(CargoBuildMode::Fleet, Some("localhost".to_owned()));
        assert_eq!(
            local_override.resolve_build_target(),
            ResolvedCargoBuildTarget::Local
        );

        assert_eq!(
            remote.cargo_build_flags(),
            "--release --bin 'app' --features 'extra'"
        );

        let script = remote.remote_build_script(
            "0123456789abcdef0123456789abcdef01234567",
            "app-0123456789ab-42",
        );
        assert!(
            script.contains("WT=\"$STATE/worktree\""),
            "must reuse deterministic worktree path for warm Cargo fingerprints"
        );
        assert!(
            script.contains("RUSTC_WRAPPER=\"sccache\""),
            "must enable sccache when installed"
        );
        assert!(script.contains("flock -w 300 9"), "must hold build.lock");
        assert!(
            script.contains("mv -f \"$TMP_STAGED\" \"$STATE/staged/\"'app-0123456789ab-42'"),
            "must stage commit-addressed binary before releasing build.lock"
        );
    }
}
