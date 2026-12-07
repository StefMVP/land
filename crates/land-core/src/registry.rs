//! Multi-repo registry (`~/.config/land/repos.toml`) and git-worktree-aware `.land` resolution.

use std::path::{Path, PathBuf};
use std::process::Command;

use serde::{Deserialize, Serialize};

use crate::domain::{LandConfig, LandError, Result};

/// One repo entry in `~/.config/land/repos.toml`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepoEntry {
    pub name: String,
    pub repo_path: PathBuf,
    pub state_dir: PathBuf,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_poll_seconds")]
    pub poll_seconds_ms: u64,
}

const fn default_true() -> bool {
    true
}

const fn default_poll_seconds() -> u64 {
    2000
}

/// Top-level registry file for multi-repo `landd`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepoRegistry {
    #[serde(default)]
    pub repos: Vec<RepoEntry>,
}

impl RepoRegistry {
    /// Default registry path (`$LAND_REGISTRY` or `$XDG_CONFIG_HOME/land/repos.toml` or `~/.config/land/repos.toml`).
    pub fn default_path() -> PathBuf {
        if let Ok(p) = std::env::var("LAND_REGISTRY")
            && !p.trim().is_empty()
        {
            return PathBuf::from(p);
        }
        if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME")
            && !xdg.trim().is_empty()
        {
            return PathBuf::from(xdg).join("land/repos.toml");
        }
        let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".to_owned());
        PathBuf::from(home).join(".config/land/repos.toml")
    }

    /// Default Unix domain socket path for `landd`.
    pub fn default_socket_path() -> PathBuf {
        if let Ok(p) = std::env::var("LAND_SOCKET")
            && !p.trim().is_empty()
        {
            return PathBuf::from(p);
        }
        if let Ok(rt) = std::env::var("XDG_RUNTIME_DIR")
            && !rt.trim().is_empty()
        {
            return PathBuf::from(rt).join("landd.sock");
        }
        let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".to_owned());
        PathBuf::from(home).join(".local/state/land/landd.sock")
    }

    pub fn load(path: &Path) -> Result<Self> {
        if !path.is_file() {
            return Ok(Self::default());
        }
        let text = std::fs::read_to_string(path)?;
        Ok(toml::from_str(&text)?)
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let text = toml::to_string_pretty(self)
            .map_err(|e| LandError::InvalidArg(format!("failed to serialize registry: {e}")))?;
        let tmp = path.with_extension("toml.tmp");
        std::fs::write(&tmp, text)?;
        std::fs::rename(tmp, path)?;
        Ok(())
    }

    /// Idempotently upsert a repo entry. Returns `true` if modified.
    pub fn upsert(&mut self, entry: RepoEntry) -> bool {
        if let Some(existing) = self
            .repos
            .iter_mut()
            .find(|r| r.state_dir == entry.state_dir || r.repo_path == entry.repo_path)
        {
            if *existing == entry {
                return false;
            }
            *existing = entry;
            return true;
        }
        self.repos.push(entry);
        self.repos.sort_by(|a, b| a.name.cmp(&b.name));
        true
    }
}

/// Return true when `state_dir` was left at the default `.land` value.
pub fn is_default_state_dir(state_dir: &Path) -> bool {
    state_dir == Path::new(".land") || state_dir == Path::new("./.land")
}

/// Resolve `.land` state dir, optionally anchored at `repo`.
///
/// Explicit custom `--state-dir` values are strictly honored. When left at default `.land`,
/// checks `<anchor>/.land/config.json`, then `git -C <anchor> rev-parse --git-common-dir`
/// (so linked worktrees and subdirectories resolve `<main-repo>/.land`), then walks parent
/// directories for `.land/config.json`.
pub fn resolve_state_dir_for_repo(state_dir: &Path, repo: Option<&Path>) -> PathBuf {
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    if !is_default_state_dir(state_dir) {
        return if state_dir.is_absolute() {
            state_dir.to_path_buf()
        } else {
            cwd.join(state_dir)
        };
    }

    let anchor_raw = match repo {
        Some(r) if r.is_absolute() => r.to_path_buf(),
        Some(r) => cwd.join(r),
        None => cwd,
    };
    let anchor = if anchor_raw.is_file() {
        anchor_raw
            .parent()
            .map_or_else(|| anchor_raw.clone(), Path::to_path_buf)
    } else {
        anchor_raw
    };

    let direct = anchor.join(".land");
    if direct.join("config.json").is_file() {
        return direct.canonicalize().unwrap_or(direct);
    }

    if let Ok(out) = Command::new("git")
        .arg("-C")
        .arg(&anchor)
        .args(["rev-parse", "--git-common-dir"])
        .output()
        && out.status.success()
    {
        let raw = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        if !raw.is_empty() {
            let raw_path = Path::new(&raw);
            let common = if raw_path.is_absolute() {
                raw_path.to_path_buf()
            } else {
                anchor.join(raw_path)
            };
            if let Ok(canon) = common.canonicalize()
                && let Some(parent) = canon.parent()
            {
                let candidate = parent.join(".land");
                if candidate.join("config.json").is_file() {
                    return candidate.canonicalize().unwrap_or(candidate);
                }
            }
        }
    }

    for anc in anchor.ancestors().skip(1) {
        let candidate = anc.join(".land");
        if candidate.join("config.json").is_file() {
            return candidate.canonicalize().unwrap_or(candidate);
        }
    }

    direct
}

/// Resolve `.land` state dir, following git worktrees back to the main checkout's `.land`.
pub fn resolve_state_dir(state_dir: &Path) -> PathBuf {
    resolve_state_dir_for_repo(state_dir, None)
}

/// Load `.land/config.json` from a state directory (resolving worktrees automatically).
pub fn load_config(state_dir: &Path) -> Result<LandConfig> {
    let dir = resolve_state_dir(state_dir);
    let cfg_path = dir.join("config.json");
    let raw = std::fs::read_to_string(&cfg_path)
        .map_err(|e| LandError::NotFound(format!("cannot read {}: {e}", cfg_path.display())))?;
    let cfg: LandConfig = serde_json::from_str(&raw)?;
    Ok(cfg)
}
