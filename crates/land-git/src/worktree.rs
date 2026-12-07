//! Fast Btrfs O(1) snapshot-aware ephemeral worktree guard with transparent `git worktree add` fallback.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use land_core::domain::Result;

use crate::CliGitAdapter;

const TEMPLATE_NAME: &str = ".template";
static SEQ: AtomicU64 = AtomicU64::new(1);

/// RAII ephemeral detached worktree for verification, autofix, or generated-file regen.
///
/// Uses an O(1) Btrfs subvolume snapshot from `<state_dir>/worktrees/.template` when
/// `<state_dir>` resides on Btrfs and `btrfs` is available; falls back transparently to
/// `git worktree add --detach` in a temporary directory otherwise.
#[derive(Debug)]
pub struct EphemeralWorktree {
    mirror: PathBuf,
    path: PathBuf,
    admin_dir: Option<PathBuf>,
    btrfs_subvol: bool,
    _tempdir: Option<tempfile::TempDir>,
}

impl EphemeralWorktree {
    pub fn create(mirror: &Path, tip_sha: &str, prefix: &str) -> Result<Self> {
        if let Some(state_dir) = mirror.parent()
            && let Some(wt) = try_create_btrfs_ephemeral(mirror, state_dir, tip_sha, prefix)
        {
            return Ok(wt);
        }
        create_standard_ephemeral(mirror, tip_sha, prefix)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub const fn is_btrfs_snapshot(&self) -> bool {
        self.btrfs_subvol
    }
}

impl Drop for EphemeralWorktree {
    fn drop(&mut self) {
        if self.btrfs_subvol {
            let _ = Command::new("btrfs")
                .args(["subvolume", "delete"])
                .arg(&self.path)
                .output();
            if self.path.exists() {
                let _ = fs::remove_dir_all(&self.path);
            }
            if let Some(admin) = &self.admin_dir {
                let _ = fs::remove_dir_all(admin);
            }
            let _ = Command::new("git")
                .arg("-C")
                .arg(&self.mirror)
                .args(["worktree", "prune"])
                .output();
        } else {
            let wt_str = self.path.to_string_lossy().into_owned();
            let _ = Command::new("git")
                .arg("-C")
                .arg(&self.mirror)
                .args(["worktree", "remove", "--force", &wt_str])
                .output();
        }
    }
}

fn create_standard_ephemeral(
    mirror: &Path,
    tip_sha: &str,
    prefix: &str,
) -> Result<EphemeralWorktree> {
    let tmp = tempfile::Builder::new().prefix(prefix).tempdir()?;
    let wt = tmp.path().join("wt");
    let wt_str = wt.to_string_lossy().into_owned();
    CliGitAdapter::run_git(mirror, &["worktree", "add", "--detach", &wt_str, tip_sha])?;
    Ok(EphemeralWorktree {
        mirror: mirror.to_path_buf(),
        path: wt,
        admin_dir: None,
        btrfs_subvol: false,
        _tempdir: Some(tmp),
    })
}

fn is_btrfs_fs(dir: &Path) -> bool {
    Command::new("stat")
        .args(["-f", "-c", "%T"])
        .arg(dir)
        .output()
        .is_ok_and(|o| o.status.success() && String::from_utf8_lossy(&o.stdout).trim() == "btrfs")
}

fn has_btrfs_cli() -> bool {
    Command::new("btrfs")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
}

fn is_btrfs_subvolume(path: &Path) -> bool {
    path.is_dir()
        && Command::new("btrfs")
            .args(["subvolume", "show"])
            .arg(path)
            .output()
            .is_ok_and(|o| o.status.success())
}

fn ensure_btrfs_template(
    mirror: &Path,
    wt_root: &Path,
    seed_sha: &str,
) -> Option<(PathBuf, PathBuf)> {
    let template_dir = wt_root.join(TEMPLATE_NAME);
    let template_admin = mirror.join("worktrees").join(TEMPLATE_NAME);

    if is_btrfs_subvolume(&template_dir) && template_admin.join("index").is_file() {
        return Some((template_dir, template_admin));
    }

    // Clean any stale partial template directory/admin state.
    if is_btrfs_subvolume(&template_dir) {
        let _ = Command::new("btrfs")
            .args(["subvolume", "delete"])
            .arg(&template_dir)
            .output();
    } else if template_dir.exists() {
        let _ = fs::remove_dir_all(&template_dir);
    }
    if template_admin.exists() {
        let _ = fs::remove_dir_all(&template_admin);
    }

    // Create fresh Btrfs subvolume and populate via `--no-checkout` + `checkout --detach --force`.
    let sub_ok = Command::new("btrfs")
        .args(["subvolume", "create"])
        .arg(&template_dir)
        .output()
        .is_ok_and(|o| o.status.success());
    if !sub_ok {
        return None;
    }

    let admin_ok = (|| -> std::io::Result<()> {
        fs::create_dir_all(&template_admin)?;
        let canon_wt = fs::canonicalize(&template_dir)?;
        let canon_admin = fs::canonicalize(&template_admin)?;
        fs::write(
            template_admin.join("gitdir"),
            format!("{}\n", canon_wt.join(".git").display()),
        )?;
        fs::write(template_admin.join("commondir"), "../..\n")?;
        fs::write(template_admin.join("HEAD"), format!("{seed_sha}\n"))?;
        fs::write(
            template_admin.join("locked"),
            "managed by land btrfs template\n",
        )?;
        fs::write(
            canon_wt.join(".git"),
            format!("gitdir: {}\n", canon_admin.display()),
        )?;
        Ok(())
    })();
    if admin_ok.is_err() {
        let _ = Command::new("btrfs")
            .args(["subvolume", "delete"])
            .arg(&template_dir)
            .output();
        let _ = fs::remove_dir_all(&template_admin);
        return None;
    }

    if CliGitAdapter::run_git(&template_dir, &["reset", "--hard", "-q", seed_sha]).is_err() {
        let _ = Command::new("btrfs")
            .args(["subvolume", "delete"])
            .arg(&template_dir)
            .output();
        let _ = fs::remove_dir_all(&template_admin);
        return None;
    }

    Some((template_dir, template_admin))
}

fn try_create_btrfs_ephemeral(
    mirror: &Path,
    state_dir: &Path,
    tip_sha: &str,
    prefix: &str,
) -> Option<EphemeralWorktree> {
    if !is_btrfs_fs(state_dir) || !has_btrfs_cli() {
        return None;
    }
    let wt_root = state_dir.join("worktrees");
    fs::create_dir_all(&wt_root).ok()?;

    let (template_dir, template_admin) = ensure_btrfs_template(mirror, &wt_root, tip_sha)?;
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let slug = format!(
        "{}{}-{}",
        prefix.trim_end_matches('-'),
        std::process::id(),
        seq
    );
    let target = wt_root.join(&slug);
    let admin_dir = mirror.join("worktrees").join(&slug);

    // O(1) CoW snapshot from warm Btrfs subvolume template.
    let snap_ok = Command::new("btrfs")
        .args(["subvolume", "snapshot"])
        .arg(&template_dir)
        .arg(&target)
        .output()
        .is_ok_and(|o| o.status.success());
    if !snap_ok {
        return None;
    }

    let setup = (|| -> std::io::Result<()> {
        fs::create_dir_all(&admin_dir)?;
        let canon_target = fs::canonicalize(&target)?;
        let canon_admin = fs::canonicalize(&admin_dir)?;
        fs::copy(template_admin.join("index"), admin_dir.join("index"))?;
        fs::write(
            admin_dir.join("gitdir"),
            format!("{}\n", canon_target.join(".git").display()),
        )?;
        fs::write(admin_dir.join("commondir"), "../..\n")?;
        let template_head = fs::read_to_string(template_admin.join("HEAD"))
            .unwrap_or_else(|_| format!("{tip_sha}\n"));
        fs::write(admin_dir.join("HEAD"), template_head)?;
        fs::write(
            canon_target.join(".git"),
            format!("gitdir: {}\n", canon_admin.display()),
        )?;
        Ok(())
    })();

    if setup.is_err() {
        let _ = Command::new("btrfs")
            .args(["subvolume", "delete"])
            .arg(&target)
            .output();
        let _ = fs::remove_dir_all(&admin_dir);
        return None;
    }

    // Fast incremental checkout: only touches files that differ between .template HEAD and tip_sha!
    if CliGitAdapter::run_git(&target, &["checkout", "--detach", "--force", "-q", tip_sha]).is_err()
    {
        let _ = Command::new("btrfs")
            .args(["subvolume", "delete"])
            .arg(&target)
            .output();
        let _ = fs::remove_dir_all(&admin_dir);
        return None;
    }

    Some(EphemeralWorktree {
        mirror: mirror.to_path_buf(),
        path: target,
        admin_dir: Some(admin_dir),
        btrfs_subvol: true,
        _tempdir: None,
    })
}
