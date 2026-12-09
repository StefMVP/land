//! Per-environment OS file lock adapter (`flock`) with holder PID/SHA diagnostics and bounded wait.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fs2::FileExt;
use land_core::domain::Result;
use land_core::ports::{DeployLockGuard, DeployLockPort, LockAcquireOutcome};

#[derive(Debug)]
struct FileDeployLockGuard {
    file: File,
    _path: PathBuf,
}

impl Drop for FileDeployLockGuard {
    fn drop(&mut self) {
        // Explicitly call LOCK_UN so the flock releases immediately even if another thread
        // in the same process is between fork() and exec() with a transient fd duplicate.
        let _ = self.file.unlock();
    }
}

impl DeployLockGuard for FileDeployLockGuard {}

/// Exclusive OS `flock` adapter for deploy environments.
///
/// Writes `pid=<pid> env=<env> sha=<sha12> acquired_at=<unix>` into the lock file while held
/// so any contending process reports who owns the lock instead of timing out silently.
#[derive(Debug, Clone)]
pub struct FileDeployLockAdapter {
    state_dir: PathBuf,
    explicit_path: Option<PathBuf>,
}

impl FileDeployLockAdapter {
    pub fn new(state_dir: PathBuf, explicit_path: Option<PathBuf>) -> Self {
        Self {
            state_dir,
            explicit_path,
        }
    }

    pub fn lock_path_for_env(&self, env: &str) -> PathBuf {
        if let Some(p) = &self.explicit_path {
            return p.clone();
        }
        let sanitized: String = env
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        self.state_dir.join(format!("deploy-{sanitized}.lock"))
    }
}

fn read_holder_info(path: &Path) -> String {
    let Ok(mut file) = File::open(path) else {
        return "unknown holder".to_owned();
    };
    let mut buf = String::new();
    let _ = file.read_to_string(&mut buf);
    let trimmed = buf.trim();
    if trimmed.is_empty() {
        "unknown holder".to_owned()
    } else {
        trimmed.to_owned()
    }
}

impl DeployLockPort for FileDeployLockAdapter {
    fn acquire(
        &self,
        env: &str,
        commit_sha: &str,
        wait_seconds: u64,
    ) -> Result<LockAcquireOutcome> {
        let path = self.lock_path_for_env(env);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)?;

        let started = Instant::now();
        let deadline = started + Duration::from_secs(wait_seconds);

        loop {
            if file.try_lock_exclusive().is_ok() {
                let short_sha: String = commit_sha.chars().take(12).collect();
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |d| d.as_secs());
                let _ = file.seek(SeekFrom::Start(0));
                let _ = file.set_len(0);
                let _ = writeln!(
                    file,
                    "pid={} env={} sha={} acquired_at={}",
                    std::process::id(),
                    env,
                    short_sha,
                    now
                );
                let _ = file.sync_data();
                return Ok(LockAcquireOutcome::Acquired(Box::new(
                    FileDeployLockGuard { file, _path: path },
                )));
            }
            if Instant::now() >= deadline {
                let holder = read_holder_info(&path);
                return Ok(LockAcquireOutcome::Busy {
                    holder,
                    waited_seconds: started.elapsed().as_secs_f64(),
                });
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            std::thread::sleep(rem.min(Duration::from_millis(100)));
        }
    }
}
