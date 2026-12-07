//! Exclusive `flock` per `.land` state directory so two daemons never race on the same repo.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use fs2::FileExt;
use land_core::domain::{LandError, Result};

/// Guard holding an exclusive OS file lock on `<state_dir>/daemon.lock`.
#[derive(Debug)]
pub struct RepoLock {
    _file: File,
    path: PathBuf,
}

impl RepoLock {
    pub fn try_acquire(state_dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(state_dir)?;
        let path = state_dir.join("daemon.lock");
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)?;
        file.try_lock_exclusive().map_err(|_| {
            LandError::Adapter(format!(
                "another land daemon already holds {}",
                path.display()
            ))
        })?;
        let _ = file.set_len(0);
        let _ = writeln!(file, "{}", std::process::id());
        let _ = file.sync_data();
        Ok(Self { _file: file, path })
    }

    pub fn is_locked(state_dir: &Path) -> bool {
        let path = state_dir.join("daemon.lock");
        let Ok(file) = OpenOptions::new().read(true).write(true).open(&path) else {
            return false;
        };
        match file.try_lock_exclusive() {
            Ok(()) => {
                let _ = file.unlock();
                false
            }
            Err(_) => true,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}
