//! Optional external adapters (local shell, optional `fleet`, optional `hc`, OpenSSH `ssh-keygen`, `flock`).

pub mod deploy_binary;
pub mod deploy_factory;
pub mod deploy_gate;
pub mod deploy_lock;
pub mod deploy_proof;
pub mod deploy_shell;
pub mod deploy_ssh_manifest;
pub mod gate_bootstrap;
pub mod lock;
pub mod notifier;
pub mod pre_push_gate;
pub mod pre_submit;
pub mod signer;
pub mod verifier;

use std::path::PathBuf;

/// Locate an executable on `PATH` without external crate dependencies.
pub fn which_bin(name: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(name);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}
