//! Optional `fleet gate init --write` bootstrap adapter (gracefully no-ops when `fleet` is absent).

use std::path::Path;
use std::process::Command;

use land_core::domain::Result;
use land_core::ports::GateBootstrapPort;

use crate::which_bin;

/// Optional adapter calling `fleet gate init --repo <repo> --write` when `fleet` is on `PATH`.
#[derive(Debug, Default, Clone, Copy)]
pub struct FleetGateBootstrapAdapter;

impl GateBootstrapPort for FleetGateBootstrapAdapter {
    fn scaffold_gate(&self, repo_root: &Path) -> Result<bool> {
        let Some(fleet_bin) = which_bin("fleet") else {
            return Ok(false);
        };
        let out = Command::new(fleet_bin)
            .args(["gate", "init", "--repo"])
            .arg(repo_root)
            .arg("--write")
            .output()?;
        Ok(out.status.success() && repo_root.join("checks.toml").is_file())
    }
}
