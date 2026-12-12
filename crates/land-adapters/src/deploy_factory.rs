//! Shared adapter wiring factory constructing a configured `DeployEngine` from `DeployEnvConfig`.
//!
//! Used by both `land-daemon` and `land-cli` so declarative `.land/config.json` environments
//! behave identically whether invoked automatically by `landd` or explicitly from the CLI.

use std::path::Path;
use std::sync::Arc;

use land_core::deploy::DeployEngine;
use land_core::domain::{
    BuilderSpec, DeployEnvConfig, DeployLockSpec, LandConfig, LandError, ProofPublisherSpec,
    ReleaserSpec, Result,
};
use land_core::ports::{
    BuildResult, BuilderPort, DeployGatePort, DeployLockPort, NoopDeployGate, NoopDeployLock,
    NoopProofPublisher, ProofPublisherPort, ReleaseResult, ReleaserPort, SystemClock,
};
use land_git::CliGitAdapter;
use serde_json::Value;

use crate::deploy_binary::{CargoReleaseBuilder, SystemdBinaryReleaser};
use crate::deploy_gate::CompositeDeployGateAdapter;
use crate::deploy_lock::FileDeployLockAdapter;
use crate::deploy_proof::GithubCommitStatusPublisher;
use crate::deploy_shell::{ShellBuilderAdapter, ShellReleaserAdapter};
use crate::deploy_ssh_manifest::SshManifestReleaser;
use crate::signer::SshKeygenSigner;

/// Closed enum dispatching to any configured [`BuilderPort`] adapter.
#[derive(Debug, Clone)]
pub enum DynamicBuilder {
    Shell(ShellBuilderAdapter),
    CargoRelease(CargoReleaseBuilder),
    None,
}

impl BuilderPort for DynamicBuilder {
    fn build(
        &self,
        mirror: &Path,
        commit_sha: &str,
        trace_id: Option<&str>,
    ) -> Result<BuildResult> {
        match self {
            Self::Shell(b) => b.build(mirror, commit_sha, trace_id),
            Self::CargoRelease(b) => b.build(mirror, commit_sha, trace_id),
            Self::None => Err(LandError::InvalidArg(
                "environment has builder.kind = 'none'; use --promote-from or configure a builder"
                    .to_owned(),
            )),
        }
    }
}

/// Closed enum dispatching to any configured [`ReleaserPort`] adapter.
#[derive(Debug, Clone)]
pub enum DynamicReleaser {
    Shell(ShellReleaserAdapter),
    SystemdBinary(SystemdBinaryReleaser),
    SshManifest(SshManifestReleaser),
}

impl ReleaserPort for DynamicReleaser {
    fn release(
        &self,
        commit_sha: &str,
        manifest: &Value,
        trace_id: Option<&str>,
    ) -> Result<ReleaseResult> {
        match self {
            Self::Shell(r) => r.release(commit_sha, manifest, trace_id),
            Self::SystemdBinary(r) => r.release(commit_sha, manifest, trace_id),
            Self::SshManifest(r) => r.release(commit_sha, manifest, trace_id),
        }
    }
}

/// Concrete `DeployEngine` type assembled from declarative `.land/config.json` adapters.
pub type ConfiguredDeployEngine =
    DeployEngine<CliGitAdapter, DynamicBuilder, DynamicReleaser, SshKeygenSigner, SystemClock>;

fn build_releaser(spec: &ReleaserSpec) -> Option<DynamicReleaser> {
    match spec {
        ReleaserSpec::Shadow => None,
        ReleaserSpec::Shell {
            cmd,
            timeout_seconds,
        } => {
            if cmd.trim().is_empty() {
                None
            } else {
                Some(DynamicReleaser::Shell(ShellReleaserAdapter::new(
                    cmd.clone(),
                    *timeout_seconds,
                )))
            }
        }
        ReleaserSpec::SystemdBinary {
            binary_name,
            install_dir,
            symlinks,
            hosts,
            service,
            service_host,
            service_scope,
            health_seconds,
            timeout_seconds,
        } => Some(DynamicReleaser::SystemdBinary(SystemdBinaryReleaser::new(
            binary_name.clone(),
            install_dir.clone(),
            symlinks.clone(),
            hosts.clone(),
            service.clone(),
            service_host.clone(),
            *service_scope,
            *health_seconds,
            *timeout_seconds,
        ))),
        ReleaserSpec::SshManifest {
            transport,
            target,
            command,
            image_keys,
            max_attempts,
            retry_sleep_seconds,
            timeout_seconds,
        } => Some(DynamicReleaser::SshManifest(SshManifestReleaser::new(
            *transport,
            target.clone(),
            command.clone(),
            image_keys.clone(),
            *max_attempts,
            *retry_sleep_seconds,
            *timeout_seconds,
        ))),
    }
}

/// Wire a `DeployEngine` with the builder, releaser, lock, gates, and proof publisher described by `env_cfg`.
pub fn build_deploy_engine(
    land_cfg: LandConfig,
    state_dir: &Path,
    env_cfg: &DeployEnvConfig,
) -> Result<ConfiguredDeployEngine> {
    let builder = match &env_cfg.builder {
        BuilderSpec::Shell {
            cmd,
            timeout_seconds,
        } => DynamicBuilder::Shell(ShellBuilderAdapter::new(cmd.clone(), *timeout_seconds)),
        BuilderSpec::CargoRelease {
            binary,
            package,
            features,
            preflight_cmd,
            target_dir,
            timeout_seconds,
            build_mode,
            build_backend,
        } => DynamicBuilder::CargoRelease(
            CargoReleaseBuilder::new(
                state_dir.to_path_buf(),
                binary.clone(),
                package.clone(),
                features.clone(),
                preflight_cmd.clone(),
                target_dir.clone(),
                *timeout_seconds,
            )
            .with_build_mode(*build_mode, build_backend.clone()),
        ),
        BuilderSpec::None => DynamicBuilder::None,
    };
    let releaser = build_releaser(&env_cfg.releaser);

    let (lock, lock_wait): (Arc<dyn DeployLockPort>, u64) = match &env_cfg.lock {
        DeployLockSpec::None => (Arc::new(NoopDeployLock), 0),
        DeployLockSpec::File { path, wait_seconds } => (
            Arc::new(FileDeployLockAdapter::new(
                state_dir.to_path_buf(),
                path.clone(),
            )),
            *wait_seconds,
        ),
    };

    let gate: Arc<dyn DeployGatePort> = if env_cfg.gates.is_empty() {
        Arc::new(NoopDeployGate)
    } else {
        Arc::new(CompositeDeployGateAdapter::new(env_cfg.gates.clone()))
    };

    let publisher: Arc<dyn ProofPublisherPort> = match &env_cfg.proof_publisher {
        ProofPublisherSpec::None => Arc::new(NoopProofPublisher),
        ProofPublisherSpec::GithubCommitStatus {
            repo,
            context,
            description,
            target_url,
        } => Arc::new(GithubCommitStatusPublisher::new(
            repo.clone(),
            context.clone(),
            description.clone(),
            target_url.clone(),
        )),
    };

    let engine = DeployEngine::new(
        land_cfg,
        CliGitAdapter,
        builder,
        releaser,
        SshKeygenSigner,
        SystemClock,
    )?
    .with_lock(lock, lock_wait)
    .with_gate(gate)
    .with_proof_publisher(publisher);

    Ok(engine)
}
