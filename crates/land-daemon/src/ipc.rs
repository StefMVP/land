//! Lightweight newline-JSON Unix domain socket IPC between `land` CLI and `landd`.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

/// Client-to-daemon IPC requests.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum IpcRequest {
    Wake { state_dir: PathBuf },
    Reload,
    Status,
}

/// Live actor snapshot reported by `landd`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActorSnapshot {
    pub name: String,
    pub state_dir: PathBuf,
    pub locked: bool,
    pub deploy_enabled: bool,
}

/// Daemon-to-client IPC responses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum IpcResponse {
    Ok {
        detail: String,
    },
    Status {
        pid: u32,
        uptime_seconds: u64,
        actors: Vec<ActorSnapshot>,
    },
    Error {
        message: String,
    },
}

/// Best-effort async IPC request with short timeout so CLI never hangs if `landd` is offline.
pub async fn send_request(socket_path: &Path, req: &IpcRequest) -> Option<IpcResponse> {
    let connect =
        tokio::time::timeout(Duration::from_millis(250), UnixStream::connect(socket_path))
            .await
            .ok()?
            .ok()?;
    let (reader, mut writer) = connect.into_split();
    let mut line = serde_json::to_string(req).ok()?;
    line.push('\n');
    tokio::time::timeout(
        Duration::from_millis(250),
        writer.write_all(line.as_bytes()),
    )
    .await
    .ok()?
    .ok()?;
    let _ = writer.shutdown().await;
    let mut buf = String::new();
    let mut br = BufReader::new(reader);
    tokio::time::timeout(Duration::from_millis(400), br.read_line(&mut buf))
        .await
        .ok()?
        .ok()?;
    serde_json::from_str(buf.trim()).ok()
}

/// Synchronous helper for CLI commands (`submit`, `promote`, `cancel`, `init`) to ping `landd`.
pub fn ping_sync(socket_path: &Path, req: &IpcRequest) -> Option<IpcResponse> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .ok()?;
    rt.block_on(send_request(socket_path, req))
}
