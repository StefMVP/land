//! Multi-repo async `landd` daemon, Unix-socket instant wakeup IPC, idempotent `land init`, and `land doctor`.

pub mod daemon;
pub mod doctor;
pub mod init_repo;
pub mod ipc;
pub mod lint;
