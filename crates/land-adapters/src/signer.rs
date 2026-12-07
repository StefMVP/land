//! OpenSSH `ssh-keygen -Y` Ed25519 receipt signer (100% wire-compatible with existing `.land` keys/notes).

use std::collections::BTreeMap;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use land_core::domain::{LandError, Result};
use land_core::ports::ReceiptSignerPort;
use serde_json::{Map, Value};

pub const NAMESPACE: &str = "land-receipt-v1";

/// Canonical compact JSON payload with sorted keys (matching Python `json.dumps(..., sort_keys=True, separators=(",", ":"))`).
pub fn canonical_payload(receipt: &Value) -> Result<Vec<u8>> {
    let Some(obj) = receipt.as_object() else {
        return Err(LandError::InvalidArg(
            "receipt must be a JSON object".to_owned(),
        ));
    };
    let mut sorted: BTreeMap<&str, Value> = BTreeMap::new();
    for (k, v) in obj {
        if k != "signature" {
            sorted.insert(k.as_str(), sort_json(v));
        }
    }
    Ok(serde_json::to_vec(&sorted)?)
}

fn sort_json(v: &Value) -> Value {
    match v {
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by(|a, b| a.0.cmp(b.0));
            let mut out = Map::new();
            for (k, val) in entries {
                out.insert(k.clone(), sort_json(val));
            }
            Value::Object(out)
        }
        Value::Array(arr) => Value::Array(arr.iter().map(sort_json).collect()),
        other => other.clone(),
    }
}

/// Real OpenSSH `ssh-keygen -Y` receipt signer adapter.
#[derive(Debug, Default, Clone, Copy)]
pub struct SshKeygenSigner;

impl ReceiptSignerPort for SshKeygenSigner {
    fn ensure_signing_key(&self, key_path: &Path) -> Result<(PathBuf, PathBuf)> {
        let pub_path = PathBuf::from(format!("{}.pub", key_path.display()));
        if let Some(parent) = key_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if !key_path.exists() {
            let out = Command::new("ssh-keygen")
                .args(["-t", "ed25519", "-N", "", "-C", "land-bot", "-f"])
                .arg(key_path)
                .output()?;
            if !out.status.success() {
                return Err(LandError::Adapter(format!(
                    "ssh-keygen failed: {}",
                    String::from_utf8_lossy(&out.stderr).trim()
                )));
            }
            let _ = std::fs::set_permissions(key_path, std::fs::Permissions::from_mode(0o600));
        }
        Ok((key_path.to_path_buf(), pub_path))
    }

    fn sign_receipt(&self, payload: &Value, key_path: &Path) -> Result<Value> {
        let bytes = canonical_payload(payload)?;
        let tmp = tempfile::tempdir()?;
        let msg_path = tmp.path().join("receipt.json");
        std::fs::write(&msg_path, &bytes)?;
        let out = Command::new("ssh-keygen")
            .args(["-Y", "sign", "-f"])
            .arg(key_path)
            .args(["-n", NAMESPACE])
            .arg(&msg_path)
            .output()?;
        if !out.status.success() {
            return Err(LandError::Adapter(format!(
                "ssh-keygen sign failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        let sig = std::fs::read_to_string(tmp.path().join("receipt.json.sig"))?;
        let mut signed = payload.clone();
        if let Some(obj) = signed.as_object_mut() {
            obj.insert("signature".to_owned(), Value::String(sig));
        }
        Ok(signed)
    }

    fn verify_receipt(
        &self,
        receipt: &Value,
        pub_key_path: &Path,
        expected_tree_sha: Option<&str>,
    ) -> Result<(bool, String)> {
        let Some(sig) = receipt.get("signature").and_then(Value::as_str) else {
            return Ok((false, "missing signature".to_owned()));
        };
        if sig.trim().is_empty() {
            return Ok((false, "missing signature".to_owned()));
        }
        if let Some(expected) = expected_tree_sha {
            let actual = receipt
                .get("tree_sha")
                .and_then(Value::as_str)
                .unwrap_or("");
            if actual != expected {
                return Ok((
                    false,
                    format!("tree_sha mismatch: receipt={actual} expected={expected}"),
                ));
            }
        }
        let pub_text = std::fs::read_to_string(pub_key_path)?;
        let payload = canonical_payload(receipt)?;
        let tmp = tempfile::tempdir()?;
        let allowed = tmp.path().join("allowed_signers");
        let sig_path = tmp.path().join("receipt.json.sig");
        std::fs::write(&allowed, format!("land-bot {}\n", pub_text.trim()))?;
        std::fs::write(&sig_path, sig)?;

        let mut child = Command::new("ssh-keygen")
            .args(["-Y", "verify", "-f"])
            .arg(&allowed)
            .args(["-I", "land-bot", "-n", NAMESPACE, "-s"])
            .arg(&sig_path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(&payload);
        }
        let out = child.wait_with_output()?;
        if !out.status.success() {
            let err = String::from_utf8_lossy(&out.stderr).trim().to_owned();
            return Ok((
                false,
                if err.is_empty() {
                    "signature invalid".to_owned()
                } else {
                    err
                },
            ));
        }
        Ok((true, "ok".to_owned()))
    }
}
