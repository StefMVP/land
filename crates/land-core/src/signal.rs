//! Failure-first log signal extraction and wake summary formatting.

use std::collections::HashSet;
use std::path::Path;
use std::sync::LazyLock;

use regex::Regex;
use sha2::{Digest, Sha256};

static BOILERPLATE_RE: LazyLock<Regex> = LazyLock::new(|| {
    #[allow(clippy::expect_used)]
    Regex::new(
        r"^(?:PASS\s+\S|\[land-verify\]\s+(?:selected fleet host|fleet route:|dual-host parallel verify)|check-fast:\s+\d+\s+checks\b|test result:\s+ok\b|mutant caught:)",
    )
    .expect("valid boilerplate regex")
});

static SIGNAL_RE: LazyLock<Regex> = LazyLock::new(|| {
    #[allow(clippy::expect_used)]
    Regex::new(
        r"(?:^FAIL\s|^=====\s*FAIL\b|\bFAILED\b|\bERROR\b|CONFLICT\b|AssertionError|SyntaxError|TypeError|RuntimeError|\berror(?:\[E\d+\])?:|Traceback|pre-submit FAIL|mypy ratchet|violation|cannot be modified|No such file|timed out|exit status)",
    )
    .expect("valid signal regex")
});

static REASON_PREFIX_RE: LazyLock<Regex> = LazyLock::new(|| {
    #[allow(clippy::expect_used)]
    Regex::new(
        r"^(verify_failed \(exit -?\d+\)|merge_conflict|pre_submit_failed|circuit_breaker):\s*",
    )
    .expect("valid reason prefix regex")
});

static DEPLOY_SIGNAL_RE: LazyLock<Regex> = LazyLock::new(|| {
    #[allow(clippy::expect_used)]
    Regex::new(
        r"(?:mise ERROR|(?i:not trusted)|(?i:command not found)|\bFAIL(?:ED)?\b|\bERROR\b|(?i:\bdenied\b)|No such file|timed out|exit status|failed to solve|\berror(?:\[E\d+\])?:)",
    )
    .expect("valid deploy signal regex")
});

static DETERMINISTIC_ENV_SCRIPT_RE: LazyLock<Regex> = LazyLock::new(|| {
    #[allow(clippy::expect_used)]
    Regex::new(
        r"(?i)(?:(?:^|\n)\s*(?:sh|bash|zsh|/bin/sh|/bin/bash|/usr/bin/env|exec)\b[^\n]*no such file or directory|\.sh\b[^\n]*no such file or directory)",
    )
    .expect("valid deterministic env script regex")
});

const DETERMINISTIC_ENV_TOKENS: &[&str] = &["mise error", "are not trusted", "command not found"];

const TRANSIENT_REGISTRY_TOKENS: &[&str] = &[
    "temporary failure in name resolution",
    "tls handshake timeout",
    "i/o timeout",
    "connection reset by peer",
    "unexpected eof",
    "502 bad gateway",
    "503 service unavailable",
    "504 gateway timeout",
    "context deadline exceeded",
];

/// Return true if build logs contain a transient registry/network failure signature.
pub fn is_transient_registry_error(log_text: &str) -> bool {
    let low = log_text.to_ascii_lowercase();
    TRANSIENT_REGISTRY_TOKENS
        .iter()
        .any(|tok| low.contains(tok))
}

/// Return true if deploy build logs show a deterministic environment/config error
/// (untrusted `mise.toml`, missing command, missing build script) that should not be retried.
pub fn is_deterministic_env_error(log_text: &str) -> bool {
    let low = log_text.to_ascii_lowercase();
    DETERMINISTIC_ENV_TOKENS.iter().any(|tok| low.contains(tok))
        || DETERMINISTIC_ENV_SCRIPT_RE.is_match(log_text)
}

/// Extract deduplicated high-signal deploy failure lines in order of appearance.
pub fn extract_deploy_failure_lines(text: &str, max_lines: usize) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() || is_boilerplate(line) {
            continue;
        }
        if DEPLOY_SIGNAL_RE.is_match(line) && seen.insert(line.to_owned()) {
            out.push(line.to_owned());
            if out.len() >= max_lines {
                break;
            }
        }
    }
    out
}

/// Truncate deploy failure output to `max_chars` while preserving high-signal error lines first
/// before the tail so trailing Docker buildx / push noise cannot bury the root failure.
pub fn format_deploy_failure_summary(output: &str, max_chars: usize) -> String {
    let raw = output.trim();
    if raw.chars().count() <= max_chars {
        return raw.to_owned();
    }
    let sig = extract_deploy_failure_lines(raw, 20);
    if sig.is_empty() {
        return tail_chars(raw, max_chars).to_owned();
    }
    let header = sig.join("\n");
    if header.chars().count() >= max_chars {
        return head_chars(&header, max_chars).to_owned();
    }
    let sep = "\n--- tail ---\n";
    let remaining = max_chars.saturating_sub(header.chars().count() + sep.chars().count());
    if remaining < 80 {
        return header;
    }
    let tail = tail_chars(raw, remaining);
    if header.contains(tail) {
        return header;
    }
    format!("{header}{sep}{tail}")
}

/// Return true if a line matches noisy PASS/routing boilerplate.
pub fn is_boilerplate(line: &str) -> bool {
    BOILERPLATE_RE.is_match(line.trim())
}

/// Extract deduplicated high-signal failure lines in order, skipping PASS/routing boilerplate.
pub fn extract_failure_lines(text: &str, max_lines: usize) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() || is_boilerplate(line) {
            continue;
        }
        if SIGNAL_RE.is_match(line) && seen.insert(line.to_owned()) {
            out.push(line.to_owned());
            if out.len() >= max_lines {
                break;
            }
        }
    }
    out
}

/// Format verification failure output with high-signal failure lines first, log pointer, and filtered tail.
pub fn format_failure_summary(output: &str, log_path: Option<&Path>, max_chars: usize) -> String {
    let raw = output.trim();
    let sig = extract_failure_lines(raw, 20);
    let mut header_parts = Vec::new();
    if !sig.is_empty() {
        header_parts.push(sig.join("\n"));
    }
    if let Some(p) = log_path {
        header_parts.push(format!("log: {}", p.display()));
    }
    let header = header_parts.join("\n");
    let header = header.trim();

    let filtered_lines: Vec<&str> = raw
        .lines()
        .filter(|ln| !ln.trim().is_empty() && !is_boilerplate(ln))
        .collect();
    let filtered = filtered_lines.join("\n");
    let filtered = filtered.trim();

    if header.is_empty() {
        let src = if filtered.is_empty() { raw } else { filtered };
        return tail_chars(src, max_chars).to_owned();
    }
    if header.chars().count() >= max_chars {
        return head_chars(header, max_chars).to_owned();
    }
    let remaining = max_chars.saturating_sub(header.chars().count() + 2);
    if filtered.is_empty() || remaining < 80 {
        return header.to_owned();
    }
    let tail = tail_chars(filtered, remaining);
    if header.contains(tail) {
        return header.to_owned();
    }
    format!("{header}\n\n{tail}")
}

/// Build a failure-first one-line wake summary so terminal wakes never show only PASS headers.
pub fn format_wake_reason(reason: &str, max_chars: usize) -> String {
    let text = if reason.trim().is_empty() {
        "rejected"
    } else {
        reason.trim()
    };

    let (prefix, body) = if let Some(m) = REASON_PREFIX_RE.find(text) {
        (&text[..m.end()], &text[m.end()..])
    } else {
        ("", text)
    };

    let log_hint = body
        .lines()
        .map(str::trim)
        .find(|s| s.starts_with("log: "))
        .unwrap_or("");

    let sig = extract_failure_lines(body, 4);
    let core = if sig.is_empty() {
        let non_boiler: Vec<&str> = body
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !is_boilerplate(l) && !l.starts_with("log: "))
            .collect();
        if non_boiler.is_empty() {
            body.replace('\n', " ").trim().to_owned()
        } else {
            let start = non_boiler.len().saturating_sub(2);
            non_boiler[start..].join(" | ")
        }
    } else {
        sig.join(" | ")
    };

    let mut combined = format!("{prefix}{core}");
    if !log_hint.is_empty()
        && !combined.contains(log_hint)
        && combined.chars().count() + log_hint.chars().count() + 3 <= max_chars
    {
        combined = format!("{combined} ({log_hint})");
    }
    head_chars(&combined, max_chars).to_owned()
}

/// 16-hex-char SHA-256 digest matching Python `receipt.sha256_text`.
pub fn sha256_short(text: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(text.as_bytes());
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(16);
    for byte in &digest[..8] {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

/// UTF-8-safe prefix slice of at most `max_chars` Unicode scalar values.
pub fn head_chars(s: &str, max_chars: usize) -> &str {
    match s.char_indices().nth(max_chars) {
        Some((idx, _)) => &s[..idx],
        None => s,
    }
}

/// UTF-8-safe suffix slice of at most `max_chars` Unicode scalar values.
pub fn tail_chars(s: &str, max_chars: usize) -> &str {
    if max_chars == 0 {
        return "";
    }
    let total = s.chars().count();
    if total <= max_chars {
        return s;
    }
    let skip = total - max_chars;
    match s.char_indices().nth(skip) {
        Some((idx, _)) => &s[idx..],
        None => "",
    }
}
