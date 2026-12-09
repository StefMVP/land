//! Coverage-guided property-based testing harness for `land-core` and `land-adapters`.

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::PathBuf;
    use std::str::FromStr;

    use ephyra::prelude::*;
    use land_adapters::pre_push_gate::RepoGuardAdapter;
    use land_adapters::verifier::build_fleet_git_mirror_args;
    use land_core::domain::{
        BatchStatus, BisectMode, DeployStatus, LandConfig, PipelineMode, PrePushGateMode,
        PriorityTier, SubmissionStatus, VerifyAdapterKind, WorktreeMode, round3, tier_cap,
    };
    use land_core::ports::VerifyRequest;
    use land_core::signal::{
        extract_deploy_failure_lines, extract_failure_lines, format_deploy_failure_summary,
        format_failure_summary, format_wake_reason, head_chars, is_boilerplate,
        is_deterministic_env_error, is_transient_registry_error, sha256_short, tail_chars,
    };
    use land_core::store::{EnqueueParams, QueueDb};

    // -----------------------------------------------------------------------
    // 1. land-core::signal properties
    // -----------------------------------------------------------------------

    #[ephyra::test(tests = 300)]
    fn signal_utf8_slicing_and_sha256_short(s: String, limit: u16) -> bool {
        let cap = usize::from(limit % 512);
        let h = head_chars(&s, cap);
        let t = tail_chars(&s, cap);
        let total = s.chars().count();
        let expected_len = total.min(cap);

        if h.chars().count() != expected_len || t.chars().count() != expected_len {
            return false;
        }
        if !s.starts_with(h) || !s.ends_with(t) {
            return false;
        }
        let digest = sha256_short(&s);
        digest.len() == 16
            && digest
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    }

    #[ephyra::test(tests = 300)]
    fn signal_failure_summary_respects_budget(
        lines: Vec<String>,
        max_chars_raw: u16,
        with_log: bool,
    ) -> bool {
        let max_chars = usize::from(max_chars_raw % 2048).max(1);
        let input = lines.join("\n");
        let log_path = with_log.then(|| PathBuf::from("/tmp/verify.log"));

        let summary = format_failure_summary(&input, log_path.as_deref(), max_chars);
        let deploy_summary = format_deploy_failure_summary(&input, max_chars);
        let wake = format_wake_reason(&input, max_chars);

        let _ = extract_failure_lines(&input, 10);
        let _ = extract_deploy_failure_lines(&input, 10);

        summary.chars().count() <= max_chars
            && deploy_summary.chars().count() <= max_chars
            && wake.chars().count() <= max_chars
    }

    #[ephyra::test(tests = 300)]
    fn signal_classifiers_detect_known_signatures_case_insensitively(
        prefix: String,
        suffix: String,
        kind: u8,
        uppercase: bool,
    ) -> bool {
        let det_tokens = [
            "mise ERROR: config is not trusted",
            "config files in /work are not trusted",
            "sh: 1: cargo: command not found",
            "bash: ./scripts/build.sh: No such file or directory",
        ];
        let trans_tokens = [
            "Temporary failure in name resolution",
            "TLS handshake timeout",
            "i/o timeout",
            "connection reset by peer",
            "unexpected EOF",
            "502 Bad Gateway",
            "503 Service Unavailable",
            "504 Gateway Timeout",
            "context deadline exceeded",
        ];

        if kind % 2 == 0 {
            let tok = det_tokens[usize::from(kind / 2) % det_tokens.len()];
            let rendered = if uppercase {
                tok.to_ascii_uppercase()
            } else {
                tok.to_ascii_lowercase()
            };
            let log = format!("{prefix}\n{rendered}\n{suffix}");
            if !is_deterministic_env_error(&log) {
                return false;
            }
            // High-signal deploy summary must preserve the failure line when budget is generous.
            let summary = format_deploy_failure_summary(&log, 4000);
            !summary.is_empty()
        } else {
            let tok = trans_tokens[usize::from(kind / 2) % trans_tokens.len()];
            let rendered = if uppercase {
                tok.to_ascii_uppercase()
            } else {
                tok.to_ascii_lowercase()
            };
            let log = format!("{prefix}\n{rendered}\n{suffix}");
            is_transient_registry_error(&log)
        }
    }

    #[ephyra::test(tests = 200)]
    fn signal_boilerplate_lines_filtered_from_extracted_failures(noise: String) -> bool {
        let clean_noise = noise.replace('\n', " ");
        let pass_line = format!("PASS lint {clean_noise}");
        let fail_line = format!("FAIL unit_test {clean_noise}");
        let combined = format!("{pass_line}\n{fail_line}");
        let extracted = extract_failure_lines(&combined, 10);
        is_boilerplate(&pass_line)
            && !is_boilerplate(&fail_line)
            && extracted.iter().all(|l| !is_boilerplate(l))
            && extracted.iter().any(|l| l.starts_with("FAIL unit_test"))
    }

    // -----------------------------------------------------------------------
    // 2. land-core::domain properties
    // -----------------------------------------------------------------------

    #[ephyra::test(tests = 300)]
    fn domain_status_enums_and_roundtrips(choice: u8, unknown: String) -> bool {
        let sub_statuses = [
            SubmissionStatus::Queued,
            SubmissionStatus::Verifying,
            SubmissionStatus::Landed,
            SubmissionStatus::Rejected,
            SubmissionStatus::Cancelled,
        ];
        let s = sub_statuses[usize::from(choice) % sub_statuses.len()];
        if SubmissionStatus::from_str(s.as_str()).ok() != Some(s) {
            return false;
        }
        let expected_terminal = matches!(
            s,
            SubmissionStatus::Landed | SubmissionStatus::Rejected | SubmissionStatus::Cancelled
        );
        if s.is_terminal() != expected_terminal {
            return false;
        }

        let batch_statuses = [
            BatchStatus::Verifying,
            BatchStatus::Landed,
            BatchStatus::Failed,
            BatchStatus::StaleBase,
            BatchStatus::Interrupted,
        ];
        let b = batch_statuses[usize::from(choice) % batch_statuses.len()];
        if BatchStatus::from_str(b.as_str()).ok() != Some(b) {
            return false;
        }

        let deploy_statuses = [
            DeployStatus::Running,
            DeployStatus::Succeeded,
            DeployStatus::ShadowBuilt,
            DeployStatus::Blocked,
            DeployStatus::BuildFailed,
            DeployStatus::ReleaseFailed,
            DeployStatus::Interrupted,
        ];
        let d = deploy_statuses[usize::from(choice) % deploy_statuses.len()];
        if DeployStatus::from_str(d.as_str()).ok() != Some(d) {
            return false;
        }

        let tiers = [
            PriorityTier::Normal,
            PriorityTier::Deploy,
            PriorityTier::Hotfix,
            PriorityTier::EmergencyDeploy,
        ];
        let t = tiers[usize::from(choice) % tiers.len()];
        if PriorityTier::from_str(t.as_str()).ok() != Some(t) {
            return false;
        }

        // Arbitrary unknown string with sentinel prefix must fail parsing cleanly without panicking.
        let bogus = format!("__invalid__{unknown}");
        SubmissionStatus::from_str(&bogus).is_err()
            && BatchStatus::from_str(&bogus).is_err()
            && DeployStatus::from_str(&bogus).is_err()
            && PriorityTier::from_str(&bogus).is_err()
    }

    #[ephyra::test(tests = 400)]
    fn domain_tier_cap_isolates_priority_bands(raw_prio: u16) -> bool {
        let p = i64::from(raw_prio % 1000);
        let cap = tier_cap(p);
        let band_start = (p / 100) * 100;
        let next_band_start = band_start + 100;

        // Bisect priority bumps (p + 1, p + 2) clamped by tier_cap never cross into the next tier.
        let bumped = cap.min(p + 2);
        cap >= p
            && cap == band_start + 99
            && cap < next_band_start
            && bumped >= p
            && bumped < next_band_start
            && round3(1.23456).is_finite()
    }

    #[ephyra::test(tests = 200)]
    fn domain_land_config_backward_compat_and_explicit_modes(
        no_ephemeral: bool,
        parallel_bisect: bool,
        speculative_pipeline: bool,
    ) -> bool {
        let legacy_json = serde_json::json!({
            "mirror_path": "/tmp/mirror.git",
            "remote_url": "git@github.com:acme/shop.git",
            "branch": "main",
            "db_path": "/tmp/queue.db",
            "signing_key_path": "/tmp/land_ed25519",
            "no_ephemeral_worktree": no_ephemeral,
            "parallel_bisect": parallel_bisect,
            "speculative_pipeline": speculative_pipeline
        });
        let Ok(cfg) = serde_json::from_value::<LandConfig>(legacy_json) else {
            return false;
        };

        let wt_ok = cfg.worktree_mode()
            == if no_ephemeral {
                WorktreeMode::InPlaceMirror
            } else {
                WorktreeMode::Ephemeral
            };
        let bi_ok = cfg.bisect_mode()
            == if parallel_bisect {
                BisectMode::Parallel
            } else {
                BisectMode::Sequential
            };
        let pipe_ok = cfg.pipeline_mode()
            == if speculative_pipeline {
                PipelineMode::Speculative
            } else {
                PipelineMode::Serial
            };
        let defaults_ok = cfg.verify_adapter == VerifyAdapterKind::Local
            && cfg.pre_push_gate == PrePushGateMode::Private;

        let Ok(roundtrip) = serde_json::to_value(&cfg) else {
            return false;
        };
        let keys_preserved = roundtrip["no_ephemeral_worktree"] == no_ephemeral
            && roundtrip["parallel_bisect"] == parallel_bisect
            && roundtrip["speculative_pipeline"] == speculative_pipeline;

        wt_ok && bi_ok && pipe_ok && defaults_ok && keys_preserved
    }

    // -----------------------------------------------------------------------
    // 3. land-core::store (QueueDb) stateful invariants
    // -----------------------------------------------------------------------

    #[derive(Debug, Clone, Arbitrary)]
    enum QueueOp {
        Enqueue { tier: u8, with_session: bool },
        StartBatch { max_batch: u8 },
        LandActiveBatch,
        FailAndBisectActiveBatch,
        CrashRecover,
        CancelOne { idx: u8 },
        FlushNotifications,
    }

    #[ephyra::test(tests = 150)]
    fn store_stateful_queue_circuit_breaker_and_notifications(ops: Vec<QueueOp>) -> bool {
        let Ok(tmp) = tempfile::tempdir() else {
            return false;
        };
        let Ok(db) = QueueDb::open(&tmp.path().join("queue.db")) else {
            return false;
        };
        let max_interrupts = 3u32;
        let mut now = 1000.0;
        let mut seq = 0u64;
        let mut all_ids: Vec<i64> = Vec::new();
        let mut active_batch: Option<(i64, Vec<i64>)> = None;
        let mut notified_ids: BTreeSet<i64> = BTreeSet::new();

        for op in ops.into_iter().take(40) {
            now += 1.0;
            match op {
                QueueOp::Enqueue { tier, with_session } => {
                    seq += 1;
                    let prio = match tier % 4 {
                        0 => PriorityTier::Normal.priority_value(),
                        1 => PriorityTier::Deploy.priority_value(),
                        2 => PriorityTier::Hotfix.priority_value(),
                        _ => PriorityTier::EmergencyDeploy.priority_value(),
                    };
                    let sha = format!("sha-{seq:04}");
                    let rf = format!("refs/land/sub/{sha}");
                    let sess = if with_session { "sess-1" } else { "" };
                    let Ok(id) = db.enqueue(&EnqueueParams {
                        commit_sha: &sha,
                        source_ref: &rf,
                        agent: "pbt",
                        title: &sha,
                        proof_ref: "",
                        lane: "default",
                        priority: prio,
                        notify_session: sess,
                        trace_id: None,
                        now,
                    }) else {
                        return false;
                    };
                    all_ids.push(id);
                }
                QueueOp::StartBatch { max_batch } => {
                    if active_batch.is_some() {
                        continue;
                    }
                    let limit = usize::from(max_batch % 4) + 1;
                    let Ok(queued) = db.next_queued(limit, Some("default"), &[]) else {
                        return false;
                    };
                    // Priority ordering invariant: descending priority.
                    for win in queued.windows(2) {
                        if win[0].priority < win[1].priority {
                            return false;
                        }
                    }
                    if !queued.is_empty() {
                        let ids: Vec<i64> = queued.iter().map(|s| s.id).collect();
                        let Ok(bid) = db.create_batch("base", "tip", &ids, None, now) else {
                            return false;
                        };
                        active_batch = Some((bid, ids));
                    }
                }
                QueueOp::LandActiveBatch => {
                    if let Some((bid, ids)) = active_batch.take() {
                        let mut shas = BTreeMap::new();
                        for &id in &ids {
                            shas.insert(id, format!("landed-{bid}-{id}"));
                        }
                        if db
                            .finish_batch(bid, BatchStatus::Landed, 0.1, 0, "ok", now)
                            .is_err()
                            || db.mark_landed(&ids, &shas, now).is_err()
                        {
                            return false;
                        }
                    }
                }
                QueueOp::FailAndBisectActiveBatch => {
                    if let Some((bid, ids)) = active_batch.take() {
                        if db
                            .finish_batch(bid, BatchStatus::Failed, 0.1, 1, "fail", now)
                            .is_err()
                        {
                            return false;
                        }
                        if ids.len() == 1 {
                            if db.mark_rejected(ids[0], "verify_failed", now).is_err() {
                                return false;
                            }
                        } else {
                            let mut max_p = 0i64;
                            for &id in &ids {
                                if let Ok(Some(sub)) = db.get_submission(id) {
                                    max_p = max_p.max(sub.priority);
                                }
                            }
                            let cap = tier_cap(max_p);
                            let mid = ids.len() / 2;
                            if db
                                .requeue_for_bisect(&ids[..mid], cap.min(max_p + 2), now)
                                .is_err()
                                || db
                                    .requeue_for_bisect(&ids[mid..], cap.min(max_p + 1), now)
                                    .is_err()
                            {
                                return false;
                            }
                        }
                    }
                }
                QueueOp::CrashRecover => {
                    active_batch = None;
                    if db.recover_in_flight(max_interrupts, now).is_err() {
                        return false;
                    }
                }
                QueueOp::CancelOne { idx } => {
                    if all_ids.is_empty() {
                        continue;
                    }
                    let id = all_ids[usize::from(idx) % all_ids.len()];
                    let Ok(Some(before)) = db.get_submission(id) else {
                        return false;
                    };
                    let res = db.cancel_submission(id, "pbt cancel", now);
                    if before.status == SubmissionStatus::Queued {
                        if res.is_err() {
                            return false;
                        }
                    } else if res.is_ok() {
                        return false;
                    }
                }
                QueueOp::FlushNotifications => {
                    let Ok(pending) = db.pending_notifications() else {
                        return false;
                    };
                    for sub in pending {
                        // Pending notifications must only be terminal, unnotified, with a session.
                        if !sub.status.is_terminal()
                            || sub.notify_session.is_empty()
                            || sub.notified_at.is_some()
                            || notified_ids.contains(&sub.id)
                        {
                            return false;
                        }
                        if db.mark_notified(sub.id, now).is_err() {
                            return false;
                        }
                        notified_ids.insert(sub.id);
                    }
                }
            }

            // Global invariants checked after every single step:
            for &id in &all_ids {
                let Ok(Some(sub)) = db.get_submission(id) else {
                    return false;
                };
                if sub.interrupt_count > max_interrupts {
                    return false;
                }
                if sub.interrupt_count == max_interrupts && sub.status != SubmissionStatus::Rejected
                {
                    return false;
                }
            }
        }
        true
    }

    // -----------------------------------------------------------------------
    // 4. land-adapters::pre_push_gate::RepoGuardAdapter::extract_owner_repo
    // -----------------------------------------------------------------------

    #[ephyra::test(tests = 400)]
    fn pre_push_gate_extract_owner_repo_arbitrary_never_panics(url: String) -> bool {
        if let Some(parsed) = RepoGuardAdapter::extract_owner_repo(&url) {
            let mut parts = parsed.split('/');
            let owner = parts.next().unwrap_or("");
            let repo = parts.next().unwrap_or("");
            !owner.is_empty() && !repo.is_empty() && parts.next().is_none()
        } else {
            true
        }
    }

    #[ephyra::test(tests = 400)]
    fn pre_push_gate_extract_owner_repo_parses_any_github_owner(
        owner_raw: String,
        repo_raw: String,
        use_ssh: bool,
        with_dot_git: bool,
    ) -> bool {
        let clean = |s: &str| -> String {
            s.chars()
                .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
                .take(24)
                .collect()
        };
        let owner = clean(&owner_raw);
        let repo = clean(&repo_raw);
        if owner.is_empty() || repo.is_empty() {
            return true;
        }
        let suffix = if with_dot_git { ".git" } else { "" };
        let url = if use_ssh {
            format!("git@github.com:{owner}/{repo}{suffix}")
        } else {
            format!("https://github.com/{owner}/{repo}{suffix}")
        };
        let expected = format!("{owner}/{repo}");
        let github_ok = RepoGuardAdapter::extract_owner_repo(&url).as_deref() == Some(&expected);
        let non_github = format!("https://gitlab.example.com/{owner}/{repo}{suffix}");
        let non_github_ok = RepoGuardAdapter::extract_owner_repo(&non_github).is_none();
        github_ok && non_github_ok
    }

    // -----------------------------------------------------------------------
    // 5. land-adapters::verifier::build_fleet_git_mirror_args
    // -----------------------------------------------------------------------

    #[ephyra::test(tests = 300)]
    fn verifier_fleet_git_mirror_args_contract(
        repo_raw: String,
        base_raw: String,
        tip_raw: String,
        in_place: bool,
    ) -> bool {
        let clean = |s: &str, fallback: &str| -> String {
            let v: String = s
                .chars()
                .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
                .take(24)
                .collect();
            if v.is_empty() { fallback.to_owned() } else { v }
        };
        let repo = clean(&repo_raw, "repo");
        let base = clean(&base_raw, "aaaa");
        let tip = clean(&tip_raw, "bbbb");
        let mirror = PathBuf::from(format!("/srv/{repo}/.land/mirror.git"));
        let req = VerifyRequest {
            mirror: mirror.clone(),
            base_sha: base.clone(),
            tip_sha: tip.clone(),
            verify_cmd: "check --base {base} --head {head} --wt {worktree} --m {mirror}".to_owned(),
            worktree_mode: if in_place {
                WorktreeMode::InPlaceMirror
            } else {
                WorktreeMode::Ephemeral
            },
            slot: None,
            repo_name: repo.clone(),
            trace_id: None,
        };
        let argv = build_fleet_git_mirror_args(&req);
        let mirror_s = mirror.to_string_lossy().into_owned();
        let expected_cmd = format!("check --base {base} --head {tip} --wt . --m {mirror_s}");
        argv.len() == 16
            && argv[0] == "job"
            && argv[1] == "run"
            && argv[2] == "--repo"
            && argv[3] == repo
            && argv[4] == "--check"
            && argv[5] == "land-verify"
            && argv[6] == "--git-mirror"
            && argv[7] == mirror_s
            && argv[8] == "--rev"
            && argv[9] == tip
            && argv[10] == "--git-base"
            && argv[11] == base
            && argv[12] == "--"
            && argv[13] == "sh"
            && argv[14] == "-c"
            && argv[15] == expected_cmd
            && !argv.iter().any(|a| a == "--workdir")
    }
}
