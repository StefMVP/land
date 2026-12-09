//! Silent-revert guard: find submissions that undo recently landed work without naming it.
//!
//! A stale index or checkout (for example `git reset --soft` onto a newer base with old files in
//! the index) produces a commit whose diff removes the lines a recent commit added and puts back
//! the lines it replaced. Land applies only `commit^..commit`, so that diff lands as an unnamed
//! revert. A deliberate revert names the commit (`Reverts: <sha>` or git's
//! `This reverts commit <sha>.`) and passes.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;

/// Landed commits younger than this are protected against silent reverts.
pub const SILENT_REVERT_WINDOW_SECONDS: f64 = 24.0 * 3600.0;

/// A file counts as reverted when the submission puts back at least this many of the lines a
/// recent commit removed or replaced in it (fewer is too weak to tell from a coincidence)...
pub const MIN_RESTORED_LINES: usize = 3;

/// ...and at least this share (percent) of them.
pub const MIN_UNDONE_PERCENT: usize = 50;

/// Lines one commit adds and removes in one file (from a zero-context diff).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileDelta {
    pub added: Vec<String>,
    pub removed: Vec<String>,
}

/// Per-path line changes of one commit.
pub type CommitDelta = BTreeMap<String, FileDelta>;

/// A commit already on the target branch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LandedCommit {
    pub sha: String,
    pub subject: String,
    pub delta: CommitDelta,
}

/// What the guard reads for one submission.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RevertInputs {
    /// Full commit message of the submission.
    pub message: String,
    /// Diff of the submission against its parent.
    pub delta: CommitDelta,
    /// Recent commits in the submission's base that touch the same paths, newest first.
    pub recent: Vec<LandedCommit>,
}

/// One reverted file of a recent commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevertedFile {
    pub path: String,
    pub counts: RevertedFileCounts,
}

/// A recent landed commit that the submission reverts without naming it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SilentRevert {
    pub sha: String,
    pub subject: String,
    pub files: Vec<RevertedFile>,
}

/// Parse `git diff -U0` / `git log -p -U0` file sections into per-path added and removed lines.
/// Header lines (`diff --git`, `---`, `+++`, `index`) are not content; renames are expected off.
pub fn parse_zero_context_diff(diff: &str) -> CommitDelta {
    let mut delta = CommitDelta::new();
    let mut path: Option<String> = None;
    let mut old_path: Option<String> = None;
    let mut in_hunk = false;
    for line in diff.lines() {
        if line.starts_with("diff --git ") {
            path = None;
            old_path = None;
            in_hunk = false;
            continue;
        }
        if !in_hunk {
            if let Some(p) = line.strip_prefix("--- ") {
                old_path = header_path(p, "a/");
            } else if let Some(p) = line.strip_prefix("+++ ") {
                path = header_path(p, "b/").or_else(|| old_path.clone());
            } else if line.starts_with("@@") {
                in_hunk = path.is_some();
            }
            continue;
        }
        if line.starts_with("@@") {
            continue;
        }
        let Some(p) = path.as_ref() else { continue };
        if let Some(added) = line.strip_prefix('+') {
            delta
                .entry(p.clone())
                .or_default()
                .added
                .push(added.to_owned());
        } else if let Some(removed) = line.strip_prefix('-') {
            delta
                .entry(p.clone())
                .or_default()
                .removed
                .push(removed.to_owned());
        }
    }
    delta
}

fn header_path(raw: &str, prefix: &str) -> Option<String> {
    let raw = raw.trim_end_matches(['\r', '\n']);
    if raw == "/dev/null" {
        return None;
    }
    let raw = unquote_c_style(raw);
    Some(raw.strip_prefix(prefix).unwrap_or(&raw).to_owned())
}

/// Undo git's C-style path quoting (`"b/q\"x\tz\303\251"`); unquoted input is returned as is.
fn unquote_c_style(raw: &str) -> String {
    let Some(inner) = raw.strip_prefix('"').and_then(|r| r.strip_suffix('"')) else {
        return raw.to_owned();
    };
    let mut bytes = Vec::with_capacity(inner.len());
    let mut it = inner.bytes().peekable();
    while let Some(b) = it.next() {
        if b != b'\\' {
            bytes.push(b);
            continue;
        }
        match it.next() {
            Some(b'n') => bytes.push(b'\n'),
            Some(b't') => bytes.push(b'\t'),
            Some(b'r') => bytes.push(b'\r'),
            Some(b'a') => bytes.push(7),
            Some(b'b') => bytes.push(8),
            Some(b'f') => bytes.push(12),
            Some(b'v') => bytes.push(11),
            Some(d @ b'0'..=b'7') => {
                let mut value = u32::from(d - b'0');
                for _ in 0..2 {
                    match it.peek() {
                        Some(&o @ b'0'..=b'7') => {
                            value = value * 8 + u32::from(o - b'0');
                            it.next();
                        }
                        _ => break,
                    }
                }
                bytes.push(u8::try_from(value).unwrap_or(b'?'));
            }
            Some(other) => bytes.push(other),
            None => bytes.push(b'\\'),
        }
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

/// Commit ids (lowercase hex words, 7+ chars) the message names anywhere: a `Reverts: <sha>`
/// trailer, git's `This reverts commit <sha>.` line, or prose that names the commit.
pub fn named_commits(message: &str) -> Vec<String> {
    let mut named: Vec<String> = Vec::new();
    for word in message.split(|c: char| !c.is_ascii_alphanumeric()) {
        if word.len() >= 7 && word.chars().all(|c| c.is_ascii_hexdigit()) {
            let word = word.to_ascii_lowercase();
            if !named.contains(&word) {
                named.push(word);
            }
        }
    }
    named
}

/// Multiset of trimmed significant lines.
type Lines<'a> = HashMap<&'a str, usize>;

/// A line carries meaning for matching: not blank, not lone punctuation like `}` or `)`.
fn is_significant(line: &str) -> bool {
    let t = line.trim();
    t.len() >= 4 && t.chars().any(char::is_alphanumeric)
}

fn significant(lines: &[String]) -> Lines<'_> {
    let mut counts = Lines::new();
    for line in lines.iter().filter(|l| is_significant(l)) {
        *counts.entry(line.trim()).or_insert(0) += 1;
    }
    counts
}

fn total(lines: &Lines<'_>) -> usize {
    lines.values().sum()
}

/// Size of the multiset intersection.
fn overlap(a: &Lines<'_>, b: &Lines<'_>) -> usize {
    a.iter()
        .map(|(line, n)| (*n).min(b.get(line).copied().unwrap_or(0)))
        .sum()
}

/// Multiset difference `a - b`.
fn minus<'a>(a: &Lines<'a>, b: Option<&Lines<'a>>) -> Lines<'a> {
    let Some(b) = b else { return a.clone() };
    a.iter()
        .filter_map(|(line, n)| {
            let left = n.saturating_sub(b.get(line).copied().unwrap_or(0));
            (left > 0).then_some((*line, left))
        })
        .collect()
}

fn add_into<'a>(into: &mut Lines<'a>, from: &Lines<'a>) {
    for (line, n) in from {
        *into.entry(line).or_insert(0) += n;
    }
}

/// How much of a recent commit's change to one file the submission undoes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RevertedFileCounts {
    /// Significant lines the recent commit added that are still its own.
    pub added: usize,
    /// Of those, lines the submission removes.
    pub added_removed: usize,
    /// Significant lines the recent commit removed that no newer commit put back.
    pub removed: usize,
    /// Of those, lines the submission adds back.
    pub removed_restored: usize,
}

impl RevertedFileCounts {
    /// Count line overlap. `newer_added` / `newer_removed` hold what newer recent commits did to
    /// the file: a line a newer commit removed or re-added is no longer this commit's work.
    fn count<'a>(
        recent: &'a FileDelta,
        submission: &Lines<'a>,
        submission_removed: &Lines<'a>,
        newer_added: Option<&Lines<'a>>,
        newer_removed: Option<&Lines<'a>>,
    ) -> Self {
        // Net first: lines the recent commit only moved are not part of its change.
        let (r_added, r_removed) = (significant(&recent.added), significant(&recent.removed));
        let added = minus(&minus(&r_added, Some(&r_removed)), newer_removed);
        let removed = minus(&minus(&r_removed, Some(&r_added)), newer_added);
        Self {
            added: total(&added),
            added_removed: overlap(&added, submission_removed),
            removed: total(&removed),
            removed_restored: overlap(&removed, submission),
        }
    }

    pub const fn undone(self) -> usize {
        self.added_removed + self.removed_restored
    }

    pub const fn changed(self) -> usize {
        self.added + self.removed
    }

    /// A revert puts back what the recent commit replaced and drops what it added. One side
    /// alone is ordinary work: removing a recent addition deletes tests or dead code, and adding
    /// lines a pure deletion removed (imports, error boilerplate) is new code that needs them.
    pub const fn is_revert(self) -> bool {
        self.added > 0
            && self.removed_restored >= MIN_RESTORED_LINES
            && self.removed_restored * 100 >= self.removed * MIN_UNDONE_PERCENT
            && self.added_removed * 100 >= self.added * MIN_UNDONE_PERCENT
    }
}

/// Recent commits the submission reverts in at least one file and does not name.
pub fn find_silent_reverts(inputs: &RevertInputs) -> Vec<SilentRevert> {
    let named = named_commits(&inputs.message);
    // Net per file: a line the submission removes and adds again (a move) changes nothing.
    let mut sub_added: BTreeMap<&str, Lines<'_>> = BTreeMap::new();
    let mut sub_removed: BTreeMap<&str, Lines<'_>> = BTreeMap::new();
    for (path, d) in &inputs.delta {
        let (added, removed) = (significant(&d.added), significant(&d.removed));
        sub_added.insert(path.as_str(), minus(&added, Some(&removed)));
        sub_removed.insert(path.as_str(), minus(&removed, Some(&added)));
    }
    let mut newer_added: BTreeMap<&str, Lines<'_>> = BTreeMap::new();
    let mut newer_removed: BTreeMap<&str, Lines<'_>> = BTreeMap::new();
    let mut found = Vec::new();
    // Newest first, so each commit is judged only on the part of its change that still stands.
    for commit in &inputs.recent {
        let sha = commit.sha.to_ascii_lowercase();
        let is_named = named.iter().any(|n| {
            sha.starts_with(n.as_str()) || (sha.len() >= 7 && n.starts_with(sha.as_str()))
        });
        let mut files = Vec::new();
        for (path, recent) in &commit.delta {
            let (Some(s_added), Some(s_removed)) =
                (sub_added.get(path.as_str()), sub_removed.get(path.as_str()))
            else {
                continue;
            };
            let counts = RevertedFileCounts::count(
                recent,
                s_added,
                s_removed,
                newer_added.get(path.as_str()),
                newer_removed.get(path.as_str()),
            );
            if !is_named && counts.is_revert() {
                files.push(RevertedFile {
                    path: path.clone(),
                    counts,
                });
            }
        }
        for (path, recent) in &commit.delta {
            add_into(
                newer_added.entry(path.as_str()).or_default(),
                &significant(&recent.added),
            );
            add_into(
                newer_removed.entry(path.as_str()).or_default(),
                &significant(&recent.removed),
            );
        }
        if !files.is_empty() {
            found.push(SilentRevert {
                sha: commit.sha.clone(),
                subject: commit.subject.clone(),
                files,
            });
        }
    }
    found
}

/// Rejection text: which recent commits the submission undoes and the two ways forward.
pub fn silent_revert_message(branch: &str, reverts: &[SilentRevert]) -> String {
    let mut list = String::new();
    for r in reverts {
        let short = r.sha.get(..10).unwrap_or(&r.sha);
        let _ = write!(list, "\n  {short} {}", r.subject);
        for f in &r.files {
            let _ = write!(
                list,
                "\n    {} ({} of {} changed lines undone)",
                f.path,
                f.counts.undone(),
                f.counts.changed()
            );
        }
    }
    let first = reverts
        .first()
        .map_or("<sha>", |r| r.sha.get(..10).unwrap_or(&r.sha));
    format!(
        "this commit reverts work landed on {branch} in the last 24 h and does not name it:{list}\nIf the revert is not intended, your files are stale: rebase onto origin/{branch} (git fetch && git rebase origin/{branch}; do not squash with git reset --soft onto an old index), check the diff, and submit again.\nIf the revert is intended, add a trailer for each commit to the message (git commit --amend, then a line \"Reverts: {first}\") and submit again."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lines(text: &str) -> Vec<String> {
        text.lines().map(str::to_owned).collect()
    }

    fn delta(path: &str, added: &str, removed: &str) -> CommitDelta {
        CommitDelta::from([(
            path.to_owned(),
            FileDelta {
                added: lines(added),
                removed: lines(removed),
            },
        )])
    }

    const FIX_ADDED: &str = "    count = retained_day_segments(conn, store, day)\n    rollup.segment_count = count\n    if rollup.segment_count != count:\n        rebuild(day)\n";
    const FIX_REMOVED: &str = "    rollup.segment_count = len(ranges)\n    if rollup.segment_count != len(segments):\n        rollup.source = \"live\"\n";

    fn recent_fix() -> LandedCommit {
        LandedCommit {
            sha: "03bc4a3ac991cf569eb98563ce9c7db485aaa10f".to_owned(),
            subject: "fix(central): store raw segment counts".to_owned(),
            delta: delta("vms/app.py", FIX_ADDED, FIX_REMOVED),
        }
    }

    #[test]
    fn stale_copy_that_swaps_the_fix_back_is_a_silent_revert() {
        let mut sub = delta("vms/app.py", FIX_REMOVED, FIX_ADDED);
        sub.extend(delta("ui/hls.ts", "export const lazy = true;\n", ""));
        let inputs = RevertInputs {
            message: "perf(video): fetch HLS windows lazily".to_owned(),
            delta: sub,
            recent: vec![recent_fix()],
        };
        let found = find_silent_reverts(&inputs);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].files[0].path, "vms/app.py");
        assert_eq!(found[0].files[0].counts.undone(), 7);
        let msg = silent_revert_message("main", &found);
        assert!(msg.contains("03bc4a3ac9 fix(central): store raw segment counts"));
        assert!(msg.contains("Reverts: 03bc4a3ac9"));
        assert!(msg.contains("git rebase origin/main"));
    }

    #[test]
    fn named_revert_passes_with_either_trailer_form() {
        for message in [
            "revert(central): back out counts\n\nReverts: 03bc4a3ac9",
            "Revert \"fix\"\n\nThis reverts commit 03bc4a3ac991cf569eb98563ce9c7db485aaa10f.",
            "revert\n\nreverts: 03BC4A3AC9, 1234567",
        ] {
            let inputs = RevertInputs {
                message: message.to_owned(),
                delta: delta("vms/app.py", FIX_REMOVED, FIX_ADDED),
                recent: vec![recent_fix()],
            };
            assert!(find_silent_reverts(&inputs).is_empty(), "{message:?}");
        }
    }

    #[test]
    fn naming_another_commit_does_not_excuse_the_revert() {
        let inputs = RevertInputs {
            message: "x\n\nReverts: 490cbd3f15".to_owned(),
            delta: delta("vms/app.py", FIX_REMOVED, FIX_ADDED),
            recent: vec![recent_fix()],
        };
        assert_eq!(find_silent_reverts(&inputs).len(), 1);
    }

    #[test]
    fn follow_up_that_builds_on_the_fix_is_not_a_revert() {
        // Edits one line of the fix and adds new work: undoes 1 of 6 lines.
        let inputs = RevertInputs {
            message: "fix(central): bound the count query".to_owned(),
            delta: delta(
                "vms/app.py",
                "    count = retained_day_segments(conn, store, day, limit=50_000)\n    log.info(\"count %s\", count)\n",
                "    count = retained_day_segments(conn, store, day)\n",
            ),
            recent: vec![recent_fix()],
        };
        assert_eq!(find_silent_reverts(&inputs), Vec::<SilentRevert>::new());
    }

    #[test]
    fn punctuation_and_blank_lines_do_not_count() {
        let recent = FileDelta {
            added: lines("}\n\n)\n  ]\nfoo();\n"),
            removed: lines("}\n\n"),
        };
        let sub = FileDelta {
            added: lines("}\n\n"),
            removed: lines("}\n\n)\n  ]\n"),
        };
        let counts = RevertedFileCounts::count(
            &recent,
            &significant(&sub.added),
            &significant(&sub.removed),
            None,
            None,
        );
        assert_eq!(
            counts,
            RevertedFileCounts {
                added: 1,
                added_removed: 0,
                removed: 0,
                removed_restored: 0,
            }
        );
        assert!(!counts.is_revert());
    }

    #[test]
    fn deleting_recently_added_code_is_follow_up_work() {
        let inputs = RevertInputs {
            message: "test(ui): remove fake-HTTP tests".to_owned(),
            delta: delta("ui/a.test.ts", "", FIX_ADDED),
            recent: vec![LandedCommit {
                sha: "f292f88aca".to_owned(),
                subject: "feat(video): ship VD13".to_owned(),
                delta: delta("ui/a.test.ts", FIX_ADDED, ""),
            }],
        };
        assert_eq!(find_silent_reverts(&inputs), Vec::<SilentRevert>::new());
    }

    #[test]
    fn reverting_a_redo_blames_only_the_redo() {
        // 17165c805b adds lazy fetch, 45345f7f0e reverts it, b4819b300e re-adds it, and the
        // submission reverts b4819b300e by name. 17165c805b's lines are not its own any more.
        let lazy = "const lazy = fetchWindow(range);\nexport function grow(seconds) {\nreturn seconds * 240;\n";
        let eager = "const eager = fetchAll(range);\nreturn seconds * 120;\nexport function grow(s) { return s; }\n";
        let commit = |sha: &str, added: &str, removed: &str| LandedCommit {
            sha: sha.to_owned(),
            subject: sha.to_owned(),
            delta: delta("ui/hls.ts", added, removed),
        };
        let mut inputs = RevertInputs {
            message: "Revert \"lazy\"\n\nThis reverts commit b4819b300e1234567.".to_owned(),
            delta: delta("ui/hls.ts", eager, lazy),
            recent: vec![
                commit("b4819b300e", lazy, eager),
                commit("45345f7f0e", eager, lazy),
                commit("17165c805b", lazy, eager),
            ],
        };
        assert_eq!(find_silent_reverts(&inputs), Vec::<SilentRevert>::new());
        // Without the trailer only the redo is reported.
        inputs.message = "revert lazy".to_owned();
        let found = find_silent_reverts(&inputs);
        let shas: Vec<&str> = found.iter().map(|r| r.sha.as_str()).collect();
        assert_eq!(shas, ["b4819b300e"]);
    }

    #[test]
    fn moved_lines_are_not_change() {
        // The recent commit moves two lines and replaces three; the submission moves a line back
        // and changes one unrelated line. Nothing is restored.
        let moved = "    build_coverage(day)\n    store_rollup(day)\n";
        let recent = LandedCommit {
            sha: "e1b6962118".to_owned(),
            subject: "feat: hub".to_owned(),
            delta: delta(
                "hub.json",
                &format!("{moved}{FIX_ADDED}"),
                &format!("{moved}{FIX_REMOVED}"),
            ),
        };
        let inputs = RevertInputs {
            message: "fix: hub routes".to_owned(),
            delta: delta(
                "hub.json",
                "    build_coverage(day)\n    \"marketing-hub\"\n",
                "    build_coverage(day)\n    \"customer-hub\"\n",
            ),
            recent: vec![recent],
        };
        assert_eq!(find_silent_reverts(&inputs), Vec::<SilentRevert>::new());
    }

    #[test]
    fn restoring_fewer_than_three_replaced_lines_is_not_a_revert() {
        // Retiring a recent feature drops its lines and restores one condition it widened.
        let counts = RevertedFileCounts {
            added: 23,
            added_removed: 22,
            removed: 2,
            removed_restored: 1,
        };
        assert!(!counts.is_revert());
        let counts = RevertedFileCounts {
            added: 41,
            added_removed: 41,
            removed: 14,
            removed_restored: 14,
        };
        assert!(counts.is_revert());
    }

    #[test]
    fn re_adding_lines_a_pure_deletion_removed_is_new_work() {
        // "drop unused imports", then a new function needs them again.
        let imports = "import os\nimport sys\nimport json\n";
        let inputs = RevertInputs {
            message: "feat: add export".to_owned(),
            delta: delta(
                "app.py",
                &format!("{imports}def export():\n    return json.dumps(sys.argv)\n"),
                "",
            ),
            recent: vec![LandedCommit {
                sha: "1111111aaaa".to_owned(),
                subject: "chore: drop unused imports".to_owned(),
                delta: delta("app.py", "", imports),
            }],
        };
        assert_eq!(find_silent_reverts(&inputs), Vec::<SilentRevert>::new());
    }

    #[test]
    fn parses_quoted_paths() {
        let diff = "diff --git \"a/q\\\"x.txt\" \"b/q\\\"x.txt\"\n--- \"a/q\\\"x.txt\"\n+++ \"b/q\\\"x.txt\"\n@@ -1 +1 @@\n-old\n+new\ndiff --git a/caf\u{e9}.py b/caf\u{e9}.py\n--- \"a/caf\\303\\251.py\"\n+++ \"b/caf\\303\\251.py\"\n@@ -1 +1 @@\n-a\n+b\n";
        let d = parse_zero_context_diff(diff);
        let paths: Vec<&str> = d.keys().map(String::as_str).collect();
        assert_eq!(paths, ["caf\u{e9}.py", "q\"x.txt"]);
    }

    #[test]
    fn parses_zero_context_diff_sections() {
        let diff = "\u{1}abc subject\ndiff --git a/a.py b/a.py\nindex 1..2 100644\n--- a/a.py\n+++ b/a.py\n@@ -1 +1 @@\n-old line\n+new line\n--- not a header inside a hunk\ndiff --git a/gone.py b/gone.py\ndeleted file mode 100644\n--- a/gone.py\n+++ /dev/null\n@@ -1,2 +0,0 @@\n-x = 1\n-y = 2\ndiff --git a/bin b/bin\nBinary files a/bin and b/bin differ\n";
        let d = parse_zero_context_diff(diff);
        assert_eq!(d.len(), 2);
        assert_eq!(d["a.py"].added, vec!["new line"]);
        assert_eq!(
            d["a.py"].removed,
            vec!["old line", "-- not a header inside a hunk"]
        );
        assert_eq!(d["gone.py"].removed, vec!["x = 1", "y = 2"]);
    }
}
