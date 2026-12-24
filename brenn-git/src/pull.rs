//! Host-side git plumbing for keeping a managed clone fresh.
//!
//! Distinct from [`crate::ops`], which is the LLM-facing (possibly
//! containerized) tooling surface. A sync pull always runs on the host, so
//! nothing here routes through `run_in_app_env` or picks a container.
//!
//! Upstream is hard-coded to `origin/main`.

use std::fmt;
use std::path::Path;

use brenn_lib::util::cap_oneline;
use tracing::{debug, warn};

use crate::commit::{MAIN, UPSTREAM_MAIN, commit_at, require_main_at_rest};
use crate::subprocess::{GitSubprocessError, run_git};

/// The last commit that [`pull_clone`] fast-forwarded a clone to, until
/// [`forget_pulled`] removes it. A ref in the clone, so that whoever reports the
/// commits finds it, also after a restart.
const PULLED: &str = "refs/brenn/pulled";

/// UTF-8-safe truncation for stderr / alert detail strings. When `s.len()`
/// exceeds `max` bytes, cuts at the largest char boundary `<= max - 3` and
/// appends `"..."`.
pub fn truncate_detail(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_string();
    }
    let boundary = s.floor_char_boundary(max.saturating_sub(3));
    format!("{}...", &s[..boundary])
}

/// Internal classification of the post-merge HEAD state when `new_head != remote_head`.
///
/// This is a module-private staging type for `pull_clone`'s mismatch branch;
/// it is not part of the public `PullOutcome` API.
#[derive(Debug, PartialEq)]
enum PostMergeOutcome {
    /// `remote_head` is an ancestor of `new_head`, and `new_head == prev_head`:
    /// the clone was already ahead of `origin/main` before the fetch, so the
    /// ff-only merge was a no-op. No new state to record.
    UpToDate,
    /// `remote_head` is a strict ancestor of `new_head` (Case A): a concurrent
    /// local commit landed between merge completion and `rev_parse HEAD`.
    /// The design intentionally uses `remote_head` as the `Advanced` payload
    /// here — see the `PullOutcome::Advanced` docstring and
    /// `reactor.rs:402-407`. Returning `Advanced { remote_head }` is correct.
    Advanced,
    /// `new_head` is not a descendant of `remote_head` (Case B): external
    /// interference (force-push, history rewrite, fs corruption, manual
    /// reset). Genuine invariant violation — caller must panic.
    ///
    /// `detail` carries the raw stderr from `is_ancestor` when the ancestry
    /// check itself failed (e.g., unknown SHA from concurrent gc). `None`
    /// when the check returned `Ok(false)` cleanly (genuine non-descendant).
    /// The caller includes it in the panic message so on-call can distinguish
    /// "ancestry check returned false" from "ancestry check crashed on
    /// unknown SHA / object-DB corruption".
    InvariantViolation { detail: Option<String> },
}

/// Classify a post-merge HEAD mismatch.
///
/// Called only when `new_head != remote_head` (the caller short-circuits the
/// common `new_head == remote_head` case before calling this function, so the
/// cost-free happy path is unaffected).
///
/// Decision table:
///
/// | `is_ancestor_result`     | `new_head == prev_head` | Returns              |
/// |--------------------------|-------------------------|----------------------|
/// | `Ok(true)`               | true                    | `UpToDate`           |
/// | `Ok(true)`               | false                   | `Advanced`           |
/// | `Ok(false)` or `Err(_)`  | any                     | `InvariantViolation` |
///
/// The `(Ok(true), new_head==prev_head)` row: `remote_head` is an ancestor of
/// `new_head == prev_head`, meaning the clone was already ahead of
/// `origin/main` before the fetch. The ff-only merge was a no-op. Correct
/// outcome: `UpToDate`.
///
/// `Ok(false)` and `Err(_)` both map to `InvariantViolation`: we cannot safely
/// continue with an unclassified HEAD state.
fn classify_post_merge(
    prev_head: Option<&str>,
    // Not examined inside this function — the ancestry relationship has already
    // been precomputed by `is_ancestor`. Present in the signature so the call
    // site is self-documenting and future variants that need `remote_head`
    // directly (e.g., for structured logging) don't silently discard it.
    // The caller already has it for the `panic_invariant_violation` message.
    _remote_head: &str,
    new_head: &str,
    is_ancestor_result: Result<bool, GitSubprocessError>,
) -> PostMergeOutcome {
    match is_ancestor_result {
        Ok(true) => {
            if Some(new_head) == prev_head {
                // Clone was already ahead of origin/main; the merge was a no-op.
                PostMergeOutcome::UpToDate
            } else {
                // Case A: concurrent local commit landed between merge and rev-parse.
                PostMergeOutcome::Advanced
            }
        }
        Ok(false) => PostMergeOutcome::InvariantViolation { detail: None },
        Err(e) => PostMergeOutcome::InvariantViolation {
            detail: Some(e.to_string()),
        },
    }
}

/// Panic with full context on a Case B invariant violation.
///
/// Extracted as a named function so the `#[should_panic]` test in the
/// `tests` submodule can invoke the identical code path as production,
/// pinning the panic message wording against regressions.
///
/// `detail` is `Some(stderr)` when the ancestry check itself failed (e.g.,
/// unknown SHA from concurrent gc or repo replacement), allowing on-call to
/// distinguish a genuine non-descendant HEAD from object-database corruption.
/// `None` means the ancestry check returned `Ok(false)` cleanly.
fn panic_invariant_violation(
    clone_path: &Path,
    prev: Option<&str>,
    remote: &str,
    new: &str,
    detail: Option<&str>,
) -> ! {
    let prev = prev.unwrap_or("none");
    match detail {
        Some(d) => panic!(
            "repo_sync invariant violation: post-merge HEAD is not a descendant of \
             fetched origin/main. Indicates external interference with the managed \
             clone (force-push, history rewrite, fs corruption, or manual reset). \
             clone={clone_path:?} prev_head={prev} remote_head={remote} new_head={new} \
             ancestry_check_error={d:?}"
        ),
        None => panic!(
            "repo_sync invariant violation: post-merge HEAD is not a descendant of \
             fetched origin/main. Indicates external interference with the managed \
             clone (force-push, history rewrite, fs corruption, or manual reset). \
             clone={clone_path:?} prev_head={prev} remote_head={remote} new_head={new}"
        ),
    }
}

/// The outcome of a single clone's sync step.
///
/// We classify explicitly so the reactor can route each case to the right
/// downstream action — notifications only fire on `Advanced` and `Conflict`,
/// auth errors escalate fast, transient errors escalate only after a
/// consecutive-failure count, and `UpToDate` is a no-op.
#[derive(Debug, Clone)]
pub enum PullOutcome {
    /// No new commits. HEAD unchanged after fetch.
    UpToDate,
    /// Fast-forward merge succeeded. `remote_head` is the post-fetch
    /// `origin/main` SHA. The range of the pulled commits ends there, not at
    /// local HEAD, which may already have a local commit on top.
    /// [`pulled_since`] finds the commit later.
    Advanced { remote_head: String },
    /// Network / unreachable-remote / server-side hiccup. Polling retries
    /// next cycle. Escalation to the operator only fires after several
    /// consecutive failures (see `reactor::PersistentFailureState`).
    TransientError(String),
    /// Unambiguous server-side auth rejection — wrong key, bad host key,
    /// "authentication failed". Retry is guaranteed not to help; escalates
    /// to the operator immediately.
    AuthError { reason: String, detail: String },
    /// Non-ff, diverged, dirty tree, or any merge failure. Primary pool
    /// gets notified; RO-only clones alert the operator.
    Conflict {
        reason: ConflictReason,
        detail: String,
    },
}

/// Why a pull ended in a [`PullOutcome::Conflict`]. Anything that varies from one
/// pull to the next belongs in the `detail`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConflictReason {
    HeadUnreadable,
    FetchFailed,
    UpstreamUnreadable,
    Diverged,
    DirtyTree,
    MergeFailed,
}

impl fmt::Display for ConflictReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::HeadUnreadable => "rev-parse HEAD failed",
            Self::FetchFailed => "fetch failed",
            Self::UpstreamUnreadable => "rev-parse origin/main failed",
            Self::Diverged => "non-fast-forward: local diverged from remote",
            Self::DirtyTree => "dirty working tree: local changes block fast-forward",
            Self::MergeFailed => "merge --ff-only failed",
        })
    }
}

/// Serialize one clone's `PullOutcome` into its per-repo JSON object and the
/// optional advanced-slug signal. Pure: no I/O. The tool/adapter collects the
/// slug into an advanced list to fire repo-sync triggers. This is the shared
/// output contract for the `git-repo-pull` tool and the legacy MCP intercept.
pub fn pull_outcome_to_json(
    slug: String,
    outcome: PullOutcome,
) -> (serde_json::Value, Option<String>) {
    match outcome {
        PullOutcome::Advanced { .. } => (
            serde_json::json!({
                "slug": slug,
                "ok": true,
                "advanced": true,
            }),
            Some(slug),
        ),
        PullOutcome::UpToDate => (
            serde_json::json!({
                "slug": slug,
                "ok": true,
                "advanced": false,
            }),
            None,
        ),
        PullOutcome::TransientError(detail) => (
            serde_json::json!({
                "slug": slug,
                "ok": false,
                "error_type": "transient",
                "error": detail,
            }),
            None,
        ),
        PullOutcome::AuthError { reason, detail } => (
            serde_json::json!({
                "slug": slug,
                "ok": false,
                "error_type": "auth",
                "error": reason,
                "detail": detail,
            }),
            None,
        ),
        PullOutcome::Conflict { reason, detail } => (
            serde_json::json!({
                "slug": slug,
                "ok": false,
                "error_type": "conflict",
                "error": reason.to_string(),
                "detail": detail,
            }),
            None,
        ),
    }
}

/// The commit that is checked out, or `None` in a clone that was made while the repo
/// was empty: `main` is checked out and has no commit, and there is no `origin/main`.
///
/// Any other clone without a commit is an error; [`require_main_at_rest`] says why.
async fn head_before_fetch(clone_path: &Path) -> Result<Option<String>, String> {
    if let Some(head) = commit_at(clone_path, "HEAD").await? {
        return Ok(Some(head));
    }
    require_main_at_rest(clone_path).await?;
    Ok(None)
}

/// Fetches `origin/main` into a single clone and fast-forwards to it. Never makes a
/// merge commit, and leaves HEAD alone if the fetch fails.
///
/// A clone without a commit is a `Conflict`, unless it was made while the repo was
/// empty.
///
/// Records the commit it fast-forwarded to, for [`pulled_since`].
///
/// Always runs the host's `git`. Even RO-mounted clones are regular writable
/// directories on the host; `:ro` only affects the container side.
pub async fn pull_clone(clone_path: &Path) -> PullOutcome {
    if !clone_path.is_dir() {
        // Not a panic: one missing clone must not stop the sync of the others.
        return PullOutcome::TransientError(format!(
            "clone path does not exist or is not a directory: {}",
            clone_path.display()
        ));
    }

    // We own this path and the repo should be valid, so a failure is a Conflict
    // (operator needs to look) rather than transient.
    let prev_head = match head_before_fetch(clone_path).await {
        Ok(head) => head,
        Err(e) => {
            return PullOutcome::Conflict {
                reason: ConflictReason::HeadUnreadable,
                detail: e,
            };
        }
    };

    // Fetched separately from the merge so that the stderr can be classified. No
    // `--prune`; we don't mess with branches the poller didn't put there.
    match run_git(
        clone_path,
        &["fetch", "origin", MAIN, "--no-tags", "--quiet"],
    )
    .await
    {
        Ok(_) => {}
        Err(GitSubprocessError::Timeout { .. }) => {
            return PullOutcome::TransientError("fetch timed out".to_string());
        }
        Err(GitSubprocessError::SpawnFailed { source: e, .. }) => {
            return PullOutcome::TransientError(format!("failed to spawn git fetch: {e}"));
        }
        Err(GitSubprocessError::PipeError { source: e, .. }) => {
            return PullOutcome::TransientError(format!("git fetch pipe I/O error: {e}"));
        }
        Err(GitSubprocessError::NonZero { stderr, .. }) => {
            return match classify_fetch_error(&stderr) {
                FetchErrorClass::Auth { reason } => PullOutcome::AuthError {
                    reason,
                    detail: truncate_detail(&stderr, 2048),
                },
                FetchErrorClass::Transient => {
                    PullOutcome::TransientError(truncate_detail(&stderr, 2048))
                }
                FetchErrorClass::Other => PullOutcome::Conflict {
                    reason: ConflictReason::FetchFailed,
                    detail: truncate_detail(&stderr, 2048),
                },
            };
        }
        Err(GitSubprocessError::OutputTooLarge { stream, .. }) => {
            // Logged here so that the operator sees the first occurrence: a
            // `TransientError` is escalated only after several in a row.
            warn!(
                clone = %clone_path.display(),
                stream = %stream,
                "repo_sync: git fetch output exceeded byte cap — possible adversarial remote or unexpected git binary",
            );
            return PullOutcome::TransientError("git output exceeded byte cap".to_string());
        }
        Err(GitSubprocessError::DecodeError { .. }) => {
            warn!(
                clone = %clone_path.display(),
                "repo_sync: git fetch stdout was not valid UTF-8 — possible adversarial remote or unexpected git binary",
            );
            return PullOutcome::TransientError("git stdout was not valid UTF-8".to_string());
        }
    }

    let remote_head = match rev_parse(clone_path, UPSTREAM_MAIN).await {
        Ok(sha) => sha,
        Err(e) => {
            return PullOutcome::Conflict {
                reason: ConflictReason::UpstreamUnreadable,
                detail: e,
            };
        }
    };

    if prev_head.as_ref() == Some(&remote_head) {
        return PullOutcome::UpToDate;
    }

    // A merge that git refuses is always a conflict: the remote tip differs from
    // HEAD, so the local tree must be dirty or diverged.
    match run_git(
        clone_path,
        &["merge", "--ff-only", UPSTREAM_MAIN, "--quiet"],
    )
    .await
    {
        Ok(_) => {}
        Err(GitSubprocessError::Timeout { .. }) => {
            // Unusual for a local merge. Report transient so we retry.
            return PullOutcome::TransientError("merge timed out".to_string());
        }
        Err(GitSubprocessError::SpawnFailed { source: e, .. }) => {
            return PullOutcome::TransientError(format!("failed to spawn git merge: {e}"));
        }
        Err(GitSubprocessError::PipeError { source: e, .. }) => {
            return PullOutcome::TransientError(format!("git merge pipe I/O error: {e}"));
        }
        Err(GitSubprocessError::NonZero { stderr, .. }) => {
            let reason = if stderr.contains("Not possible to fast-forward")
                || stderr.contains("not a fast-forward")
                || stderr.contains("diverged")
            {
                ConflictReason::Diverged
            } else if stderr.contains("local changes") || stderr.contains("would be overwritten") {
                ConflictReason::DirtyTree
            } else {
                ConflictReason::MergeFailed
            };
            return PullOutcome::Conflict {
                reason,
                detail: truncate_detail(&stderr, 2048),
            };
        }
        Err(GitSubprocessError::OutputTooLarge { stream, .. }) => {
            warn!(
                clone = %clone_path.display(),
                stream = %stream,
                "repo_sync: git merge output exceeded byte cap — possible adversarial remote or unexpected git binary",
            );
            return PullOutcome::TransientError("git output exceeded byte cap".to_string());
        }
        Err(GitSubprocessError::DecodeError { .. }) => {
            warn!(
                clone = %clone_path.display(),
                "repo_sync: git merge stdout was not valid UTF-8 — possible adversarial remote or unexpected git binary",
            );
            return PullOutcome::TransientError("git stdout was not valid UTF-8".to_string());
        }
    }

    let new_head = match rev_parse(clone_path, "HEAD").await {
        Ok(sha) => sha,
        Err(e) => {
            panic!(
                "invariant violation: git merge succeeded but rev-parse HEAD \
                 failed (clone={clone_path:?}): {e}"
            );
        }
    };
    if new_head != remote_head {
        // A local commit may land while the clone is pulled, so a HEAD that descends
        // from `remote_head` is benign. Any other HEAD means external interference.
        let is_anc = is_ancestor(clone_path, &remote_head, &new_head).await;
        match classify_post_merge(prev_head.as_deref(), &remote_head, &new_head, is_anc) {
            PostMergeOutcome::UpToDate => {
                debug!(
                    clone = %clone_path.display(),
                    "repo_sync: post-merge HEAD == prev_head (clone already ahead of origin/main); UpToDate"
                );
                return PullOutcome::UpToDate;
            }
            PostMergeOutcome::Advanced => {
                debug!(
                    clone = %clone_path.display(),
                    remote_head = %remote_head,
                    new_head = %new_head,
                    "repo_sync: post-merge HEAD is a descendant of origin/main (concurrent local commit); using remote_head as Advanced payload"
                );
                // No end-to-end test reaches this arm: a commit cannot be injected
                // between the merge and the `rev_parse`.
            }
            PostMergeOutcome::InvariantViolation { detail } => {
                panic_invariant_violation(
                    clone_path,
                    prev_head.as_deref(),
                    &remote_head,
                    &new_head,
                    detail.as_deref(),
                );
            }
        }
    }

    debug!(
        clone = %clone_path.display(),
        prev = prev_head.as_deref().unwrap_or("none"),
        new = %new_head,
        "repo_sync: pull_clone fast-forwarded"
    );

    if let Err(error) = run_git(clone_path, &["update-ref", PULLED, &remote_head]).await {
        // The pull itself has succeeded. `pulled_since` cannot find its commits without
        // the record; `forget_pulled` returns an error while git cannot write one.
        warn!(
            clone = %clone_path.display(),
            remote_head = %remote_head,
            error = %error,
            "repo_sync: could not record the pulled commit",
        );
    }

    PullOutcome::Advanced { remote_head }
}

/// The last commit that [`pull_clone`] brought into the clone, if it is among those
/// that `head` has and `prev` does not. An error if git does not know one of the
/// commits, such as a `prev` that a rewrite has removed.
pub async fn pulled_since(
    clone_path: &Path,
    prev: &str,
    head: &str,
) -> Result<Option<String>, String> {
    let Some(pulled) = commit_at(clone_path, PULLED).await? else {
        return Ok(None);
    };
    let is_in = async |commit: &str| {
        is_ancestor(clone_path, &pulled, commit)
            .await
            .map_err(|error| error.to_string())
    };
    let is_new = is_in(head).await? && !is_in(prev).await?;
    Ok(is_new.then_some(pulled))
}

/// Removes the record of [`pull_clone`] if `head` contains the recorded commit. To be
/// called once everything up to `head` is reported: if HEAD later leaves the commit
/// and comes back to it, [`pulled_since`] would take it for a new one.
///
/// Also an error if there is no record and git could not write one.
pub async fn forget_pulled(clone_path: &Path, head: &str) -> Result<(), String> {
    let recorded = commit_at(clone_path, PULLED).await?;
    if let Some(pulled) = &recorded {
        let is_reported = is_ancestor(clone_path, pulled, head).await;
        if !is_reported.map_err(|error| error.to_string())? {
            return Ok(());
        }
    }
    // Zeros stand for no ref. Not `update-ref -d`: with zeros as the old value it
    // deletes whatever is there.
    let none = "0".repeat(head.len());
    let expected = recorded.as_deref().unwrap_or(&none);
    let Err(error) = run_git(clone_path, &["update-ref", PULLED, &none, expected]).await else {
        return Ok(());
    };
    if commit_at(clone_path, PULLED).await? != recorded {
        // Another pull has recorded its own commit in the meantime.
        return Ok(());
    }
    Err(error.to_string())
}

/// The commit of `origin/main` that the clone last fetched, if there is one.
pub async fn fetched_upstream(clone_path: &Path) -> Result<Option<String>, String> {
    commit_at(clone_path, UPSTREAM_MAIN).await
}

/// Capture `git log --oneline prev..new`, newest-first, capped at
/// `ONELINE_CAP`. When truncated, replace the last entry with
/// `"... N more (older)"`.
pub async fn collect_oneline(
    clone_path: &Path,
    prev: &str,
    new: &str,
) -> Result<Vec<String>, String> {
    // `--pretty=format:%h %s` matches `git log --oneline` content without
    // decoration. Explicit format keeps us stable across local git configs.
    let range = format!("{prev}..{new}");
    let args = [
        "log",
        "--pretty=format:%h %s",
        "--no-decorate",
        "--no-merges",
        &range,
    ];
    let out = run_git(clone_path, &args)
        .await
        .map_err(|e| e.to_string())?;
    let mut lines: Vec<String> = out.lines().map(|l| l.to_string()).collect();
    cap_oneline(&mut lines);
    Ok(lines)
}

/// `git rev-parse <rev>` — returns the trimmed SHA or an error string.
/// Exposed to the crate so both the reactor's advance-detection and
/// the MCP-tool PostToolUse handlers can read HEAD without duplicating
/// subprocess plumbing.
pub async fn rev_parse(clone_path: &Path, rev: &str) -> Result<String, String> {
    run_git(clone_path, &["rev-parse", rev])
        .await
        .map(|s| s.trim().to_string())
        .map_err(|e| e.to_string())
}

/// `git merge-base --is-ancestor <ancestor> <descendant>` — returns
/// `Ok(true)` if `ancestor` is an ancestor of (or equal to) `descendant`,
/// `Ok(false)` if not, or a `GitSubprocessError` for subprocess failures.
///
/// Both inputs must be valid SHAs that exist in the clone's object database
/// (typically produced by `rev_parse` moments earlier). When both SHAs exist,
/// git exits 0 (ancestor) or 1 (not ancestor); a `NonZero` with exit-1
/// semantics ("not ancestor") is safe to treat as `Ok(false)`. However, git
/// also exits non-zero (typically 128) with a "not a valid object name" or
/// "unknown revision" message when a SHA is not found in the object database —
/// which can happen if a concurrent `git gc --prune=now` or repo replacement
/// invalidates a SHA between `rev_parse` and this call. We distinguish these
/// by inspecting stderr: a non-zero exit whose stderr contains those patterns
/// is propagated as `Err` so the caller treats it as `InvariantViolation` and
/// the panic message includes the raw stderr, making the failure diagnosable.
///
/// Routes through `run_git` (the same hardened path `rev_parse` uses), not
/// the untyped `GitSubprocessError`-flattening wrapper `rev_parse` uses,
/// because the caller (`classify_post_merge`) needs to distinguish `NonZero`
/// from other error variants.
async fn is_ancestor(
    clone_path: &Path,
    ancestor: &str,
    descendant: &str,
) -> Result<bool, GitSubprocessError> {
    match run_git(
        clone_path,
        &["merge-base", "--is-ancestor", ancestor, descendant],
    )
    .await
    {
        Ok(_) => Ok(true),
        Err(GitSubprocessError::NonZero {
            ref stderr,
            exit_code,
            ..
        }) if exit_code == Some(1)
            && !{
                let lc = stderr.to_lowercase();
                lc.contains("not a valid object name")
                    || lc.contains("unknown revision or path")
                    || lc.contains("unknown revision")
            } =>
        {
            // `git merge-base --is-ancestor` exits:
            //   0 → is ancestor (handled above)
            //   1 → not ancestor, no error stderr → Ok(false)
            //   128 → error (bad SHA, corrupt object db, …) → propagate (below)
            //
            // Use exit_code as the primary discriminator; belt-and-suspenders
            // stderr check guards against future git versions that might emit
            // object errors with exit 1.
            Ok(false)
        }
        Err(e) => Err(e),
    }
}

/// Classification of a git fetch failure's stderr.
///
/// Distinct from `PullOutcome` because the merge-step classifier reuses
/// neither the Auth vs Transient split nor the Other-as-Conflict fallback
/// (merge failures are always Conflict).
#[derive(Debug)]
enum FetchErrorClass {
    /// Unambiguous server-side auth rejection. Retry cannot help.
    Auth { reason: String },
    /// Network-shaped failure that may self-heal.
    Transient,
    /// Falls through to `PullOutcome::Conflict` — neither a known auth
    /// string nor a known transient string.
    Other,
}

/// Classify a fetch-step stderr blob.
///
/// **Match order is load-bearing.** Auth strings are checked before
/// transient strings because some server-side behaviors emit both in one
/// blob: a strict sshd rejecting a bad key can log
/// `"Permission denied (publickey). Connection closed by …"`. If
/// `"connection closed by"` matched first, that stderr would classify as
/// Transient and silent-retry forever — re-opening the auth-alert hole
/// this batch closes. See `classify_fetch_error_match_order` test.
///
/// Auth string list is intentionally narrow: only stderr patterns I've
/// seen in the wild from OpenSSH. False negatives here (a real auth
/// failure misclassified as Conflict) produce an operator-facing Warning
/// via the conflict path, which is preferable to false positives (adding
/// a string we've never seen just in case).
///
/// Transient list mirrors the pre-refactor `looks_transient` minus the
/// auth strings, plus `"connection closed by"` — which was the primary
/// misclassification bug this batch fixes (sshd MaxStartups throttling).
fn classify_fetch_error(stderr: &str) -> FetchErrorClass {
    let lc = stderr.to_ascii_lowercase();

    // Auth first. Order-sensitive vs Transient — see docstring.
    if lc.contains("permission denied (publickey") {
        return FetchErrorClass::Auth {
            reason: "ssh publickey rejected".to_string(),
        };
    }
    if lc.contains("authentication failed") {
        return FetchErrorClass::Auth {
            reason: "authentication failed".to_string(),
        };
    }
    if lc.contains("host key verification failed") {
        return FetchErrorClass::Auth {
            reason: "host key verification failed".to_string(),
        };
    }

    // Transient. Network, DNS, generic timeout, sshd-dropping-TCP
    // (covers MaxStartups throttling plus the post-auth-rejection drop
    // that can arrive without the "permission denied" prefix).
    if lc.contains("could not resolve host")
        || lc.contains("temporary failure in name resolution")
        || lc.contains("connection refused")
        || lc.contains("connection reset")
        || lc.contains("connection timed out")
        || lc.contains("connection closed by")
        || lc.contains("network is unreachable")
        || lc.contains("timed out")
    {
        return FetchErrorClass::Transient;
    }

    FetchErrorClass::Other
}

/// Short SHA for log/placeholder display (7 chars or fewer).
pub(super) fn short(sha: &str) -> &str {
    if sha.len() >= 7 { &sha[..7] } else { sha }
}

/// Synthesize an "oneline unavailable" placeholder for the range
/// `prev..new`. Used by both `pull_clone` (post-merge fallback) and the
/// reactor's advance-detection when we observe HEAD movement but can't
/// read the commit range (e.g., history rewrite, git-log failure).
/// Keeping one source of truth so the text the LLM sees is consistent.
pub fn oneline_unavailable(prev: &str, new: &str) -> Vec<String> {
    vec![format!(
        "{}..{} <oneline unavailable>",
        short(prev),
        short(new)
    )]
}

#[cfg(test)]
mod tests {
    use super::*;
    use git_fixture::scratch::{
        head, local_commit, push_sibling_commit, scratch_empty_remote_and_clone,
        scratch_remote_and_clone,
    };
    use git_fixture::{clone_repo, git as fixture_git, init_repo, try_git};

    #[test]
    fn pull_outcome_to_json_shapes() {
        struct Case {
            label: &'static str,
            outcome: PullOutcome,
            expected_json: serde_json::Value,
            expected_advanced_slug: Option<&'static str>,
        }

        let slug = "myrepo";

        let cases = vec![
            Case {
                label: "UpToDate",
                outcome: PullOutcome::UpToDate,
                expected_json: serde_json::json!({
                    "slug": slug,
                    "ok": true,
                    "advanced": false,
                }),
                expected_advanced_slug: None,
            },
            Case {
                label: "Advanced",
                outcome: PullOutcome::Advanced {
                    remote_head: "abc123".to_string(),
                },
                expected_json: serde_json::json!({
                    "slug": slug,
                    "ok": true,
                    "advanced": true,
                }),
                expected_advanced_slug: Some(slug),
            },
            Case {
                label: "TransientError",
                outcome: PullOutcome::TransientError("connection refused".to_string()),
                expected_json: serde_json::json!({
                    "slug": slug,
                    "ok": false,
                    "error_type": "transient",
                    "error": "connection refused",
                }),
                expected_advanced_slug: None,
            },
            Case {
                label: "AuthError",
                outcome: PullOutcome::AuthError {
                    reason: "Permission denied (publickey).".to_string(),
                    detail: "fatal: Could not read from remote repository.".to_string(),
                },
                expected_json: serde_json::json!({
                    "slug": slug,
                    "ok": false,
                    "error_type": "auth",
                    "error": "Permission denied (publickey).",
                    "detail": "fatal: Could not read from remote repository.",
                }),
                expected_advanced_slug: None,
            },
            Case {
                label: "Conflict",
                outcome: PullOutcome::Conflict {
                    reason: ConflictReason::Diverged,
                    detail: "fatal: Not possible to fast-forward, aborting.".to_string(),
                },
                expected_json: serde_json::json!({
                    "slug": slug,
                    "ok": false,
                    "error_type": "conflict",
                    "error": "non-fast-forward: local diverged from remote",
                    "detail": "fatal: Not possible to fast-forward, aborting.",
                }),
                expected_advanced_slug: None,
            },
        ];

        for case in cases {
            let (json, advanced_slug) = pull_outcome_to_json(slug.to_string(), case.outcome);
            assert_eq!(
                json, case.expected_json,
                "JSON shape mismatch for variant {}",
                case.label,
            );
            assert_eq!(
                advanced_slug.as_deref(),
                case.expected_advanced_slug,
                "advanced-slug signal mismatch for variant {}",
                case.label,
            );
        }
    }

    #[tokio::test]
    async fn pull_clone_up_to_date() {
        let (_remote, clone) = scratch_remote_and_clone();
        let outcome = pull_clone(clone.path()).await;
        assert!(
            matches!(outcome, PullOutcome::UpToDate),
            "expected UpToDate, got {outcome:?}"
        );
    }

    #[tokio::test]
    async fn pull_clone_classifies_fast_forward_as_advanced() {
        // `Advanced` is a unit variant now — the reactor's advance-detection
        // is responsible for the oneline range. Here we verify that a real
        // fast-forward pull lands the clone on the remote's HEAD and that
        // pull_clone reports `Advanced`. `collect_oneline` is tested
        // separately below.
        let (remote, clone) = scratch_remote_and_clone();
        let pusher = tempfile::tempdir().unwrap();
        clone_repo(remote.path(), pusher.path());
        std::fs::write(pusher.path().join("a.txt"), "a").unwrap();
        fixture_git(pusher.path(), &["add", "."]);
        fixture_git(pusher.path(), &["commit", "-m", "add a"]);
        fixture_git(pusher.path(), &["push", "origin", "main"]);

        let outcome = pull_clone(clone.path()).await;
        assert!(
            matches!(outcome, PullOutcome::Advanced { .. }),
            "expected Advanced, got {outcome:?}",
        );

        // Sanity: local HEAD now equals remote HEAD.
        let local = rev_parse(clone.path(), "HEAD").await.unwrap();
        let remote_ref = rev_parse(clone.path(), "origin/main").await.unwrap();
        assert_eq!(local, remote_ref);
    }

    #[tokio::test]
    async fn pull_clone_records_only_what_it_fast_forwarded_to() {
        let (remote, clone) = scratch_remote_and_clone();
        let recorded = async || commit_at(clone.path(), PULLED).await.unwrap();
        let outcome = pull_clone(clone.path()).await;
        assert!(matches!(outcome, PullOutcome::UpToDate), "{outcome:?}");
        assert_eq!(recorded().await, None);

        let first = push_sibling_commit(remote.path(), "first");
        let outcome = pull_clone(clone.path()).await;
        assert!(
            matches!(outcome, PullOutcome::Advanced { .. }),
            "{outcome:?}"
        );
        assert_eq!(recorded().await, Some(first.clone()));

        local_commit(clone.path(), "local.txt", "local");
        let outcome = pull_clone(clone.path()).await;
        assert!(matches!(outcome, PullOutcome::UpToDate), "{outcome:?}");
        assert_eq!(recorded().await, Some(first.clone()));

        push_sibling_commit(remote.path(), "second");
        let outcome = pull_clone(clone.path()).await;
        assert!(
            matches!(outcome, PullOutcome::Conflict { .. }),
            "{outcome:?}"
        );
        assert_eq!(recorded().await, Some(first));
    }

    #[tokio::test]
    async fn pulled_since_is_the_pulled_commit_between_the_two() {
        let (remote, clone) = scratch_remote_and_clone();
        let path = clone.path();
        let start = head(path);
        local_commit(path, "early.txt", "early");
        let early = head(path);
        assert_eq!(pulled_since(path, &start, &early).await, Ok(None));
        fixture_git(path, &["push", "origin", "main"]);

        let pulled = push_sibling_commit(remote.path(), "theirs");
        pull_clone(path).await;
        local_commit(path, "late.txt", "late");
        let late = head(path);
        let found = Ok(Some(pulled.clone()));
        assert_eq!(pulled_since(path, &start, &late).await, found);
        assert_eq!(pulled_since(path, &start, &pulled).await, found);
        assert_eq!(pulled_since(path, &pulled, &late).await, Ok(None));
        assert_eq!(pulled_since(path, &start, &early).await, Ok(None));
        let unknown = "1".repeat(40);
        assert!(pulled_since(path, &unknown, &late).await.is_err());
    }

    #[tokio::test]
    async fn forget_pulled_keeps_a_commit_that_head_does_not_contain() {
        let (remote, clone) = scratch_remote_and_clone();
        let path = clone.path();
        let recorded = async || commit_at(path, PULLED).await.unwrap();
        let start = head(path);
        assert_eq!(forget_pulled(path, &start).await, Ok(()));

        let pulled = push_sibling_commit(remote.path(), "theirs");
        pull_clone(path).await;
        assert_eq!(forget_pulled(path, &start).await, Ok(()));
        assert_eq!(recorded().await, Some(pulled));
        local_commit(path, "ours.txt", "ours");
        assert_eq!(forget_pulled(path, &head(path)).await, Ok(()));
        assert_eq!(recorded().await, None);
    }

    #[tokio::test]
    async fn a_pull_that_cannot_be_recorded_succeeds_and_forget_pulled_fails() {
        let (remote, clone) = scratch_remote_and_clone();
        // A ref of this name leaves no room for one below it.
        fixture_git(clone.path(), &["update-ref", "refs/brenn", "HEAD"]);
        let pushed = push_sibling_commit(remote.path(), "theirs");
        match pull_clone(clone.path()).await {
            PullOutcome::Advanced { remote_head } => assert_eq!(remote_head, pushed),
            other => panic!("expected Advanced, got {other:?}"),
        }
        assert_eq!(head(clone.path()), pushed);
        assert_eq!(commit_at(clone.path(), PULLED).await, Ok(None));
        assert!(forget_pulled(clone.path(), &pushed).await.is_err());
    }

    #[tokio::test]
    async fn collect_oneline_captures_range_newest_first() {
        // Directly exercises the helper the reactor uses for advance-
        // detection's commit summary.
        let (remote, clone) = scratch_remote_and_clone();
        let pusher = tempfile::tempdir().unwrap();
        clone_repo(remote.path(), pusher.path());
        std::fs::write(pusher.path().join("a.txt"), "a").unwrap();
        fixture_git(pusher.path(), &["add", "."]);
        fixture_git(pusher.path(), &["commit", "-m", "add a"]);
        std::fs::write(pusher.path().join("b.txt"), "b").unwrap();
        fixture_git(pusher.path(), &["add", "."]);
        fixture_git(pusher.path(), &["commit", "-m", "add b"]);
        fixture_git(pusher.path(), &["push", "origin", "main"]);

        // Capture prev before pulling.
        let prev = rev_parse(clone.path(), "HEAD").await.unwrap();
        let outcome = pull_clone(clone.path()).await;
        assert!(matches!(outcome, PullOutcome::Advanced { .. }));
        let new = rev_parse(clone.path(), "HEAD").await.unwrap();

        let lines = collect_oneline(clone.path(), &prev, &new).await.unwrap();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].ends_with("add b"), "got {lines:?}");
        assert!(lines[1].ends_with("add a"), "got {lines:?}");
    }

    #[tokio::test]
    async fn pull_clone_conflict_on_divergence() {
        let (remote, clone) = scratch_remote_and_clone();

        // Push from a sibling.
        let pusher = tempfile::tempdir().unwrap();
        clone_repo(remote.path(), pusher.path());
        std::fs::write(pusher.path().join("upstream.txt"), "up").unwrap();
        fixture_git(pusher.path(), &["add", "."]);
        fixture_git(pusher.path(), &["commit", "-m", "upstream commit"]);
        fixture_git(pusher.path(), &["push", "origin", "main"]);

        // Create a diverging commit locally in the clone.
        std::fs::write(clone.path().join("local.txt"), "local").unwrap();
        fixture_git(clone.path(), &["add", "."]);
        fixture_git(clone.path(), &["commit", "-m", "local divergent"]);

        let outcome = pull_clone(clone.path()).await;
        match outcome {
            PullOutcome::Conflict { reason, detail } => {
                assert_eq!(reason, ConflictReason::Diverged, "{detail}");
            }
            other => panic!("expected Conflict, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn pull_clone_transient_on_unreachable_remote() {
        // Clone against a remote that will fail to resolve.
        let scratch = tempfile::tempdir().unwrap();
        init_repo(scratch.path());
        std::fs::write(scratch.path().join("x"), "x").unwrap();
        fixture_git(scratch.path(), &["add", "."]);
        fixture_git(scratch.path(), &["commit", "-m", "initial"]);
        fixture_git(
            scratch.path(),
            &[
                "remote",
                "add",
                "origin",
                "ssh://git@definitely-nonexistent.example.invalid/none.git",
            ],
        );

        let outcome = pull_clone(scratch.path()).await;
        // Most CI / dev environments will fail DNS (transient). If somehow
        // we end up with a different failure shape, we still want the test
        // to acknowledge *some* non-success classification.
        match outcome {
            PullOutcome::TransientError(_) => {}
            PullOutcome::Conflict { .. } => {
                // Acceptable fallback — if resolver isn't available and git
                // classifies it as something we didn't allowlist, we want
                // the test to still observe a non-success path.
            }
            other => panic!("expected TransientError or Conflict, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn pull_clone_missing_directory_returns_transient_error() {
        // The manager shouldn't panic if a clone dir is somehow missing —
        // the right classification is TransientError so polling retries.
        let nonexistent = std::path::Path::new("/tmp/brenn-nonexistent-dir-for-test-xyz789");
        // Make sure it really doesn't exist.
        assert!(
            !nonexistent.exists(),
            "test requires /tmp/brenn-nonexistent-dir-for-test-xyz789 to NOT exist"
        );
        let outcome = pull_clone(nonexistent).await;
        match outcome {
            PullOutcome::TransientError(msg) => {
                assert!(
                    msg.contains("does not exist"),
                    "expected 'does not exist' in message, got {msg:?}"
                );
            }
            other => panic!("expected TransientError, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn pull_clone_dirty_tree_is_conflict_with_dirty_reason() {
        // If the working tree has uncommitted local changes to a tracked
        // file that conflicts with an incoming upstream change, merge
        // --ff-only fails with a "would be overwritten" message. The
        // classifier should tag this as a dirty-tree Conflict, not a
        // diverged-branch conflict, so the LLM surfaces the right advice.
        let (remote, clone) = scratch_remote_and_clone();

        // Push an upstream change to readme.md (which exists in the clone).
        let pusher = tempfile::tempdir().unwrap();
        clone_repo(remote.path(), pusher.path());
        std::fs::write(pusher.path().join("readme.md"), "upstream content").unwrap();
        fixture_git(pusher.path(), &["add", "."]);
        fixture_git(pusher.path(), &["commit", "-m", "upstream readme"]);
        fixture_git(pusher.path(), &["push", "origin", "main"]);

        // Dirty the same file locally — unstaged.
        std::fs::write(clone.path().join("readme.md"), "local dirty").unwrap();

        let outcome = pull_clone(clone.path()).await;
        match outcome {
            PullOutcome::Conflict { reason, detail } => {
                assert_eq!(reason, ConflictReason::DirtyTree, "{detail}");
                assert_eq!(
                    reason.to_string(),
                    "dirty working tree: local changes block fast-forward"
                );
            }
            other => panic!("expected Conflict, got {other:?}"),
        }
    }

    async fn refused_before_fetch(clone: &Path) -> String {
        match pull_clone(clone).await {
            PullOutcome::Conflict { reason, detail } => {
                assert_eq!(reason, ConflictReason::HeadUnreadable, "{detail}");
                assert_eq!(reason.to_string(), "rev-parse HEAD failed");
                detail
            }
            other => panic!("expected Conflict, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_clone_made_while_the_repo_was_empty_takes_in_the_first_commit() {
        let (remote, clone) = scratch_empty_remote_and_clone();
        let outcome = pull_clone(clone.path()).await;
        assert!(
            matches!(outcome, PullOutcome::Conflict { .. }),
            "expected Conflict, got {outcome:?}"
        );

        let pushed = push_sibling_commit(remote.path(), "first");
        match pull_clone(clone.path()).await {
            PullOutcome::Advanced { remote_head } => assert_eq!(remote_head, pushed),
            other => panic!("expected Advanced, got {other:?}"),
        }
        assert_eq!(rev_parse(clone.path(), "HEAD").await.unwrap(), pushed);
        assert!(clone.path().join("first.txt").exists());

        let outcome = pull_clone(clone.path()).await;
        assert!(
            matches!(outcome, PullOutcome::UpToDate),
            "expected UpToDate, got {outcome:?}"
        );
    }

    #[tokio::test]
    async fn a_refused_first_merge_keeps_the_local_file() {
        let (remote, clone) = scratch_empty_remote_and_clone();
        let file = clone.path().join("first.txt");
        std::fs::write(&file, "ours").unwrap();
        push_sibling_commit(remote.path(), "first");

        match pull_clone(clone.path()).await {
            PullOutcome::Conflict { reason, detail } => {
                assert_eq!(reason, ConflictReason::DirtyTree, "{detail}");
            }
            other => panic!("expected Conflict, got {other:?}"),
        }
        let detail = refused_before_fetch(clone.path()).await;
        assert!(detail.contains("origin/main exists"), "{detail}");
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "ours");
        assert!(!try_git(clone.path(), &["rev-parse", "--verify", MAIN]));
    }

    #[tokio::test]
    async fn another_branch_without_commits_is_not_moved() {
        let (remote, clone) = scratch_empty_remote_and_clone();
        let topic = "refs/heads/topic";
        fixture_git(clone.path(), &["symbolic-ref", "HEAD", topic]);
        push_sibling_commit(remote.path(), "first");

        let detail = refused_before_fetch(clone.path()).await;
        assert!(
            detail.contains("refs/heads/topic is checked out"),
            "{detail}"
        );
        assert_eq!(
            fixture_git(clone.path(), &["symbolic-ref", "HEAD"]).trim(),
            topic
        );
        assert!(!try_git(clone.path(), &["rev-parse", "--verify", topic]));
    }

    /// The unpushed commit would be left off `main` by a merge.
    #[tokio::test]
    async fn a_clone_that_lost_main_is_not_taken_for_one_of_an_empty_repo() {
        let (_remote, clone) = scratch_remote_and_clone();
        git_fixture::scratch::local_commit(clone.path(), "ours.txt", "unpushed");
        fixture_git(clone.path(), &["update-ref", "-d", "refs/heads/main"]);

        let detail = refused_before_fetch(clone.path()).await;
        assert!(detail.contains("origin/main exists"), "{detail}");
        assert!(!try_git(
            clone.path(),
            &["rev-parse", "--verify", "refs/heads/main"]
        ));
    }

    /// Git prefers either of them to the branch if it is given only a short name.
    #[tokio::test]
    async fn a_tag_main_and_a_local_branch_origin_main_do_not_hide_what_is_pushed() {
        let (remote, clone) = scratch_remote_and_clone();
        let pushed = push_sibling_commit(remote.path(), "theirs");
        fixture_git(remote.path(), &["tag", "main", "refs/heads/main~1"]);
        fixture_git(clone.path(), &["branch", "origin/main"]);

        match pull_clone(clone.path()).await {
            PullOutcome::Advanced { remote_head } => assert_eq!(remote_head, pushed),
            other => panic!("expected Advanced, got {other:?}"),
        }
        assert_eq!(rev_parse(clone.path(), "HEAD").await.unwrap(), pushed);
    }

    #[tokio::test]
    async fn collect_oneline_caps_at_ten_with_overflow_marker() {
        // Verifies integration between `collect_oneline` and `cap_oneline`
        // end-to-end: the output is bounded at ONELINE_CAP with the
        // "... N more (older)" sentinel on overflow.
        use brenn_lib::util::ONELINE_CAP;

        let (remote, clone) = scratch_remote_and_clone();
        let pusher = tempfile::tempdir().unwrap();
        clone_repo(remote.path(), pusher.path());
        for i in 0..12 {
            std::fs::write(pusher.path().join(format!("f{i}.txt")), "x").unwrap();
            fixture_git(pusher.path(), &["add", "."]);
            fixture_git(pusher.path(), &["commit", "-m", &format!("commit {i}")]);
        }
        fixture_git(pusher.path(), &["push", "origin", "main"]);

        let prev = rev_parse(clone.path(), "HEAD").await.unwrap();
        let outcome = pull_clone(clone.path()).await;
        assert!(matches!(outcome, PullOutcome::Advanced { .. }));
        let new = rev_parse(clone.path(), "HEAD").await.unwrap();

        let lines = collect_oneline(clone.path(), &prev, &new).await.unwrap();
        assert_eq!(lines.len(), ONELINE_CAP);
        let last = lines.last().expect("at least one entry");
        assert!(
            last.starts_with("... ") && last.contains("more (older)"),
            "expected overflow marker, got {last:?}",
        );
    }

    #[test]
    fn oneline_unavailable_formats_short_range() {
        let lines = oneline_unavailable(
            "abcdef1234567890abcdef1234567890abcdef12",
            "1234567890abcdef1234567890abcdef12345678",
        );
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0], "abcdef1..1234567 <oneline unavailable>");
    }

    #[test]
    fn oneline_unavailable_handles_short_sha_input() {
        let lines = oneline_unavailable("abc", "def");
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0], "abc..def <oneline unavailable>");
    }

    #[test]
    fn truncate_handles_utf8_boundary() {
        // A multibyte char at the cut point shouldn't panic.
        let s = "héllo world";
        let t = truncate_detail(s, 5);
        assert!(t.ends_with("..."), "got {t:?}");
    }

    #[test]
    fn classify_fetch_error_auth_patterns() {
        // Every pattern we claim to recognize as Auth must classify as Auth.
        // If this list grows, `classify_fetch_error_match_order` must gain
        // a corresponding regression case.
        let auth_cases = [
            "fatal: Permission denied (publickey).",
            "Permission denied (publickey,keyboard-interactive).",
            "Authentication failed for 'ssh://git@example/repo'",
            "Host key verification failed.",
            // Case insensitivity.
            "AUTHENTICATION FAILED",
            "HOST KEY VERIFICATION FAILED",
        ];
        for stderr in auth_cases {
            assert!(
                matches!(classify_fetch_error(stderr), FetchErrorClass::Auth { .. }),
                "expected Auth for: {stderr:?}",
            );
        }
    }

    #[test]
    fn classify_fetch_error_transient_patterns() {
        // Every pattern we claim to recognize as Transient must classify
        // as Transient. The "connection closed by" string — newly added
        // for MaxStartups throttling — is the key one: it used to fall
        // through to Conflict, which is the bug this refactor fixes.
        let transient_cases = [
            "fatal: Could not resolve host: example.com",
            "Temporary failure in name resolution",
            "ssh: connect to host port 22: Connection refused",
            "Connection reset by peer",
            "Connection timed out",
            "Connection closed by 1.2.3.4 port 22",
            "Network is unreachable",
            "ssh_exchange_identification: read: timed out",
        ];
        for stderr in transient_cases {
            assert!(
                matches!(classify_fetch_error(stderr), FetchErrorClass::Transient),
                "expected Transient for: {stderr:?}",
            );
        }
    }

    #[test]
    fn classify_fetch_error_unmatched_falls_through_to_other() {
        // Anything we don't recognize as Auth or Transient must be Other,
        // which `pull_clone` routes to `PullOutcome::Conflict`. False
        // positives are worse than false negatives (see docstring): a real
        // operator incident classifying as Other surfaces it; a real
        // network blip classifying as Other alerts too early but still
        // visibly.
        let other_cases = [
            "fatal: not a git repository",
            "fatal: couldn't find remote ref main",
            "error: RPC failed; HTTP 500",
            "",
            "unexpected stderr we have never observed",
        ];
        for stderr in other_cases {
            assert!(
                matches!(classify_fetch_error(stderr), FetchErrorClass::Other),
                "expected Other for: {stderr:?}",
            );
        }
    }

    #[test]
    fn classify_fetch_error_match_order() {
        // Match order is load-bearing (see `classify_fetch_error`
        // docstring): a stderr matching both an Auth pattern and a
        // Transient pattern must classify as Auth. Concrete in-the-wild
        // example — a strict sshd denies auth then closes the TCP
        // session, emitting both strings.
        let combined = "ssh: Permission denied (publickey).\nConnection closed by 1.2.3.4 port 22";
        match classify_fetch_error(combined) {
            FetchErrorClass::Auth { .. } => {}
            other => panic!("expected Auth, got {other:?}"),
        }
    }

    // -----------------------------------------------------------------------
    // is_ancestor helper tests
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn is_ancestor_descendant_chain() {
        use git_fixture::scratch::{head, local_commit};
        let (_remote, clone) = scratch_remote_and_clone();
        // Capture the parent SHA, make a commit, then capture the child SHA.
        let parent = head(clone.path());
        local_commit(clone.path(), "child.txt", "child commit");
        let child = head(clone.path());
        // Forward direction: parent is ancestor of child.
        let result = is_ancestor(clone.path(), &parent, &child).await;
        assert!(result.unwrap(), "parent should be an ancestor of child");
        // Reverse direction: child is NOT ancestor of parent.
        // This also catches argument-order inversions in the run_git call.
        let result_rev = is_ancestor(clone.path(), &child, &parent).await;
        assert!(
            !result_rev.unwrap(),
            "child should not be an ancestor of parent"
        );
    }

    #[tokio::test]
    async fn is_ancestor_unrelated_tips() {
        use git_fixture::scratch::orphan_commit;
        let (_remote, clone) = scratch_remote_and_clone();
        let orphan_a = orphan_commit(clone.path(), "orphan-a", "orphan a commit");
        let orphan_b = orphan_commit(clone.path(), "orphan-b", "orphan b commit");
        // Unrelated orphan branches: neither is an ancestor of the other.
        // Test both directions to catch argument-order inversions in the run_git call.
        let result_a_b = is_ancestor(clone.path(), &orphan_a, &orphan_b).await;
        assert!(
            !result_a_b.unwrap(),
            "orphan_a should not be an ancestor of orphan_b"
        );
        let result_b_a = is_ancestor(clone.path(), &orphan_b, &orphan_a).await;
        assert!(
            !result_b_a.unwrap(),
            "orphan_b should not be an ancestor of orphan_a"
        );
    }

    #[tokio::test]
    async fn is_ancestor_reflexive() {
        // A commit is its own ancestor per git merge-base semantics.
        // Note: pull_clone short-circuits new_head==remote_head before calling
        // is_ancestor, so this case is only exercised by future callers.
        use git_fixture::scratch::head;
        let (_remote, clone) = scratch_remote_and_clone();
        let sha = head(clone.path());
        let result = is_ancestor(clone.path(), &sha, &sha).await;
        assert!(result.unwrap(), "commit should be its own ancestor");
    }

    // -----------------------------------------------------------------------
    // classify_post_merge unit tests
    // -----------------------------------------------------------------------

    const PREV: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const REMOTE: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const NEW: &str = "cccccccccccccccccccccccccccccccccccccccc";

    #[test]
    fn classify_case_a_classic() {
        let result = classify_post_merge(Some(PREV), REMOTE, NEW, Ok(true));
        assert_eq!(result, PostMergeOutcome::Advanced);
    }

    #[test]
    fn classify_case_a_local_already_ahead() {
        let result = classify_post_merge(Some(PREV), REMOTE, PREV, Ok(true));
        assert_eq!(result, PostMergeOutcome::UpToDate);
    }

    #[test]
    fn classify_case_b_non_descendant() {
        let result = classify_post_merge(Some(PREV), REMOTE, NEW, Ok(false));
        assert_eq!(
            result,
            PostMergeOutcome::InvariantViolation { detail: None }
        );
    }

    #[test]
    fn classify_case_b_non_descendant_no_move() {
        // External interference reset HEAD back to prev; the ancestor check
        // distinguishes this from the benign "clone already ahead" case.
        let result = classify_post_merge(Some(PREV), REMOTE, PREV, Ok(false));
        assert_eq!(
            result,
            PostMergeOutcome::InvariantViolation { detail: None }
        );
    }

    #[test]
    fn classify_case_b_subprocess_error() {
        // `Timeout` stands for every variant: they all route to the same arm.
        let result = classify_post_merge(
            Some(PREV),
            REMOTE,
            NEW,
            Err(GitSubprocessError::Timeout {
                label: "test".to_string(),
            }),
        );
        assert!(
            matches!(
                result,
                PostMergeOutcome::InvariantViolation { detail: Some(_) }
            ),
            "expected InvariantViolation with Some detail, got {result:?}"
        );
    }

    // -----------------------------------------------------------------------
    // Panic site test
    // -----------------------------------------------------------------------

    #[test]
    #[should_panic(expected = "repo_sync invariant violation: post-merge HEAD is not a descendant")]
    fn panic_invariant_violation_emits_expected_message() {
        // Exercises the same code path production uses (detail=None, the clean
        // non-descendant case). Substring match so future field additions to
        // the message don't break this test.
        panic_invariant_violation(
            std::path::Path::new("/tmp/test-clone"),
            Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "cccccccccccccccccccccccccccccccccccccccc",
            None,
        );
    }

    #[test]
    #[should_panic(expected = "ancestry_check_error=")]
    fn panic_invariant_violation_includes_detail_when_present() {
        // When detail is Some (ancestry check crashed, e.g., unknown SHA),
        // the panic message must include the raw stderr so on-call can
        // distinguish object-DB corruption from a genuine non-descendant HEAD.
        panic_invariant_violation(
            std::path::Path::new("/tmp/test-clone"),
            Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "cccccccccccccccccccccccccccccccccccccccc",
            Some("fatal: not a valid object name 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'"),
        );
    }
}
