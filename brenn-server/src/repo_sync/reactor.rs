//! One-cycle reaction: fetch+classify+notify for a single trigger.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use brenn_messaging::repo_sync_cursor::{self, EnqueueRow};
use brenn_obs::alerting::AlertSeverity;
use serde::Serialize;
use tracing::{Instrument, debug, info, info_span, warn};

use super::{RepoSyncCtx, ReportedConflict};
use brenn_git::pull::{
    ConflictReason, PullOutcome, collect_oneline, fetched_upstream, forget_pulled,
    oneline_unavailable, pull_clone, pulled_since, rev_parse, truncate_detail,
};
use brenn_git::subprocess::sanitize_log_line;
use brenn_git::sync::{CloneInfo, SyncTrigger};

// ---------------------------------------------------------------------------
// Typed event payload structs (A2, A3)
// ---------------------------------------------------------------------------

/// Typed payload for A2: repo-sync advance event.
///
/// Fields alphabetical (BTreeMap sort order from serde_json without preserve_order):
/// kind, oneline, remote, slug.
#[derive(Serialize)]
struct RepoSyncAdvanceEvent<'a> {
    // alphabetical: kind, oneline, remote, slug
    kind: &'a str,
    oneline: &'a [String],
    remote: &'a str,
    slug: &'a str,
}

/// Typed payload for A3: repo-sync conflict event.
///
/// Fields alphabetical: detail, kind, reason, remote, slug.
#[derive(Serialize)]
struct RepoSyncConflictEvent<'a> {
    // alphabetical: detail, kind, reason, remote, slug
    detail: &'a str,
    kind: &'a str,
    reason: &'a str,
    remote: &'a str,
    slug: &'a str,
}

/// Consecutive-failure threshold at which an `AuthError` escalates to an
/// operator alert. 1 = fire on first occurrence; auth rejections are
/// unambiguous server-side verdicts that retrying cannot fix.
const AUTH_ESCALATION_THRESHOLD: u32 = 1;

/// Consecutive-failure threshold at which a `TransientError` escalates.
/// 4 cycles ≈ 20 min at the default 5-min poll interval — long enough
/// that a brief forgejo restart (1-2 min) doesn't page, short enough
/// that a real outage reaches the operator before they'd have noticed
/// on their own.
const TRANSIENT_ESCALATION_THRESHOLD: u32 = 4;

/// How long a conversation is not told again of a conflict that stays open and has
/// not changed. Each notice costs the agent a turn over its whole context.
const CONFLICT_REPEAT_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

/// Run one sync cycle for the given trigger: pull every sync-enabled clone of its
/// remote, and notify conversations of conflicts and of every movement of HEAD,
/// whether this cycle's pull caused it or not. Cycles on the same remote are
/// serialized.
pub async fn run_cycle(ctx: RepoSyncCtx, trigger: SyncTrigger) {
    match trigger {
        SyncTrigger::Poll { remote } => {
            run_cycle_for_remote(&ctx, &remote, "poll", None).await;
        }
        SyncTrigger::Push {
            remote,
            acting_conversation_id,
        } => {
            run_cycle_for_remote(&ctx, &remote, "push", acting_conversation_id).await;
        }
    }
}

async fn run_cycle_for_remote(
    ctx: &RepoSyncCtx,
    remote: &str,
    trigger_kind: &'static str,
    acting_conversation_id: Option<i64>,
) {
    let fan_out = sync_clones(ctx, remote, trigger_kind, acting_conversation_id).await;
    deliver(ctx, fan_out).await;
}

/// What a cycle has left to deliver once the lock of its remote is released.
pub(super) struct FanOut {
    pending: Vec<PendingInject>,
    span: tracing::Span,
}

/// The part of a cycle under the lock of `remote`: pulls its clones, moves their
/// cursors and enqueues the notifications. [`deliver`] does the rest.
pub(super) async fn sync_clones(
    ctx: &RepoSyncCtx,
    remote: &str,
    trigger_kind: &'static str,
    acting_conversation_id: Option<i64>,
) -> FanOut {
    let Some(slugs) = ctx.remote_to_slugs.get(remote) else {
        tracing::debug!(remote = %remote, "sync trigger for unknown remote — ignored");
        return FanOut {
            pending: Vec::new(),
            span: tracing::Span::none(),
        };
    };

    // Per-remote Mutex. Cycles on distinct remotes run in parallel; cycles
    // on the same remote serialize.
    //
    // `remote_locks` is built from `remote_to_slugs` at startup, so a
    // missing entry is a startup invariant violation — panic rather than
    // silently skip (matches the missing-clone panic below).
    let lock = ctx
        .remote_locks
        .get(remote)
        .unwrap_or_else(|| panic!("BUG: remote_locks has no entry for {remote:?}"));
    let guard = lock.lock().await;

    let span = info_span!(
        "repo_sync::cycle",
        remote = %remote,
        trigger_kind,
        clones_total = slugs.len(),
    );
    let start = Instant::now();
    // `pulled` and `local` count clones, not commits; one clone can count in both.
    let mut pulled = 0u32;
    let mut local = 0u32;
    let mut conflicts = 0u32;
    let mut transient_errors = 0u32;
    let mut auth_errors = 0u32;
    let mut up_to_date = 0u32;
    let mut skipped = 0u32;
    let mut seeded = 0u32;
    let mut pending: Vec<PendingInject> = Vec::new();

    async {
        for slug in slugs {
            // `remote_to_slugs` is built from `clones` (see
            // `build_remote_to_slugs`), so a missing entry here is a
            // startup-invariant violation — panic rather than silently skip.
            let info = ctx.clones.get(slug).unwrap_or_else(|| {
                panic!(
                    "BUG: remote_to_slugs[{remote}] contains slug {slug:?} \
                     but ctx.clones has no entry for it",
                )
            });
            if !info.sync_enabled {
                skipped += 1;
                continue;
            }

            let pull_span = info_span!(
                "repo_sync::pull",
                slug = %info.slug,
                outcome = tracing::field::Empty,
                pulled_commits = tracing::field::Empty,
                local_commits = tracing::field::Empty,
                prev_head = tracing::field::Empty,
                new_head = tracing::field::Empty,
            );

            // The per-clone work runs under `.instrument(pull_span)`, which
            // enters the span for each poll and exits it before the task
            // yields, so the span never stays on a worker's span stack across
            // a suspension.
            async {
                let outcome = pull_clone(&info.host_path).await;
                pull_span.record("outcome", pull_outcome_label(&outcome));
                match &outcome {
                    PullOutcome::UpToDate => {
                        up_to_date += 1;
                        reset_failure_trackers(ctx, slug);
                        forget_conflict(ctx, slug);
                    }
                    PullOutcome::Advanced { .. } => {
                        // Counted via advance-detection below.
                        reset_failure_trackers(ctx, slug);
                        forget_conflict(ctx, slug);
                    }
                    PullOutcome::TransientError(detail) => {
                        transient_errors += 1;
                        warn!(
                            slug = %slug,
                            detail = %sanitize_log_line(&truncate_detail(detail, 512)),
                            "repo_sync::pull transient error",
                        );
                        handle_transient_error(ctx, info, detail);
                    }
                    PullOutcome::AuthError { reason, detail } => {
                        auth_errors += 1;
                        warn!(
                            slug = %slug,
                            reason = %sanitize_log_line(reason),
                            detail = %sanitize_log_line(&truncate_detail(detail, 512)),
                            "repo_sync::pull auth error",
                        );
                        handle_auth_error(ctx, info, reason, detail);
                    }
                    PullOutcome::Conflict { .. } => {
                        // Reported after advance-detection below.
                        conflicts += 1;
                        reset_failure_trackers(ctx, slug);
                    }
                }

                // Advance-detection runs after every pull outcome — even
                // `TransientError`, since HEAD may have moved locally while
                // the fetch leg failed (operator committed on disk while the
                // network was down).
                let (advance_outcome, work) = detect_and_notify_advance(
                    ctx,
                    info,
                    acting_conversation_id,
                    &outcome,
                    &pull_span,
                )
                .await;
                pending.extend(work);
                match advance_outcome {
                    AdvanceOutcome::Unchanged => {}
                    AdvanceOutcome::Seeded => seeded += 1,
                    AdvanceOutcome::Notified(kinds) => {
                        for kind in kinds {
                            match kind {
                                AdvanceKind::Pulled => pulled += 1,
                                AdvanceKind::Local => local += 1,
                            }
                        }
                    }
                    AdvanceOutcome::HeadReadFailed(err) => {
                        // rev-parse HEAD failing after pull_clone ran is
                        // abnormal but not fatal — log and move on.
                        warn!(
                            slug = %slug,
                            error = %err,
                            "repo_sync: advance-detection rev-parse failed — skipping",
                        );
                    }
                }

                // Stored after the row of commits that were pulled earlier and that
                // this cycle reports: `collapse_repo_sync` takes a conflict for
                // settled if a `pulled` row follows it.
                if let PullOutcome::Conflict { reason, detail } = &outcome {
                    pending.extend(handle_conflict(ctx, info, *reason, detail).await);
                }
            }
            .instrument(pull_span.clone())
            .await;
        }

        // Capture elapsed under-lock before releasing.
        let elapsed = start.elapsed();

        // Release the per-remote lock before fan-out. The dedup invariant
        // is preserved: `last_notified_head` was already written inside
        // `handle_advanced` (above, still under the lock) before we return
        // the PendingInject entries. A concurrent cycle that acquires the
        // lock now will observe the updated cursor and produce no duplicate
        // notification.
        //
        // Note: `guard` is captured by move into this `async { }` block;
        // this `drop` is the sole release point — `guard` is not held past
        // this line even though it was declared before the block.
        drop(guard);

        // Test-only: signal that the lock has been released and there is
        // pending fan-out work. The `!pending.is_empty()` guard mirrors the
        // `pre_fanout_gate` condition in `deliver` — the notify fires only when the
        // gate will also fire, so a waiting test knows the spawned cycle is
        // about to block at the gate (not on the per-remote lock).
        #[cfg(test)]
        if !pending.is_empty()
            && let Some(notify) = &ctx.post_lock_release_notify
        {
            notify.notify_one();
        }

        info!(
            pulled,
            local,
            conflicts,
            transient_errors,
            auth_errors,
            up_to_date,
            seeded,
            skipped,
            elapsed_ms = elapsed.as_millis() as u64,
            "repo_sync cycle complete",
        );
    }
    .instrument(span.clone())
    .await;
    FanOut { pending, span }
}

/// Injects what `fan_out` has into live conversations. Waits for each agent's process
/// to read it, without a limit.
pub(super) async fn deliver(ctx: &RepoSyncCtx, fan_out: FanOut) {
    let FanOut { pending, span } = fan_out;
    async {
        // Test-only: if the gate is set and there is actual fan-out work to
        // do, wait for a permit before beginning. This lets tests verify
        // that the per-remote lock is released before fan-out starts, by
        // blocking cycle 1 here and confirming cycle 2 can enter the lock
        // and complete. The guard only fires when `pending` is non-empty
        // so cycle 2 (which sees no advance) passes through unblocked.
        #[cfg(test)]
        if !pending.is_empty()
            && let Some(gate) = &ctx.pre_fanout_gate
        {
            gate.acquire()
                .await
                .expect("pre_fanout_gate semaphore closed")
                .forget();
        }

        // The rows are already committed to the DB, so a failure here leaves
        // them pending for the next cycle or drain-on-wake.
        let cycle_span = tracing::Span::current();
        for p in pending {
            maybe_inject_pending(ctx, p.conversation_id, p.source)
                .instrument(cycle_span.clone())
                .await;
        }
    }
    .instrument(span)
    .await;
}

/// A live-inject into one conversation, to be made only after the per-remote
/// lock is released.
struct PendingInject {
    conversation_id: i64,
    source: &'static str,
}

impl PendingInject {
    /// Convert a list of `(conversation_id, app_slug)` pairs into a
    /// `Vec<PendingInject>` for the given source. Both `handle_advanced` and
    /// `handle_conflict` produce their work lists this way.
    fn from_targets(targets: Vec<(i64, String)>, source: &'static str) -> Vec<Self> {
        targets
            .into_iter()
            // `app_slug` is carried by the caller for `EnqueueRow` (used later via
            // `submit_ingress`), but `PendingInject` only needs the conversation_id
            // to look up the active bridge at inject time — the slug is not needed here.
            .map(|(conversation_id, _app_slug)| Self {
                conversation_id,
                source,
            })
            .collect()
    }
}

/// Short string label for a `PullOutcome`, used as the `outcome` field on
/// the `repo_sync::pull` span.
fn pull_outcome_label(outcome: &PullOutcome) -> &'static str {
    match outcome {
        PullOutcome::UpToDate => "up_to_date",
        PullOutcome::Advanced { .. } => "advanced",
        PullOutcome::TransientError(_) => "transient_error",
        PullOutcome::AuthError { .. } => "auth_error",
        PullOutcome::Conflict { .. } => "conflict",
    }
}

/// Which failure class a tracker/handler is operating on. Used by
/// `bump_and_maybe_alert` to pick the right map in
/// `PersistentFailureState`.
#[derive(Debug, Clone, Copy)]
enum FailureClass {
    Transient,
    Auth,
}

/// Clear both failure trackers for a slug. Called on any outcome that
/// proves we successfully talked to the remote (UpToDate / Advanced /
/// Conflict — Conflict means the fetch itself succeeded). Clears the
/// `alerted` flag too, so the next fresh failure incident can page.
///
/// Skips the lock entirely in the hot path: healthy clones never
/// populate the trackers, so the vast majority of cycles hit the
/// `contains_key` short-circuit without touching the mutex.
fn reset_failure_trackers(ctx: &RepoSyncCtx, slug: &str) {
    let mut state = ctx
        .failure_state
        .lock()
        .expect("failure_state mutex poisoned");
    if !state.transient.contains_key(slug) && !state.auth.contains_key(slug) {
        return;
    }
    state.transient.remove(slug);
    state.auth.remove(slug);
}

/// Called once a pull has succeeded, so that the next conflict is reported at once.
fn forget_conflict(ctx: &RepoSyncCtx, slug: &str) {
    ctx.reported_conflicts
        .lock()
        .expect("reported_conflicts mutex poisoned")
        .remove(slug);
}

/// Increment the relevant per-slug counter, return the new count iff
/// this cycle just crossed the escalation threshold for a fresh
/// incident. Shared by both `handle_transient_error` and
/// `handle_auth_error` — the escalation state machine is identical;
/// only the map and threshold differ.
fn bump_and_maybe_alert(ctx: &RepoSyncCtx, slug: &str, class: FailureClass) -> Option<u32> {
    let mut state = ctx
        .failure_state
        .lock()
        .expect("failure_state mutex poisoned");
    let (map, threshold) = match class {
        FailureClass::Transient => (&mut state.transient, TRANSIENT_ESCALATION_THRESHOLD),
        FailureClass::Auth => (&mut state.auth, AUTH_ESCALATION_THRESHOLD),
    };
    let tracker = map.entry(slug.to_string()).or_default();
    tracker.consecutive = tracker.consecutive.saturating_add(1);
    if tracker.consecutive >= threshold && !tracker.alerted {
        tracker.alerted = true;
        Some(tracker.consecutive)
    } else {
        None
    }
}

/// Bookkeep a `TransientError` occurrence for `slug`; fire the operator
/// alert when the consecutive-count crosses the threshold for a fresh
/// incident.
fn handle_transient_error(ctx: &RepoSyncCtx, info: &CloneInfo, detail: &str) {
    let Some(consecutive) = bump_and_maybe_alert(ctx, &info.slug, FailureClass::Transient) else {
        return;
    };

    let body = format!(
        "Clone {slug} at {remote} has failed {consecutive} consecutive sync cycles \
         with transient errors (network / unreachable / server-side hiccup). \
         Polling will keep retrying. If this persists, investigate the remote \
         or network path.\n\nMost recent detail:\n{detail}",
        slug = info.slug,
        remote = info.remote,
        detail = truncate_detail(detail, 2048),
    );
    ctx.alert_dispatcher
        .with_field("slug", info.slug.clone())
        .with_field("remote", info.remote.clone())
        .with_field("consecutive", consecutive.to_string())
        .alert(
            AlertSeverity::Warning,
            format!("repo_sync: persistent transient errors on {}", info.slug),
            body,
        );
}

/// Bookkeep an `AuthError` occurrence for `slug`; fire on the first
/// cycle of a fresh incident. Threshold is 1 — auth rejection is a
/// server-side verdict that retrying cannot change.
fn handle_auth_error(ctx: &RepoSyncCtx, info: &CloneInfo, reason: &str, detail: &str) {
    if bump_and_maybe_alert(ctx, &info.slug, FailureClass::Auth).is_none() {
        return;
    }

    let body = format!(
        "Clone {slug} at {remote} is failing to authenticate against the \
         remote. Retrying will not help — the remote rejected the credential. \
         Check the SSH key, known_hosts entry, or remote-side authorized_keys.\n\n\
         Reason: {reason}\n\nDetail:\n{detail}",
        slug = info.slug,
        remote = info.remote,
        reason = reason,
        detail = truncate_detail(detail, 2048),
    );
    ctx.alert_dispatcher
        .with_field("slug", info.slug.clone())
        .with_field("remote", info.remote.clone())
        .with_field("reason", reason.to_string())
        .alert(
            AlertSeverity::Warning,
            format!("repo_sync: auth failure on {}", info.slug),
            body,
        );
}

/// Result of advance-detection for one clone in one cycle.
enum AdvanceOutcome {
    /// HEAD unchanged since the last notification.
    Unchanged,
    /// First cycle for this slug since manager startup — we recorded
    /// current HEAD as the baseline and fired no event. Prevents a
    /// one-shot "everything moved" alert storm on restart.
    Seeded,
    /// HEAD moved; `handle_advanced` was fired for commits of these kinds.
    Notified(Vec<AdvanceKind>),
    /// `git rev-parse HEAD` failed. The pull path likely already reported
    /// the underlying problem; we carry a short message for observability.
    HeadReadFailed(String),
}

/// Compare current local HEAD to `last_notified_head[slug]`. If different,
/// report the whole movement and record current HEAD as the "notified" head.
/// If there is no entry yet, only record it.
///
/// The movement has up to two parts, each with only its own commits. If
/// `pull_clone` brought commits in, in this cycle (`PullOutcome::Advanced`) or
/// before it, as `git-repo-pull` and the pulls at a start do (`pulled_since`),
/// the movement up to the pulled commit is `repo_sync:pulled`. What is on top of
/// it, or everything if nothing was pulled, is `repo_sync:local`. If git cannot
/// tell, because `prev` is gone after a rewrite for example, everything is
/// `repo_sync:local`.
///
/// Both parts belong to one cycle, because callers rely on the cursor being at
/// HEAD after it (`RepoSyncCtx::pass_over`), and `acting_conversation_id` is
/// known to this cycle only.
///
/// The `last_notified_head` mutex is only held synchronously for the
/// read-then-conditionally-write; the git/log + notification fan-out runs
/// outside the lock. With the per-remote Mutex in the caller, this means
/// at most one cycle at a time touches a given slug's entry.
///
/// `pull_span` is the per-clone `repo_sync::pull` span opened in
/// `sync_clones`; `new_head`, `prev_head`, `pulled_commits` and
/// `local_commits` are recorded on it as they become known.
async fn detect_and_notify_advance(
    ctx: &RepoSyncCtx,
    info: &CloneInfo,
    acting_conversation_id: Option<i64>,
    pull_outcome: &PullOutcome,
    pull_span: &tracing::Span,
) -> (AdvanceOutcome, Vec<PendingInject>) {
    let current_head = match rev_parse(&info.host_path, "HEAD").await {
        Ok(sha) => sha,
        Err(e) => return (AdvanceOutcome::HeadReadFailed(e), Vec::new()),
    };
    pull_span.record("new_head", current_head.as_str());

    let result = report_movement(
        ctx,
        info,
        acting_conversation_id,
        pull_outcome,
        pull_span,
        &current_head,
    )
    .await;
    // Also if HEAD has not moved: a pull that only brought it back to the cursor has
    // recorded commits that were reported before.
    settle_pulled(ctx, info, &current_head).await;
    result
}

/// Reports the movement from the cursor to `current_head`, if any. The cursor is at
/// `current_head` when it returns, whatever the outcome.
async fn report_movement(
    ctx: &RepoSyncCtx,
    info: &CloneInfo,
    acting_conversation_id: Option<i64>,
    pull_outcome: &PullOutcome,
    pull_span: &tracing::Span,
    current_head: &str,
) -> (AdvanceOutcome, Vec<PendingInject>) {
    // Snapshot the previous notification point. Do the `Option` split
    // outside any `await` to avoid holding the std mutex across awaits.
    let previous: Option<String> = {
        let map = ctx
            .last_notified_head
            .lock()
            .expect("last_notified_head mutex poisoned");
        map.get(&info.slug).cloned()
    };

    let Some(prev) = previous else {
        ctx.advance_cursor(&info.slug, current_head, &[]).await;
        return (AdvanceOutcome::Seeded, Vec::new());
    };
    pull_span.record("prev_head", prev.as_str());

    if prev == current_head {
        return (AdvanceOutcome::Unchanged, Vec::new());
    }

    let pulled = match pull_outcome {
        PullOutcome::Advanced { remote_head } => Some(remote_head.clone()),
        _ => pulled_since(&info.host_path, &prev, current_head)
            .await
            .unwrap_or_else(|error| {
                warn!(
                    slug = %info.slug,
                    prev = %prev,
                    new = %current_head,
                    error = %sanitize_log_line(&error),
                    "repo_sync: could not tell whether commits were pulled — calling them local",
                );
                None
            }),
    };

    let mut parts = Vec::new();
    let mut local_from = prev;
    if let Some(commit) = pulled {
        parts.push(read_advance(info, AdvanceKind::Pulled, &local_from, &commit).await);
        local_from = commit;
    }
    if local_from != current_head {
        parts.push(read_advance(info, AdvanceKind::Local, &local_from, current_head).await);
    }
    for part in &parts {
        let field = match part.kind {
            AdvanceKind::Pulled => "pulled_commits",
            AdvanceKind::Local => "local_commits",
        };
        pull_span.record(field, part.oneline.len() as u64);
    }

    // The caller holds the lock of the remote from before the cursor was read, so
    // concurrent triggers on the same remote can't both observe the pre-advance
    // cursor and double-fire.
    let work = handle_advanced(ctx, info, &parts, acting_conversation_id, current_head).await;
    let kinds = parts.iter().map(|part| part.kind).collect();
    (AdvanceOutcome::Notified(kinds), work)
}

/// Ends the record of pulled commits once the cursor is at `head`, so that they are not
/// reported as pulled again. Only after the cursor has moved: a crash in between leaves
/// a record too many, not one too few.
async fn settle_pulled(ctx: &RepoSyncCtx, info: &CloneInfo, head: &str) {
    let Err(error) = forget_pulled(&info.host_path, head).await else {
        return;
    };
    warn!(
        slug = %info.slug,
        error = %sanitize_log_line(&error),
        "repo_sync: could not update the record of pulled commits",
    );
    ctx.alert_dispatcher
        .with_field("slug", info.slug.clone())
        .with_field("remote", info.remote.clone())
        .alert_once_per_process(
            AlertSeverity::Warning,
            "repo_sync: cannot record pulled commits".to_string(),
            &info.slug,
            format!(
                "Git could not update the ref refs/brenn/pulled in clone {slug} at {path}. \
                 While this lasts, commits that a webhook or GitRepoPull brings in can be \
                 reported as local ones: post-pull hooks do not run for them, and they \
                 bring no handoff request. A lock file left behind by a git process that \
                 was killed is one possible cause.\n\nDetail: {detail}",
                slug = info.slug,
                path = info.host_path.display(),
                detail = truncate_detail(&error, 2048),
            ),
        );
}

/// Classification of observed commits: those that Brenn pulled from the remote
/// (`Pulled`) vs anything else (`Local`). See `detect_and_notify_advance` for the
/// rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AdvanceKind {
    Pulled,
    Local,
}

/// One part of a HEAD movement: commits of one kind, newest first.
struct Advance {
    kind: AdvanceKind,
    oneline: Vec<String>,
}

/// Reads the commits `from..to`. If they can't be read (history rewrite, git-log
/// failure, …), a placeholder stands for them: better to notify with partial data
/// than silently drop.
async fn read_advance(info: &CloneInfo, kind: AdvanceKind, from: &str, to: &str) -> Advance {
    let oneline = match collect_oneline(&info.host_path, from, to).await {
        Ok(lines) if !lines.is_empty() => {
            debug!(
                slug = %info.slug,
                kind = ?kind,
                prev = %from,
                new = %to,
                commits = lines.len(),
                "repo_sync: advance-detection found HEAD movement",
            );
            lines
        }
        other => {
            warn!(
                slug = %info.slug,
                kind = ?kind,
                prev = %from,
                new = %to,
                result = ?other,
                "repo_sync: could not derive oneline for advance — synthesizing placeholder",
            );
            oneline_unavailable(from, to)
        }
    };
    Advance { kind, oneline }
}

/// Route an observed HEAD movement, and move the cursor to `new_head`, its end.
///
/// The `parts` are enqueued in their order, in one transaction with the cursor.
/// Each has its own source (`repo_sync:pulled` vs `repo_sync:local`) and payload
/// `kind` field so the drain-time collapser and the LLM can distinguish
/// provenance.
///
/// `acting_conversation_id` is the conversation that triggered the cycle
/// via a `SyncTrigger::Push { .. }` emitted from an MCP git tool. Callers
/// that aren't tied to a specific conversation (poll, webhook, resume)
/// pass `None`. We filter the acting conversation out of the target list
/// so the conversation that just invoked `GitRepoPull` /
/// `GitRepoCommitAndPush` doesn't get a redundant notification for the
/// change it made itself. The filter covers all parts: the trigger does not
/// say which of the two tools it was.
async fn handle_advanced(
    ctx: &RepoSyncCtx,
    info: &CloneInfo,
    parts: &[Advance],
    acting_conversation_id: Option<i64>,
    new_head: &str,
) -> Vec<PendingInject> {
    let mut targets = consumer_conversations(ctx, &info.consumer_apps).await;
    if let Some(acting) = acting_conversation_id {
        targets.retain(|(id, _slug)| *id != acting);
    }
    if targets.is_empty() {
        tracing::debug!(
            slug = %info.slug,
            acting_conversation_id,
            "advance: no consumer conversations (after acting-conversation filter) — still advancing cursor",
        );
    }

    let notices: Vec<AdvanceNotice> = parts
        .iter()
        .map(|part| AdvanceNotice::new(info, part))
        .collect();
    // May be empty: the acting conversation was the only consumer, or no consumer
    // app has a live conversation. The cursor must advance all the same.
    let rows: Vec<EnqueueRow<'_>> = notices
        .iter()
        .flat_map(|notice| {
            targets.iter().map(|(cid, app_slug)| EnqueueRow {
                conversation_id: *cid,
                app_slug: app_slug.as_str(),
                source: notice.source,
                summary: &notice.summary,
                payload: &notice.payload,
            })
        })
        .collect();

    ctx.advance_cursor(&info.slug, new_head, &rows).await;

    // Post-pull hooks: run integration commands for apps that have them.
    // Only fires on Pulled (externally-sourced data), not Local (the app
    // itself made the change).
    //
    // TODO(post-pull-hooks-per-repo): run only the hooks tied to this repo, and
    // do not let a run for another repo swallow this one.
    if parts.iter().any(|part| part.kind == AdvanceKind::Pulled) {
        for app_slug in &info.consumer_apps {
            if let Some(app) = ctx.apps.get(app_slug)
                && (!app.post_pull_hooks.host.is_empty()
                    || !app.post_pull_hooks.container.is_empty())
            {
                let app = app.clone();
                let slug = info.slug.clone();
                let alert = ctx.alert_dispatcher.clone();
                let lock = Arc::clone(
                    ctx.post_pull_hook_locks
                        .lock()
                        .expect("post_pull_hook_locks mutex poisoned")
                        .entry(app_slug.clone())
                        .or_default(),
                );
                tokio::spawn(async move {
                    // try_lock: if another hook invocation is already
                    // running for this app, skip. The running hook
                    // operates on the latest repo state already.
                    let Ok(_guard) = lock.try_lock() else {
                        debug!(
                            app = %app.slug,
                            repo = %slug,
                            "post_pull_hook already running — coalescing (skip)",
                        );
                        return;
                    };
                    let warnings = brenn_hooks::run_post_pull_hooks(&app, &slug).await;
                    for w in warnings {
                        alert.alert(
                            AlertSeverity::Warning,
                            format!("post_pull_hook warning: {}", app.slug),
                            w,
                        );
                    }
                });
            }
        }
    }

    // One inject takes all pending rows of a conversation, whatever their source.
    match notices.first() {
        Some(notice) => PendingInject::from_targets(targets, notice.source),
        None => Vec::new(),
    }
}

/// What the row of one [`Advance`] holds, the same for each conversation.
struct AdvanceNotice {
    source: &'static str,
    summary: String,
    payload: String,
}

impl AdvanceNotice {
    fn new(info: &CloneInfo, part: &Advance) -> Self {
        let (source, kind, how) = match part.kind {
            AdvanceKind::Pulled => (
                brenn_messaging::REPO_SYNC_SOURCE_PULLED,
                brenn_messaging::REPO_SYNC_KIND_PULLED,
                "from remote",
            ),
            AdvanceKind::Local => (
                brenn_messaging::REPO_SYNC_SOURCE_LOCAL,
                brenn_messaging::REPO_SYNC_KIND_LOCAL,
                "locally",
            ),
        };
        let n = part.oneline.len();
        let event = RepoSyncAdvanceEvent {
            kind,
            oneline: &part.oneline,
            remote: &info.remote,
            slug: &info.slug,
        };
        Self {
            source,
            summary: format!(
                "repo {} advanced {how} ({n} new commit{})",
                info.slug,
                if n == 1 { "" } else { "s" },
            ),
            payload: serde_json::to_string(&event)
                .expect("RepoSyncAdvanceEvent serialization is infallible"),
        }
    }
}

/// Route a pull that failed with a merge-side conflict.
///
/// Routing rule:
/// - `primary_apps` is non-empty (the common case): notify primary-pool
///   consumers. They have the write access to investigate and resolve.
///   A conversation that was told with the same `reason` less than
///   `CONFLICT_REPEAT_INTERVAL` ago, while `origin/main` was at the same
///   commit, is left out. The notice may have been dropped unread since; the
///   next one makes up for that. If `origin/main` cannot be read, it is taken
///   not to have moved.
/// - `primary_apps` is empty (RO-only clone): no LLM event — we fire a
///   `Warning` alert to the operator via `AlertDispatcher` instead,
///   deduped per (slug, reason) for the process lifetime so a recurring
///   conflict doesn't spam.
async fn handle_conflict(
    ctx: &RepoSyncCtx,
    info: &CloneInfo,
    reason: ConflictReason,
    detail: &str,
) -> Vec<PendingInject> {
    let reason_text = reason.to_string();
    // Log the conflict for grep-based forensics. Truncate to 512 bytes
    // — the full 2KB detail rides the event payload below.
    warn!(
        slug = %info.slug,
        reason = %reason,
        detail = %truncate_detail(detail, 512),
        "repo_sync: pull conflict",
    );

    if info.primary_apps.is_empty() {
        ctx.alert_dispatcher
            .with_field("slug", info.slug.clone())
            .with_field("remote", info.remote.clone())
            .with_field("reason", reason_text.clone())
            .with_field("detail", truncate_detail(detail, 2048))
            .alert_once_per_process(
                AlertSeverity::Warning,
                "repo_sync: RO-only conflict".to_string(),
                &format!("{}|{}", info.slug, reason),
                format!(
                    "Clone {slug} at {remote} failed to fast-forward. \
                     No read-write mount exists, so no agent can resolve it. \
                     Reason: {reason}\n\nDetail: {detail}",
                    slug = info.slug,
                    remote = info.remote,
                ),
            );
        return Vec::new();
    }

    let conflict_event = RepoSyncConflictEvent {
        detail,
        kind: brenn_messaging::REPO_SYNC_KIND_CONFLICT,
        reason: &reason_text,
        remote: &info.remote,
        slug: &info.slug,
    };
    let payload = serde_json::to_string(&conflict_event)
        .expect("RepoSyncConflictEvent serialization is infallible");
    let summary = format!("repo {} pull conflict: {}", info.slug, reason);
    let source = brenn_messaging::REPO_SYNC_SOURCE_CONFLICT;

    let mut targets = consumer_conversations(ctx, &info.primary_apps).await;
    if targets.is_empty() {
        // Primary-pool has no conversations yet (fresh app, never used).
        // Log and move on; when the user first spawns the app, they'll
        // see the current state of the clone naturally.
        tracing::debug!(
            slug = %info.slug,
            "conflict: no primary-pool conversations — skipping enqueue",
        );
        return Vec::new();
    }

    let fetched = fetched_upstream(&info.host_path).await;
    let now = tokio::time::Instant::now();
    let upstream = {
        let mut reported = ctx
            .reported_conflicts
            .lock()
            .expect("reported_conflicts mutex poisoned");
        let upstream = fetched.unwrap_or_else(|error| {
            warn!(
                slug = %info.slug,
                error = %sanitize_log_line(&error),
                "repo_sync: could not read origin/main of a clone in conflict",
            );
            reported
                .get(&info.slug)
                .and_then(|conflict| conflict.upstream.clone())
        });
        reported.retain(|slug, conflict| *slug != info.slug || conflict.upstream == upstream);
        if let Some(conflict) = reported.get(&info.slug) {
            targets.retain(|(id, _app_slug)| {
                conflict
                    .told
                    .get(&(reason, *id))
                    .is_none_or(|told| now.duration_since(*told) >= CONFLICT_REPEAT_INTERVAL)
            });
        }
        upstream
    };
    if targets.is_empty() {
        debug!(slug = %info.slug, "conflict: already reported");
        return Vec::new();
    }

    // Enqueued without a cursor: a conflict means no new HEAD to record. The rows
    // must land atomically.
    let rows: Vec<EnqueueRow<'_>> = targets
        .iter()
        .map(|(cid, app_slug)| EnqueueRow {
            conversation_id: *cid,
            app_slug: app_slug.as_str(),
            source,
            summary: &summary,
            payload: &payload,
        })
        .collect();
    {
        let mut conn = ctx.db.lock().await;
        repo_sync_cursor::enqueue_batch(&mut conn, &rows);
    }

    // Only after the commit: a conversation counts as told once its row is stored.
    let told = targets.iter().map(|(id, _app_slug)| ((reason, *id), now));
    ctx.reported_conflicts
        .lock()
        .expect("reported_conflicts mutex poisoned")
        .entry(info.slug.clone())
        .or_insert_with(|| ReportedConflict {
            upstream,
            told: HashMap::new(),
        })
        .told
        .extend(told);

    PendingInject::from_targets(targets, source)
}

/// Best-effort inject the conversation's pending `repo_sync:*` rows into
/// a live bridge if one exists. The durable enqueue happened atomically
/// in `upsert_and_enqueue` / `enqueue_batch` before this runs.
///
/// **At-least-once semantics:** the inject rebuilds a
/// *collapsed* message from all of the conversation's currently-pending
/// `repo_sync:*` rows — not just the one this cycle produced. That way:
/// - Prior rows that failed to inject on an earlier cycle get re-attempted
///   here without a dedicated retry loop.
/// - Multiple rows accumulated in one cycle coalesce into one inject.
/// - Inject failure leaves every row pending; drain-on-wake handles them.
///
/// Non-repo_sync rows (cron, discord, pfin) are *not* touched by the live
/// path — those sources have their own submit_event path. We only pull
/// repo_sync:* rows into this inject.
///
/// Fetch, send and mark run under the bridge's bus-delivery lock, so two
/// cycles, or a cycle and a drain, never send the same rows twice.
async fn maybe_inject_pending(ctx: &RepoSyncCtx, conversation_id: i64, source: &str) {
    // `repo_sync::deliver` observability span. Records the
    // conversation, whether a live bridge was present, and the counts of
    // queued/injected rows. Lets us see at a glance which consumers got
    // live-injected vs queued for drain.
    let span = info_span!(
        "repo_sync::deliver",
        conversation_id,
        source = %source,
        bridge_alive = tracing::field::Empty,
        // Count of this conversation's pending repo_sync:* rows at fetch
        // time (pre-collapse). `marked` logged below reports the count
        // actually written to the DB on success.
        pending_count = tracing::field::Empty,
        outcome = tracing::field::Empty,
    );
    // The body runs under `.instrument(span)`, which enters the span for
    // each poll and exits it before the task yields, so the span never stays
    // on a worker's span stack across a suspension.
    async {
        let bridge_alive = ctx.active_bridges.get(conversation_id).await;
        let delivery = match &bridge_alive {
            Some(bridge) => bridge.begin_store_delivery().await,
            None => None,
        };
        let repo_sync_pending: Vec<brenn_messaging::IngressEvent> = {
            let conn = ctx.db.lock().await;
            let subscriber = brenn_lib::messaging::ParticipantId::for_conversation(conversation_id);
            brenn_messaging_store::db::load_pending_ingress_for_drain(&conn, &subscriber)
                .into_iter()
                .map(|(_push_id, ev)| ev)
                .filter(|ev| brenn_messaging::is_repo_sync_source(&ev.source))
                .collect()
        };
        span.record("pending_count", repo_sync_pending.len());

        span.record("bridge_alive", bridge_alive.is_some());
        if bridge_alive.is_none() {
            span.record("outcome", "queued_no_bridge");
            return;
        }
        let Some(delivery) = delivery else {
            // The next look at the stores drains these rows.
            span.record("outcome", "queued_stores_closed");
            return;
        };

        if repo_sync_pending.is_empty() {
            // A concurrent fan-out from another cycle already fetched and
            // delivered the row(s) for this conversation. This is routine:
            // the per-remote lock is released before fan-out,
            // so a second cycle can commit rows and deliver them before this
            // cycle's fan-out reaches this consumer.
            span.record("outcome", "no_pending_rows_concurrent_collapse");
            return;
        }

        let collapsed = brenn_messaging::collapse_repo_sync(repo_sync_pending);
        // Render using render_event_drain, which produces both the LLM-facing text
        // (from format_event_batch) and the pre-rendered HTML card. This gives the
        // live repo_sync inject the same wire shape as the drain path.
        let rendered = match brenn_render::system_message::render_event_drain(&collapsed.events) {
            Some(r) => r,
            None => {
                // Same routine concurrent-collapse scenario as above: the
                // collapsed events set is empty because another cycle's inject
                // already delivered them.
                span.record("outcome", "empty_batch_concurrent_collapse");
                return;
            }
        };

        match delivery.send(rendered, collapsed.brings_news).await {
            Ok(()) => {
                // Mark the synthesized summary's subsumed originals delivered,
                // plus any non-synthesized events the collapser passed through
                // (malformed rows). Dedupe because a malformed row can appear
                // in both sets. mark_pending_pushes_delivered is idempotent.
                // Event.id == push_id in the unified ingress store (set by row_to_drain_push).
                let mut ids: std::collections::HashSet<i64> = collapsed
                    .events
                    .iter()
                    .filter(|e| e.id != brenn_messaging::SYNTHETIC_EVENT_ID)
                    .map(|e| e.id)
                    .collect();
                ids.extend(collapsed.original_repo_sync_ids);
                let ids: Vec<i64> = ids.into_iter().collect();
                let marked = ids.len();
                let conn = ctx.db.lock().await;
                brenn_messaging_store::db::mark_pending_pushes_delivered(&conn, &ids);
                // Release the DB lock before emitting tracing output so the
                // mutex isn't held across macro/formatter work.
                drop(conn);
                span.record("outcome", "injected");
                info!(marked, "repo_sync delivered and marked");
            }
            Err(e) => {
                span.record("outcome", "inject_failed");
                warn!(
                    error = %e,
                    "repo_sync live inject failed — rows stay queued for drain or next cycle"
                );
            }
        }
    }
    .instrument(span.clone())
    .await;
}

/// Resolve consumer conversations: every conversation whose `app_slug` is
/// in `apps`, regardless of status. Returns a list of conversation ids.
/// One SQL query. Status filtering is deliberately absent — see
/// `brenn_db::conversation::conversation_ids_for_apps` docstring.
/// Returns `(conversation_id, app_slug)` pairs for all conversations belonging
/// to any of the given apps. Used to build `EnqueueRow` for repo_sync fan-out.
async fn consumer_conversations(
    ctx: &RepoSyncCtx,
    apps: &std::collections::HashSet<String>,
) -> Vec<(i64, String)> {
    if apps.is_empty() {
        return Vec::new();
    }
    let app_list: Vec<String> = apps.iter().cloned().collect();
    let conn = ctx.db.lock().await;
    brenn_db::conversation::conversation_ids_and_slugs_for_apps(&conn, &app_list)
}

#[cfg(test)]
pub(crate) mod tests {
    //! Integration-style tests for the reaction pipeline.
    //!
    //! Each test builds a scratch git remote + one or more clones, a
    //! `RepoSyncCtx` backed by an in-memory DB, and calls
    //! `run_cycle_for_remote` directly. We then assert against the
    //! `events` table and the `last_notified_head` map.

    use super::*;
    use crate::active_bridge::ActiveBridges;
    use brenn_obs::alerting::AlertDispatcher;
    use git_fixture::scratch::{head, local_commit, push_sibling_commit, scratch_remote_and_clone};
    use git_fixture::{clone_repo, git as fixture_git};
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use tokio::sync::Mutex as TokioMutex;

    /// Build a minimal `RepoSyncCtx` with one clone + one consumer app
    /// using a noop alerter. Returns `(ctx, remote_url)`.
    pub(crate) fn build_ctx(
        db: brenn_db::Db,
        clone_path: PathBuf,
        slug: &str,
        app_slugs: &[&str],
    ) -> (RepoSyncCtx, String) {
        let (dispatcher, _handle) = AlertDispatcher::noop();
        let (ctx, remote_url, _info) =
            build_ctx_with_dispatcher(db, clone_path, slug, app_slugs, dispatcher);
        (ctx, remote_url)
    }

    /// Runs one whole cycle on `remote`, as a poll does.
    pub(crate) async fn poll_cycle(ctx: &RepoSyncCtx, remote: &str) {
        run_cycle_for_remote(ctx, remote, "poll", None).await;
    }

    /// Runs the live inject of the conversation's pending rows.
    pub(crate) async fn inject_pending(
        db: brenn_db::Db,
        active_bridges: ActiveBridges,
        conversation_id: i64,
    ) {
        let (ctx, _remote_url) = build_ctx(db, PathBuf::new(), "src-x", &["test"]);
        let ctx = RepoSyncCtx {
            active_bridges,
            ..ctx
        };
        let source = brenn_messaging::REPO_SYNC_SOURCE_PULLED;
        maybe_inject_pending(&ctx, conversation_id, source).await;
    }

    /// Shared construction path for the test-scoped `RepoSyncCtx`. Callers
    /// pass in the `AlertDispatcher` they want (noop for integration tests,
    /// counting for escalation tests) and receive the matching `CloneInfo`
    /// back so unit tests can call the escalation helpers directly.
    fn build_ctx_with_dispatcher(
        db: brenn_db::Db,
        clone_path: PathBuf,
        slug: &str,
        app_slugs: &[&str],
        alert_dispatcher: AlertDispatcher,
    ) -> (RepoSyncCtx, String, CloneInfo) {
        let remote_url = format!("ssh://example/{slug}.git");
        let info = CloneInfo {
            slug: slug.to_string(),
            host_path: clone_path,
            remote: remote_url.clone(),
            sync_enabled: true,
            consumer_apps: app_slugs.iter().map(|s| s.to_string()).collect(),
            primary_apps: app_slugs.iter().map(|s| s.to_string()).collect(),
        };
        let clones: HashMap<String, CloneInfo> =
            [(slug.to_string(), info.clone())].into_iter().collect();
        let mut remote_to_slugs: HashMap<String, Vec<String>> = HashMap::new();
        remote_to_slugs.insert(remote_url.clone(), vec![slug.to_string()]);
        let mut remote_locks: HashMap<String, Arc<TokioMutex<()>>> = HashMap::new();
        remote_locks.insert(remote_url.clone(), Arc::new(TokioMutex::new(())));
        let ctx = RepoSyncCtx {
            db,
            active_bridges: ActiveBridges::new(),
            alert_dispatcher,
            clones: Arc::new(clones),
            remote_to_slugs: Arc::new(remote_to_slugs),
            remote_locks: Arc::new(remote_locks),
            last_notified_head: Arc::new(std::sync::Mutex::new(HashMap::new())),
            failure_state: Arc::new(std::sync::Mutex::new(
                crate::repo_sync::PersistentFailureState::default(),
            )),
            reported_conflicts: Arc::new(std::sync::Mutex::new(HashMap::new())),
            apps: brenn_lib::config::AppTable::empty(),
            post_pull_hook_locks: Arc::new(std::sync::Mutex::new(HashMap::new())),
            pre_fanout_gate: None,
            post_lock_release_notify: None,
        };
        (ctx, remote_url, info)
    }

    /// Set up a user + one conversation for the given app, return conv id.
    /// Uses a unique username per call to avoid collisions when two
    /// conversations of the same app are needed in one test.
    pub(crate) async fn mk_conv(db: &brenn_db::Db, app_slug: &str) -> i64 {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let username = format!("{app_slug}-u{n}");
        let conn = db.lock().await;
        let user_id = brenn_db::auth::user::create_user(&conn, &username, "hash");
        brenn_db::conversation::create_conversation(&conn, user_id, app_slug, false)
    }

    /// Fetch pending `repo_sync:*` events for a conversation, oldest first.
    /// Uses the unified ingress store.
    async fn pending_repo_sync_events(
        db: &brenn_db::Db,
        conv_id: i64,
    ) -> Vec<brenn_messaging::IngressEvent> {
        let conn = db.lock().await;
        let subscriber = brenn_lib::messaging::ParticipantId::for_conversation(conv_id);
        brenn_messaging_store::db::load_pending_ingress_for_drain(&conn, &subscriber)
            .into_iter()
            .map(|(_push_id, ev)| ev)
            .filter(|ev| brenn_messaging::is_repo_sync_source(&ev.source))
            .collect()
    }

    /// Count pending `repo_sync:*` events in the queue for a conversation.
    async fn pending_repo_sync_count(db: &brenn_db::Db, conv_id: i64) -> usize {
        pending_repo_sync_events(db, conv_id).await.len()
    }

    /// Count all `repo_sync:*` ingress pushes across every conversation in the DB.
    pub(crate) async fn total_repo_sync_event_count(db: &brenn_db::Db) -> i64 {
        let conn = db.lock().await;
        conn.query_row(
            "SELECT COUNT(*) FROM messaging_pending_pushes pp \
             JOIN messaging_messages m ON pp.message_id = m.id \
             WHERE m.envelope_type = 'ingress' AND m.ingress_source LIKE 'repo_sync:%'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .expect("total_repo_sync_event_count query failed")
    }

    #[tokio::test]
    async fn cold_start_seeds_last_notified_head_without_firing() {
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        // No events — cold start should seed without firing.
        assert_eq!(pending_repo_sync_count(&db, conv_id).await, 0);
        // last_notified_head should be seeded to current HEAD.
        let current = head(clone.path());
        let map = ctx.last_notified_head.lock().unwrap();
        assert_eq!(map.get("src-x"), Some(&current));
    }

    #[tokio::test]
    async fn second_cycle_with_no_movement_is_no_op() {
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Cycle 1: seed.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        assert_eq!(pending_repo_sync_count(&db, conv_id).await, 0);
        // Cycle 2: nothing moved, nothing to notify.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        assert_eq!(pending_repo_sync_count(&db, conv_id).await, 0);
    }

    #[tokio::test]
    async fn advance_detection_notifies_on_remote_advance() {
        let (remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Cycle 1: cold-start seed.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        // Someone else pushes to origin.
        push_sibling_commit(remote.path(), "external commit");

        // Cycle 2: pull_clone fast-forwards local HEAD; advance-detection
        // compares seeded (old) vs current (new) → notifies.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        assert_eq!(pending_repo_sync_count(&db, conv_id).await, 1);

        // Third cycle: no further movement, no extra event.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        assert_eq!(pending_repo_sync_count(&db, conv_id).await, 1);
    }

    #[tokio::test]
    async fn advance_detection_labels_local_commit_as_local() {
        // Models a manual `git commit` via Bash or an MCP
        // GitRepoCommitAndPush that advanced local HEAD: `pull_clone`
        // returns UpToDate (remote didn't move), but local HEAD did.
        // Advance-detection must catch this AND label it as `local`, not
        // `pulled`, because the commit was authored locally — it did not
        // come from a fetch.
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Cycle 1: cold-start seed.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        // Local commit, no push. This simulates the observed prod bug.
        local_commit(clone.path(), "local.txt", "local manual commit");

        // Cycle 2: pull_clone returns UpToDate (remote still at initial),
        // but advance-detection sees HEAD moved → notifies.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        let events = pending_repo_sync_events(&db, conv_id).await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].source, brenn_messaging::REPO_SYNC_SOURCE_LOCAL);
        let payload: serde_json::Value = serde_json::from_str(&events[0].payload).unwrap();
        assert_eq!(payload["kind"], brenn_messaging::REPO_SYNC_KIND_LOCAL);
        // Human-readable summary must say "advanced locally", not "advanced from remote".
        assert!(
            events[0].summary.contains("advanced locally"),
            "got {:?}",
            events[0].summary,
        );
    }

    #[tokio::test]
    async fn advance_detection_labels_remote_advance_as_pulled() {
        // Genuine remote pull: sibling pushes, the poll cycle fetches and
        // fast-forwards → `PullOutcome::Advanced`. The emitted event must
        // be labeled `pulled`.
        let (remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Cycle 1: cold-start seed.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        // Sibling push advances origin/main.
        push_sibling_commit(remote.path(), "external commit");

        // Cycle 2: fast-forward → Advanced → labeled `pulled`.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        let events = pending_repo_sync_events(&db, conv_id).await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].source, brenn_messaging::REPO_SYNC_SOURCE_PULLED);
        let payload: serde_json::Value = serde_json::from_str(&events[0].payload).unwrap();
        assert_eq!(payload["kind"], brenn_messaging::REPO_SYNC_KIND_PULLED);
        // Human-readable summary must say "advanced from remote", not "advanced locally".
        assert!(
            events[0].summary.contains("advanced from remote"),
            "got {:?}",
            events[0].summary,
        );
    }

    #[tokio::test]
    async fn advance_detection_labels_local_after_transient_fetch_failure() {
        // Also covers AuthError and Conflict, which are classified by the same
        // code path.
        let (_remote, clone) = scratch_remote_and_clone();
        // Point origin at a DNS-failing host so fetch classifies as transient.
        fixture_git(
            clone.path(),
            &[
                "remote",
                "set-url",
                "origin",
                "ssh://git@definitely-nonexistent.example.invalid/none.git",
            ],
        );
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Cycle 1: fetch fails → TransientError. advance-detection still
        // runs and seeds last_notified_head (cold start) — no event.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        assert_eq!(pending_repo_sync_count(&db, conv_id).await, 0);

        local_commit(clone.path(), "post-seed.txt", "local after fetch failed");

        // Cycle 2: fetch fails again → TransientError. advance-detection
        // sees HEAD moved → labeled `local` (NOT pulled; we cannot have
        // pulled anything since fetch failed).
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        let events = pending_repo_sync_events(&db, conv_id).await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].source, brenn_messaging::REPO_SYNC_SOURCE_LOCAL);
        let payload: serde_json::Value = serde_json::from_str(&events[0].payload).unwrap();
        assert_eq!(payload["kind"], brenn_messaging::REPO_SYNC_KIND_LOCAL);
    }

    #[tokio::test]
    async fn advance_detection_pulled_then_local_in_separate_cycles() {
        // Cycle N: sibling push → fast-forward → `pulled` event.
        // Cycle N+1: local commit on top of the just-merged HEAD →
        //           `pull_clone` returns UpToDate → `local` event.
        let (remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Cycle 1: cold-start seed.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        // Sibling push.
        push_sibling_commit(remote.path(), "external commit");
        // Cycle 2: fast-forward → pulled.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        let events = pending_repo_sync_events(&db, conv_id).await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].source, brenn_messaging::REPO_SYNC_SOURCE_PULLED);

        // Now author a local commit on top of the merged HEAD.
        local_commit(clone.path(), "after-pull.txt", "local after pull");
        // Cycle 3: pull_clone UpToDate (remote didn't move again),
        // advance-detection sees HEAD moved → labeled `local`.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        let events = pending_repo_sync_events(&db, conv_id).await;
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].source, brenn_messaging::REPO_SYNC_SOURCE_LOCAL);
    }

    /// `(source, oneline)` of each pending event, the commits by subject only.
    async fn pending_commits(db: &brenn_db::Db, conv_id: i64) -> Vec<(String, Vec<String>)> {
        pending_repo_sync_events(db, conv_id)
            .await
            .into_iter()
            .map(|event| {
                let payload: serde_json::Value = serde_json::from_str(&event.payload).unwrap();
                let commits = payload["oneline"].as_array().into_iter().flatten();
                let subjects = commits
                    .map(|line| {
                        let (_sha, subject) = line.as_str().unwrap().split_once(' ').unwrap();
                        subject.to_string()
                    })
                    .collect();
                (event.source, subjects)
            })
            .collect()
    }

    fn row(source: &str, commits: &[&str]) -> (String, Vec<String>) {
        let commits = commits.iter().map(|commit| commit.to_string()).collect();
        (source.to_string(), commits)
    }

    #[tokio::test]
    async fn commits_pulled_ahead_of_the_cycle_are_pulled_and_those_on_top_local() {
        let pulled = brenn_messaging::REPO_SYNC_SOURCE_PULLED;
        let local = brenn_messaging::REPO_SYNC_SOURCE_LOCAL;
        for commits_on_top in [false, true] {
            let (remote, clone) = scratch_remote_and_clone();
            let hook_dir = tempfile::tempdir().unwrap();
            let marker = hook_dir.path().join("hook_ran");
            let app = mk_hook_app("appa", hook_dir.path().to_path_buf(), "hook_ran");
            let db = crate::test_support::init_db_memory();
            let conv_id = mk_conv(&db, "appa").await;
            let (ctx, remote_url) =
                build_ctx_with_hooks(db.clone(), clone.path().to_path_buf(), "src-x", "appa", app);
            run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

            push_sibling_commit(remote.path(), "theirs");
            let outcome = pull_clone(clone.path()).await;
            assert!(
                matches!(outcome, PullOutcome::Advanced { .. }),
                "{outcome:?}"
            );
            let mut expected = vec![row(pulled, &["theirs"])];
            if commits_on_top {
                local_commit(clone.path(), "ours.txt", "ours");
                expected.push(row(local, &["ours"]));
            }
            for _ in 0..3 {
                run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
                assert_eq!(pending_commits(&db, conv_id).await, expected);
            }
            assert!(wait_for_marker(&marker, 5000).await, "the hook has run");
        }
    }

    #[tokio::test]
    async fn pulled_commits_are_local_when_head_comes_back_to_them() {
        let pulled = brenn_messaging::REPO_SYNC_SOURCE_PULLED;
        let local = brenn_messaging::REPO_SYNC_SOURCE_LOCAL;
        for (ahead_of_the_cycle, pulled_twice) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let (remote, clone) = scratch_remote_and_clone();
            let db = crate::test_support::init_db_memory();
            let conv_id = mk_conv(&db, "appa").await;
            let (ctx, remote_url) =
                build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);
            poll_cycle(&ctx, &remote_url).await;

            push_sibling_commit(remote.path(), "theirs");
            if ahead_of_the_cycle {
                pull_clone(clone.path()).await;
            }
            poll_cycle(&ctx, &remote_url).await;
            if pulled_twice {
                // The pull brings HEAD back to the cursor: nothing to report.
                fixture_git(clone.path(), &["reset", "--hard", "HEAD~1"]);
                if ahead_of_the_cycle {
                    pull_clone(clone.path()).await;
                }
                poll_cycle(&ctx, &remote_url).await;
            }
            fixture_git(clone.path(), &["checkout", "-b", "topic", "HEAD~1"]);
            local_commit(clone.path(), "ours.txt", "ours");
            poll_cycle(&ctx, &remote_url).await;
            fixture_git(clone.path(), &["checkout", "main"]);
            poll_cycle(&ctx, &remote_url).await;
            assert_eq!(
                pending_commits(&db, conv_id).await,
                [
                    row(pulled, &["theirs"]),
                    row(local, &["ours"]),
                    row(brenn_messaging::REPO_SYNC_SOURCE_CONFLICT, &[]),
                    row(local, &["theirs"]),
                ],
                "ahead_of_the_cycle: {ahead_of_the_cycle}, pulled_twice: {pulled_twice}",
            );
        }
    }

    #[tokio::test]
    async fn the_operator_is_told_once_that_pulled_commits_cannot_be_recorded() {
        let (remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let count = Arc::new(AtomicU32::new(0));
        let (dispatcher, _handle) =
            AlertDispatcher::new(CountingAlerter(count.clone()), RateLimiter::new(1024, 60));
        let (ctx, remote_url, _info) = build_ctx_with_dispatcher(
            db.clone(),
            clone.path().to_path_buf(),
            "src-x",
            &["appa"],
            dispatcher,
        );
        poll_cycle(&ctx, &remote_url).await;
        // A ref of this name leaves no room for one below it.
        fixture_git(clone.path(), &["update-ref", "refs/brenn", "HEAD"]);
        let mut expected = Vec::new();
        for message in ["first", "second"] {
            push_sibling_commit(remote.path(), message);
            pull_clone(clone.path()).await;
            poll_cycle(&ctx, &remote_url).await;
            expected.push(row(brenn_messaging::REPO_SYNC_SOURCE_LOCAL, &[message]));
            assert_eq!(pending_commits(&db, conv_id).await, expected);
        }
        // Would wait for a second alert, if there were one.
        wait_for_alerts(&count, 2).await;
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn everything_is_local_if_git_cannot_tell_what_was_pulled() {
        let (remote, clone) = scratch_remote_and_clone();
        let path = clone.path();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) = build_ctx(db.clone(), path.to_path_buf(), "src-x", &["appa"]);
        poll_cycle(&ctx, &remote_url).await;
        local_commit(path, "ours.txt", "ours");
        poll_cycle(&ctx, &remote_url).await;

        let dropped = head(path);
        fixture_git(path, &["reset", "--hard", "HEAD~1"]);
        push_sibling_commit(remote.path(), "theirs");
        pull_clone(path).await;
        fixture_git(path, &["reflog", "expire", "--expire=now", "--all"]);
        fixture_git(path, &["gc", "--prune=now", "--quiet"]);
        let current = head(path);
        assert!(pulled_since(path, &dropped, &current).await.is_err());

        poll_cycle(&ctx, &remote_url).await;
        let events = pending_repo_sync_events(&db, conv_id).await;
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].source, brenn_messaging::REPO_SYNC_SOURCE_LOCAL);
        assert!(
            events[1].payload.contains("<oneline unavailable>"),
            "{}",
            events[1].payload
        );
        let cursor = ctx.last_notified_head.lock().unwrap().get("src-x").cloned();
        assert_eq!(cursor, Some(current));
    }

    #[tokio::test]
    async fn an_own_commit_on_top_of_a_pulled_one_is_not_reported_to_its_author() {
        let (remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let author = mk_conv(&db, "appa").await;
        let other = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        push_sibling_commit(remote.path(), "theirs");
        pull_clone(clone.path()).await;
        local_commit(clone.path(), "ours.txt", "ours");
        for (trigger_kind, acting) in [("push", Some(author)), ("poll", None)] {
            run_cycle_for_remote(&ctx, &remote_url, trigger_kind, acting).await;
            assert_eq!(pending_commits(&db, author).await, []);
            assert_eq!(
                pending_commits(&db, other).await,
                [
                    row(brenn_messaging::REPO_SYNC_SOURCE_PULLED, &["theirs"]),
                    row(brenn_messaging::REPO_SYNC_SOURCE_LOCAL, &["ours"]),
                ]
            );
        }
    }

    #[tokio::test]
    async fn a_conflict_is_stored_after_the_pulled_commits_of_its_cycle() {
        let (remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        push_sibling_commit(remote.path(), "theirs");
        pull_clone(clone.path()).await;
        local_commit(clone.path(), "ours.txt", "ours");
        push_sibling_commit(remote.path(), "in the way");
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        assert_eq!(
            pending_commits(&db, conv_id).await,
            [
                row(brenn_messaging::REPO_SYNC_SOURCE_PULLED, &["theirs"]),
                row(brenn_messaging::REPO_SYNC_SOURCE_LOCAL, &["ours"]),
                row(brenn_messaging::REPO_SYNC_SOURCE_CONFLICT, &[]),
            ]
        );
    }

    #[tokio::test]
    async fn advance_detection_pulled_range_excludes_local_commits() {
        // The within-cycle race (a local commit landing between merge and
        // rev-parse) isn't reproducible in a test, so the local commit
        // comes after the cycle here.
        let (remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Cycle 1: cold-start seed.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        let sibling_sha = push_sibling_commit(remote.path(), "external commit");

        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        let events = pending_repo_sync_events(&db, conv_id).await;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].source, brenn_messaging::REPO_SYNC_SOURCE_PULLED);
        let payload: serde_json::Value = serde_json::from_str(&events[0].payload).unwrap();
        let oneline = payload["oneline"].as_array().unwrap();
        assert_eq!(
            oneline.len(),
            1,
            "pulled oneline should contain only the sibling commit"
        );
        {
            let map = ctx.last_notified_head.lock().unwrap();
            assert_eq!(map.get("src-x"), Some(&sibling_sha));
        }

        local_commit(clone.path(), "local.txt", "local after pull");
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        let events = pending_repo_sync_events(&db, conv_id).await;
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].source, brenn_messaging::REPO_SYNC_SOURCE_LOCAL);
    }

    #[tokio::test]
    async fn acting_conversation_is_suppressed_from_notifications() {
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_a = mk_conv(&db, "appa").await;
        let conv_b = mk_conv(&db, "appa").await; // second conversation, same app
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Cycle 1: cold-start seed.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        // conv_a's MCP tool advances local HEAD.
        local_commit(clone.path(), "x.txt", "conv_a commit");

        // Push trigger with acting_conversation_id = conv_a. Only conv_b
        // should receive a notification.
        run_cycle_for_remote(&ctx, &remote_url, "push", Some(conv_a)).await;
        assert_eq!(pending_repo_sync_count(&db, conv_a).await, 0);
        assert_eq!(pending_repo_sync_count(&db, conv_b).await, 1);
    }

    #[tokio::test]
    async fn acting_conversation_none_notifies_everyone() {
        // Control for the previous test: None means no filter.
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_a = mk_conv(&db, "appa").await;
        let conv_b = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        local_commit(clone.path(), "x.txt", "some commit");
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        assert_eq!(pending_repo_sync_count(&db, conv_a).await, 1);
        assert_eq!(pending_repo_sync_count(&db, conv_b).await, 1);
    }

    #[tokio::test]
    async fn run_cycle_dispatches_push_variant_with_acting_conversation() {
        // Verifies SyncTrigger::Push threads `acting_conversation_id`
        // through `run_cycle` → `run_cycle_for_remote` → filter. Uses the
        // high-level entry point rather than `run_cycle_for_remote`
        // directly, which is all the other tests do.
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_a = mk_conv(&db, "appa").await;
        let conv_b = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Seed, then advance locally.
        run_cycle(
            ctx.clone(),
            SyncTrigger::Poll {
                remote: remote_url.clone(),
            },
        )
        .await;
        local_commit(clone.path(), "p.txt", "acting commit");

        // Dispatch a Push trigger through `run_cycle`.
        run_cycle(
            ctx.clone(),
            SyncTrigger::Push {
                remote: remote_url.clone(),
                acting_conversation_id: Some(conv_a),
            },
        )
        .await;
        assert_eq!(pending_repo_sync_count(&db, conv_a).await, 0);
        assert_eq!(pending_repo_sync_count(&db, conv_b).await, 1);
    }

    #[tokio::test]
    async fn run_cycle_dispatches_push_variant_none_notifies_everyone() {
        // Verifies SyncTrigger::Push { acting_conversation_id: None }
        // fans out to all conversations through `run_cycle` →
        // `run_cycle_for_remote` — the webhook-driven `git-repo-pull`
        // path. Successor to the retired dispatch-level webhook fan-out
        // test; complements the `Some(conv)` suppression case above.
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_a = mk_conv(&db, "appa").await;
        let conv_b = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Seed, then advance locally.
        run_cycle(
            ctx.clone(),
            SyncTrigger::Poll {
                remote: remote_url.clone(),
            },
        )
        .await;
        local_commit(clone.path(), "p.txt", "webhook commit");

        // Dispatch a Push trigger with no acting conversation.
        run_cycle(
            ctx.clone(),
            SyncTrigger::Push {
                remote: remote_url.clone(),
                acting_conversation_id: None,
            },
        )
        .await;
        assert_eq!(pending_repo_sync_count(&db, conv_a).await, 1);
        assert_eq!(pending_repo_sync_count(&db, conv_b).await, 1);
    }

    /// Build a second `RepoSyncCtx` backed by the same `Db`, seeding
    /// `last_notified_head` from the persisted `repo_sync_cursor` rows
    /// via `load_all`. Simulates a restart: same DB, fresh ctx / cache.
    async fn rebuild_ctx_from_persisted(
        db: brenn_db::Db,
        clone_path: PathBuf,
        slug: &str,
        app_slugs: &[&str],
    ) -> (RepoSyncCtx, String) {
        let (mut ctx, remote_url) = build_ctx(db.clone(), clone_path, slug, app_slugs);
        let seeded = {
            let conn = db.lock().await;
            brenn_messaging::repo_sync_cursor::load_all(&conn)
        };
        ctx.last_notified_head = Arc::new(std::sync::Mutex::new(seeded));
        (ctx, remote_url)
    }

    #[tokio::test]
    async fn cursor_persists_across_simulated_restart() {
        // Cycle 1 advances HEAD (cursor row created, events enqueued).
        // Build a fresh ctx seeded via `load_all` from the same DB.
        // Cycle 2 on an unchanged HEAD must be `Unchanged`, not `Seeded`,
        // and must NOT enqueue any new events.
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Cycle 1: seed, then advance.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        local_commit(clone.path(), "a.txt", "first advance");
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        assert_eq!(pending_repo_sync_count(&db, conv_id).await, 1);

        // Drop ctx; rebuild from persisted cursor.
        drop(ctx);
        let (ctx2, remote_url) =
            rebuild_ctx_from_persisted(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"])
                .await;

        // Cycle 2 on unchanged HEAD: must not fire another notification.
        run_cycle_for_remote(&ctx2, &remote_url, "poll", None).await;
        assert_eq!(
            pending_repo_sync_count(&db, conv_id).await,
            1,
            "restart-seeded cursor must treat unchanged HEAD as Unchanged, not Seeded",
        );
    }

    #[tokio::test]
    async fn cursor_survives_head_movement_across_restart_and_notifies() {
        // Cycle 1 advances HEAD X → Y. Drop ctx. Move HEAD Y → Z on
        // disk (simulating "commit landed between restarts"). Rebuild
        // ctx with `load_all`-seeded cache. Cycle 2 must fire a
        // notification for Y → Z, not seed-and-skip.
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Seed, then first advance.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        local_commit(clone.path(), "a.txt", "X->Y");
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        assert_eq!(pending_repo_sync_count(&db, conv_id).await, 1);

        drop(ctx);

        // Simulate the restart: HEAD moves Y -> Z while Brenn is down.
        local_commit(clone.path(), "b.txt", "Y->Z during downtime");

        let (ctx2, remote_url) =
            rebuild_ctx_from_persisted(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"])
                .await;

        // Cycle 2 on the new ctx: advance-detection must fire.
        run_cycle_for_remote(&ctx2, &remote_url, "poll", None).await;
        assert_eq!(
            pending_repo_sync_count(&db, conv_id).await,
            2,
            "restart-seeded cursor must still detect HEAD movement across restart",
        );
    }

    #[tokio::test]
    async fn restart_after_commit_does_not_double_notify() {
        // Cycle 1 advances HEAD X → Y, writes the cursor row, enqueues
        // events. Drop ctx. Rebuild via `load_all`. Cycle 2 on
        // unchanged HEAD Y must assert (a) Unchanged (not Seeded), and
        // (b) no new event rows beyond cycle 1's.
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Seed + advance + drop.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        local_commit(clone.path(), "x.txt", "one advance");
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        let count_before = pending_repo_sync_count(&db, conv_id).await;
        assert_eq!(count_before, 1);
        drop(ctx);

        // Rebuild from persisted state — no HEAD movement on disk.
        let (ctx2, remote_url) =
            rebuild_ctx_from_persisted(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"])
                .await;

        // Cycle 2: must be Unchanged; no new events.
        run_cycle_for_remote(&ctx2, &remote_url, "poll", None).await;
        assert_eq!(
            pending_repo_sync_count(&db, conv_id).await,
            count_before,
            "no new events should fire after restart when HEAD is unchanged",
        );
    }

    #[tokio::test]
    async fn seed_persists_across_restart_and_notifies_advance_during_downtime() {
        // Cycle 1 cold-seeds the slug (cursor row written, no events).
        // Drop ctx. Move HEAD while Brenn is "down". Rebuild ctx from the
        // persisted cursor. Cycle 2 must detect the downtime advance and
        // fire exactly one notification.
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Cycle 1: cold seed — no events expected.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        assert_eq!(
            pending_repo_sync_count(&db, conv_id).await,
            0,
            "cold seed must not fire any events",
        );

        // Assert cursor row was persisted to DB with current HEAD.
        let seed_head = head(clone.path());
        let persisted = {
            let conn = db.lock().await;
            brenn_messaging::repo_sync_cursor::load_all(&conn)
        };
        assert_eq!(
            persisted.get("src-x").map(String::as_str),
            Some(seed_head.as_str()),
            "seed path must write cursor row to DB",
        );

        // Drop ctx — simulate Brenn going down.
        drop(ctx);

        // HEAD advances while Brenn is down.
        local_commit(clone.path(), "downtime.txt", "advance during downtime");

        // Rebuild ctx from persisted cursor (simulated restart).
        let (ctx2, remote_url) =
            rebuild_ctx_from_persisted(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"])
                .await;

        // Cycle 2: must detect the downtime advance and fire exactly one event.
        run_cycle_for_remote(&ctx2, &remote_url, "poll", None).await;
        assert_eq!(
            pending_repo_sync_count(&db, conv_id).await,
            1,
            "post-restart cycle must detect advance that landed during downtime",
        );
    }

    #[tokio::test]
    async fn full_cycle_advance_teardown_restart_advance_delivers_two_notifications() {
        // Integration smoke: full-cycle advance → tear down ctx → rebuild
        // ctx → advance again → assert exactly two notifications delivered,
        // prev_head of the second matches new_head of the first.
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Cycle 1: seed.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        // Advance X → Y locally.
        local_commit(clone.path(), "a.txt", "advance 1");
        let y_head = head(clone.path());
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        // Tear down ctx; rebuild from DB (simulated restart).
        drop(ctx);
        let (ctx2, remote_url) =
            rebuild_ctx_from_persisted(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"])
                .await;

        // Cursor row must equal Y at this point.
        let persisted_head = {
            let conn = db.lock().await;
            brenn_messaging::repo_sync_cursor::load_all(&conn)
                .get("src-x")
                .cloned()
                .expect("cursor row present")
        };
        assert_eq!(persisted_head, y_head);

        // Advance Y → Z.
        local_commit(clone.path(), "b.txt", "advance 2");
        run_cycle_for_remote(&ctx2, &remote_url, "poll", None).await;

        let events = pending_repo_sync_events(&db, conv_id).await;
        assert_eq!(events.len(), 2, "exactly two notifications across restart");

        // prev_head of the second event isn't in the payload today, but
        // the invariant is captured transitively: the first event's
        // `oneline` range ended at Y, and the second event's range
        // starts from Y (the cursor we seeded from) — verified by the
        // cursor equalling Y at restart time above.
        let payload2: serde_json::Value = serde_json::from_str(&events[1].payload).unwrap();
        assert_eq!(payload2["kind"], "local");
    }

    #[tokio::test]
    async fn force_push_history_rewrite_after_restart_fires_oneline_unavailable_placeholder() {
        // Advance X → Y (cursor committed). Simulate a restart (rebuild ctx
        // from DB, last_notified_head seeded to Y). Force-push remote to Z
        // (rewrites history, Y unreachable). Manually advance local clone to Z
        // via `reset --hard origin/main`. Run a cycle:
        //   - `pull_clone` returns UpToDate (local == remote == Z)
        //   - `detect_and_notify_advance` sees prev=Y, current=Z; tries
        //     `collect_oneline(Y..Z)`, which fails because Y is not an ancestor
        //     of Z → falls back to `oneline_unavailable` placeholder.
        let (remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Cycle 1: cold-start seed.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        // Advance X → Y: sibling pushes, poll cycle fetches + merges.
        push_sibling_commit(remote.path(), "commit-y");
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        let events_after_y = pending_repo_sync_events(&db, conv_id).await;
        assert_eq!(
            events_after_y.len(),
            1,
            "advance X->Y should produce one event"
        );
        // Y is now the persisted cursor head.

        // Simulate restart: drop ctx, rebuild from DB. The restored context
        // has last_notified_head seeded from the cursor row (= Y).
        drop(ctx);
        let (ctx2, remote_url) =
            rebuild_ctx_from_persisted(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"])
                .await;

        // Force-push: rewrite remote history so Y is no longer reachable.
        // Build a sibling clone, reset to the parent of Y, add a new commit
        // (Z), and force-push. Z is now origin/main; Y is unreachable.
        let force_sibling = tempfile::tempdir().unwrap();
        clone_repo(remote.path(), force_sibling.path());
        fixture_git(force_sibling.path(), &["reset", "--hard", "HEAD~1"]);
        std::fs::write(force_sibling.path().join("rewrite.txt"), "force").unwrap();
        fixture_git(force_sibling.path(), &["add", "."]);
        fixture_git(
            force_sibling.path(),
            &["commit", "-m", "force-pushed replacement"],
        );
        fixture_git(force_sibling.path(), &["push", "--force", "origin", "main"]);

        // Advance the local tracking clone to Z via fetch + hard-reset,
        // simulating an external "git reset --hard origin/main". After this
        // the local clone HEAD == Z; the cursor still says Y (from the DB
        // restored in rebuild_ctx_from_persisted).
        fixture_git(clone.path(), &["fetch", "origin"]);
        fixture_git(clone.path(), &["reset", "--hard", "origin/main"]);
        // Prune Y's objects so that `collect_oneline(Y..Z)` fails with a
        // "bad object" error. A fabricated SHA would test a different "bad
        // revision" path instead.
        fixture_git(clone.path(), &["reflog", "expire", "--expire=now", "--all"]);
        fixture_git(clone.path(), &["gc", "--prune=now", "--quiet"]);

        run_cycle_for_remote(&ctx2, &remote_url, "poll", None).await;

        let events = pending_repo_sync_events(&db, conv_id).await;
        assert_eq!(
            events.len(),
            2,
            "advance after force-push must fire a notification (got {} events)",
            events.len(),
        );
        let last_payload: serde_json::Value = serde_json::from_str(&events[1].payload).unwrap();
        // pull_clone returned UpToDate (local == Z already), so the advance
        // kind must be "local" (not "pulled").
        assert_eq!(
            last_payload["kind"], "local",
            "force-push scenario: pull returned UpToDate so kind must be 'local'"
        );
        let oneline = last_payload["oneline"]
            .as_array()
            .expect("oneline must be an array");
        assert_eq!(oneline.len(), 1, "unavailable placeholder is one entry");
        assert!(
            oneline[0]
                .as_str()
                .unwrap_or("")
                .contains("<oneline unavailable>"),
            "expected oneline_unavailable placeholder, got {oneline:?}",
        );
    }

    #[tokio::test]
    async fn advance_with_acting_only_consumer_still_persists_cursor() {
        // Design-load-bearing invariant for `handle_advanced`: when the
        // acting-conversation filter leaves `targets` empty, the cursor
        // must STILL advance (via `upsert_and_enqueue(..., &[])`). Without
        // this, the next cycle on the same HEAD would re-notify the
        // would-have-been-empty fan-out after any concurrent consumer
        // appeared — and worse, a restart would re-seed from the stale
        // prior cursor, potentially firing a duplicate on the next
        // genuine advance. Covered at the `repo_sync_cursor` unit level
        // with `upsert_and_enqueue_with_empty_rows_still_advances_cursor`;
        // this is the matching reactor-level integration check.
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_acting = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Seed.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        // Advance locally; the only consumer is also the acting conv, so
        // after filtering, `targets` is empty.
        local_commit(clone.path(), "a.txt", "acting-only advance");
        let post_head = head(clone.path());
        run_cycle_for_remote(&ctx, &remote_url, "push", Some(conv_acting)).await;

        // Acting conv suppressed → no event rows.
        assert_eq!(pending_repo_sync_count(&db, conv_acting).await, 0);
        // But the cursor MUST have advanced.
        let persisted = {
            let conn = db.lock().await;
            brenn_messaging::repo_sync_cursor::load_all(&conn)
        };
        assert_eq!(
            persisted.get("src-x").map(String::as_str),
            Some(post_head.as_str()),
            "cursor must advance even when acting-conversation filter empties targets",
        );

        // Second-order check: after restart (fresh cache seeded from the
        // persisted cursor), a cycle on the same HEAD must be Unchanged —
        // no late notification for an advance that was "only for the
        // acting conv".
        drop(ctx);
        let (ctx2, remote_url) =
            rebuild_ctx_from_persisted(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"])
                .await;
        run_cycle_for_remote(&ctx2, &remote_url, "poll", None).await;
        assert_eq!(
            pending_repo_sync_count(&db, conv_acting).await,
            0,
            "restart must not re-notify an advance whose fan-out was empty",
        );
    }

    /// Regression: ensures the per-remote Mutex lives across the whole
    /// cycle including advance-detection. Two concurrent cycles on the
    /// same remote must not both emit a notification for the same
    /// HEAD advance (that would duplicate notifications).
    #[tokio::test]
    async fn concurrent_cycles_on_same_remote_serialize_and_dedupe_advance() {
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Seed.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        local_commit(clone.path(), "y.txt", "one advance");

        // Fire two concurrent cycles for the same remote.
        let (r1, r2) = tokio::join!(
            run_cycle_for_remote(&ctx, &remote_url, "poll", None),
            run_cycle_for_remote(&ctx, &remote_url, "poll", None),
        );
        let _ = (r1, r2);

        // Despite two cycles, only one notification fired — per-remote
        // Mutex serializes, and whoever wins second finds last_notified
        // == current and no-ops.
        assert_eq!(pending_repo_sync_count(&db, conv_id).await, 1);
    }

    /// Regression guard: fan-out runs AFTER the per-remote lock is released,
    /// so a second cycle for the same remote can begin (and complete) while the
    /// first cycle's fan-out is still in progress.
    ///
    /// Shape:
    /// 1. Seed cycle (cycle 1): records `last_notified_head`. No notify or
    ///    gate effect (pending is empty after seed).
    /// 2. Commit on disk.
    /// 3. Spawn cycle 2 in background with `pre_fanout_gate` at 0 permits
    ///    and `post_lock_release_notify` set.
    ///    Cycle 2 pulls the commit, writes `last_notified_head`, releases the
    ///    per-remote lock, fires the notify (only fires when pending is
    ///    non-empty), then blocks at the gate.
    /// 4. From the test task: wait on the notify (deterministic — fires only
    ///    after the lock is released and cycle 2 has pending work, i.e. is
    ///    about to block at the gate), then run cycle 3 for the same remote.
    ///    Because the gate only blocks when `pending` is non-empty, and cycle 3
    ///    observes `last_notified_head` == current HEAD (written by cycle 2
    ///    before the gate), cycle 3 produces no new notification and passes
    ///    through the gate instantly.
    ///    If the lock were still held by cycle 2, cycle 3 would deadlock here.
    /// 5. Release the gate → cycle 2's fan-out completes.
    /// 6. Assert exactly 1 pending event (the one cycle 2 enqueued).
    #[tokio::test]
    async fn fan_out_runs_after_lock_release_allowing_second_cycle_to_enter() {
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;

        // Gate: cycle 2 blocks before fan-out until we add a permit.
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        // Notify: cycle 2 fires this immediately after releasing the lock and
        // before reaching the gate. The test waits here before dispatching
        // cycle 3, making the ordering deterministic rather than probabilistic.
        let lock_released = Arc::new(tokio::sync::Notify::new());

        let (base_ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);
        let ctx_with_gate = RepoSyncCtx {
            pre_fanout_gate: Some(gate.clone()),
            post_lock_release_notify: Some(lock_released.clone()),
            ..base_ctx
        };

        // Cycle 1: cold-start seed. No gate or notify effect (pending is empty
        // after seed, so neither branch fires).
        run_cycle_for_remote(&ctx_with_gate, &remote_url, "poll", None).await;

        // Commit: advance HEAD so cycle 2 has real fan-out work.
        local_commit(clone.path(), "gated.txt", "advance for gate test");

        // Spawn cycle 2 — it will pull the commit, write last_notified_head,
        // release the lock, fire `lock_released`, then block at the gate.
        let ctx2 = ctx_with_gate.clone();
        let remote_url2 = remote_url.clone();
        let cycle2_handle = tokio::spawn(async move {
            run_cycle_for_remote(&ctx2, &remote_url2, "poll", None).await;
        });

        // Wait until cycle 2 has provably released the per-remote lock.
        // The notify fires inside run_cycle_for_remote immediately after
        // `drop(guard)` and before the gate check, so receiving it guarantees
        // the lock is free for cycle 3.
        lock_released.notified().await;

        // Cycle 3: same remote, gate still at 0 permits. Because cycle 2
        // released the per-remote lock before the gate, cycle 3 must be able
        // to acquire the lock and complete. It observes last_notified_head ==
        // current HEAD → Unchanged → pending stays empty → gate is skipped
        // (guard only fires when pending is non-empty).
        //
        // If the lock were still held by cycle 2, this call would deadlock.
        run_cycle_for_remote(&ctx_with_gate, &remote_url, "webhook", None).await;

        // No new events from cycle 3 (dedup invariant).
        assert_eq!(
            pending_repo_sync_count(&db, conv_id).await,
            1,
            "cycle 3 must not produce a duplicate notification (dedup invariant)",
        );

        // Release cycle 2's fan-out.
        gate.add_permits(1);
        cycle2_handle.await.expect("cycle 2 task should complete");

        // Final count still 1 — cycle 2's fan-out ran but no bridge was
        // registered, so the row stays pending (queued_no_bridge path).
        assert_eq!(
            pending_repo_sync_count(&db, conv_id).await,
            1,
            "exactly one notification queued after both cycles complete",
        );
    }

    // -----------------------------------------------------------------------
    // Conflict fanout tests.
    //
    // These exercise the `PullOutcome::Conflict` arm of `run_cycle_for_remote`
    // end-to-end, verifying that conflict events reach the DB and accumulate
    // `PendingInject` entries (or are suppressed when `primary_apps` is empty).
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn conflict_fanout_enqueues_event_and_pending() {
        // End-to-end: diverged git state → `run_cycle_for_remote` →
        // `handle_conflict` writes a DB row → event is queryable with the
        // correct source and payload.
        let (remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Cycle 1: cold-start seed so last_notified_head is established.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        assert_eq!(pending_repo_sync_count(&db, conv_id).await, 0);

        // Diverge: push a sibling commit so remote advances, then commit
        // locally so the clone cannot fast-forward → PullOutcome::Conflict.
        push_sibling_commit(remote.path(), "upstream diverge");
        local_commit(clone.path(), "local.txt", "local diverge");

        // Cycle 2: pull_clone returns Conflict → handle_conflict → DB write.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        // At least one conflict event must be present. We filter by source
        // because advance-detection also fires a REPO_SYNC_SOURCE_LOCAL event
        // (the local commit moved HEAD past the seeded value).
        let events = pending_repo_sync_events(&db, conv_id).await;
        let conflict_events: Vec<_> = events
            .iter()
            .filter(|e| e.source == brenn_messaging::REPO_SYNC_SOURCE_CONFLICT)
            .collect();
        assert!(
            !conflict_events.is_empty(),
            "expected at least one conflict event, got {:?}",
            events.iter().map(|e| &e.source).collect::<Vec<_>>(),
        );

        let ev = &conflict_events[0];
        let payload: serde_json::Value = serde_json::from_str(&ev.payload).unwrap_or_else(|e| {
            panic!(
                "conflict event payload not valid JSON: {e}\npayload: {:?}",
                ev.payload
            )
        });
        assert_eq!(
            payload["kind"],
            brenn_messaging::REPO_SYNC_KIND_CONFLICT,
            "conflict event payload must have kind=conflict",
        );
        assert_eq!(
            payload["slug"]
                .as_str()
                .expect("slug field must be a string"),
            "src-x",
            "conflict event payload slug must match clone slug",
        );
        assert!(
            !payload["reason"]
                .as_str()
                .expect("reason field must be a string")
                .is_empty(),
            "conflict event payload reason must be non-empty",
        );
        assert_eq!(
            payload["remote"]
                .as_str()
                .expect("remote field must be a string"),
            remote_url.as_str(),
            "conflict event payload remote must match the remote URL",
        );
    }

    /// A clone that has diverged from its remote, which no cycle has found yet, and
    /// two conversations of the agent that can resolve it.
    struct Diverged {
        remote: tempfile::TempDir,
        clone: tempfile::TempDir,
        db: brenn_db::Db,
        ctx: RepoSyncCtx,
        remote_url: String,
        conversations: Vec<i64>,
    }

    impl Diverged {
        async fn new() -> Diverged {
            let (remote, clone) = scratch_remote_and_clone();
            let db = crate::test_support::init_db_memory();
            let conversations = vec![mk_conv(&db, "appa").await, mk_conv(&db, "appa").await];
            let (ctx, remote_url) =
                build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);
            poll_cycle(&ctx, &remote_url).await;
            push_sibling_commit(remote.path(), "theirs");
            local_commit(clone.path(), "ours.txt", "ours");
            Diverged {
                remote,
                clone,
                db,
                ctx,
                remote_url,
                conversations,
            }
        }

        /// Runs a cycle and returns how many conflict notices each conversation has
        /// been sent in all.
        async fn notices(&self) -> Vec<usize> {
            poll_cycle(&self.ctx, &self.remote_url).await;
            let mut counts = Vec::new();
            for id in &self.conversations {
                let events = pending_repo_sync_events(&self.db, *id).await;
                let conflicts = events
                    .iter()
                    .filter(|event| event.source == brenn_messaging::REPO_SYNC_SOURCE_CONFLICT);
                counts.push(conflicts.count());
            }
            counts
        }

        fn git(&self, args: &[&str]) {
            fixture_git(self.clone.path(), args);
        }
    }

    /// Moves the clock ahead. It runs on afterwards, because a paused one jumps to the
    /// time limit of git while git runs.
    async fn time_passes(time: Duration) {
        tokio::time::pause();
        tokio::time::advance(time).await;
        tokio::time::resume();
    }

    #[tokio::test]
    async fn an_open_conflict_is_reported_once_a_day() {
        // Longer than the cycles of this test take.
        let margin = Duration::from_secs(600);
        let d = Diverged::new().await;
        assert_eq!(d.notices().await, [1, 1]);
        assert_eq!(d.notices().await, [1, 1]);
        time_passes(CONFLICT_REPEAT_INTERVAL - margin).await;
        assert_eq!(d.notices().await, [1, 1]);
        time_passes(margin).await;
        assert_eq!(d.notices().await, [2, 2]);
        assert_eq!(d.notices().await, [2, 2]);
    }

    #[tokio::test]
    async fn a_conversation_that_was_not_told_of_an_open_conflict_is_told_at_the_next_cycle() {
        let mut d = Diverged::new().await;
        assert_eq!(d.notices().await, [1, 1]);
        d.conversations.push(mk_conv(&d.db, "appa").await);
        assert_eq!(d.notices().await, [1, 1, 1]);
        assert_eq!(d.notices().await, [1, 1, 1]);
    }

    #[tokio::test]
    async fn a_conflict_is_reported_again_at_once_when_the_remote_has_moved() {
        let d = Diverged::new().await;
        assert_eq!(d.notices().await, [1, 1]);
        push_sibling_commit(d.remote.path(), "theirs too");
        assert_eq!(d.notices().await, [2, 2]);
        assert_eq!(d.notices().await, [2, 2]);
    }

    #[tokio::test]
    async fn each_reason_of_a_conflict_is_reported_once_a_day() {
        let d = Diverged::new().await;
        assert_eq!(d.notices().await, [1, 1]);
        // Now a file that git would have to overwrite is in the way.
        d.git(&["reset", "--hard", "HEAD~1"]);
        std::fs::write(d.clone.path().join("theirs.txt"), "ours").unwrap();
        assert_eq!(d.notices().await, [2, 2]);
        assert_eq!(d.notices().await, [2, 2]);
        d.git(&["add", "."]);
        d.git(&["commit", "-m", "ours again"]);
        assert_eq!(d.notices().await, [2, 2]);

        let events = pending_repo_sync_events(&d.db, d.conversations[0]).await;
        let reasons: Vec<String> = events
            .iter()
            .filter(|event| event.source == brenn_messaging::REPO_SYNC_SOURCE_CONFLICT)
            .map(|event| {
                let payload: serde_json::Value = serde_json::from_str(&event.payload).unwrap();
                payload["reason"].as_str().unwrap().to_string()
            })
            .collect();
        assert!(reasons[0].starts_with("non-fast-forward"), "{reasons:?}");
        assert!(reasons[1].starts_with("dirty working tree"), "{reasons:?}");
    }

    #[tokio::test]
    async fn a_conflict_that_was_over_is_reported_again_at_once() {
        for pulled in [false, true] {
            let d = Diverged::new().await;
            assert_eq!(d.notices().await, [1, 1]);
            // Resolved by hand, or by the next pull.
            let resolved = if pulled { "HEAD~1" } else { "origin/main" };
            d.git(&["reset", "--hard", resolved]);
            assert_eq!(d.notices().await, [1, 1]);
            d.git(&["reset", "--hard", "HEAD~1"]);
            local_commit(d.clone.path(), "ours.txt", "ours again");
            assert_eq!(d.notices().await, [2, 2]);
        }
    }

    #[tokio::test]
    async fn a_cycle_that_cannot_reach_the_clone_does_not_end_its_conflict() {
        let d = Diverged::new().await;
        assert_eq!(d.notices().await, [1, 1]);
        let elsewhere = tempfile::tempdir().unwrap();
        let away = elsewhere.path().join("clone");
        std::fs::rename(d.clone.path(), &away).unwrap();
        assert_eq!(d.notices().await, [1, 1]);
        std::fs::rename(&away, d.clone.path()).unwrap();
        assert_eq!(d.notices().await, [1, 1]);
    }

    #[tokio::test]
    async fn a_failed_fetch_is_reported_once_until_a_fetch_succeeds() {
        let d = Diverged::new().await;
        d.git(&["reset", "--hard", "HEAD~1"]);
        let elsewhere = tempfile::tempdir().unwrap();
        let away = elsewhere.path().join("remote");
        for expected in [1, 2] {
            std::fs::rename(d.remote.path(), &away).unwrap();
            assert_eq!(d.notices().await, [expected; 2]);
            assert_eq!(d.notices().await, [expected; 2]);
            std::fs::rename(&away, d.remote.path()).unwrap();
            assert_eq!(d.notices().await, [expected; 2]);
        }
    }

    #[tokio::test]
    async fn the_conflicts_of_two_clones_are_reported_independently() {
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let slugs = ["src-x", "src-y"];
        let repos = slugs.map(|_| scratch_remote_and_clone());
        let [(mut ctx, url_x), (ctx_y, url_y)] = [0, 1].map(|i| {
            let path = repos[i].1.path().to_path_buf();
            build_ctx(db.clone(), path, slugs[i], &["appa"])
        });
        Arc::make_mut(&mut ctx.clones).extend((*ctx_y.clones).clone());
        Arc::make_mut(&mut ctx.remote_to_slugs).extend((*ctx_y.remote_to_slugs).clone());
        Arc::make_mut(&mut ctx.remote_locks).extend((*ctx_y.remote_locks).clone());
        let conflicts = async || {
            for url in [&url_x, &url_y] {
                poll_cycle(&ctx, url).await;
            }
            let events = pending_repo_sync_events(&db, conv_id).await;
            events
                .iter()
                .filter(|event| event.source == brenn_messaging::REPO_SYNC_SOURCE_CONFLICT)
                .map(|event| {
                    let payload: serde_json::Value = serde_json::from_str(&event.payload).unwrap();
                    payload["slug"].as_str().unwrap().to_string()
                })
                .collect::<Vec<_>>()
        };
        assert!(conflicts().await.is_empty());

        for ((remote, clone), slug) in repos.iter().zip(slugs) {
            // Not the same commit in both: `origin/main` has to differ.
            push_sibling_commit(remote.path(), slug);
            local_commit(clone.path(), "ours.txt", "ours");
        }
        for _ in 0..2 {
            assert_eq!(conflicts().await, slugs);
        }
        fixture_git(repos[0].1.path(), &["reset", "--hard", "origin/main"]);
        for _ in 0..2 {
            assert_eq!(conflicts().await, slugs);
        }
    }

    #[tokio::test]
    async fn an_unreadable_origin_main_does_not_count_as_moved() {
        let d = Diverged::new().await;
        assert_eq!(d.notices().await, [1, 1]);
        // git now fails in this clone, which is a conflict with another reason.
        let config = d.clone.path().join(".git/config");
        let readable = std::fs::read(&config).unwrap();
        std::fs::write(&config, "[").unwrap();
        assert!(fetched_upstream(d.clone.path()).await.is_err());
        assert_eq!(d.notices().await, [2, 2]);
        assert_eq!(d.notices().await, [2, 2]);
        std::fs::write(&config, readable).unwrap();
        assert_eq!(d.notices().await, [2, 2]);
    }

    #[tokio::test]
    async fn conflict_ro_only_no_enqueue() {
        // RO-only (empty primary_apps): conflict path fires an alert via
        // AlertDispatcher but does NOT write any DB rows.
        let (remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        // Build ctx with empty app_slugs → both primary_apps and consumer_apps
        // are empty → handle_conflict returns Vec::new() and advance-detection
        // fans out to no one.
        let (ctx, remote_url) = build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &[]);

        // Cycle 1: cold-start seed.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        assert_eq!(
            total_repo_sync_event_count(&db).await,
            0,
            "seed cycle must not write any events",
        );

        // Diverge: same setup as Test 1.
        push_sibling_commit(remote.path(), "upstream diverge");
        local_commit(clone.path(), "local.txt", "local diverge");

        // Cycle 2: Conflict outcome → handle_conflict returns Vec::new()
        // (RO-only branch) → zero DB writes → zero events across all
        // conversations. We check the global count so that a bug removing
        // the `primary_apps.is_empty()` short-circuit would be caught even
        // if the target conversation happened to differ from the one seeded
        // for the per-conv helper.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        assert_eq!(
            total_repo_sync_event_count(&db).await,
            0,
            "RO-only conflict must not write any repo_sync events to the DB",
        );
    }

    // -----------------------------------------------------------------------
    // Escalation policy for persistent-failure alerts.
    //
    // These tests exercise `handle_transient_error`, `handle_auth_error`, and
    // `reset_failure_trackers` at unit granularity. Going through
    // `run_cycle_for_remote` would require injecting a failing git fetch into
    // the filesystem layer, which is more plumbing than the escalation
    // state-machine needs.
    // -----------------------------------------------------------------------

    use brenn_obs::alerting::{CountingAlerter, RateLimiter};
    use std::sync::atomic::{AtomicU32, Ordering};

    /// Build a test ctx whose `AlertDispatcher` is a `CountingAlerter`
    /// so escalation tests can observe how many alerts fired. Reuses
    /// `build_ctx_with_dispatcher` for the rest of the plumbing. The
    /// returned `JoinHandle` must stay alive (the dispatcher's
    /// background task would exit otherwise).
    async fn escalation_ctx(
        slug: &str,
    ) -> (
        RepoSyncCtx,
        Arc<AtomicU32>,
        CloneInfo,
        tokio::task::JoinHandle<()>,
    ) {
        let count = Arc::new(AtomicU32::new(0));
        let alerter = CountingAlerter(count.clone());
        let rate_limiter = RateLimiter::new(1024, 60);
        let (dispatcher, handle) = brenn_obs::alerting::AlertDispatcher::new(alerter, rate_limiter);
        let (ctx, _remote_url, info) = build_ctx_with_dispatcher(
            crate::test_support::init_db_memory(),
            PathBuf::from("/tmp/unused"),
            slug,
            &[],
            dispatcher,
        );
        (ctx, count, info, handle)
    }

    /// Wait for the background alerter task to drain queued messages.
    /// `AlertDispatcher::alert` is non-blocking; alerts are delivered
    /// via an mpsc channel, so tests must yield to let the background
    /// task process them before asserting on the count.
    async fn wait_for_alerts(count: &AtomicU32, expected: u32) {
        for _ in 0..50 {
            if count.load(Ordering::SeqCst) >= expected {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn auth_error_fires_on_first_occurrence() {
        let (ctx, count, info, _h) = escalation_ctx("src-x").await;
        handle_auth_error(&ctx, &info, "ssh publickey rejected", "Permission denied");
        wait_for_alerts(&count, 1).await;
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn auth_error_repeated_does_not_refire_during_incident() {
        let (ctx, count, info, _h) = escalation_ctx("src-x").await;
        for _ in 0..5 {
            handle_auth_error(&ctx, &info, "ssh publickey rejected", "Permission denied");
        }
        wait_for_alerts(&count, 1).await;
        assert_eq!(count.load(Ordering::SeqCst), 1);

        // Counter still ticks (observability); alert gate is the
        // `alerted` flag, not the counter itself.
        let state = ctx.failure_state.lock().unwrap();
        let tracker = state.auth.get("src-x").expect("tracker exists");
        assert_eq!(tracker.consecutive, 5);
        assert!(tracker.alerted);
    }

    #[tokio::test]
    async fn auth_error_fresh_incident_after_recovery_refires() {
        let (ctx, count, info, _h) = escalation_ctx("src-x").await;
        handle_auth_error(&ctx, &info, "ssh publickey rejected", "Permission denied");
        reset_failure_trackers(&ctx, "src-x");
        handle_auth_error(&ctx, &info, "ssh publickey rejected", "Permission denied");
        wait_for_alerts(&count, 2).await;
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn transient_error_does_not_fire_below_threshold() {
        let (ctx, count, info, _h) = escalation_ctx("src-x").await;
        for _ in 0..(TRANSIENT_ESCALATION_THRESHOLD - 1) {
            handle_transient_error(&ctx, &info, "connection timed out");
        }
        // Small pause to let the background alerter run if it was going to.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn transient_error_fires_at_threshold() {
        let (ctx, count, info, _h) = escalation_ctx("src-x").await;
        for _ in 0..TRANSIENT_ESCALATION_THRESHOLD {
            handle_transient_error(&ctx, &info, "connection timed out");
        }
        wait_for_alerts(&count, 1).await;
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn transient_error_above_threshold_does_not_refire() {
        let (ctx, count, info, _h) = escalation_ctx("src-x").await;
        for _ in 0..(TRANSIENT_ESCALATION_THRESHOLD * 3) {
            handle_transient_error(&ctx, &info, "connection timed out");
        }
        wait_for_alerts(&count, 1).await;
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn reset_failure_trackers_clears_both_classes() {
        // reset_failure_trackers removes the slug's entry from both
        // the transient and auth maps, and the `alerted` flag is gone
        // with it. Subsequent failures start fresh.
        let (ctx, count, info, _h) = escalation_ctx("src-x").await;
        for _ in 0..TRANSIENT_ESCALATION_THRESHOLD {
            handle_transient_error(&ctx, &info, "connection timed out");
        }
        handle_auth_error(
            &ctx,
            &info,
            "authentication failed",
            "Authentication failed",
        );
        wait_for_alerts(&count, 2).await;
        assert_eq!(count.load(Ordering::SeqCst), 2);

        reset_failure_trackers(&ctx, "src-x");
        {
            let state = ctx.failure_state.lock().unwrap();
            assert!(state.transient.is_empty());
            assert!(state.auth.is_empty());
        }

        // Fresh transient run should require another full threshold to page.
        for _ in 0..(TRANSIENT_ESCALATION_THRESHOLD - 1) {
            handle_transient_error(&ctx, &info, "connection timed out");
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(count.load(Ordering::SeqCst), 2);
        handle_transient_error(&ctx, &info, "connection timed out");
        wait_for_alerts(&count, 3).await;
        assert_eq!(count.load(Ordering::SeqCst), 3);
    }

    /// Integration test: drive `run_cycle_for_remote` end-to-end with a
    /// remote that will fail to fetch (bogus DNS name), and verify the
    /// reactor's match-arm wiring actually increments the transient
    /// counter. Catches any future refactor that forgets to call
    /// `handle_transient_error` from the match arm — the unit tests
    /// above call the handler directly and would pass silently if the
    /// reactor stopped invoking it.
    #[tokio::test]
    async fn run_cycle_routes_transient_fetch_failure_to_transient_tracker() {
        // Build a real clone, then swap its `origin` URL to a
        // DNS-failing host so `git fetch` classifies as transient.
        let (_remote, clone) = scratch_remote_and_clone();
        fixture_git(
            clone.path(),
            &[
                "remote",
                "set-url",
                "origin",
                "ssh://git@definitely-nonexistent.example.invalid/none.git",
            ],
        );

        let db = crate::test_support::init_db_memory();
        // Conv is required so `consumer_apps` resolves but we don't
        // actually need a notification for this test.
        let _conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Cold-start cycle: the fetch fails immediately, so we never
        // reach the cold-start seed-only path — we get a
        // `TransientError` outcome. The transient tracker should show
        // consecutive=1.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        let state = ctx.failure_state.lock().unwrap();
        let transient = state
            .transient
            .get("src-x")
            .expect("transient tracker must be populated after a TransientError cycle");
        assert_eq!(
            transient.consecutive, 1,
            "reactor match arm must dispatch TransientError to handle_transient_error",
        );
        assert!(
            !transient.alerted,
            "one failure should not cross the threshold",
        );
        // Auth tracker must be untouched — cross-class bleed would be
        // a bug in the dispatch wiring.
        assert!(
            !state.auth.contains_key("src-x"),
            "auth tracker must not be populated by a transient-class outcome",
        );
    }

    /// Integration test: drive `run_cycle_for_remote` end-to-end with a
    /// healthy clone and verify the match arm resets failure trackers
    /// on UpToDate. Catches a future regression where the reactor
    /// forgets to call `reset_failure_trackers` in the success path.
    #[tokio::test]
    async fn run_cycle_resets_failure_trackers_on_successful_fetch() {
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let _conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Seed both trackers so we can observe them being cleared.
        {
            let mut state = ctx.failure_state.lock().unwrap();
            state.transient.insert(
                "src-x".to_string(),
                crate::repo_sync::FailureTracker {
                    consecutive: 3,
                    alerted: false,
                },
            );
            state.auth.insert(
                "src-x".to_string(),
                crate::repo_sync::FailureTracker {
                    consecutive: 1,
                    alerted: true,
                },
            );
        }

        // Healthy remote → UpToDate outcome → match arm calls
        // reset_failure_trackers.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        let state = ctx.failure_state.lock().unwrap();
        assert!(
            !state.transient.contains_key("src-x"),
            "UpToDate match arm must reset the transient tracker",
        );
        assert!(
            !state.auth.contains_key("src-x"),
            "UpToDate match arm must reset the auth tracker",
        );
    }

    // -----------------------------------------------------------------------
    // Post-pull hook dispatch tests.
    //
    // These verify the reactor's hook dispatch wiring: hooks fire on
    // AdvanceKind::Pulled, do NOT fire on Local, and coalesce via
    // try_lock when overlapping.
    // -----------------------------------------------------------------------

    use brenn_lib::config::{AppConfig, CompactionConfig, PostPullHooksConfig};

    /// Build an AppConfig with a post-pull hook that writes a marker file.
    fn mk_hook_app(slug: &str, working_dir: PathBuf, marker_name: &str) -> AppConfig {
        AppConfig {
            working_dir: working_dir.clone(),
            compaction: None::<CompactionConfig>,
            post_pull_hooks: PostPullHooksConfig {
                host: vec![format!("touch {marker_name}")],
                container: vec![],
            },
            ..brenn_lib::config::test_app_config(slug)
        }
    }

    /// Build a `RepoSyncCtx` that includes an app with post-pull hooks.
    fn build_ctx_with_hooks(
        db: brenn_db::Db,
        clone_path: PathBuf,
        slug: &str,
        app_slug: &str,
        app: AppConfig,
    ) -> (RepoSyncCtx, String) {
        let (dispatcher, _handle) = AlertDispatcher::noop();
        let remote_url = format!("ssh://example/{slug}.git");
        let info = CloneInfo {
            slug: slug.to_string(),
            host_path: clone_path,
            remote: remote_url.clone(),
            sync_enabled: true,
            consumer_apps: [app_slug.to_string()].into(),
            primary_apps: [app_slug.to_string()].into(),
        };
        let clones: HashMap<String, CloneInfo> =
            [(slug.to_string(), info.clone())].into_iter().collect();
        let mut remote_to_slugs: HashMap<String, Vec<String>> = HashMap::new();
        remote_to_slugs.insert(remote_url.clone(), vec![slug.to_string()]);
        let mut remote_locks: HashMap<String, Arc<TokioMutex<()>>> = HashMap::new();
        remote_locks.insert(remote_url.clone(), Arc::new(TokioMutex::new(())));

        let mut apps = indexmap::IndexMap::new();
        apps.insert(app_slug.to_string(), app);
        let ctx = RepoSyncCtx {
            db,
            active_bridges: ActiveBridges::new(),
            alert_dispatcher: dispatcher,
            clones: Arc::new(clones),
            remote_to_slugs: Arc::new(remote_to_slugs),
            remote_locks: Arc::new(remote_locks),
            last_notified_head: Arc::new(std::sync::Mutex::new(HashMap::new())),
            failure_state: Arc::new(std::sync::Mutex::new(
                crate::repo_sync::PersistentFailureState::default(),
            )),
            reported_conflicts: Arc::new(std::sync::Mutex::new(HashMap::new())),
            apps: brenn_lib::config::AppTable::new(Arc::new(apps)),
            post_pull_hook_locks: Arc::new(std::sync::Mutex::new(HashMap::new())),
            pre_fanout_gate: None,
            post_lock_release_notify: None,
        };
        (ctx, remote_url)
    }

    /// Wait for a marker file to appear, with timeout.
    async fn wait_for_marker(path: &Path, timeout_ms: u64) -> bool {
        let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_millis(timeout_ms);
        while tokio::time::Instant::now() < deadline {
            if path.exists() {
                return true;
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
        }
        false
    }

    #[tokio::test]
    async fn post_pull_hook_fires_on_pulled() {
        let (remote, clone) = scratch_remote_and_clone();
        let hook_dir = tempfile::tempdir().unwrap();
        let marker = hook_dir.path().join("hook_ran");

        let app = mk_hook_app("appa", hook_dir.path().to_path_buf(), "hook_ran");
        let db = crate::test_support::init_db_memory();
        let _conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx_with_hooks(db.clone(), clone.path().to_path_buf(), "src-x", "appa", app);

        // Cycle 1: cold-start seed.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        // Sibling push → remote advance.
        push_sibling_commit(remote.path(), "external commit");

        // Cycle 2: fast-forward → Pulled → post-pull hook fires.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        assert!(
            wait_for_marker(&marker, 5000).await,
            "post-pull hook should have created marker file on Pulled advance"
        );
    }

    /// `post_pull_hooks` converges at reload, so an agent can have hooks now
    /// and have had none when this context was built. The per-app coalescing
    /// lock is minted on first use.
    #[tokio::test]
    async fn post_pull_hook_fires_for_an_agent_that_gained_hooks_after_boot() {
        let (remote, clone) = scratch_remote_and_clone();
        let hook_dir = tempfile::tempdir().unwrap();
        let marker = hook_dir.path().join("hook_ran");

        // An agent that has no hooks at all — no lock entry exists yet.
        let hookless = AppConfig {
            working_dir: hook_dir.path().to_path_buf(),
            ..brenn_lib::config::test_app_config("appa")
        };
        let db = crate::test_support::init_db_memory();
        let _conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) = build_ctx_with_hooks(
            db.clone(),
            clone.path().to_path_buf(),
            "src-x",
            "appa",
            hookless,
        );
        assert!(
            ctx.post_pull_hook_locks
                .lock()
                .expect("lock table poisoned")
                .is_empty(),
            "the lock table starts empty"
        );

        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        // The reload's swap: the agent now declares a hook.
        let mut apps = indexmap::IndexMap::new();
        apps.insert(
            "appa".to_string(),
            mk_hook_app("appa", hook_dir.path().to_path_buf(), "hook_ran"),
        );
        ctx.apps.store(Arc::new(apps));

        push_sibling_commit(remote.path(), "external commit");
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        assert!(
            wait_for_marker(&marker, 5000).await,
            "an agent that gained hooks at reload must run them on the next pull"
        );
        assert!(
            ctx.post_pull_hook_locks
                .lock()
                .expect("lock table poisoned")
                .contains_key("appa"),
            "the lock entry is minted on first use"
        );
    }

    #[tokio::test]
    async fn post_pull_hook_does_not_fire_on_local() {
        let (_remote, clone) = scratch_remote_and_clone();
        let hook_dir = tempfile::tempdir().unwrap();
        let marker = hook_dir.path().join("hook_ran");

        let app = mk_hook_app("appa", hook_dir.path().to_path_buf(), "hook_ran");
        let db = crate::test_support::init_db_memory();
        let _conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx_with_hooks(db.clone(), clone.path().to_path_buf(), "src-x", "appa", app);

        // Cycle 1: cold-start seed.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        // Local commit (no push) — AdvanceKind::Local.
        local_commit(clone.path(), "local.txt", "local manual commit");

        // Cycle 2: advance detected as Local → hook must NOT fire.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        // Brief yield to let any erroneously spawned task run.
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        assert!(
            !marker.exists(),
            "post-pull hook must not fire on AdvanceKind::Local"
        );
    }

    #[tokio::test]
    async fn post_pull_hook_coalesces_concurrent_invocations() {
        let (remote, clone) = scratch_remote_and_clone();
        let hook_dir = tempfile::tempdir().unwrap();

        // Hook sleeps 500ms then writes a counter file. Two rapid pulls
        // should result in only one invocation (second try_lock skips).
        let app = AppConfig {
            post_pull_hooks: PostPullHooksConfig {
                host: vec![format!(
                    "count=$(cat {dir}/count 2>/dev/null || echo 0); \
                     echo $((count + 1)) > {dir}/count; \
                     sleep 0.5",
                    dir = hook_dir.path().display(),
                )],
                container: vec![],
            },
            ..mk_hook_app("appa", hook_dir.path().to_path_buf(), "unused")
        };
        let db = crate::test_support::init_db_memory();
        let _conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx_with_hooks(db.clone(), clone.path().to_path_buf(), "src-x", "appa", app);

        // Seed.
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        // Two rapid remote advances.
        push_sibling_commit(remote.path(), "commit-1");
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        push_sibling_commit(remote.path(), "commit-2");
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        // Wait for the first (and possibly only) hook to finish.
        let count_file = hook_dir.path().join("count");
        assert!(
            wait_for_marker(&count_file, 5000).await,
            "at least one hook invocation should have run"
        );
        // Give a bit more time for any second invocation.
        tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;

        let count: u32 = std::fs::read_to_string(&count_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // The first hook takes 500ms. The second cycle's try_lock fires
        // while the first is still running, so it should skip. Count = 1.
        assert_eq!(
            count, 1,
            "concurrent hook invocations should coalesce — expected 1, got {count}"
        );
    }

    #[tokio::test]
    async fn transient_and_auth_trackers_are_independent() {
        // Alternating auth and transient outcomes shouldn't reset each
        // other. Each tracker counts its own class in isolation.
        // (Only a non-auth / non-transient outcome resets — see
        // `reset_failure_trackers`.)
        let (ctx, count, info, _h) = escalation_ctx("src-x").await;
        handle_auth_error(&ctx, &info, "ssh publickey rejected", "Permission denied");
        for _ in 0..TRANSIENT_ESCALATION_THRESHOLD {
            handle_transient_error(&ctx, &info, "connection timed out");
        }
        wait_for_alerts(&count, 2).await;
        // One auth alert + one transient alert = two total.
        assert_eq!(count.load(Ordering::SeqCst), 2);

        let state = ctx.failure_state.lock().unwrap();
        assert_eq!(state.auth.get("src-x").unwrap().consecutive, 1);
        assert_eq!(
            state.transient.get("src-x").unwrap().consecutive,
            TRANSIENT_ESCALATION_THRESHOLD,
        );
    }

    // -----------------------------------------------------------------------
    // Wire-shape regression guards for typed event payload structs (A2, A3)
    // -----------------------------------------------------------------------

    /// A2: `RepoSyncAdvanceEvent` must serialize byte-identically to the source
    /// `json!` literal in `handle_advanced`.
    #[test]
    fn repo_sync_advance_matches_reference() {
        // Non-empty oneline.
        let oneline: Vec<String> = vec!["abc1234 add readme".to_string()];
        let event = super::RepoSyncAdvanceEvent {
            kind: brenn_messaging::REPO_SYNC_KIND_PULLED,
            slug: "my-repo",
            remote: "https://git.example.com/user/repo.git",
            oneline: &oneline,
        };
        let produced = serde_json::to_string(&event)
            .expect("RepoSyncAdvanceEvent serialization is infallible");
        let reference = serde_json::json!({
            "kind": brenn_messaging::REPO_SYNC_KIND_PULLED,
            "slug": "my-repo",
            "remote": "https://git.example.com/user/repo.git",
            "oneline": ["abc1234 add readme"],
        })
        .to_string();
        assert_eq!(produced, reference);

        // Empty oneline (no commits visible).
        let empty: Vec<String> = vec![];
        let event2 = super::RepoSyncAdvanceEvent {
            kind: brenn_messaging::REPO_SYNC_KIND_LOCAL,
            slug: "another-repo",
            remote: "https://git.example.com/user/another.git",
            oneline: &empty,
        };
        let produced2 = serde_json::to_string(&event2)
            .expect("RepoSyncAdvanceEvent serialization is infallible");
        let reference2 = serde_json::json!({
            "kind": brenn_messaging::REPO_SYNC_KIND_LOCAL,
            "slug": "another-repo",
            "remote": "https://git.example.com/user/another.git",
            "oneline": [],
        })
        .to_string();
        assert_eq!(produced2, reference2);
    }

    /// A3: `RepoSyncConflictEvent` must serialize byte-identically to the source
    /// `json!` literal in `handle_conflict`.
    #[test]
    fn repo_sync_conflict_matches_reference() {
        let event = super::RepoSyncConflictEvent {
            kind: brenn_messaging::REPO_SYNC_KIND_CONFLICT,
            slug: "conflicted-repo",
            remote: "https://git.example.com/user/conflicted.git",
            reason: "diverged",
            detail: "local HEAD has commits not on remote",
        };
        let produced = serde_json::to_string(&event)
            .expect("RepoSyncConflictEvent serialization is infallible");
        let reference = serde_json::json!({
            "kind": brenn_messaging::REPO_SYNC_KIND_CONFLICT,
            "slug": "conflicted-repo",
            "remote": "https://git.example.com/user/conflicted.git",
            "reason": "diverged",
            "detail": "local HEAD has commits not on remote",
        })
        .to_string();
        assert_eq!(produced, reference);
    }

    // -----------------------------------------------------------------------
    // Span hygiene: no repo_sync span is the thread's current span while the
    // work that opened it is suspended, and the pull span keeps its fields.
    // -----------------------------------------------------------------------

    /// Run `work` joined with a probe future in the same task. Each time the
    /// probe is polled while `work` has started and not finished — so while
    /// `work` is suspended — it reads `Span::current()` and then calls
    /// `on_probe` with the count of such polls so far. Returns that count and
    /// the names of the spans the probe saw.
    async fn probe_current_span(
        work: impl Future<Output = ()>,
        mut on_probe: impl FnMut(usize),
    ) -> (usize, Vec<&'static str>) {
        use std::cell::Cell;
        let started = Cell::new(false);
        let done = Cell::new(false);
        let mut polls = 0usize;
        let mut seen = Vec::new();
        let work = async {
            started.set(true);
            work.await;
            done.set(true);
        };
        let probe = async {
            while !done.get() {
                if started.get() {
                    polls += 1;
                    if let Some(meta) = tracing::Span::current().metadata() {
                        seen.push(meta.name());
                    }
                    on_probe(polls);
                }
                tokio::task::yield_now().await;
            }
        };
        tokio::join!(work, probe);
        (polls, seen)
    }

    #[tokio::test]
    async fn pull_span_is_not_current_while_cycle_is_suspended() {
        let _subscriber = tracing::subscriber::set_default(tracing_subscriber::registry());
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let (ctx, remote_url) = build_ctx(db, clone.path().to_path_buf(), "src-x", &["appa"]);

        let (polls, seen) = probe_current_span(
            run_cycle_for_remote(&ctx, &remote_url, "poll", None),
            |_| {},
        )
        .await;

        assert!(
            polls > 0,
            "the probe never ran while the cycle was suspended"
        );
        assert!(
            seen.is_empty(),
            "{} of {polls} probe polls found a span current while the cycle was suspended, \
             first {:?}",
            seen.len(),
            seen.first(),
        );
    }

    #[tokio::test]
    async fn repo_sync_rows_stay_queued_while_messages_are_held() {
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let id = mk_conv(&db, "appa").await;
        let (ctx, _remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);
        let source = brenn_messaging::REPO_SYNC_SOURCE_PULLED;
        let user_id = {
            let mut conn = db.lock().await;
            let row = EnqueueRow {
                conversation_id: id,
                app_slug: "appa",
                source,
                summary: "advanced",
                payload: "{}",
            };
            repo_sync_cursor::enqueue_batch(&mut conn, &[row]);
            brenn_db::conversation::get_conversation(&conn, id).user_id
        };
        let bridge = crate::active_bridge::ActiveBridge::inject_for_test(
            user_id,
            id,
            "appa",
            db.clone(),
            tokio::sync::broadcast::channel(16).0,
        );
        let mut sent = bridge.install_recording_session_for_test().await;
        ctx.active_bridges.insert(id, bridge.clone()).await;
        bridge.hold_messages_for_test();

        maybe_inject_pending(&ctx, id, source).await;

        assert!(sent.try_recv().is_err());
        let subscriber = brenn_lib::messaging::ParticipantId::for_conversation(id);
        let conn = db.lock().await;
        let pending = brenn_messaging_store::db::load_pending_ingress_for_drain(&conn, &subscriber);
        assert_eq!(pending.len(), 1);
    }

    #[tokio::test]
    async fn deliver_span_is_not_current_while_inject_is_suspended() {
        let _subscriber = tracing::subscriber::set_default(tracing_subscriber::registry());
        let (_remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let conv_id = mk_conv(&db, "appa").await;
        let (ctx, _remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Holding the DB lock suspends `maybe_inject_pending` at its first DB
        // access; the probe releases it after seeing the suspension twice.
        let mut db_guard = Some(db.lock().await);
        let (polls, seen) = probe_current_span(
            maybe_inject_pending(&ctx, conv_id, brenn_messaging::REPO_SYNC_SOURCE_PULLED),
            |n| {
                if n == 2 {
                    db_guard.take();
                }
            },
        )
        .await;

        assert!(db_guard.is_none(), "the probe never released the DB lock");
        assert!(polls >= 2, "the probe ran {polls} times while suspended");
        assert!(
            seen.is_empty(),
            "{} of {polls} probe polls found a span current while the inject was suspended, \
             first {:?}",
            seen.len(),
            seen.first(),
        );
    }

    /// Collects the fields recorded on every `repo_sync::pull` span, one map
    /// per span, pushed to `closed` when the span closes.
    #[derive(Clone, Default)]
    struct PullSpanFields(Arc<std::sync::Mutex<PullSpanState>>);

    #[derive(Default)]
    struct PullSpanState {
        open: HashMap<tracing::span::Id, HashMap<String, String>>,
        closed: Vec<HashMap<String, String>>,
    }

    struct FieldVisitor<'a>(&'a mut HashMap<String, String>);

    impl tracing::field::Visit for FieldVisitor<'_> {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0
                .insert(field.name().to_string(), format!("{value:?}"));
        }

        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.insert(field.name().to_string(), value.to_string());
        }
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for PullSpanFields {
        fn on_new_span(
            &self,
            attrs: &tracing::span::Attributes<'_>,
            id: &tracing::span::Id,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if attrs.metadata().name() != "repo_sync::pull" {
                return;
            }
            let mut fields = HashMap::new();
            attrs.record(&mut FieldVisitor(&mut fields));
            self.0.lock().unwrap().open.insert(id.clone(), fields);
        }

        fn on_record(
            &self,
            id: &tracing::span::Id,
            values: &tracing::span::Record<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if let Some(fields) = self.0.lock().unwrap().open.get_mut(id) {
                values.record(&mut FieldVisitor(fields));
            }
        }

        fn on_close(&self, id: tracing::span::Id, _ctx: tracing_subscriber::layer::Context<'_, S>) {
            let mut state = self.0.lock().unwrap();
            if let Some(fields) = state.open.remove(&id) {
                state.closed.push(fields);
            }
        }
    }

    #[tokio::test]
    async fn pull_span_records_advance_fields() {
        use tracing_subscriber::layer::SubscriberExt;
        let fields = PullSpanFields::default();
        let _subscriber =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(fields.clone()));
        let (remote, clone) = scratch_remote_and_clone();
        let db = crate::test_support::init_db_memory();
        let _conv_id = mk_conv(&db, "appa").await;
        let (ctx, remote_url) =
            build_ctx(db.clone(), clone.path().to_path_buf(), "src-x", &["appa"]);

        // Cycle 1 seeds; cycle 2 fast-forwards over one sibling commit.
        let seeded_head = head(clone.path());
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        let sibling_sha = push_sibling_commit(remote.path(), "external commit");
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;
        push_sibling_commit(remote.path(), "another");
        pull_clone(clone.path()).await;
        local_commit(clone.path(), "one.txt", "one");
        local_commit(clone.path(), "two.txt", "two");
        run_cycle_for_remote(&ctx, &remote_url, "poll", None).await;

        let state = fields.0.lock().unwrap();
        let advanced: Vec<&HashMap<String, String>> = state
            .closed
            .iter()
            .filter(|f| f.get("outcome").map(String::as_str) == Some("advanced"))
            .collect();
        assert_eq!(advanced.len(), 1, "pull spans: {:?}", state.closed);
        let span_fields = advanced[0];
        assert_eq!(span_fields.get("prev_head"), Some(&seeded_head));
        assert_eq!(span_fields.get("new_head"), Some(&sibling_sha));
        assert_eq!(
            span_fields.get("pulled_commits").map(String::as_str),
            Some("1")
        );
        assert_eq!(span_fields.get("local_commits"), None);
        let last = state.closed.last().unwrap();
        assert_eq!(last.get("pulled_commits").map(String::as_str), Some("1"));
        assert_eq!(last.get("local_commits").map(String::as_str), Some("2"));
    }
}
