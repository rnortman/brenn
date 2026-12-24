use std::sync::atomic::Ordering;

use brenn_db::conversation::{self, ConversationStatus};
use brenn_ws_types::{CcState, WsServerMessage};

use super::super::{ActiveBridge, CompactionPhase};

pub(super) async fn mark_conversation_error(bridge: &ActiveBridge) {
    let conn = bridge.db.lock().await;
    // Skip if already Completed (e.g., drain kill completed the conversation
    // before SIGKILL triggered this Died event).
    let conv = conversation::get_conversation_opt(&conn, bridge.conversation_id);
    if let Some(conv) = conv
        && conv.status != ConversationStatus::Completed
    {
        conversation::error_conversation(&conn, bridge.conversation_id);
    }
}

/// Reset the bridge's per-session runtime state to a clean slate: compaction
/// phase + idle timer, context fill, active model, the background-task set, the
/// turn's follow-up and interrupt flags, and whether there is news since the last
/// request for a handoff. Any in-progress compaction is moot once the session is
/// gone, and a reconnecting CC must see no stale fill or model slug.
///
/// Shared by every death/wedge path (intentional shutdown, unexpected death,
/// watchdog-detected wedge), which leave `Normal`, and by a handoff, which is
/// not over yet.
pub(in crate::active_bridge) async fn reset_session_runtime_state(
    bridge: &ActiveBridge,
    phase: CompactionPhase,
) {
    {
        let mut state = bridge.compaction.lock().await;
        state.phase = phase;
        state.cancel_idle_timer();
        state.reminder_sent = false;
        state.compact_boundary_seen = false;
        state.background_holds = 0;
        state.forget_unanswered_prompts();
    }
    // Null out context fill so a reconnecting CC sees a clean slate.
    //
    // Recover rather than propagate a poisoned lock: this reset is the recovery
    // routine the watchdog runs *after* an event-loop panic, and that panic can
    // be the very thing that poisoned this std mutex. The value is being nulled
    // unconditionally, so any poisoned prior value is irrelevant — panicking
    // here would kill the unsupervised watchdog and disable all self-healing.
    *bridge
        .context_usage
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = None;
    // Null active_model_slug so the next handle_initialized starts clean.
    // seed_max_tokens and cc_version are intentionally not reset — they are
    // overwritten unconditionally on the next CC spawn. Poison-tolerant for the
    // same reason as context_usage above.
    *bridge
        .active_model_slug
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = None;
    // The process that owned the background work, and any turn it was about to
    // run, are gone; a death produces no turn end to clear the turn's flags.
    // Poison-tolerant for the same reason as context_usage above.
    bridge
        .background_task_ids
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clear();
    bridge.follow_up_turn_due.store(false, Ordering::SeqCst);
    bridge.interrupt_sent.store(false, Ordering::SeqCst);
    bridge.command_queued.store(false, Ordering::SeqCst);
    bridge.news_since_request.store(true, Ordering::SeqCst);
}

/// What CC last wrote to stderr, for the death log and alert at the site that
/// is about to report the death.
///
/// Taken at the death site rather than inside the reset so the tail lands on the
/// *same* record as the death itself — correlating two ERROR lines by
/// conversation id during an incident is exactly the diagnosis gap this exists
/// to close. Best effort: the session may already be gone (reaped before the
/// report), and a child that wrote nothing leaves an empty tail.
///
/// The wait for the session lock is bounded because one holder — a profile swap
/// — holds it across a CC startup *and* is itself waiting on the caller: the
/// event loop reporting a death is the task that would have to run for the swap
/// to release. Reporting without the tail beats deadlocking the pair.
pub(in crate::active_bridge) async fn session_stderr_tail(bridge: &ActiveBridge) -> Vec<String> {
    const LOCK_WAIT: std::time::Duration = std::time::Duration::from_millis(250);
    let Ok(guard) = tokio::time::timeout(LOCK_WAIT, bridge.session.lock()).await else {
        tracing::warn!(
            conversation_id = bridge.conversation_id,
            "session lock busy; reporting this death without CC's stderr tail"
        );
        return Vec::new();
    };
    guard.as_ref().map(|s| s.stderr_tail()).unwrap_or_default()
}

/// Full clean-slate reset for a bridge that died or wedged unexpectedly: resets
/// runtime state, marks the conversation `Error`, broadcasts the error and error
/// status to attached tabs, and records that the death has been handled.
///
/// Used by both the event loop's unexpected-`Died` path and the wedge watchdog.
/// The watchdog fires its own `Critical` page before calling this; the event
/// loop fires its `Warning` alert before calling this. Alerting — and logging
/// the stderr tail from [`session_stderr_tail`] — is the caller's concern so
/// each path pages at its own severity and in one record.
pub(in crate::active_bridge) async fn reset_dead_session(
    bridge: &ActiveBridge,
    error_message: String,
) {
    reset_session_runtime_state(bridge, CompactionPhase::Normal).await;
    mark_conversation_error(bridge).await;
    bridge.broadcast(WsServerMessage::Error {
        message: error_message,
    });
    bridge.broadcast(WsServerMessage::Status {
        state: CcState::Error,
    });
    // After the `Error` status, so the ended run carries it.
    bridge
        .agent_status
        .session_ended(bridge.conversation_id, false);
    bridge.died_handled.store(true, Ordering::SeqCst);
}
