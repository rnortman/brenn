//! CC's background-task snapshot: the set that holds the process open, and the
//! busy marking for the turn CC runs after work in it stops.

use std::sync::atomic::Ordering;

use brenn_cc::protocol::incoming::BackgroundTask;
use tracing::info;

use crate::active_bridge::ActiveBridge;

/// Replace the bridge's background-task set with CC's latest snapshot.
///
/// When a task left the set the model gets a turn about it, except in a turn
/// Brenn interrupted. With no turn running, that turn is CC's own and starts
/// within milliseconds, so CC is marked busy now. With a turn running, the turn
/// end is told to expect it (`follow_up_turn_due`) unless a primary-agent tool
/// result absorbs it into the running turn first.
pub(super) fn handle_background_tasks_changed(bridge: &ActiveBridge, tasks: Vec<BackgroundTask>) {
    let task_ids: Vec<String> = tasks.into_iter().map(|t| t.task_id).collect();
    info!(
        conversation_id = bridge.conversation_id,
        count = task_ids.len(),
        ?task_ids,
        "CC background tasks changed"
    );
    let any_left = {
        let mut current = bridge
            .background_task_ids
            .lock()
            .expect("background_task_ids lock");
        let any_left = current.iter().any(|id| !task_ids.contains(id));
        *current = task_ids;
        any_left
    };
    if !any_left {
        return;
    }
    if bridge.is_cc_idle() {
        bridge.set_cc_busy("background_task_finished");
    } else if !bridge.interrupt_sent.load(Ordering::SeqCst) {
        bridge.follow_up_turn_due.store(true, Ordering::SeqCst);
    }
}

/// A primary-agent tool result in the running turn: the model's turn about any
/// work that stopped earlier in it is this one, so no turn of CC's own follows.
pub(super) fn note_primary_tool_result(bridge: &ActiveBridge) {
    bridge.follow_up_turn_due.store(false, Ordering::SeqCst);
}
