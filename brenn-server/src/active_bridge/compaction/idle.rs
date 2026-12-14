use std::sync::Arc;
use std::sync::atomic::Ordering;

use brenn_ws_types::WsServerMessage;
use tracing::debug;

use crate::active_bridge::ActiveBridge;

/// Mark CC as idle, broadcast the idle status to the browser, and run the
/// post-`/context` suppression path. Must be called when CC has finished
/// all work and is genuinely idle.
///
/// When `drain_on_idle` is set, runs `run_idle_hooks_for_shutdown` first
/// (giving registered hooks a last chance to nudge before CC is killed)
/// and then calls `drain_no_hooks` to perform the actual kill. If a hook
/// delivered a message, `set_cc_busy` flipped `cc_idle = false` again
/// and `drain_no_hooks` defers; the next turn end will reach this path
/// again with the hook one-shots set, and `run_idle_hooks_for_shutdown`
/// will return without sending anything new, after which the kill
/// proceeds. Otherwise, arms the per-bridge idle-hook timer fresh from
/// this moment.
///
/// The broadcast status is `resolve_cc_state()`: a dialog still open keeps
/// it at `AwaitingApproval`. While CC lists background work, everything
/// after the broadcast waits for the turn end that follows that work,
/// unless a reload condemned the process.
pub(in crate::active_bridge) async fn set_idle_and_drain(bridge: &Arc<ActiveBridge>) {
    bridge.cc_idle.store(true, Ordering::SeqCst);
    // An `interrupt` written while this turn was ending may have set the flag
    // after the turn end read it; no turn runs now, so it is cleared.
    bridge.interrupt_sent.store(false, Ordering::SeqCst);
    debug!(conversation_id = bridge.conversation_id, "cc_idle → true");
    let state = bridge.resolve_cc_state().await;
    bridge.broadcast(WsServerMessage::Status { state });
    if bridge.background_work_holds() {
        debug!(
            conversation_id = bridge.conversation_id,
            task_ids = ?bridge.outstanding_task_ids(),
            "turn ended with background work outstanding; turn-end actions wait for it"
        );
        return;
    }
    if bridge.drain_on_idle.load(Ordering::SeqCst) {
        // Last chance: let hooks fire before we kill CC. Bounded by the
        // per-hook timeouts (`GIT_TIMEOUT` etc.) inside `check()` plus an
        // outer 60 s ceiling. Returns *after* the message has been sent
        // (or skipped). If a message was sent, `cc_idle` is now false
        // again; `drain_no_hooks` will defer to the next turn end.
        //
        // We use `drain_no_hooks` (not `maybe_drain`) so the hook
        // fan-out doesn't run *twice* on the common clean-shutdown path:
        // hooks return `None`, `cc_idle` stays `true`, and a
        // `maybe_drain` call would invoke `run_idle_hooks_for_shutdown`
        // a second time before killing.
        crate::idle_hooks::run_idle_hooks_for_shutdown(bridge).await;
        bridge.drain_no_hooks().await;
    } else {
        // A bridge whose conversation was superseded mid-turn dies at its turn
        // end.
        if bridge.retire_if_superseded_and_idle().await {
            return;
        }
        // A bridge spawned under an epoch other than its agent's current one
        // asks the reconciler.
        bridge.reconsider_epoch();
        // A goal that changed mid-turn waited for this moment: the process can
        // only change account between turns. Cheap and synchronous unless this
        // bridge is actually on the wrong one.
        bridge.reconsider_profile();
        // Same moment, same reason, for a reload that moved what this process
        // was spawned with: a bridge condemned mid-turn dies here, and the wake
        // path resumes the conversation on a process built from the new agent.
        if bridge.retire_if_stale_and_idle().await {
            return;
        }
        // Normal path: arm the shared timer fresh from this moment.
        bridge.maybe_arm_idle_hook_timer().await;
    }
}
