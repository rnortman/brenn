use std::sync::Arc;
use std::sync::atomic::Ordering;

use brenn_cc::session::CcSession;
use brenn_render::system_message::SystemMessageRender;
use brenn_ws_types::WsServerMessage;
use tokio::sync::MutexGuard;
use tracing::{debug, error};

use crate::active_bridge::ActiveBridge;
use crate::active_bridge::cc_event_loop::send_pending_events;
use crate::active_bridge::hold::WhenHeld;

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
    bridge.mark_cc_idle();
    let state = bridge.resolve_cc_state().await;
    bridge.broadcast(WsServerMessage::Status { state });
    deliver_or_act_on_idle(bridge, false).await;
}

/// Go on after a turn at whose end messages were held, in the running session.
/// CC gets the next held message; `notice` counts as the last of them. If there
/// was nothing and no turn of CC's own follows, CC is idle.
pub(super) async fn resume_after_hold(
    bridge: &Arc<ActiveBridge>,
    turn_follows: bool,
    notice: Option<SystemMessageRender>,
) {
    if let Some(notice) = notice
        && let Err(e) = bridge.send_system_message(notice, None).await
    {
        error!(
            conversation_id = bridge.conversation_id,
            "the agent could not be told that the handoff was called off: {e}"
        );
        return;
    }
    let session = bridge.session.lock().await;
    release_and_go_on(bridge, session, turn_follows).await;
}

/// Gives CC the next held message, in `session`, and does what follows. If there
/// was one, the end of its turn looks at the stores; otherwise this does. The
/// session lock is released once the message has its place.
pub(in crate::active_bridge) async fn release_and_go_on(
    bridge: &Arc<ActiveBridge>,
    session: MutexGuard<'_, Option<CcSession>>,
    turn_follows: bool,
) {
    let written = match bridge.release_held_messages(session, turn_follows).await {
        Ok(written) => written,
        Err(e) => {
            error!(
                conversation_id = bridge.conversation_id,
                "held messages could not be written: {e}"
            );
            return;
        }
    };
    let state = bridge.resolve_cc_state().await;
    bridge.broadcast(WsServerMessage::Status { state });
    if !written {
        deliver_or_act_on_idle(bridge, turn_follows).await;
    }
}

/// With no turn running: give CC what a hold kept in the stores, or do what is
/// due at a turn end if there is nothing. A delivery is one message, and the
/// next one waits for the end of its turn, so that a due kill finds none
/// unanswered. There are two exceptions, in which the kill can come one turn or
/// more too early: CC ran a turn of its own first, or a message that is in no
/// store was written while the released ones were still being answered.
///
/// If CC is about to begin a turn of its own (`turn_follows`), it gets the
/// message all the same, because that turn may never come. Nothing else is done
/// then.
pub(super) async fn deliver_or_act_on_idle(bridge: &Arc<ActiveBridge>, turn_follows: bool) {
    if bridge.is_look_due() {
        look_at_stores(bridge, turn_follows).await;
    }
    if !turn_follows && bridge.is_cc_idle() {
        act_on_idle(bridge).await;
    }
}

/// Gives CC the next message from the stores, or opens them if they have none.
/// With both locks to the end, a sender from a store either has its message
/// found here, or finds the stores open or a later look due.
async fn look_at_stores(bridge: &ActiveBridge, turn_follows: bool) {
    let _cards = bridge.card_delivery.lock().await;
    let Some(bus) = bridge.begin_look_delivery().await else {
        // A new hold has begun, at whose end Brenn looks again.
        return;
    };
    if !turn_follows && !bridge.is_cc_idle() {
        // A message that is in no store came first. The end of its turn looks.
        return;
    }
    if bridge.send_pending_results(WhenHeld::RefuseHolding).await
        || send_pending_events(bridge, &bus).await
    {
        return;
    }
    bridge.open_stores();
}

/// What follows once CC is idle: a kill that is due, or the idle-hook timer.
// TODO(correctness-due-stop-kills-unread-message): a message written during the
// turn that ended may still wait unread in CC, and a kill loses it.
async fn act_on_idle(bridge: &Arc<ActiveBridge>) {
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
