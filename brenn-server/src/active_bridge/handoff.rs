//! Handing a conversation over to a new CC session, which starts from the
//! context facts and the end of the chat, at the end of the turn in which the
//! agent asked for it.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use brenn_cc::error::CcError;
use brenn_cc::session::SessionEvent;
use brenn_db::conversation;
use brenn_lib::config::ContextHandoff;
use brenn_obs::alerting::AlertSeverity;
use brenn_render::context_facts::render_handoff_refusal;
use brenn_render::system_message::{SystemMessageRender, render_handoff_called_off};
use brenn_ws_types::{CcState, WsServerMessage};
use chrono::Local;
use tracing::{error, info};

use super::ActiveBridge;
use super::cc_event_loop::reset_session_runtime_state;
use super::compaction::{CompactionPhase, release_and_go_on};
use super::profile_swap::{NotReplaced, retire_process};

/// What the turn that asked for a new session left behind that would be lost
/// with the old process.
#[derive(Debug, Clone, Copy)]
pub(super) enum Obstacle {
    /// A message may still wait in CC.
    Interrupted,
    /// A message may be unanswered, and the facts do not mention it.
    Failed,
    /// CC may run it as a turn of its own.
    CommandQueued,
    /// It runs, or CC is about to run a turn about it.
    BackgroundWork,
    /// A reload has moved the list or removed the block.
    ListMoved,
}

impl Obstacle {
    /// Whether to leave the agent alone until a turn has succeeded. A prompt
    /// would start another turn after an interrupt, or fail like this one.
    pub(super) fn pauses_prompts(self) -> bool {
        matches!(self, Self::Interrupted | Self::Failed)
    }

    /// What the agent is told, unless it is left alone.
    pub(super) fn notice(self) -> Option<SystemMessageRender> {
        let reason = match self {
            Self::Interrupted | Self::Failed => return None,
            Self::CommandQueued => {
                "a message that starts with `/` was sent during that turn and may still have to run"
            }
            Self::BackgroundWork => {
                "background work was started after your request, or has just finished"
            }
            Self::ListMoved => {
                "the configuration of your context facts has changed since then. This session \
                 is restarted with the new configuration, and with its history, when it is idle"
            }
        };
        Some(render_handoff_called_off(reason))
    }
}

/// Why the agent cannot have a new session now, for the agent.
pub(super) async fn handoff_refusal(
    bridge: &ActiveBridge,
    handoff: &ContextHandoff,
) -> Option<String> {
    if bridge.facts_list_moved() {
        return Some(
            "The configuration of this agent's context facts has changed since this session \
             started, so no new session can start from them. This session goes on, and is \
             restarted with the new configuration, and with its history, when it is idle. Do not \
             call RequestCompaction before that."
                .to_string(),
        );
    }
    let tasks = bridge.outstanding_task_ids();
    if !tasks.is_empty() {
        return Some(format!(
            "Background tasks are running, and a new session would not hear of them: {}. Wait \
             for them or stop them, then call RequestCompaction again.",
            tasks.join(", ")
        ));
    }
    render_handoff_refusal(
        handoff,
        &bridge.find_facts(handoff, Local::now().date_naive()).await,
    )
}

/// Replaces the CC process in a task of its own: the event loop has to be free
/// to report the old process's death. The phase is `HandingOff`.
pub(super) fn start_handoff(bridge: &Arc<ActiveBridge>) {
    bridge.set_cc_busy("handoff");
    bridge.broadcast(WsServerMessage::Status {
        state: CcState::Compacting,
    });
    let bridge = bridge.clone();
    drop(tokio::spawn(async move {
        let handoff = tokio::spawn(hand_off(bridge.clone()));
        if let Err(failure) = handoff.await {
            report_broken_handoff(&bridge, &failure).await;
        }
    }));
}

async fn hand_off(bridge: Arc<ActiveBridge>) {
    let guard = bridge.session.lock().await;
    if bridge.server_shutting_down.load(Ordering::SeqCst)
        || bridge.died_handled()
        || !guard.as_ref().is_some_and(|session| session.is_alive())
    {
        info!(
            conversation_id = bridge.conversation_id,
            "the session ended before it was handed over"
        );
        return;
    }
    let replaced = match retire_process(&bridge, guard).await {
        Ok(retired) => {
            forget_old_session(&bridge).await;
            let profile = bridge
                .cc_profiles
                .as_ref()
                .and_then(|goals| goals.resolve(&bridge.app_slug));
            retired.install(profile).await
        }
        Err(not_replaced) => Err(not_replaced),
    };
    let guard = match replaced {
        Ok(guard) => guard,
        Err(NotReplaced::Settled) => return,
        Err(NotReplaced::Failed(failure)) => {
            bridge.note_failed_handoff(failure.what_happened());
            failure.hand_to_death_path().await;
            return;
        }
    };
    // Before the first message, so that no `result` of the new process finds
    // the handoff still running.
    bridge.compaction.lock().await.phase = CompactionPhase::Normal;
    if let Some(session) = guard.as_ref()
        && let Err(e) = bridge.assert_model(session).await
    {
        // The next message from a browser asserts it again.
        error!(
            conversation_id = bridge.conversation_id,
            "the new session is not on the model chosen while it started: {e}"
        );
    }
    release_and_go_on(&bridge, guard, false).await;
}

/// Drops what the bridge has of the session whose process has just been
/// retired. A later start of this conversation cannot resume it.
async fn forget_old_session(bridge: &ActiveBridge) {
    {
        let conn = bridge.db.lock().await;
        conversation::clear_cc_session_id(&conn, bridge.conversation_id);
    }
    bridge.drain_and_cancel_pending_permissions().await;
    reset_session_runtime_state(bridge, CompactionPhase::HandingOff).await;
    *bridge
        .last_lint_snapshot
        .lock()
        .expect("last_lint_snapshot poisoned") = None;
}

/// A handoff that panicked left the bridge in an unknown state, so the death
/// path takes it.
async fn report_broken_handoff(bridge: &ActiveBridge, failure: &tokio::task::JoinError) {
    drop(bridge.take_swap_ack());
    error!(
        conversation_id = bridge.conversation_id,
        "the handoff to a new session broke off: {failure}"
    );
    if bridge.died_handled() {
        return;
    }
    bridge.note_failed_handoff("it broke off");
    let died = SessionEvent::Died(CcError::ProcessDied { exit_status: None });
    if bridge.cc_event_tx.send(died).await.is_err() {
        error!(
            conversation_id = bridge.conversation_id,
            "CC event loop is gone; the broken handoff has nothing to report to"
        );
    }
}

impl ActiveBridge {
    /// Whether a reload has moved the agent's list or removed the block since
    /// this session started. The agent cannot bring the list up to date where it
    /// is now, and the conversation may not get this one again.
    pub(super) fn facts_list_moved(&self) -> bool {
        let configured = self.app_config();
        configured.context_handoff.as_ref().map(|now| &now.store)
            != self.context_handoff.as_ref().map(|running| &running.store)
    }

    /// Leaves word of a failed handoff for the death that is about to be
    /// reported. The event loop alone decides which alert it raises, so a drain
    /// that begins or is cancelled in between cannot cause two or none.
    fn note_failed_handoff(&self, what_happened: &str) {
        *self
            .handoff_failure
            .lock()
            .expect("handoff_failure lock poisoned") = Some(what_happened.to_string());
    }

    /// Alerts about a failed handoff, if the death being handled is the end of
    /// one. For a death that raises no alert itself.
    pub(super) fn alert_failed_handoff(&self) {
        let failure = self
            .handoff_failure
            .lock()
            .expect("handoff_failure lock poisoned")
            .take();
        let Some(what_happened) = failure else {
            return;
        };
        self.alert_dispatcher.alert(
            AlertSeverity::Warning,
            "Handoff failed".to_string(),
            format!(
                "Conversation {} ({}) could not be handed over to a new session: {what_happened}",
                self.conversation_id, self.app_slug
            ),
        );
    }
}

#[cfg(test)]
mod tests;
