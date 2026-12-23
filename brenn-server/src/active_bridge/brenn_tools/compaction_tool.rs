//! RequestCompaction tool: LLM-initiated compaction trigger.
//!
//! Pre/Post handler for `mcp__brenn__RequestCompaction`. The LLM calls this
//! tool to voluntarily compact its context. Pre validates the request (only
//! singleton apps support compaction; refuse if compaction is already in
//! progress), Post sets `CompactionPhase::PendingTurnCompletion` so that
//! `/compact` runs when the turn completes.
//!
//! With `context_handoff` a new session starts then instead. Pre also refuses
//! while something would be lost with the old session, and Post holds messages
//! back.

use brenn_cc::session::{ApprovalDecision as CcApprovalDecision, ApprovalKind, ApprovalRequest};
use tracing::info;

use super::super::ActiveBridge;
use super::super::compaction::CompactionPhase;
use super::super::handoff::handoff_refusal;
use super::super::mcp_constants::MCP_REQUEST_COMPACTION_TOOL;
use super::super::tool_summary::{
    FamilyCard, HandleBrennToolResult, emit_family_card, mark_tool_handled,
};

/// What the agent is told when its request for a new session is accepted.
const HANDOFF_ACCEPTED: &str = "A new session starts from your context facts after this turn. \
    Messages that arrive now go to the new session. If a message still shows up in this turn, \
    handle it, and update the facts if needed, before you finish. A message after the end of \
    this turn means that the handoff was called off and this session goes on: handle the \
    message, and call RequestCompaction again once the facts are current.";

/// Handle both PreToolUse and PostToolUse arms for `MCP_REQUEST_COMPACTION_TOOL`.
///
/// Returns `Some(...)` when the request is for this tool family (Pre or Post)
/// and `None` otherwise — letting the dispatcher fall through to other arms.
pub(super) async fn handle(
    bridge: &ActiveBridge,
    req: &ApprovalRequest,
) -> Option<HandleBrennToolResult> {
    match &req.kind {
        ApprovalKind::PreToolUse {
            tool_name,
            tool_use_id,
            ..
        } if tool_name == MCP_REQUEST_COMPACTION_TOOL => {
            if !bridge.singleton {
                info!("RequestCompaction denied — not a singleton app");
                return Some(HandleBrennToolResult::Respond(CcApprovalDecision::Deny {
                    reason: "Compaction is not available for this app. Only singleton \
                             apps (one conversation per user) support compaction."
                        .to_string(),
                }));
            }
            let handoff = bridge.context_handoff.as_ref();
            // The main agent would lose its context unasked, with facts that do
            // not say what it is doing.
            if handoff.is_some() && bridge.subagent_of_tool_use(tool_use_id).await.is_some() {
                info!("RequestCompaction denied — called by a subagent");
                return Some(HandleBrennToolResult::Respond(CcApprovalDecision::Deny {
                    reason: "Only the main agent can request a new session, because it replaces \
                             the main agent's own. Finish your task and return your result."
                        .to_string(),
                }));
            }
            let in_progress = match bridge.compaction.lock().await.phase {
                CompactionPhase::Normal | CompactionPhase::WaitingForIdle => false,
                // The call is what Brenn's prompt asks for.
                CompactionPhase::PersistingState => handoff.is_none(),
                _ => true,
            };
            if !in_progress
                && let Some(handoff) = handoff
                && let Some(reason) = handoff_refusal(bridge, handoff).await
            {
                info!(
                    conversation_id = bridge.conversation_id,
                    reason, "RequestCompaction denied — a new session could not take over"
                );
                // In any phase: an agent can answer a prompt in a later turn.
                bridge.compaction.lock().await.last_refusal = Some(reason.clone());
                return Some(HandleBrennToolResult::Respond(CcApprovalDecision::Deny {
                    reason,
                }));
            }
            let mut state = bridge.compaction.lock().await;
            match state.phase {
                CompactionPhase::Normal => {}
                CompactionPhase::PersistingState if handoff.is_some() => {}
                CompactionPhase::WaitingForIdle => {
                    state.cancel_idle_timer();
                    state.phase = CompactionPhase::Normal;
                    info!("RequestCompaction during WaitingForIdle — cancelled idle timer");
                }
                _ => {
                    info!("RequestCompaction denied — compaction already in progress");
                    return Some(HandleBrennToolResult::Respond(CcApprovalDecision::Deny {
                        reason: "Compaction is already in progress.".to_string(),
                    }));
                }
            }
            drop(state);
            info!("intercepting RequestCompaction PreToolUse — granting permission");
            Some(HandleBrennToolResult::Respond(CcApprovalDecision::Allow {
                updated_input: None,
            }))
        }

        ApprovalKind::PostToolUse {
            tool_name,
            tool_input,
            tool_use_id,
            ..
        } if tool_name == MCP_REQUEST_COMPACTION_TOOL => {
            mark_tool_handled(bridge, tool_use_id, tool_name, FamilyCard::Owed).await;

            let hints = tool_input
                .get("hints")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(String::from);

            let handoff = bridge.context_handoff.is_some();
            {
                let mut state = bridge.compaction.lock().await;
                state.cancel_idle_timer();
                state.phase = CompactionPhase::PendingTurnCompletion { hints };
            }
            // Before the hook is answered: CC takes up in this turn what was
            // written ahead of the answer.
            if handoff {
                bridge.hold_messages();
            }

            info!(
                handoff,
                "RequestCompaction PostToolUse — pending turn completion"
            );

            emit_family_card(bridge, tool_use_id, tool_name, tool_input, false).await;

            Some(HandleBrennToolResult::Respond(
                CcApprovalDecision::Continue {
                    updated_output: Some(if handoff {
                        HANDOFF_ACCEPTED.to_string()
                    } else {
                        "Compaction will begin after this turn completes.".to_string()
                    }),
                },
            ))
        }

        _ => None,
    }
}
