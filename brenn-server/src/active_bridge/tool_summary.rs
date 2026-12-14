//! Tool-summary emission: tool_use → tool_result rendering, persistence, and broadcast.
//!
//! The rule every tool call follows:
//!
//! - Every tool call ends with exactly one tool-summary card, or with a "no
//!   card" that a brenn tool family declared for it.
//! - A call is either answered by a brenn tool family at PostToolUse, which
//!   marks it with [`mark_tool_handled`] and owns its card, or left to the
//!   ToolResult path ([`emit_tool_result_summaries`]), which emits its card.
//! - A family that marks a call as owing a card emits it through
//!   [`emit_family_card`] before it answers. The dispatcher checks this after
//!   every PostToolUse (`brenn_tools::enforce_card_contract`).
//! - A Brenn-side deviation from this rule is a logic error and panics.
//! - A Claude Code-side anomaly in a tool result warns and alerts, and never
//!   panics.

use brenn_approval_rules::ApprovalMatch;
use brenn_cc::session::ApprovalDecision as CcApprovalDecision;
use brenn_db::conversation::{self, MessageDirection};
use brenn_obs::alerting::AlertDispatcher;
use brenn_ws_types::{SubagentRef, ToolResponseDecision, WsServerMessage};
use tracing::{info, warn};

use super::ActiveBridge;

/// Approval outcome stored when Brenn handles the permission decision (auto-approve
/// or manual user approval). Consumed by the ToolResult handler for enrichment
/// (showing which rule approved the tool). Optional — CC-internal auto-approvals
/// won't have one.
pub(crate) struct ApprovalOutcome {
    pub(super) approval_match: ApprovalMatch,
}

/// Tool invocation context, populated from the assistant message's `tool_use`
/// content blocks. This is the source of truth for "what tools has CC invoked."
/// Keyed by tool_use_id, consumed when the ToolResult arrives.
pub(crate) struct PendingToolUse {
    pub(super) tool_name: String,
    pub(super) tool_input: serde_json::Value,
    /// The subagent whose assistant message issued the call; `None` for the
    /// primary agent.
    pub(super) subagent: Option<SubagentRef>,
}

/// Result from `handle_brenn_tools`.
#[derive(Debug)]
pub(super) enum HandleBrennToolResult {
    /// Send this decision back to CC immediately.
    Respond(CcApprovalDecision),
    /// Persist to DB and broadcast to browser. Returns immediately to CC
    /// with `{"request_id":"..."}`. User's decision arrives later.
    PersistAndBroadcast {
        tool_name: String,
        tool_input: serde_json::Value,
        /// Tool-specific extra data (e.g. enrichment_failures for BatchReconcile).
        extra: Option<String>,
    },
}

/// What a brenn tool family declares about a call's card when it marks the
/// call handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FamilyCard {
    /// The family emits the call's card through [`emit_family_card`].
    Owed,
    /// The family shows no card for this call, by design.
    NoneByDesign,
}

/// Where a handled call's card stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CardState {
    Owed,
    Emitted,
    NoneByDesign,
}

/// A call a brenn tool family answered at PostToolUse.
#[derive(Debug)]
pub(super) struct HandledToolUse {
    pub(super) tool_name: String,
    pub(super) card: CardState,
    /// The label the call carried in `pending_tool_uses`; `None` for the
    /// primary agent, and for a call marked without a pending entry.
    pub(super) subagent: Option<SubagentRef>,
}

/// Panic on a call a brenn tool family answered at PostToolUse, marked
/// [`CardState::Owed`], and never gave its card. `site` names where the breach
/// was caught.
pub(super) fn card_owed_breach(tool_name: &str, tool_use_id: &str, site: &str) -> ! {
    panic!(
        "{tool_name} ({tool_use_id}) was answered at PostToolUse by a brenn tool family \
         that marked it as owing a card and emitted none (caught at {site})"
    )
}

impl ActiveBridge {
    /// The label recorded for the tool call `tool_use_id`, including a call a
    /// brenn tool family already answered. `None` for a primary-agent call and
    /// for a call Brenn has no record of.
    pub(super) async fn subagent_of_tool_use(&self, tool_use_id: &str) -> Option<SubagentRef> {
        if let Some(p) = self.pending_tool_uses.lock().await.get(tool_use_id) {
            return p.subagent.clone();
        }
        self.handled_tool_uses
            .lock()
            .await
            .get(tool_use_id)
            .and_then(|h| h.subagent.clone())
    }
}

/// Record that a brenn tool family answered this call's PostToolUse and owns
/// its card, declaring whether the card is owed or none by design.
///
/// A family that calls this must answer the request (return `Some` from its
/// handler), and a call marked [`FamilyCard::Owed`] must get its card through
/// [`emit_family_card`] before the family returns. See the module doc for the
/// rule this follows.
///
/// Panics if the call is already marked: a call is marked at most once, and a
/// second mark would overwrite the first declaration and let a second card
/// through.
pub(crate) async fn mark_tool_handled(
    bridge: &ActiveBridge,
    tool_use_id: &str,
    tool_name: &str,
    card: FamilyCard,
) {
    let subagent = bridge
        .pending_tool_uses
        .lock()
        .await
        .remove(tool_use_id)
        .and_then(|p| p.subagent);
    let card = match card {
        FamilyCard::Owed => CardState::Owed,
        FamilyCard::NoneByDesign => CardState::NoneByDesign,
    };
    let mut handled = bridge.handled_tool_uses.lock().await;
    if let Some(existing) = handled.get(tool_use_id) {
        panic!(
            "{tool_name} ({tool_use_id}) marked handled twice — already marked for {} \
             with state {:?}",
            existing.tool_name, existing.card
        );
    }
    handled.insert(
        tool_use_id.to_string(),
        HandledToolUse {
            tool_name: tool_name.to_string(),
            card,
            subagent,
        },
    );
}

/// Emit the card a brenn tool family owes for a call it marked
/// [`FamilyCard::Owed`], and record it as emitted.
///
/// Panics when the call is not marked, is marked none by design, or already
/// had its card: each is a family logic error that would show a duplicate or
/// unwanted card. Family cards carry no tool response and
/// `ApprovalMatch::GlobalTool`.
pub(crate) async fn emit_family_card(
    bridge: &ActiveBridge,
    tool_use_id: &str,
    tool_name: &str,
    tool_input: &serde_json::Value,
    is_error: bool,
) {
    let subagent = {
        let mut handled = bridge.handled_tool_uses.lock().await;
        match handled.get_mut(tool_use_id) {
            None => panic!(
                "family card for {tool_name} ({tool_use_id}) emitted for a call no brenn \
                 tool family marked handled — the ToolResult path would emit a second card"
            ),
            Some(entry) => match entry.card {
                CardState::Owed => entry.card = CardState::Emitted,
                CardState::Emitted => panic!(
                    "family card for {tool_name} ({tool_use_id}) emitted twice — \
                     state is Emitted"
                ),
                CardState::NoneByDesign => panic!(
                    "family card for {tool_name} ({tool_use_id}) emitted for a call its \
                     family declared as having no card — state is NoneByDesign"
                ),
            },
        }
        handled
            .get(tool_use_id)
            .expect("entry checked above")
            .subagent
            .clone()
    };
    emit_tool_summary(
        bridge,
        tool_name,
        tool_input,
        None,
        Some(&ApprovalMatch::GlobalTool),
        is_error,
        subagent,
    )
    .await;
}

/// Persist a pre-rendered tool-use summary HTML and broadcast it.
///
/// Sibling helper to `emit_tool_summary` that takes an already-rendered
/// HTML string (e.g., for the messaging "received message" pseudo-tool
/// where there's no `tool_input` to format from) and skips the
/// detail-pane rendering. Encapsulates the persist+broadcast pair so the
/// drain path doesn't have to duplicate `emit_tool_summary`'s body.
pub(super) async fn emit_prerendered_summary(
    bridge: &ActiveBridge,
    tool_name: &str,
    rendered: String,
    summary_text: String,
) {
    let payload = serde_json::json!({
        "tool_name": tool_name,
        "rendered_summary": rendered,
        "detail_html": serde_json::Value::Null,
    });
    let db_seq = {
        let conn = bridge.db.lock().await;
        let (_id, seq) = conversation::append_message(
            &conn,
            bridge.conversation_id,
            MessageDirection::Incoming,
            "tool_summary",
            None,
            None,
            &payload.to_string(),
            None,
            None,
            None,
        );
        seq
    };
    // seq: Some(db_seq) lets the frontend deduplicate this live broadcast against
    // a concurrent history replay (reconnect-from-idle race fix).
    bridge.broadcast(WsServerMessage::ToolUseSummary {
        tool_name: tool_name.to_string(),
        rendered_summary: rendered,
        detail_html: None,
        seq: Some(db_seq),
        summary_text: Some(summary_text),
        subagent: None,
    });
}

/// Render, persist, and broadcast a tool-use summary for the chat history.
///
/// Private so that every card goes through `emit_tool_result_summaries` or
/// `emit_family_card` and their card-ownership checks.
/// `approval_match` describes how the tool was approved (auto-rule, manual, etc.).
/// `None` means CC auto-approved internally — the detail view will say so.
/// `subagent` labels the card, in the broadcast and in the stored row.
async fn emit_tool_summary(
    bridge: &ActiveBridge,
    tool_name: &str,
    tool_input: &serde_json::Value,
    tool_response: Option<&serde_json::Value>,
    approval_match: Option<&ApprovalMatch>,
    is_error: bool,
    subagent: Option<SubagentRef>,
) {
    // All PostToolUse summaries are "allowed" — the tool ran.
    let decision = ToolResponseDecision::Allow {
        updated_input: None,
    };
    let mut rendered = brenn_render::approval_formatter::format_tool_summary(
        &bridge.tool_registry,
        tool_name,
        tool_input,
        &decision,
    );

    // When the tool errored, prefix the summary with an error indicator so the
    // user can see immediately that it failed.
    if is_error {
        rendered = format!(r#"<span class="ts-denied" title="Error">✘</span> {rendered}"#,);
    }

    // Detail HTML: always included so users can expand to see input/result.
    // Custom summaries control the collapsed one-line view; detail is the
    // expanded view with full input JSON and tool response.
    let detail_html = Some(brenn_render::approval_formatter::format_tool_detail(
        tool_input,
        tool_response,
        &decision,
        approval_match,
    ));

    let mut payload = serde_json::json!({
        "tool_name": tool_name,
        "rendered_summary": rendered,
        "detail_html": detail_html,
    });
    if let Some(label) = &subagent {
        payload["subagent"] = serde_json::to_value(label).expect("SubagentRef serializes");
    }
    let db_seq = {
        let conn = bridge.db.lock().await;
        let (_id, seq) = conversation::append_message(
            &conn,
            bridge.conversation_id,
            MessageDirection::Incoming,
            "tool_summary",
            None,
            subagent.as_ref().map(|l| l.parent_tool_use_id.as_str()),
            &payload.to_string(),
            None,
            None,
            None,
        );
        seq
    };
    // seq: Some(db_seq) lets the frontend deduplicate this live broadcast against
    // a concurrent history replay (reconnect-from-idle race fix).
    bridge.broadcast(WsServerMessage::ToolUseSummary {
        tool_name: tool_name.to_string(),
        rendered_summary: rendered,
        detail_html,
        seq: Some(db_seq),
        summary_text: Some(brenn_render::approval_formatter::format_tool_summary_text(
            tool_name, tool_input,
        )),
        subagent,
    });
}

/// Emit tool-use summaries when CC feeds tool results back to the model.
///
/// This is the canonical path for summary emission — ToolResult always fires
/// for every tool invocation (CC needs it to continue the conversation).
/// PostToolUse hooks are unreliable (CC skips them on tool errors).
///
/// Tool name/input come from `pending_tool_uses` (populated when the assistant
/// message arrived). Approval info comes from `approval_outcomes` as optional
/// enrichment — absent means CC auto-approved internally, which is fine.
///
/// A call a brenn tool family answered at PostToolUse is skipped here: its
/// family owns its card, which may be no card by design.
///
/// A `user` message whose content is not an array, and any non-`tool_result`
/// block, carries no tool result and is passed over silently. A `tool_result`
/// block that cannot be read (no `tool_use_id`, non-boolean `is_error`) warns
/// on every occurrence and alerts once per process per anomaly: the anomaly is
/// a property of the CC version, so every later tool result repeats it. Neither
/// the log line nor the alert carries the block's content, which is the tool's
/// output.
pub(super) async fn emit_tool_result_summaries(
    bridge: &ActiveBridge,
    msg: &brenn_cc::protocol::incoming::UserMessage,
    alert_dispatcher: &AlertDispatcher,
) {
    let content = match msg.message.get("content").and_then(|c| c.as_array()) {
        Some(c) => c,
        None => return,
    };

    for block in content {
        if block.get("type").and_then(|t| t.as_str()) != Some("tool_result") {
            continue;
        }
        let tool_use_id = match block.get("tool_use_id").and_then(|id| id.as_str()) {
            Some(id) => id,
            None => {
                let shape = tool_result_shape(block);
                warn!(
                    shape = %shape,
                    "tool_result block without a string tool_use_id — no card emitted"
                );
                alert_dispatcher.alert_once_per_process(
                    brenn_obs::alerting::AlertSeverity::Warning,
                    "tool_result without tool_use_id".into(),
                    "tool_result.tool_use_id",
                    format!(
                        "Received a tool_result block with no string tool_use_id, so no tool \
                         summary can be attributed to it. This may indicate a CC protocol \
                         change. Block shape: {shape}. The full message is stored with the \
                         conversation's messages."
                    ),
                );
                continue;
            }
        };

        // Extract tool response from the content block. The "content" field
        // may be a string or structured; wrap in a JSON value for display.
        let tool_response = block.get("content").cloned().map(|c| {
            if c.is_string() {
                // Wrap string content as a text content block array for
                // consistent display in format_tool_detail.
                serde_json::json!([{"type": "text", "text": c}])
            } else {
                c
            }
        });

        // Absent `is_error` is CC's success shape. A present but non-boolean
        // value cannot be read, so the card renders as an error.
        let is_error = match block.get("is_error") {
            None => false,
            Some(serde_json::Value::Bool(b)) => *b,
            Some(other) => {
                let is_error_type = json_type_name(other);
                warn!(
                    tool_use_id = %tool_use_id,
                    is_error_type,
                    "tool_result is_error is not a boolean — rendering as an error"
                );
                let shape = tool_result_shape(block);
                alert_dispatcher.alert_once_per_process(
                    brenn_obs::alerting::AlertSeverity::Warning,
                    "tool_result is_error is not a boolean".into(),
                    "tool_result.is_error",
                    format!(
                        "Received a tool_result for tool_use_id {tool_use_id} whose is_error \
                         is a JSON {is_error_type}, not a boolean; its summary renders as an \
                         error. This may indicate a CC protocol change. Block shape: {shape}. \
                         The full message is stored with the conversation's messages."
                    ),
                );
                true
            }
        };

        // Consumed for every tool result, so no entry outlives its call.
        let approval_outcome = bridge.approval_outcomes.lock().await.remove(tool_use_id);

        // A call a brenn tool family answered: the family owns its card. Family
        // cards carry `ApprovalMatch::GlobalTool`, so the outcome is dropped.
        let handled = bridge.handled_tool_uses.lock().await.remove(tool_use_id);
        if let Some(handled) = handled {
            match handled.card {
                CardState::Emitted => info!(
                    tool = %handled.tool_name,
                    tool_use_id = %tool_use_id,
                    "tool summary emitted by its tool family — none emitted from ToolResult"
                ),
                CardState::NoneByDesign => info!(
                    tool = %handled.tool_name,
                    tool_use_id = %tool_use_id,
                    "no tool summary by design of its tool family — none emitted from ToolResult"
                ),
                CardState::Owed => card_owed_breach(&handled.tool_name, tool_use_id, "ToolResult"),
            }
            continue;
        }

        // Look up the tool invocation context from the assistant message.
        let pending = {
            let mut pending = bridge.pending_tool_uses.lock().await;
            pending.remove(tool_use_id)
        };

        let (tool_name, tool_input, subagent) = match pending {
            Some(p) => {
                check_result_label(tool_use_id, p.subagent.as_ref(), msg, alert_dispatcher);
                (p.tool_name, p.tool_input, p.subagent)
            }
            None => {
                // Protocol violation: ToolResult for a tool_use_id we never saw
                // in an assistant message. Display a degraded summary and alert.
                warn!(
                    tool_use_id = %tool_use_id,
                    "ToolResult for unknown tool_use_id — no matching assistant tool_use block"
                );
                alert_dispatcher.alert(
                    brenn_obs::alerting::AlertSeverity::Warning,
                    "ToolResult for unknown tool_use_id".into(),
                    format!(
                        "Received a ToolResult for tool_use_id {tool_use_id} but no matching \
                         tool_use block was seen in an assistant message. This may indicate a CC \
                         protocol change or a Brenn bug."
                    ),
                );
                // Best-effort degraded display, labelled by the result frame:
                // no assistant message issued the call.
                (
                    "unknown".to_string(),
                    serde_json::json!({}),
                    msg.attribution.subagent(),
                )
            }
        };

        // Optionally enrich with approval info (which rule approved it).
        // Absent = CC auto-approved internally; show "Auto-approved by CC" in detail.
        let approval_match = approval_outcome.map(|o| o.approval_match);

        info!(
            tool = %tool_name,
            tool_use_id = %tool_use_id,
            "emitting tool summary from ToolResult"
        );

        emit_tool_summary(
            bridge,
            &tool_name,
            &tool_input,
            tool_response.as_ref(),
            approval_match.as_ref(),
            is_error,
            subagent,
        )
        .await;
    }
}

/// Warn and alert once per process when a `tool_result` frame names a
/// different subagent (by `parent_tool_use_id`) than the assistant message that
/// issued the call. The card keeps the issuing message's label.
fn check_result_label(
    tool_use_id: &str,
    issued: Option<&SubagentRef>,
    msg: &brenn_cc::protocol::incoming::UserMessage,
    alert_dispatcher: &AlertDispatcher,
) {
    let carried = msg.attribution.subagent();
    let issued_parent = issued.map(|l| l.parent_tool_use_id.as_str());
    let carried_parent = carried.as_ref().map(|l| l.parent_tool_use_id.as_str());
    if carried_parent == issued_parent {
        return;
    }
    warn!(
        tool_use_id = %tool_use_id,
        ?issued_parent,
        ?carried_parent,
        "tool_result subagent label disagrees with the tool_use that issued it — \
         keeping the tool_use's label"
    );
    alert_dispatcher.alert_once_per_process(
        brenn_obs::alerting::AlertSeverity::Warning,
        "tool_result subagent label mismatch".into(),
        "tool_result.subagent",
        format!(
            "A tool_result for tool_use_id {tool_use_id} carries subagent parent \
             {carried_parent:?}, but the assistant message that issued the call carried \
             {issued_parent:?}. This may indicate a CC protocol change. The card keeps the \
             issuing message's label."
        ),
    );
}

/// Longest block description, in characters, that goes into a log line or an
/// alert.
const TOOL_RESULT_SHAPE_MAX_CHARS: usize = 200;

/// Describe a `tool_result` block by its keys and the JSON type of its
/// `is_error`, never by its values: `content` is the tool's output (file
/// contents, mail, guest-produced text). Keys are debug-quoted, so control
/// characters are escaped, and the result is cut at
/// [`TOOL_RESULT_SHAPE_MAX_CHARS`].
fn tool_result_shape(block: &serde_json::Value) -> String {
    // Only an object can carry `"type": "tool_result"`.
    let keys = block
        .as_object()
        .expect("a tool_result block is a JSON object")
        .keys()
        .map(|k| format!("{k:?}"))
        .collect::<Vec<_>>()
        .join(", ");
    let is_error = block.get("is_error").map_or("absent", json_type_name);
    let shape = format!("keys [{keys}], is_error {is_error}");
    if shape.chars().count() <= TOOL_RESULT_SHAPE_MAX_CHARS {
        return shape;
    }
    let mut cut: String = shape.chars().take(TOOL_RESULT_SHAPE_MAX_CHARS).collect();
    cut.push('…');
    cut
}

fn json_type_name(value: &serde_json::Value) -> &'static str {
    match value {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "boolean",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_support::{
        await_fence, drain_broadcast, event_fence, test_bridge, test_bridge_with_cwd,
        tool_result_msg,
    };
    use super::*;
    use brenn_cc::protocol::incoming::SubagentFields;
    use brenn_cc::session::{ApprovalKind, ApprovalRequest, SessionEvent};
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn post_tool_use_sends_continue_no_summary() {
        // PostToolUse just responds Continue — summary emission moved to ToolResult.
        let (_bridge, event_tx, mut broadcast_rx, _ab) = test_bridge().await;

        let (resp_tx, resp_rx) = oneshot::channel();
        let req = ApprovalRequest {
            request_id: "req_post".into(),
            kind: ApprovalKind::PostToolUse {
                callback_id: "cb_1".into(),
                tool_name: "Read".into(),
                tool_input: serde_json::json!({"file_path": "/tmp/foo"}),
                tool_response: serde_json::json!("file contents"),
                tool_use_id: "t_post".into(),
            },
            response_tx: resp_tx,
        };
        let fence = event_fence(&_bridge);
        event_tx
            .send(SessionEvent::ApprovalRequired(req))
            .await
            .unwrap();

        // Must send Continue (not Allow) for PostToolUse.
        let decision = resp_rx.await.unwrap();
        assert!(
            matches!(decision, CcApprovalDecision::Continue { .. }),
            "PostToolUse should send Continue, got {decision:?}"
        );

        // PostToolUse no longer emits summaries — that's done by ToolResult.
        await_fence(fence).await;
        let msgs = drain_broadcast(&mut broadcast_rx);
        assert_eq!(msgs.len(), 0, "PostToolUse should not broadcast anything");
    }

    #[tokio::test]
    async fn tool_result_emits_summary_for_auto_approved_tool() {
        // When a tool is auto-approved (via Permission handler) and then completes,
        // the ToolResult handler should emit a ToolUseSummary.
        use brenn_cc::protocol::incoming::{
            AssistantContent, AssistantMessage, ContentBlock, UserMessage,
        };

        let (_bridge, event_tx, mut broadcast_rx, _ab) = test_bridge().await;

        // Step 0: Send AssistantMessage with tool_use block to populate pending_tool_uses.
        let assistant_msg = AssistantMessage {
            uuid: "ast_1".into(),
            message: AssistantContent {
                role: "assistant".into(),
                content: vec![ContentBlock::ToolUse {
                    id: "t_read_1".into(),
                    name: "Read".into(),
                    input: serde_json::json!({"file_path": "/tmp/foo"}),
                }],
                model: None,
                usage: None,
            },
            attribution: SubagentFields::default(),
        };
        let fence = event_fence(&_bridge);
        event_tx
            .send(SessionEvent::AssistantMessage(assistant_msg))
            .await
            .unwrap();
        await_fence(fence).await;
        // Drain the AssistantMessage + Status broadcasts.
        drain_broadcast(&mut broadcast_rx);

        // Step 1: Auto-approve the tool via Permission handler.
        // Use "Read" which matches a global tool in the test config.
        let (resp_tx, resp_rx) = oneshot::channel();
        let req = ApprovalRequest {
            request_id: "req_perm".into(),
            kind: ApprovalKind::Permission {
                tool_name: "Read".into(),
                input: serde_json::json!({"file_path": "/tmp/foo"}),
                tool_use_id: "t_read_1".into(),
                agent_id: None,
            },
            response_tx: resp_tx,
        };
        event_tx
            .send(SessionEvent::ApprovalRequired(req))
            .await
            .unwrap();
        let decision = resp_rx.await.unwrap();
        assert!(
            matches!(decision, CcApprovalDecision::Allow { .. }),
            "Read should be auto-approved"
        );

        // Step 2: Send ToolResult — this should emit the summary.
        let tool_result_msg = UserMessage {
            message: serde_json::json!({
                "role": "user",
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "t_read_1",
                    "content": "file contents here"
                }]
            }),
            uuid: None,
            session_id: None,
            tool_use_result: Some(serde_json::json!("file contents here")),
            extra: serde_json::json!({}),
            attribution: SubagentFields::default(),
        };
        let fence = event_fence(&_bridge);
        event_tx
            .send(SessionEvent::ToolResult(tool_result_msg))
            .await
            .unwrap();
        await_fence(fence).await;
        let msgs = drain_broadcast(&mut broadcast_rx);
        let summary_count = msgs
            .iter()
            .filter(|m| matches!(m, WsServerMessage::ToolUseSummary { .. }))
            .count();
        assert_eq!(summary_count, 1, "should emit exactly one ToolUseSummary");
        match msgs.last().unwrap() {
            WsServerMessage::ToolUseSummary {
                tool_name,
                detail_html,
                ..
            } => {
                assert_eq!(tool_name, "Read");
                let detail = detail_html.as_deref().unwrap();
                assert!(
                    detail.contains("Auto-approved:</span> global read-only tool"),
                    "{detail}"
                );
            }
            other => panic!("expected a ToolUseSummary for Read, got {other:?}"),
        }
        assert!(_bridge.approval_outcomes.lock().await.is_empty());
    }

    #[tokio::test]
    async fn tool_result_emits_summary_for_errored_tool() {
        // When a tool returns is_error:true, CC skips PostToolUse. The ToolResult
        // handler should still emit a summary.
        use brenn_cc::protocol::incoming::{
            AssistantContent, AssistantMessage, ContentBlock, UserMessage,
        };

        let (_bridge, event_tx, mut broadcast_rx, _ab) = test_bridge().await;

        // Send AssistantMessage with tool_use block to populate pending_tool_uses.
        let assistant_msg = AssistantMessage {
            uuid: "ast_err".into(),
            message: AssistantContent {
                role: "assistant".into(),
                content: vec![ContentBlock::ToolUse {
                    id: "t_err_1".into(),
                    name: "Read".into(),
                    input: serde_json::json!({"file_path": "/nonexistent"}),
                }],
                model: None,
                usage: None,
            },
            attribution: SubagentFields::default(),
        };
        let fence = event_fence(&_bridge);
        event_tx
            .send(SessionEvent::AssistantMessage(assistant_msg))
            .await
            .unwrap();
        await_fence(fence).await;
        drain_broadcast(&mut broadcast_rx);

        // Auto-approve.
        let (resp_tx, _resp_rx) = oneshot::channel();
        let req = ApprovalRequest {
            request_id: "req_perm2".into(),
            kind: ApprovalKind::Permission {
                tool_name: "Read".into(),
                input: serde_json::json!({"file_path": "/nonexistent"}),
                tool_use_id: "t_err_1".into(),
                agent_id: None,
            },
            response_tx: resp_tx,
        };
        let fence = event_fence(&_bridge);
        event_tx
            .send(SessionEvent::ApprovalRequired(req))
            .await
            .unwrap();
        await_fence(fence).await;

        // Send errored ToolResult.
        let tool_result_msg = UserMessage {
            message: serde_json::json!({
                "role": "user",
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "t_err_1",
                    "content": "Error: file not found",
                    "is_error": true
                }]
            }),
            uuid: None,
            session_id: None,
            tool_use_result: Some(serde_json::json!("Error: file not found")),
            extra: serde_json::json!({}),
            attribution: SubagentFields::default(),
        };
        let fence = event_fence(&_bridge);
        event_tx
            .send(SessionEvent::ToolResult(tool_result_msg))
            .await
            .unwrap();
        await_fence(fence).await;
        let msgs = drain_broadcast(&mut broadcast_rx);
        let summary_count = msgs
            .iter()
            .filter(|m| matches!(m, WsServerMessage::ToolUseSummary { .. }))
            .count();
        assert_eq!(
            summary_count, 1,
            "should emit summary even for errored tools"
        );
    }

    #[tokio::test]
    async fn tool_result_emits_summary_without_permission_event() {
        // Core bug fix: when CC auto-approves a tool internally (no CanUseTool/
        // Permission event sent to Brenn), the ToolResult handler should still
        // emit a ToolUseSummary. This was the original silent-skip bug.
        use brenn_cc::protocol::incoming::{
            AssistantContent, AssistantMessage, ContentBlock, UserMessage,
        };

        let (_bridge, event_tx, mut broadcast_rx, _ab) = test_bridge().await;

        // Step 1: AssistantMessage with tool_use block.
        let assistant_msg = AssistantMessage {
            uuid: "ast_cc_auto".into(),
            message: AssistantContent {
                role: "assistant".into(),
                content: vec![ContentBlock::ToolUse {
                    id: "t_cc_auto_1".into(),
                    name: "Bash".into(),
                    input: serde_json::json!({"command": "git status"}),
                }],
                model: None,
                usage: None,
            },
            attribution: SubagentFields::default(),
        };
        let fence = event_fence(&_bridge);
        event_tx
            .send(SessionEvent::AssistantMessage(assistant_msg))
            .await
            .unwrap();
        await_fence(fence).await;
        drain_broadcast(&mut broadcast_rx);

        // Step 2: ToolResult arrives directly — no Permission event in between.
        // This simulates CC auto-approving the tool via its own settings.
        let tool_result_msg = UserMessage {
            message: serde_json::json!({
                "role": "user",
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "t_cc_auto_1",
                    "content": "On branch main\nnothing to commit"
                }]
            }),
            uuid: None,
            session_id: None,
            tool_use_result: Some(serde_json::json!("On branch main\nnothing to commit")),
            extra: serde_json::json!({}),
            attribution: SubagentFields::default(),
        };
        let fence = event_fence(&_bridge);
        event_tx
            .send(SessionEvent::ToolResult(tool_result_msg))
            .await
            .unwrap();
        await_fence(fence).await;
        let msgs = drain_broadcast(&mut broadcast_rx);
        let summary_count = msgs
            .iter()
            .filter(|m| matches!(m, WsServerMessage::ToolUseSummary { .. }))
            .count();
        assert_eq!(
            summary_count, 1,
            "should emit ToolUseSummary even without a Permission event"
        );
        assert!(
            matches!(&msgs.last().unwrap(), WsServerMessage::ToolUseSummary { tool_name, .. } if tool_name == "Bash"),
            "should be a ToolUseSummary for Bash"
        );
    }

    #[tokio::test]
    async fn tool_result_degraded_summary_on_unknown_tool_use_id() {
        // When a ToolResult arrives for a tool_use_id that was never seen in an
        // assistant message (and isn't in handled_tool_uses), we should still emit
        // a degraded summary — never silently skip.
        use brenn_cc::protocol::incoming::UserMessage;

        let (_bridge, event_tx, mut broadcast_rx, _ab) = test_bridge().await;

        // Send a ToolResult with NO preceding AssistantMessage.
        let tool_result_msg = UserMessage {
            message: serde_json::json!({
                "role": "user",
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "t_phantom",
                    "content": "some output"
                }]
            }),
            uuid: None,
            session_id: None,
            tool_use_result: Some(serde_json::json!("some output")),
            extra: serde_json::json!({}),
            attribution: SubagentFields::default(),
        };
        let fence = event_fence(&_bridge);
        event_tx
            .send(SessionEvent::ToolResult(tool_result_msg))
            .await
            .unwrap();
        await_fence(fence).await;
        let msgs = drain_broadcast(&mut broadcast_rx);

        // Should still emit a ToolUseSummary (degraded, with tool_name "unknown").
        let summaries: Vec<_> = msgs
            .iter()
            .filter(|m| matches!(m, WsServerMessage::ToolUseSummary { .. }))
            .collect();
        assert_eq!(
            summaries.len(),
            1,
            "should emit degraded summary, not silently skip"
        );
        match summaries[0] {
            WsServerMessage::ToolUseSummary { tool_name, .. } => {
                assert_eq!(
                    tool_name, "unknown",
                    "degraded summary should use 'unknown'"
                );
            }
            _ => unreachable!(),
        }
    }

    #[tokio::test]
    async fn noop_tool_does_not_emit_duplicate_summary() {
        // Noop tools (DisplayFile etc.) emit their summary from PostToolUse.
        // When the ToolResult arrives later, it should NOT emit a second summary.
        use super::super::mcp_constants::MCP_DISPLAY_FILE_TOOL;
        use brenn_cc::protocol::incoming::{
            AssistantContent, AssistantMessage, ContentBlock, UserMessage,
        };

        let (_bridge, event_tx, mut broadcast_rx) = test_bridge_with_cwd("/tmp").await;

        // Create the test file so DisplayFile doesn't error.
        let test_file = std::path::PathBuf::from("/tmp/test_noop_dedup.txt");
        std::fs::write(&test_file, "test content").unwrap();

        // Step 1: AssistantMessage with DisplayFile tool_use.
        let assistant_msg = AssistantMessage {
            uuid: "ast_noop".into(),
            message: AssistantContent {
                role: "assistant".into(),
                content: vec![ContentBlock::ToolUse {
                    id: "t_display_1".into(),
                    name: MCP_DISPLAY_FILE_TOOL.into(),
                    input: serde_json::json!({"file_path": "/tmp/test_noop_dedup.txt"}),
                }],
                model: None,
                usage: None,
            },
            attribution: SubagentFields::default(),
        };
        let fence = event_fence(&_bridge);
        event_tx
            .send(SessionEvent::AssistantMessage(assistant_msg))
            .await
            .unwrap();
        await_fence(fence).await;

        // Step 2: PreToolUse hook for DisplayFile.
        let (resp_tx, resp_rx) = oneshot::channel();
        let req = ApprovalRequest {
            request_id: "req_pre_display".into(),
            kind: ApprovalKind::PreToolUse {
                callback_id: "brenn_pre_tool_0".into(),
                tool_name: MCP_DISPLAY_FILE_TOOL.into(),
                tool_input: serde_json::json!({"file_path": "/tmp/test_noop_dedup.txt"}),
                tool_use_id: "t_display_1".into(),
            },
            response_tx: resp_tx,
        };
        event_tx
            .send(SessionEvent::ApprovalRequired(req))
            .await
            .unwrap();
        let _ = resp_rx.await.unwrap();

        // Step 3: PostToolUse hook for DisplayFile — this emits the summary.
        let (resp_tx, resp_rx) = oneshot::channel();
        let req = ApprovalRequest {
            request_id: "req_post_display".into(),
            kind: ApprovalKind::PostToolUse {
                callback_id: "brenn_post_tool_0".into(),
                tool_name: MCP_DISPLAY_FILE_TOOL.into(),
                tool_input: serde_json::json!({"file_path": "/tmp/test_noop_dedup.txt"}),
                tool_response: serde_json::json!("__NOOP__"),
                tool_use_id: "t_display_1".into(),
            },
            response_tx: resp_tx,
        };
        let fence = event_fence(&_bridge);
        event_tx
            .send(SessionEvent::ApprovalRequired(req))
            .await
            .unwrap();
        let _ = resp_rx.await.unwrap();
        await_fence(fence).await;

        // Drain: should have AssistantMessage + Status + ArtifactDisplay + ToolUseSummary.
        let pre_msgs = drain_broadcast(&mut broadcast_rx);
        let pre_summary_count = pre_msgs
            .iter()
            .filter(|m| matches!(m, WsServerMessage::ToolUseSummary { .. }))
            .count();
        assert_eq!(
            pre_summary_count, 1,
            "PostToolUse should emit exactly one summary"
        );

        // Step 4: ToolResult arrives — should NOT emit a second summary.
        let tool_result_msg = UserMessage {
            message: serde_json::json!({
                "role": "user",
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "t_display_1",
                    "content": "File displayed"
                }]
            }),
            uuid: None,
            session_id: None,
            tool_use_result: Some(serde_json::json!("File displayed")),
            extra: serde_json::json!({}),
            attribution: SubagentFields::default(),
        };
        let fence = event_fence(&_bridge);
        event_tx
            .send(SessionEvent::ToolResult(tool_result_msg))
            .await
            .unwrap();
        await_fence(fence).await;
        let post_msgs = drain_broadcast(&mut broadcast_rx);
        let post_summary_count = post_msgs
            .iter()
            .filter(|m| matches!(m, WsServerMessage::ToolUseSummary { .. }))
            .count();
        assert_eq!(
            post_summary_count, 0,
            "ToolResult should NOT emit a duplicate summary for handled noop tool"
        );

        // Clean up.
        let _ = std::fs::remove_file(&test_file);
    }

    fn summaries(msgs: &[WsServerMessage]) -> Vec<&WsServerMessage> {
        msgs.iter()
            .filter(|m| matches!(m, WsServerMessage::ToolUseSummary { .. }))
            .collect()
    }

    #[tokio::test]
    #[should_panic(expected = "emitted for a call no brenn tool family marked handled")]
    async fn family_card_for_an_unmarked_call_panics() {
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge().await;
        emit_family_card(
            &bridge,
            "tu_unmarked",
            "Bash",
            &serde_json::json!({}),
            false,
        )
        .await;
    }

    #[tokio::test]
    #[should_panic(expected = "emitted twice")]
    async fn second_family_card_for_one_call_panics() {
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge().await;
        mark_tool_handled(&bridge, "tu_twice", "Bash", FamilyCard::Owed).await;
        emit_family_card(&bridge, "tu_twice", "Bash", &serde_json::json!({}), false).await;
        emit_family_card(&bridge, "tu_twice", "Bash", &serde_json::json!({}), false).await;
    }

    #[tokio::test]
    #[should_panic(expected = "declared as having no card")]
    async fn family_card_for_a_none_by_design_call_panics() {
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge().await;
        mark_tool_handled(&bridge, "tu_none", "Bash", FamilyCard::NoneByDesign).await;
        emit_family_card(&bridge, "tu_none", "Bash", &serde_json::json!({}), false).await;
    }

    #[tokio::test]
    async fn owed_family_card_is_emitted_once_and_recorded() {
        let (bridge, _event_tx, mut broadcast_rx, _ab) = test_bridge().await;
        mark_tool_handled(&bridge, "tu_owed", "Bash", FamilyCard::Owed).await;
        emit_family_card(&bridge, "tu_owed", "Bash", &serde_json::json!({}), false).await;
        let msgs = drain_broadcast(&mut broadcast_rx);
        assert_eq!(summaries(&msgs).len(), 1, "{msgs:?}");
        assert_eq!(
            bridge.handled_tool_uses.lock().await["tu_owed"].card,
            CardState::Emitted
        );
    }

    /// The ToolResult of a call whose family emitted its card logs that, names
    /// the tool, and emits no second card. Called directly, not through the
    /// event loop, so the log lines land in this test's span.
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn tool_result_of_a_family_carded_call_logs_and_emits_nothing() {
        use super::super::brenn_tools::handle_brenn_tools;
        use super::super::mcp_constants::MCP_DISPLAY_FILE_TOOL;
        use super::super::test_support::post_tool_use_req_with_id;

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("shown.txt");
        std::fs::write(&file, "content").unwrap();
        let (bridge, _event_tx, mut broadcast_rx) =
            test_bridge_with_cwd(dir.path().to_str().unwrap()).await;
        let req = post_tool_use_req_with_id(
            MCP_DISPLAY_FILE_TOOL,
            serde_json::json!({"file_path": file.to_str().unwrap()}),
            "tu_shown",
        );
        assert!(handle_brenn_tools(&bridge, &req).await.is_some());
        drain_broadcast(&mut broadcast_rx);

        let (ad, _h) = brenn_obs::alerting::noop_alert_dispatcher();
        let msg = tool_result_msg(serde_json::json!({
            "type": "tool_result", "tool_use_id": "tu_shown", "content": "shown"
        }));
        emit_tool_result_summaries(&bridge, &msg, &ad).await;

        assert!(logs_contain("tool summary emitted by its tool family"));
        assert!(logs_contain(MCP_DISPLAY_FILE_TOOL));
        assert!(summaries(&drain_broadcast(&mut broadcast_rx)).is_empty());
        assert!(bridge.handled_tool_uses.lock().await.is_empty());
    }

    /// The ToolResult of a call whose family declared no card (a device tool)
    /// logs that, names the tool, and emits no card.
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn tool_result_of_a_no_card_call_logs_and_emits_nothing() {
        use super::super::brenn_tools::handle_brenn_tools;
        use super::super::mcp_constants::MCP_DEVICE_LIST_TOOL;
        use super::super::test_support::post_tool_use_req_with_id;

        let (bridge, _event_tx, mut broadcast_rx, _ab) = test_bridge().await;
        let req =
            post_tool_use_req_with_id(MCP_DEVICE_LIST_TOOL, serde_json::json!({}), "tu_devices");
        assert!(handle_brenn_tools(&bridge, &req).await.is_some());
        assert!(summaries(&drain_broadcast(&mut broadcast_rx)).is_empty());

        let (ad, _h) = brenn_obs::alerting::noop_alert_dispatcher();
        let msg = tool_result_msg(serde_json::json!({
            "type": "tool_result", "tool_use_id": "tu_devices", "content": "[]"
        }));
        emit_tool_result_summaries(&bridge, &msg, &ad).await;

        assert!(logs_contain("no tool summary by design"));
        assert!(logs_contain(MCP_DEVICE_LIST_TOOL));
        assert!(summaries(&drain_broadcast(&mut broadcast_rx)).is_empty());
    }

    #[tokio::test]
    async fn approval_outcome_of_a_handled_call_is_consumed() {
        let (bridge, event_tx, _broadcast_rx, _ab) = test_bridge().await;
        bridge.approval_outcomes.lock().await.insert(
            "tu_outcome".into(),
            ApprovalOutcome {
                approval_match: ApprovalMatch::GlobalTool,
            },
        );
        mark_tool_handled(&bridge, "tu_outcome", "Bash", FamilyCard::NoneByDesign).await;
        let fence = event_fence(&bridge);
        event_tx
            .send(SessionEvent::ToolResult(tool_result_msg(
                serde_json::json!({
                    "type": "tool_result", "tool_use_id": "tu_outcome", "content": "ok"
                }),
            )))
            .await
            .unwrap();
        await_fence(fence).await;
        assert!(bridge.approval_outcomes.lock().await.is_empty());
        assert!(bridge.handled_tool_uses.lock().await.is_empty());
    }

    fn user_msg_with_blocks(
        blocks: Vec<serde_json::Value>,
    ) -> brenn_cc::protocol::incoming::UserMessage {
        brenn_cc::protocol::incoming::UserMessage {
            message: serde_json::json!({"role": "user", "content": blocks}),
            uuid: None,
            session_id: None,
            tool_use_result: None,
            extra: serde_json::json!({}),
            attribution: SubagentFields::default(),
        }
    }

    /// Sends each of `msgs` as a ToolResult; returns the summaries broadcast
    /// and the `(title, body)` of every alert raised.
    async fn tool_result_alerts(
        msgs: Vec<brenn_cc::protocol::incoming::UserMessage>,
    ) -> (Vec<WsServerMessage>, Vec<(String, String)>) {
        use super::super::test_support::{drop_and_drain_alerts, test_bridge_with_dispatcher};
        let (dispatcher, captured, handle) = brenn_obs::alerting::make_capturing_alerter();
        let (bridge, event_tx, mut broadcast_rx, _ab) =
            test_bridge_with_dispatcher(dispatcher).await;
        let fence = event_fence(&bridge);
        for msg in msgs {
            event_tx.send(SessionEvent::ToolResult(msg)).await.unwrap();
        }
        await_fence(fence).await;
        let cards = summaries(&drain_broadcast(&mut broadcast_rx))
            .into_iter()
            .cloned()
            .collect();
        drop_and_drain_alerts(event_tx, bridge, handle).await;
        let alerts = captured.lock().unwrap().clone();
        (cards, alerts)
    }

    /// Tool output that must never reach an alert.
    const SECRET_OUTPUT: &str = "tool output with a password in it";

    #[tokio::test]
    async fn tool_result_without_tool_use_id_alerts_once_and_emits_nothing() {
        let orphan = serde_json::json!({"type": "tool_result", "content": SECRET_OUTPUT});
        let (cards, alerts) = tool_result_alerts(vec![
            user_msg_with_blocks(vec![orphan.clone(), orphan.clone()]),
            user_msg_with_blocks(vec![orphan]),
        ])
        .await;
        assert_eq!(alerts.len(), 1, "{alerts:?}");
        let (title, body) = &alerts[0];
        assert_eq!(title, "tool_result without tool_use_id");
        assert!(body.contains(r#"keys ["content", "type"]"#), "{body}");
        assert!(!body.contains(SECRET_OUTPUT), "{body}");
        assert!(cards.is_empty(), "{cards:?}");
    }

    #[tokio::test]
    async fn tool_result_with_non_boolean_is_error_alerts_once_and_renders_an_error() {
        // A prior assistant tool_use for each id, so the unknown-id alert
        // stays out of the count.
        use super::super::test_support::{drop_and_drain_alerts, test_bridge_with_dispatcher};
        use brenn_cc::protocol::incoming::{AssistantContent, AssistantMessage, ContentBlock};
        let (dispatcher, captured, handle) = brenn_obs::alerting::make_capturing_alerter();
        let (bridge, event_tx, mut broadcast_rx, _ab) =
            test_bridge_with_dispatcher(dispatcher).await;
        let ids = ["tu_odd_1", "tu_odd_2"];
        let fence = event_fence(&bridge);
        event_tx
            .send(SessionEvent::AssistantMessage(AssistantMessage {
                uuid: "ast_odd".into(),
                message: AssistantContent {
                    role: "assistant".into(),
                    content: ids
                        .iter()
                        .map(|id| ContentBlock::ToolUse {
                            id: (*id).into(),
                            name: "Bash".into(),
                            input: serde_json::json!({"command": "true"}),
                        })
                        .collect(),
                    model: None,
                    usage: None,
                },
                attribution: SubagentFields::default(),
            }))
            .await
            .unwrap();
        event_tx
            .send(SessionEvent::ToolResult(user_msg_with_blocks(
                ids.iter()
                    .map(|id| {
                        serde_json::json!({
                            "type": "tool_result", "tool_use_id": id,
                            "content": SECRET_OUTPUT, "is_error": "yes"
                        })
                    })
                    .collect(),
            )))
            .await
            .unwrap();
        await_fence(fence).await;
        let cards: Vec<WsServerMessage> = summaries(&drain_broadcast(&mut broadcast_rx))
            .into_iter()
            .cloned()
            .collect();
        drop_and_drain_alerts(event_tx, bridge, handle).await;
        let alerts = captured.lock().unwrap().clone();

        assert_eq!(alerts.len(), 1, "{alerts:?}");
        let (title, body) = &alerts[0];
        assert_eq!(title, "tool_result is_error is not a boolean");
        assert!(body.contains("is a JSON string, not a boolean"), "{body}");
        assert!(!body.contains(SECRET_OUTPUT), "{body}");
        assert_eq!(cards.len(), 2, "{cards:?}");
        for card in &cards {
            match card {
                WsServerMessage::ToolUseSummary {
                    rendered_summary, ..
                } => assert!(rendered_summary.contains("ts-denied"), "{rendered_summary}"),
                other => panic!("expected ToolUseSummary, got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn user_message_with_string_content_is_silent() {
        let (cards, alerts) = tool_result_alerts(vec![brenn_cc::protocol::incoming::UserMessage {
            message: serde_json::json!({"role": "user", "content": "hello"}),
            uuid: None,
            session_id: None,
            tool_use_result: None,
            extra: serde_json::json!({}),
            attribution: SubagentFields::default(),
        }])
        .await;
        assert!(alerts.is_empty(), "{alerts:?}");
        assert!(cards.is_empty(), "{cards:?}");
    }

    #[test]
    fn tool_result_shape_names_keys_and_is_error_type_and_is_bounded() {
        let shape = tool_result_shape(&serde_json::json!({
            "type": "tool_result", "content": SECRET_OUTPUT, "is_error": null
        }));
        assert_eq!(
            shape,
            r#"keys ["content", "is_error", "type"], is_error null"#
        );

        let mut wide = serde_json::Map::new();
        wide.insert("type".into(), serde_json::json!("tool_result"));
        for i in 0..100 {
            wide.insert(format!("key_{i}"), serde_json::json!(i));
        }
        let shape = tool_result_shape(&serde_json::Value::Object(wide));
        assert_eq!(
            shape.chars().count(),
            TOOL_RESULT_SHAPE_MAX_CHARS + 1,
            "{shape}"
        );
        assert!(shape.ends_with('…'), "{shape}");
    }

    #[tokio::test]
    #[should_panic(expected = "marked handled twice")]
    async fn second_mark_of_one_call_panics() {
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge().await;
        mark_tool_handled(&bridge, "tu_remark", "Bash", FamilyCard::Owed).await;
        emit_family_card(&bridge, "tu_remark", "Bash", &serde_json::json!({}), false).await;
        mark_tool_handled(&bridge, "tu_remark", "Bash", FamilyCard::Owed).await;
    }

    /// Called directly, not through the event loop, so the panic surfaces in
    /// the test task.
    #[tokio::test]
    #[should_panic(expected = "marked it as owing a card and emitted none (caught at ToolResult)")]
    async fn tool_result_of_a_call_still_owing_its_card_panics() {
        let (bridge, _event_tx, _broadcast_rx, _ab) = test_bridge().await;
        mark_tool_handled(&bridge, "tu_owed_tr", "Bash", FamilyCard::Owed).await;
        let (ad, _h) = brenn_obs::alerting::noop_alert_dispatcher();
        let msg = tool_result_msg(serde_json::json!({
            "type": "tool_result", "tool_use_id": "tu_owed_tr", "content": "x"
        }));
        emit_tool_result_summaries(&bridge, &msg, &ad).await;
    }
}
