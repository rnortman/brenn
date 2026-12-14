//! Subagent labels on the live path: assistant broadcasts, tool-use cards,
//! the stored `tool_summary` and `user` rows, family cards, permission
//! dialogs, and the alerts on a `tool_result` or `can_use_tool` whose label
//! disagrees with the call it is about.

use super::super::super::test_support::{
    await_fence, drain_broadcast, drop_and_drain_alerts, event_fence, test_bridge,
    test_bridge_with_dispatcher,
};
use super::super::*;

use crate::active_bridge::tool_summary::{FamilyCard, emit_family_card, mark_tool_handled};
use brenn_cc::protocol::incoming::SubagentFields;
use brenn_cc::protocol::incoming::{
    AssistantContent, AssistantMessage as CcAssistantMessage, ContentBlock, UserMessage,
};
use brenn_ws_types::SubagentRef;

const AGENT_TOOL_USE: &str = "toolu_agent";

fn label() -> SubagentRef {
    SubagentRef {
        parent_tool_use_id: AGENT_TOOL_USE.into(),
        agent_id: Some("a1b2".into()),
        subagent_type: Some("general-purpose".into()),
        description: Some("Count files".into()),
    }
}

/// An assistant message, a subagent's when `subagent` is set, carrying the
/// given content.
fn assistant(uuid: &str, content: Vec<ContentBlock>, subagent: bool) -> CcAssistantMessage {
    let l = label();
    CcAssistantMessage {
        uuid: uuid.into(),
        message: AssistantContent {
            role: "assistant".into(),
            content,
            model: None,
            usage: None,
        },
        attribution: SubagentFields {
            parent_tool_use_id: subagent.then_some(l.parent_tool_use_id),
            agent_id: if subagent { l.agent_id } else { None },
            subagent_type: if subagent { l.subagent_type } else { None },
            task_description: if subagent { l.description } else { None },
        },
    }
}

fn text(t: &str) -> ContentBlock {
    ContentBlock::Text { text: t.into() }
}

fn tool_use(id: &str) -> ContentBlock {
    ContentBlock::ToolUse {
        id: id.into(),
        name: "Bash".into(),
        input: serde_json::json!({"command": "ls"}),
    }
}

/// A `tool_result` frame for `tool_use_id`, stamped with `parent` as its
/// subagent's `parent_tool_use_id` (`None` for the primary agent).
fn tool_result(tool_use_id: &str, parent: Option<&str>) -> UserMessage {
    UserMessage {
        message: serde_json::json!({
            "role": "user",
            "content": [{"type": "tool_result", "tool_use_id": tool_use_id, "content": "ok"}]
        }),
        uuid: Some(format!("u-{tool_use_id}")),
        session_id: None,
        tool_use_result: None,
        extra: serde_json::json!({}),
        attribution: SubagentFields {
            parent_tool_use_id: parent.map(str::to_string),
            agent_id: parent.map(|_| "a1b2".to_string()),
            subagent_type: parent.map(|_| "general-purpose".to_string()),
            task_description: parent.map(|_| "Count files".to_string()),
        },
    }
}

fn assistant_labels(msgs: &[WsServerMessage]) -> Vec<Option<SubagentRef>> {
    msgs.iter()
        .filter_map(|m| match m {
            WsServerMessage::AssistantMessage { subagent, .. } => Some(subagent.clone()),
            _ => None,
        })
        .collect()
}

fn card_labels(msgs: &[WsServerMessage]) -> Vec<Option<SubagentRef>> {
    msgs.iter()
        .filter_map(|m| match m {
            WsServerMessage::ToolUseSummary { subagent, .. } => Some(subagent.clone()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn assistant_broadcast_carries_the_subagent_label() {
    let (bridge, event_tx, mut broadcast_rx, _ab) = test_bridge().await;
    let fence = event_fence(&bridge);
    for msg in [
        assistant("m-sub", vec![text("from the subagent")], true),
        assistant("m-pri", vec![text("from the primary")], false),
    ] {
        event_tx
            .send(SessionEvent::AssistantMessage(msg))
            .await
            .unwrap();
    }
    await_fence(fence).await;
    assert_eq!(
        assistant_labels(&drain_broadcast(&mut broadcast_rx)),
        vec![Some(label()), None]
    );
}

#[tokio::test]
async fn subagent_tool_call_card_and_rows_carry_the_label() {
    let (bridge, event_tx, mut broadcast_rx, _ab) = test_bridge().await;
    let fence = event_fence(&bridge);
    let events = [
        SessionEvent::AssistantMessage(assistant("m-sub", vec![tool_use("tu_sub")], true)),
        SessionEvent::AssistantMessage(assistant("m-pri", vec![tool_use("tu_pri")], false)),
        SessionEvent::ToolResult(tool_result("tu_sub", Some(AGENT_TOOL_USE))),
        SessionEvent::ToolResult(tool_result("tu_pri", None)),
    ];
    for e in events {
        event_tx.send(e).await.unwrap();
    }
    await_fence(fence).await;
    assert_eq!(
        card_labels(&drain_broadcast(&mut broadcast_rx)),
        vec![Some(label()), None]
    );

    let conn = bridge.db.lock().await;
    let rows = brenn_db::conversation::get_messages(&conn, bridge.conversation_id);
    let parents = |msg_type: &str| -> Vec<Option<String>> {
        rows.iter()
            .filter(|r| r.msg_type == msg_type)
            .map(|r| r.parent_tool_use_id.clone())
            .collect()
    };
    let sub = Some(AGENT_TOOL_USE.to_string());
    assert_eq!(parents("user"), vec![sub.clone(), None]);
    assert_eq!(parents("tool_summary"), vec![sub, None]);
    let summary_payloads: Vec<serde_json::Value> = rows
        .iter()
        .filter(|r| r.msg_type == "tool_summary")
        .map(|r| serde_json::from_str(&r.payload).unwrap())
        .collect();
    assert_eq!(
        summary_payloads[0]["subagent"],
        serde_json::to_value(label()).unwrap()
    );
    assert!(summary_payloads[1].get("subagent").is_none());
}

/// A `tool_result` for a call no assistant message issued gets the degraded
/// card, labelled from the result frame itself.
#[tokio::test]
async fn orphan_tool_result_card_takes_the_result_frame_label() {
    let (bridge, event_tx, mut broadcast_rx, _ab) = test_bridge().await;
    let fence = event_fence(&bridge);
    let events = [
        SessionEvent::ToolResult(tool_result("tu_orphan_sub", Some(AGENT_TOOL_USE))),
        SessionEvent::ToolResult(tool_result("tu_orphan_pri", None)),
    ];
    for e in events {
        event_tx.send(e).await.unwrap();
    }
    await_fence(fence).await;
    assert_eq!(
        card_labels(&drain_broadcast(&mut broadcast_rx)),
        vec![Some(label()), None]
    );

    let conn = bridge.db.lock().await;
    let rows = brenn_db::conversation::get_messages(&conn, bridge.conversation_id);
    let summaries: Vec<_> = rows
        .iter()
        .filter(|r| r.msg_type == "tool_summary")
        .collect();
    assert_eq!(
        summaries
            .iter()
            .map(|r| r.parent_tool_use_id.clone())
            .collect::<Vec<_>>(),
        vec![Some(AGENT_TOOL_USE.to_string()), None]
    );
    let payloads: Vec<serde_json::Value> = summaries
        .iter()
        .map(|r| serde_json::from_str(&r.payload).unwrap())
        .collect();
    assert_eq!(
        payloads[0]["subagent"],
        serde_json::to_value(label()).unwrap()
    );
    assert!(payloads[1].get("subagent").is_none());
}

#[tokio::test]
async fn family_card_for_a_subagent_call_carries_the_label() {
    let (bridge, event_tx, mut broadcast_rx, _ab) = test_bridge().await;
    let fence = event_fence(&bridge);
    event_tx
        .send(SessionEvent::AssistantMessage(assistant(
            "m-sub",
            vec![tool_use("tu_family")],
            true,
        )))
        .await
        .unwrap();
    await_fence(fence).await;
    drain_broadcast(&mut broadcast_rx);

    mark_tool_handled(&bridge, "tu_family", "Bash", FamilyCard::Owed).await;
    emit_family_card(&bridge, "tu_family", "Bash", &serde_json::json!({}), false).await;
    assert_eq!(
        card_labels(&drain_broadcast(&mut broadcast_rx)),
        vec![Some(label())]
    );
}

#[tokio::test]
async fn tool_result_label_mismatch_alerts_once_and_keeps_the_issuing_label() {
    let (dispatcher, captured, handle) = brenn_obs::alerting::make_capturing_alerter();
    let (bridge, event_tx, mut broadcast_rx, _ab) = test_bridge_with_dispatcher(dispatcher).await;
    let fence = event_fence(&bridge);
    let events = [
        SessionEvent::AssistantMessage(assistant(
            "m-sub",
            vec![tool_use("tu_a"), tool_use("tu_b")],
            true,
        )),
        // Both results claim the primary agent; the issuing message was the
        // subagent's.
        SessionEvent::ToolResult(tool_result("tu_a", None)),
        SessionEvent::ToolResult(tool_result("tu_b", None)),
    ];
    for e in events {
        event_tx.send(e).await.unwrap();
    }
    await_fence(fence).await;
    let cards = card_labels(&drain_broadcast(&mut broadcast_rx));
    drop_and_drain_alerts(event_tx, bridge, handle).await;
    let alerts = captured.lock().unwrap().clone();

    assert_eq!(cards, vec![Some(label()), Some(label())]);
    let mismatches: Vec<_> = alerts
        .iter()
        .filter(|(title, _)| title == "tool_result subagent label mismatch")
        .collect();
    assert_eq!(mismatches.len(), 1, "{alerts:?}");
}

/// A `can_use_tool` for `tool_use_id`, carrying `agent_id` as CC sets it on a
/// subagent's request.
fn can_use_tool(
    request_id: &str,
    tool_use_id: &str,
    agent_id: Option<&str>,
) -> (
    SessionEvent,
    tokio::sync::oneshot::Receiver<brenn_cc::session::ApprovalDecision>,
) {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let req = brenn_cc::session::ApprovalRequest {
        request_id: request_id.into(),
        kind: brenn_cc::session::ApprovalKind::Permission {
            tool_name: "Bash".into(),
            tool_use_id: tool_use_id.into(),
            input: serde_json::json!({"command": "rm -rf build"}),
            agent_id: agent_id.map(str::to_string),
        },
        response_tx: tx,
    };
    (SessionEvent::ApprovalRequired(req), rx)
}

fn dialog_labels(msgs: &[WsServerMessage]) -> Vec<Option<SubagentRef>> {
    msgs.iter()
        .filter_map(|m| match m {
            WsServerMessage::PermissionRequest { subagent, .. } => Some(subagent.clone()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn permission_dialogs_carry_the_label_of_the_call_and_replay_it() {
    let (dispatcher, captured, handle) = brenn_obs::alerting::make_capturing_alerter();
    let (bridge, event_tx, mut broadcast_rx, _ab) = test_bridge_with_dispatcher(dispatcher).await;
    let fence = event_fence(&bridge);
    let (sub_req, _sub_rx) = can_use_tool("req-sub", "tu_sub", Some("a1b2"));
    let (pri_req, _pri_rx) = can_use_tool("req-pri", "tu_pri", None);
    let events = [
        SessionEvent::AssistantMessage(assistant("m-sub", vec![tool_use("tu_sub")], true)),
        SessionEvent::AssistantMessage(assistant("m-pri", vec![tool_use("tu_pri")], false)),
        sub_req,
        pri_req,
    ];
    for e in events {
        event_tx.send(e).await.unwrap();
    }
    await_fence(fence).await;
    let dialogs = dialog_labels(&drain_broadcast(&mut broadcast_rx));
    let mut replayed: Vec<(String, Option<SubagentRef>)> = bridge
        .pending_permission_snapshots()
        .await
        .into_iter()
        .map(|s| (s.request_id, s.subagent))
        .collect();
    replayed.sort_by(|a, b| a.0.cmp(&b.0));
    drop_and_drain_alerts(event_tx, bridge, handle).await;
    let alerts = captured.lock().unwrap().clone();

    assert_eq!(dialogs, vec![Some(label()), None]);
    assert_eq!(
        replayed,
        vec![
            ("req-pri".to_string(), None),
            ("req-sub".to_string(), Some(label()))
        ]
    );
    assert!(
        !alerts
            .iter()
            .any(|(title, _)| title == "can_use_tool agent_id mismatch"),
        "{alerts:?}"
    );
}

#[tokio::test]
async fn permission_agent_id_mismatch_alerts_once_and_still_broadcasts() {
    let (dispatcher, captured, handle) = brenn_obs::alerting::make_capturing_alerter();
    let (bridge, event_tx, mut broadcast_rx, _ab) = test_bridge_with_dispatcher(dispatcher).await;
    let fence = event_fence(&bridge);
    // A different subagent id on a labelled call, and an agent_id on a call
    // with no label.
    let (wrong_agent, _rx1) = can_use_tool("req-wrong", "tu_sub", Some("ffff"));
    let (unlabelled, _rx2) = can_use_tool("req-unknown", "tu_unknown", Some("a1b2"));
    let events = [
        SessionEvent::AssistantMessage(assistant("m-sub", vec![tool_use("tu_sub")], true)),
        wrong_agent,
        unlabelled,
    ];
    for e in events {
        event_tx.send(e).await.unwrap();
    }
    await_fence(fence).await;
    let dialogs = dialog_labels(&drain_broadcast(&mut broadcast_rx));
    drop_and_drain_alerts(event_tx, bridge, handle).await;
    let alerts = captured.lock().unwrap().clone();

    assert_eq!(dialogs, vec![Some(label()), None]);
    let mismatches = alerts
        .iter()
        .filter(|(title, _)| title == "can_use_tool agent_id mismatch")
        .count();
    assert_eq!(mismatches, 1, "{alerts:?}");
}
