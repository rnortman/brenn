//! Background-work tests: the background-task set holding the process across
//! turn ends, CC-initiated turns marked busy, the follow-up turn after work
//! that stops mid-turn, `interrupt` cancelling that expectation, the reset
//! on death, and a reload's condemnation lifting the hold.

use super::super::super::ActiveBridges;
use super::super::super::test_support::{
    await_fence, drain_broadcast, event_fence, install_recording_session, test_bridge,
};
use super::super::*;

use brenn_cc::protocol::incoming::{BackgroundTask, ResultMessage, ResultOrigin, UserMessage};
use brenn_cc::session::{OutgoingEnvelope, SessionInfo};
use brenn_db::conversation::ConversationStatus;
use brenn_ws_types::{CcState, PermissionModeValue};

use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::{broadcast, mpsc};

struct Rig {
    bridge: Arc<ActiveBridge>,
    event_tx: mpsc::Sender<SessionEvent>,
    broadcast_rx: broadcast::Receiver<WsServerMessage>,
    registry: ActiveBridges,
    cc_rx: mpsc::Receiver<OutgoingEnvelope>,
}

impl Rig {
    /// A registered bridge with a live session and one attached tab.
    async fn new() -> Self {
        let rig = Self::without_tab().await;
        rig.bridge.add_subscriber(1, "alice").await;
        rig
    }

    /// A registered bridge with a live session and no tab, as a bus-driven
    /// conversation has.
    async fn without_tab() -> Self {
        let (bridge, event_tx, broadcast_rx, registry) = test_bridge().await;
        registry
            .insert(bridge.conversation_id, bridge.clone())
            .await;
        let cc_rx = install_recording_session(&bridge).await;
        Rig {
            bridge,
            event_tx,
            broadcast_rx,
            registry,
            cc_rx,
        }
    }

    /// Process one event through the loop and return what it broadcast.
    async fn send(&mut self, event: SessionEvent) -> Vec<WsServerMessage> {
        let fence = event_fence(&self.bridge);
        self.event_tx.send(event).await.expect("event loop alive");
        await_fence(fence).await;
        drain_broadcast(&mut self.broadcast_rx)
    }

    /// A Brenn-initiated turn starts.
    fn start_turn(&mut self) {
        self.bridge.set_cc_busy("turn");
        drain_broadcast(&mut self.broadcast_rx);
    }

    async fn close_tab(&self) {
        self.bridge.remove_subscriber(1).await;
        assert!(self.bridge.drain_on_idle.load(Ordering::SeqCst));
    }

    async fn alive(&self) -> bool {
        self.registry
            .get(self.bridge.conversation_id)
            .await
            .is_some()
    }

    async fn assert_killed(&self) {
        assert!(!self.alive().await, "the bridge must be killed");
        let conn = self.bridge.db.lock().await;
        let conv = conversation::get_conversation(&conn, self.bridge.conversation_id);
        assert_eq!(conv.status, ConversationStatus::Completed);
    }
}

fn tasks(ids: &[&str]) -> SessionEvent {
    SessionEvent::BackgroundTasksChanged {
        tasks: ids
            .iter()
            .map(|id| BackgroundTask {
                task_id: (*id).to_string(),
                task_type: Some("local_bash".into()),
                description: None,
                extra: serde_json::json!({}),
            })
            .collect(),
    }
}

fn result(origin_kind: Option<&str>) -> SessionEvent {
    SessionEvent::TurnCompleted(Box::new(ResultMessage {
        subtype: Some("success".into()),
        is_error: Some(false),
        num_turns: Some(1),
        origin: origin_kind.map(|kind| ResultOrigin {
            kind: kind.into(),
            extra: serde_json::Value::Null,
        }),
        ..Default::default()
    }))
}

fn init() -> SessionEvent {
    SessionEvent::Initialized(SessionInfo {
        session_id: "cc-sess-1".into(),
        tools: vec!["Read".into()],
        model: "claude-opus-4".into(),
        cwd: "/home/user/project".into(),
        claude_code_version: Some("2.1.346".into()),
        mcp_servers: Vec::new(),
        permission_mode: Some(PermissionModeValue::Auto),
    })
}

/// A tool result with no content blocks, attributed to the primary agent or
/// to a subagent.
fn tool_result(subagent: bool) -> SessionEvent {
    let mut frame = serde_json::json!({"message": {"role": "user", "content": []}});
    if subagent {
        frame["parent_tool_use_id"] = serde_json::json!("toolu_agent");
        frame["agent_id"] = serde_json::json!("agent-1");
    }
    let msg: UserMessage = serde_json::from_value(frame).expect("user frame");
    SessionEvent::ToolResult(msg)
}

fn statuses(msgs: &[WsServerMessage]) -> Vec<CcState> {
    msgs.iter()
        .filter_map(|m| match m {
            WsServerMessage::Status { state } => Some(*state),
            _ => None,
        })
        .collect()
}

fn is_interrupt(envelope: &OutgoingEnvelope) -> bool {
    matches!(
        envelope.msg,
        brenn_cc::protocol::CcOutgoing::ControlRequest {
            request: brenn_cc::protocol::BrennControlRequest::Interrupt {},
            ..
        }
    )
}

/// Background work started in a turn outlives it: the turn end goes idle but
/// kills nothing, a tab close defers, the work leaving the set marks CC busy,
/// and the end of CC's turn about it drains.
#[tokio::test]
async fn background_work_holds_the_drain_until_the_turn_about_it_ends() {
    let mut rig = Rig::new().await;
    rig.start_turn();
    rig.send(tasks(&["bash-1"])).await;
    let msgs = rig.send(result(None)).await;
    assert_eq!(statuses(&msgs), vec![CcState::Idle]);
    assert!(rig.bridge.is_cc_idle());
    assert!(!rig.bridge.is_quiescent());

    rig.close_tab().await;
    assert!(rig.alive().await, "outstanding work defers the drain");

    let msgs = rig.send(tasks(&[])).await;
    assert_eq!(statuses(&msgs), vec![CcState::Thinking]);
    assert!(!rig.bridge.is_cc_idle());

    let msgs = rig.send(init()).await;
    assert!(
        statuses(&msgs).is_empty(),
        "the turn was announced already: {msgs:?}"
    );
    assert!(rig.alive().await);

    rig.send(result(Some("task-notification"))).await;
    rig.assert_killed().await;
}

/// An init while idle starts a CC-initiated turn: `Thinking`, once.
#[tokio::test]
async fn an_init_while_idle_marks_cc_busy_and_while_busy_does_nothing() {
    let mut rig = Rig::new().await;
    let msgs = rig.send(init()).await;
    assert_eq!(statuses(&msgs), vec![CcState::Thinking]);
    assert!(!rig.bridge.is_cc_idle());

    let msgs = rig.send(init()).await;
    assert!(statuses(&msgs).is_empty(), "already busy: {msgs:?}");
}

/// Work that stops mid-turn followed by a primary-agent tool result was
/// absorbed into the turn: its end drains.
#[tokio::test]
async fn work_absorbed_by_a_primary_tool_result_lets_the_turn_end_drain() {
    let mut rig = Rig::new().await;
    rig.start_turn();
    rig.close_tab().await;
    rig.send(tasks(&["agent-1"])).await;
    rig.send(tasks(&[])).await;
    rig.send(tool_result(false)).await;
    let msgs = rig.send(result(None)).await;
    assert_eq!(statuses(&msgs), vec![CcState::Idle]);
    rig.assert_killed().await;
}

/// Work that stops mid-turn with no primary-agent tool result after it gets a
/// CC-initiated turn: the turn end stays busy, and the end of that turn
/// drains.
async fn assert_follow_up_turn_holds(follow_up_kind: &str) {
    let mut rig = Rig::new().await;
    rig.start_turn();
    rig.close_tab().await;
    rig.send(tasks(&["agent-1"])).await;
    rig.send(tasks(&[])).await;
    rig.send(tool_result(true)).await;

    let msgs = rig.send(result(None)).await;
    assert!(
        statuses(&msgs).is_empty(),
        "no Idle while CC's own turn is due: {msgs:?}"
    );
    assert!(!rig.bridge.is_cc_idle());
    assert!(rig.alive().await, "the turn end must not kill");

    let msgs = rig.send(init()).await;
    assert!(statuses(&msgs).is_empty(), "{msgs:?}");

    rig.send(result(Some(follow_up_kind))).await;
    rig.assert_killed().await;
}

#[tokio::test]
async fn work_finished_during_the_final_text_holds_for_the_task_notification_turn() {
    assert_follow_up_turn_holds("task-notification").await;
}

#[tokio::test]
async fn a_subagent_hand_back_turn_drains_at_its_result() {
    assert_follow_up_turn_holds("peer").await;
}

/// Stop during the final text: the subagent leaves the set after the
/// `interrupt`, and the interrupted turn's end goes idle and drains.
#[tokio::test]
async fn an_interrupted_turn_end_drains_although_work_left_the_set() {
    let mut rig = Rig::new().await;
    rig.start_turn();
    rig.close_tab().await;
    rig.send(tasks(&["agent-1"])).await;
    rig.bridge.interrupt().await.expect("interrupt");
    assert!(is_interrupt(
        &rig.cc_rx.try_recv().expect("interrupt written")
    ));
    rig.send(tasks(&[])).await;
    let msgs = rig.send(result(None)).await;
    assert_eq!(statuses(&msgs), vec![CcState::Idle]);
    rig.assert_killed().await;
}

/// The same when the work left the set before the `interrupt` was written.
#[tokio::test]
async fn an_interrupt_overrides_a_follow_up_turn_already_due() {
    let mut rig = Rig::new().await;
    rig.start_turn();
    rig.close_tab().await;
    rig.send(tasks(&["bash-1"])).await;
    rig.send(tasks(&[])).await;
    rig.bridge.interrupt().await.expect("interrupt");
    let msgs = rig.send(result(None)).await;
    assert_eq!(statuses(&msgs), vec![CcState::Idle]);
    rig.assert_killed().await;
}

/// `interrupt_sent` belongs to the turn it was sent in: the next turn's
/// stopped work holds that turn's end as usual.
#[tokio::test]
async fn a_turn_end_clears_interrupt_sent() {
    let mut rig = Rig::new().await;
    rig.start_turn();
    rig.bridge.interrupt().await.expect("interrupt");
    rig.send(result(None)).await;
    assert!(!rig.bridge.interrupt_sent.load(Ordering::SeqCst));
    assert!(rig.bridge.is_cc_idle());

    rig.start_turn();
    rig.send(tasks(&["bash-1"])).await;
    rig.send(tasks(&[])).await;
    let msgs = rig.send(result(None)).await;
    assert!(statuses(&msgs).is_empty(), "{msgs:?}");
    assert!(!rig.bridge.is_cc_idle(), "CC's own turn is due");
}

/// An `interrupt` whose flag lands after the turn end read its flags, but
/// before `cc_idle` turns true, is cleared at the idle store: the next turn's
/// stopped work still holds that turn's end.
#[tokio::test]
async fn an_interrupt_racing_the_turn_end_leaves_no_flag_behind() {
    let mut rig = Rig::new().await;
    rig.start_turn();
    rig.bridge.interrupt().await.expect("interrupt");
    assert!(rig.bridge.interrupt_sent.load(Ordering::SeqCst));
    crate::active_bridge::compaction::set_idle_and_drain(&rig.bridge).await;
    assert!(!rig.bridge.interrupt_sent.load(Ordering::SeqCst));
    drain_broadcast(&mut rig.broadcast_rx);

    rig.start_turn();
    rig.send(tasks(&["bash-1"])).await;
    rig.send(tasks(&[])).await;
    let msgs = rig.send(result(None)).await;
    assert!(statuses(&msgs).is_empty(), "{msgs:?}");
    assert!(!rig.bridge.is_cc_idle(), "CC's own turn is due");
}

/// With no turn running, a snapshot that only grows the set marks nothing
/// busy; one where a task leaves while another arrives marks CC busy once.
#[tokio::test]
async fn a_snapshot_growing_while_idle_marks_nothing_busy() {
    let mut rig = Rig::new().await;
    for snapshot in [tasks(&["bash-1"]), tasks(&["bash-1", "bash-2"])] {
        let msgs = rig.send(snapshot).await;
        assert!(statuses(&msgs).is_empty(), "{msgs:?}");
        assert!(rig.bridge.is_cc_idle());
        assert!(!rig.bridge.follow_up_turn_due.load(Ordering::SeqCst));
    }

    let msgs = rig.send(tasks(&["bash-2", "bash-3"])).await;
    assert_eq!(statuses(&msgs), vec![CcState::Thinking]);
    assert!(!rig.bridge.is_cc_idle());
    assert!(!rig.bridge.follow_up_turn_due.load(Ordering::SeqCst));
}

/// With no turn running, Stop writes nothing to CC and succeeds, and an open
/// dialog stays open.
#[tokio::test]
async fn an_interrupt_with_no_turn_running_writes_nothing() {
    let mut rig = Rig::new().await;
    rig.bridge.interrupt().await.expect("an idle stop succeeds");
    assert!(rig.cc_rx.try_recv().is_err(), "nothing written to CC");
    assert!(!rig.bridge.interrupt_sent.load(Ordering::SeqCst));

    rig.bridge
        .insert_pending_permission_for_test(
            "req-1",
            "Bash",
            serde_json::json!({"command": "ls"}),
            None,
        )
        .await;
    assert_eq!(
        rig.bridge.resolve_cc_state().await,
        CcState::AwaitingApproval
    );
    rig.bridge.interrupt().await.expect("an idle stop succeeds");
    assert!(rig.cc_rx.try_recv().is_err(), "nothing written to CC");
    assert_eq!(rig.bridge.pending_permission_snapshots().await.len(), 1);
    assert!(
        !drain_broadcast(&mut rig.broadcast_rx)
            .iter()
            .any(|m| matches!(m, WsServerMessage::PermissionCancelled { .. })),
        "the dialog stays open"
    );
}

/// A `/compact` sent at a turn end that also expected CC's own turn wins: the
/// expectation is cleared with the turn, and `/compact`'s result drains.
#[tokio::test]
async fn a_compact_turn_end_clears_the_follow_up_expectation() {
    let mut rig = Rig::new().await;
    rig.start_turn();
    rig.close_tab().await;
    rig.send(tasks(&["bash-1"])).await;
    rig.send(tasks(&[])).await;
    rig.bridge.compaction.lock().await.phase =
        CompactionPhase::PendingTurnCompletion { hints: None };
    rig.send(result(None)).await;
    let sent = rig.cc_rx.try_recv().expect("/compact sent");
    assert!(matches!(
        sent.msg,
        brenn_cc::protocol::CcOutgoing::User { .. }
    ));
    assert!(!rig.bridge.follow_up_turn_due.load(Ordering::SeqCst));
    assert!(rig.alive().await);

    rig.send(SessionEvent::CompactBoundary { metadata: None })
        .await;
    rig.send(result(None)).await;
    rig.assert_killed().await;
}

/// A CC-initiated turn that requests compaction gets `/compact` at its own
/// result, and the bridge drains at `/compact`'s result.
#[tokio::test]
async fn a_cc_initiated_turn_requesting_compaction_compacts_then_drains() {
    let mut rig = Rig::new().await;
    rig.send(init()).await;
    rig.close_tab().await;
    assert!(rig.alive().await, "a CC-initiated turn is busy");
    rig.bridge.compaction.lock().await.phase = CompactionPhase::PendingTurnCompletion {
        hints: Some("keep the plan".into()),
    };
    rig.send(result(Some("task-notification"))).await;
    assert!(rig.cc_rx.try_recv().is_ok(), "/compact sent");
    assert!(matches!(
        rig.bridge.compaction.lock().await.phase,
        CompactionPhase::Compacting
    ));
    assert!(rig.alive().await);

    rig.send(SessionEvent::CompactBoundary { metadata: None })
        .await;
    rig.send(result(None)).await;
    rig.assert_killed().await;
}

/// A death clears the set and both turn flags: the process that owned them is
/// gone and no turn end will clear them.
#[tokio::test]
async fn a_death_clears_background_state() {
    let mut rig = Rig::new().await;
    rig.start_turn();
    rig.send(tasks(&["bash-1", "agent-1"])).await;
    rig.send(tasks(&["bash-1"])).await;
    rig.bridge.interrupt().await.expect("interrupt");
    assert!(rig.bridge.follow_up_turn_due.load(Ordering::SeqCst));
    assert!(rig.bridge.interrupt_sent.load(Ordering::SeqCst));

    rig.send(SessionEvent::Died(brenn_cc::error::CcError::ProcessDied {
        exit_status: None,
    }))
    .await;
    assert!(!rig.bridge.has_background_work());
    assert!(!rig.bridge.follow_up_turn_due.load(Ordering::SeqCst));
    assert!(!rig.bridge.interrupt_sent.load(Ordering::SeqCst));
}

/// A bridge a reload condemns mid-turn retires at that turn's end although its
/// work is still listed.
#[tokio::test]
async fn a_condemned_bridge_retires_at_the_turn_end_despite_its_work() {
    let mut rig = Rig::without_tab().await;
    rig.start_turn();
    rig.send(tasks(&["bash-1"])).await;
    rig.bridge.mark_reload_stale();
    rig.send(result(None)).await;
    assert!(
        !rig.alive().await,
        "the turn end retires the condemned bridge"
    );
}

/// The same with the tab closed: the turn end drains it.
#[tokio::test]
async fn a_condemned_draining_bridge_drains_at_the_turn_end_despite_its_work() {
    let mut rig = Rig::new().await;
    rig.start_turn();
    rig.close_tab().await;
    rig.send(tasks(&["bash-1"])).await;
    rig.bridge.mark_reload_stale();
    rig.send(result(None)).await;
    rig.assert_killed().await;
}

/// Work that stopped mid-turn with no primary tool result after it still holds
/// the condemned bridge's turn end busy; the end of CC's own turn about it
/// retires the bridge, though another task is still listed.
#[tokio::test]
async fn a_condemned_bridge_retires_after_the_follow_up_turn() {
    let mut rig = Rig::without_tab().await;
    rig.start_turn();
    rig.send(tasks(&["bash-1", "agent-1"])).await;
    rig.bridge.mark_reload_stale();
    rig.send(tasks(&["bash-1"])).await;

    let msgs = rig.send(result(None)).await;
    assert!(statuses(&msgs).is_empty(), "{msgs:?}");
    assert!(!rig.bridge.is_cc_idle(), "CC's own turn is due");
    assert!(rig.alive().await);

    rig.send(init()).await;
    assert!(rig.alive().await);
    rig.send(result(Some("task-notification"))).await;
    assert!(
        !rig.alive().await,
        "the follow-up turn's end retires the condemned bridge"
    );
}
