use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use brenn_cc::session::{
    ApprovalDecision, ApprovalKind, ApprovalRequest, CcSession, InitAckInfo, ModelOption,
    OutgoingEnvelope,
};
use brenn_lib::config::FactsStore;
use brenn_ws_types::ModelInfo;
use tokio::sync::{mpsc, oneshot};

use super::*;
use crate::active_bridge::cc_event_loop::drain_pending_events;
use crate::active_bridge::handle_brenn_tools;
use crate::active_bridge::hold::tests::{Rig, rig_with, texts};
use crate::active_bridge::mcp_constants::MCP_REQUEST_COMPACTION_TOOL;
use crate::active_bridge::profile_swap::tests::goal_for;
use crate::active_bridge::profile_swap::{ProfileSwapHost, RespawnRequest};
use crate::active_bridge::test_fixtures::{TestBridgeConfig, single_app_table};
use crate::active_bridge::test_support::{
    assistant_says, drain_broadcast, next_bridge, post_tool_use_req, pre_tool_use_req,
    set_context_usage, type_message,
};
use crate::active_bridge::tool_summary::{HandleBrennToolResult, PendingToolUse};

mod leaving;
mod prompts;
mod two_conversations;

/// Starts at most one replacement, once `gate` opens. Without a session, the
/// start fails; asked again, it panics.
struct Host {
    outcome: Mutex<Option<Option<CcSession>>>,
    gate: Mutex<Option<oneshot::Receiver<()>>>,
    /// The profile and model of each start.
    asked: Mutex<Vec<(Option<String>, Option<String>)>>,
    /// Whether the start has to resume a session: a profile change does, a
    /// handoff never.
    resumes: AtomicBool,
}

#[async_trait::async_trait]
impl ProfileSwapHost for Host {
    async fn respawn(&self, req: RespawnRequest) -> Result<(CcSession, InitAckInfo), CcError> {
        assert_eq!(
            req.session_start.is_resume(),
            self.resumes.load(Ordering::SeqCst)
        );
        self.asked
            .lock()
            .unwrap()
            .push((req.profile.map(|profile| profile.name), req.model));
        let gate = self.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.await.unwrap();
        }
        let outcome = self.outcome.lock().unwrap().take();
        match outcome.expect("no start was prepared") {
            Some(session) => Ok((session, InitAckInfo { models: vec![] })),
            None => Err(CcError::SpawnFailed(std::io::Error::other("no binary"))),
        }
    }

    async fn record_models(&self, _models: &[ModelOption]) -> Vec<ModelInfo> {
        vec![]
    }
}

struct Handoff {
    rig: Rig,
    host: Arc<Host>,
    /// What the replacement is given.
    new: mpsc::Receiver<OutgoingEnvelope>,
}

/// What starting the replacement leads to.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Start {
    Works,
    Fails,
    Panics,
}

async fn handoff(start: Start) -> Handoff {
    handoff_with(start, TestBridgeConfig::default()).await
}

/// A bridge in a running turn, whose conversation has a session and a list with
/// one fact.
async fn handoff_with(start: Start, config: TestBridgeConfig) -> Handoff {
    let (host, new) = host(start);
    let config = TestBridgeConfig {
        swap_host: Some(host.clone()),
        ..config
    };
    Handoff::begin(rig_with(true, config).await, host, new).await
}

fn host(start: Start) -> (Arc<Host>, mpsc::Receiver<OutgoingEnvelope>) {
    let (session, new) = CcSession::recording_for_test();
    let host = Arc::new(Host {
        outcome: Mutex::new(match start {
            Start::Works => Some(Some(session)),
            Start::Fails => Some(None),
            Start::Panics => None,
        }),
        gate: Mutex::new(None),
        asked: Mutex::new(vec![]),
        resumes: AtomicBool::new(false),
    });
    (host, new)
}

impl Handoff {
    async fn begin(
        mut rig: Rig,
        host: Arc<Host>,
        new: mpsc::Receiver<OutgoingEnvelope>,
    ) -> Handoff {
        let handoff = {
            let conn = rig.bridge.db.lock().await;
            conversation::set_cc_session_id(&conn, rig.bridge.conversation_id, "old", false);
            drop(conn);
            rig.bridge.send_message("turn").await.unwrap();
            rig.sent();
            Handoff { rig, host, new }
        };
        handoff.write_facts("// facts v1. Next ID: 2\n1 20261222 Garage door fixed\n");
        handoff
    }

    /// Another conversation of the same agent, in the same state.
    async fn another(&self) -> Handoff {
        let (host, new) = host(Start::Works);
        let config = TestBridgeConfig {
            swap_host: Some(host.clone()),
            ..Default::default()
        };
        Handoff::begin(self.rig.another(config).await, host, new).await
    }

    fn write_facts(&self, list: &str) {
        let name = format!("{}.facts", self.rig.bridge.conversation_id);
        std::fs::write(self.rig.facts_dir.path().join(name), list).unwrap();
    }

    /// Asks for permission to call the tool. `Some` is the refusal.
    async fn refusal(&self) -> Option<String> {
        let req = pre_tool_use_req(MCP_REQUEST_COMPACTION_TOOL);
        match handle_brenn_tools(&self.rig.bridge, &req).await {
            Some(HandleBrennToolResult::Respond(ApprovalDecision::Allow { .. })) => None,
            Some(HandleBrennToolResult::Respond(ApprovalDecision::Deny { reason })) => Some(reason),
            other => panic!("unexpected decision {other:?}"),
        }
    }

    async fn agent_calls(&self) {
        assert_eq!(self.refusal().await, None);
        let req = post_tool_use_req(MCP_REQUEST_COMPACTION_TOOL, serde_json::json!({}));
        let Some(HandleBrennToolResult::Respond(ApprovalDecision::Continue {
            updated_output: Some(output),
        })) = handle_brenn_tools(&self.rig.bridge, &req).await
        else {
            panic!("the call was not answered");
        };
        assert!(output.contains("called off"), "{output}");
        assert!(self.rig.bridge.is_holding_messages());
    }

    async fn phase(&self) -> String {
        format!("{:?}", self.rig.bridge.compaction.lock().await.phase)
    }

    /// Plays the reader of the old process, once that has been retired.
    async fn old_process_dies(&self) {
        until("the old process is retired", async || {
            self.rig.bridge.swapping.load(Ordering::SeqCst)
        })
        .await;
        let died = SessionEvent::Died(CcError::ProcessDied { exit_status: None });
        self.rig.events.send(died).await.unwrap();
    }

    async fn new_session_runs(&self) {
        until("the new session runs", async || {
            self.phase().await == "Normal" && !self.rig.bridge.is_holding_messages()
        })
        .await;
    }

    async fn is_gone(&self) {
        until("the bridge is torn down", async || {
            !self.rig.is_registered().await
        })
        .await;
    }

    fn starts(&self) -> usize {
        self.host.asked.lock().unwrap().len()
    }

    async fn stored_session(&self) -> Option<String> {
        let conn = self.rig.bridge.db.lock().await;
        conversation::get_conversation(&conn, self.rig.bridge.conversation_id).cc_session_id
    }

    /// The session that is recorded as having the facts.
    async fn informed_session(&self) -> Option<String> {
        let conn = self.rig.bridge.db.lock().await;
        conversation::get_facts_record(&conn, self.rig.bridge.conversation_id).0
    }
}

async fn until(what: &str, done: impl AsyncFn() -> bool) {
    for _ in 0..1000 {
        if done().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("never happened: {what}");
}

#[tokio::test]
async fn a_new_session_gets_the_facts_and_then_the_held_messages_in_order() {
    let mut h = handoff(Start::Works).await;
    let bridge = h.rig.bridge.clone();
    bridge.set_last_set_model_for_test(Some("opus")).await;
    *bridge.last_lint_snapshot.lock().unwrap() = Some(vec![]);
    bridge
        .insert_pending_permission_for_test("req-1", "Bash", serde_json::json!({}), None)
        .await;
    bridge.send_message("before the call").await.unwrap();
    h.agent_calls().await;
    bridge.send_message("one").await.unwrap();
    assert_eq!(h.rig.sent(), [["before the call"]]);
    assert_eq!(h.phase().await, "PendingTurnCompletion { hints: None }");

    let (open, gate) = oneshot::channel();
    *h.host.gate.lock().unwrap() = Some(gate);
    h.rig.turn_ends().await;
    assert_eq!(h.phase().await, "HandingOff");
    assert!(!bridge.is_cc_idle());
    h.old_process_dies().await;
    until("the start is asked for", async || h.starts() == 1).await;

    // Nobody waits for the replacement.
    bridge.send_message("two").await.unwrap();
    bridge.interrupt().await.unwrap();
    assert!(!bridge.can_start_compaction().await);
    assert!(!bridge.compaction_phase_is_normal().await);
    assert!(!bridge.is_cc_idle());
    assert_eq!(h.stored_session().await, None);
    assert!(bridge.session.try_lock().is_err());
    let attaching = tokio::time::timeout(Duration::from_secs(5), bridge.resolve_cc_state());
    assert_eq!(attaching.await.unwrap(), CcState::Compacting);

    open.send(()).unwrap();
    h.new_session_runs().await;
    let sent = texts(&mut h.new);
    assert_eq!(sent.len(), 1, "one message, so one result: {sent:?}");
    assert!(sent[0][0].starts_with("<brenn-context-facts>"));
    assert!(sent[0][0].contains("This is a new Claude session"));
    assert!(sent[0][0].contains("Garage door fixed"));
    assert_eq!(sent[0][1..], ["one", "two"]);
    assert!(h.rig.sent().is_empty());
    assert_eq!(
        *h.host.asked.lock().unwrap(),
        [(None, Some("opus".to_string()))]
    );
    assert_eq!(
        bridge.last_set_model_for_test().await.as_deref(),
        Some("opus")
    );
    assert!(bridge.last_lint_snapshot.lock().unwrap().is_none());
    assert!(bridge.pending_permission_snapshots().await.is_empty());
    assert!(!bridge.is_cc_idle());
    {
        let conn = bridge.db.lock().await;
        conversation::set_cc_session_id(&conn, bridge.conversation_id, "new", false);
    }
    let chat = drain_broadcast(&mut h.rig.chat);
    assert!(chat.iter().any(|message| matches!(
        message,
        WsServerMessage::Status {
            state: CcState::Compacting
        }
    )));

    h.rig.turn_ends().await;
    assert!(bridge.is_cc_idle());
    assert_eq!(h.informed_session().await.as_deref(), Some("new"));
    h.rig.assert_alerts(0).await;
}

#[tokio::test]
async fn with_nothing_held_the_new_session_is_idle_and_due_the_facts() {
    let mut h = handoff(Start::Works).await;
    h.agent_calls().await;
    h.rig.turn_ends().await;
    h.old_process_dies().await;
    h.new_session_runs().await;
    until("CC is idle", async || h.rig.bridge.is_cc_idle()).await;
    assert!(texts(&mut h.new).is_empty());
    until("the stores are open", async || {
        !h.rig.bridge.are_stores_closed()
    })
    .await;
    h.rig.bridge.send_message("later").await.unwrap();
    let sent = texts(&mut h.new);
    assert!(sent[0][0].starts_with("<brenn-context-facts>"));
    assert_eq!(sent[0][1], "later");
}

#[tokio::test]
async fn a_due_drain_waits_for_the_new_session_and_for_held_messages() {
    for held in [false, true] {
        let mut h = handoff(Start::Works).await;
        h.agent_calls().await;
        if held {
            h.rig.bridge.send_message("held").await.unwrap();
        }
        h.rig.bridge.drain_on_idle.store(true, Ordering::SeqCst);
        h.rig.turn_ends().await;
        assert!(h.rig.is_registered().await);
        h.old_process_dies().await;
        if held {
            h.new_session_runs().await;
            assert_eq!(texts(&mut h.new).len(), 1);
            assert!(h.rig.is_registered().await);
            h.rig.turn_ends().await;
        }
        h.is_gone().await;
        assert_eq!(h.starts(), 1);
        h.rig.assert_alerts(0).await;
    }
}

#[tokio::test]
async fn a_condemned_bridge_is_retired_once_the_new_session_is_idle() {
    for superseded in [false, true] {
        let h = handoff(Start::Works).await;
        h.agent_calls().await;
        if superseded {
            h.rig.bridge.mark_superseded();
        } else {
            h.rig.bridge.mark_reload_stale();
        }
        h.rig.turn_ends().await;
        assert!(h.rig.is_registered().await);
        h.old_process_dies().await;
        h.is_gone().await;
        assert_eq!(h.starts(), 1);
        h.rig.assert_alerts(0).await;
    }
}

/// The event loop never waits for the session lock on behalf of the old
/// process, or it could not report that process's death.
#[tokio::test]
async fn a_turn_the_old_process_still_runs_does_not_hold_up_the_handoff() {
    let mut h = handoff(Start::Works).await;
    let bridge = h.rig.bridge.clone();
    h.agent_calls().await;
    bridge.send_message("held").await.unwrap();
    h.rig.turn_ends().await;
    until("the old process is retired", async || {
        bridge.swapping.load(Ordering::SeqCst)
    })
    .await;
    assert!(bridge.session.try_lock().is_err());
    let permission = |tool: &str| ApprovalRequest {
        request_id: format!("req-{tool}"),
        kind: ApprovalKind::Permission {
            tool_name: tool.to_string(),
            tool_use_id: format!("use-{tool}"),
            input: serde_json::json!({"command": "ls"}),
            agent_id: None,
        },
        response_tx: oneshot::channel().0,
    };
    for request in [
        permission("Bash"),
        permission("Read"),
        pre_tool_use_req("Bash"),
        pre_tool_use_req(MCP_REQUEST_COMPACTION_TOOL),
        post_tool_use_req("Bash", serde_json::json!({})),
    ] {
        h.rig.event(SessionEvent::ApprovalRequired(request)).await;
    }
    assert_eq!(bridge.pending_permission_snapshots().await.len(), 1);
    h.rig.turn_ends().await;
    assert_eq!(h.phase().await, "HandingOff");

    h.old_process_dies().await;
    h.new_session_runs().await;
    assert!(bridge.pending_permission_snapshots().await.is_empty());
    assert_eq!(texts(&mut h.new).len(), 1);
    h.rig.assert_alerts(0).await;
}

#[tokio::test]
async fn a_profile_change_sends_the_facts_only_to_a_session_without_them() {
    for informed in [false, true] {
        let mut h = handoff_with(
            Start::Works,
            TestBridgeConfig {
                cc_profiles: Some(goal_for("test", &["spare", "main"])),
                ..Default::default()
            },
        )
        .await;
        let bridge = h.rig.bridge.clone();
        bridge.set_cc_profile_for_test(Some("main"));
        h.host.resumes.store(true, Ordering::SeqCst);
        if informed {
            let conn = bridge.db.lock().await;
            conversation::mark_facts_in_session(&conn, bridge.conversation_id, "brenn");
        }
        h.rig.turn_ends().await;
        h.old_process_dies().await;
        until("the profile has changed", async || {
            h.starts() == 1 && !bridge.swapping.load(Ordering::SeqCst)
        })
        .await;
        bridge.send_message("later").await.unwrap();
        let sent = texts(&mut h.new);
        if informed {
            assert_eq!(sent, [["later"]]);
        } else {
            assert!(sent[0][0].starts_with("<brenn-context-facts>"));
            assert!(!sent[0][0].contains("This is a new Claude session"));
            assert_eq!(sent[0][1], "later");
            // The first message of this process, though not of the bridge.
            assert_eq!(h.informed_session().await, None);
            h.rig.turn_ends().await;
            assert_eq!(h.informed_session().await.as_deref(), Some("old"));
        }
    }
}

/// The event loop writes a message from a store after CC counts as idle.
#[tokio::test]
async fn a_profile_change_waits_until_the_stores_are_open() {
    let mut h = handoff_with(
        Start::Works,
        TestBridgeConfig {
            cc_profiles: Some(goal_for("test", &["spare", "main"])),
            ..Default::default()
        },
    )
    .await;
    let bridge = h.rig.bridge.clone();
    bridge.set_cc_profile_for_test(Some("spare"));
    h.host.resumes.store(true, Ordering::SeqCst);
    h.rig.after_a_hold().await;
    h.rig.publish("from the bus").await;

    let delivering = bridge.bus_delivery.lock().await;
    let end = serde_json::json!({"is_error": false, "num_turns": 1});
    let end = SessionEvent::TurnCompleted(serde_json::from_value(end).unwrap());
    h.rig.events.send(end).await.unwrap();
    until("the look has begun", async || {
        bridge.is_cc_idle() && bridge.card_delivery.try_lock().is_err()
    })
    .await;
    bridge.set_cc_profile_for_test(Some("main"));
    bridge.reconsider_profile();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!bridge.swapping.load(Ordering::SeqCst));
    drop(delivering);
    until("the message is written", async || !bridge.is_cc_idle()).await;
    let sent = h.rig.sent();
    assert!(sent[0][0].contains("from the bus"), "{sent:?}");

    h.rig.turn_ends().await;
    h.old_process_dies().await;
    until("the profile has changed", async || h.starts() == 1).await;
    h.rig.assert_alerts(1).await;
}

#[tokio::test]
async fn a_due_profile_change_happens_with_the_handoff() {
    let h = handoff_with(
        Start::Works,
        TestBridgeConfig {
            cc_profiles: Some(goal_for("test", &["spare", "main"])),
            ..Default::default()
        },
    )
    .await;
    h.rig.bridge.set_cc_profile_for_test(Some("main"));
    h.agent_calls().await;
    h.rig.turn_ends().await;
    h.old_process_dies().await;
    until("CC is idle", async || h.rig.bridge.is_cc_idle()).await;
    assert_eq!(
        *h.host.asked.lock().unwrap(),
        [(Some("spare".to_string()), None)]
    );
    assert_eq!(h.rig.bridge.cc_profile_name().as_deref(), Some("spare"));
}

#[tokio::test]
async fn stored_messages_reach_the_new_session_once() {
    let mut h = handoff(Start::Works).await;
    h.agent_calls().await;
    h.rig.answered_card("card").await;
    h.rig.bridge.deliver_pending_results().await;
    h.rig.ingress("Morning briefing").await;
    drain_pending_events(&h.rig.bridge).await;
    h.rig.turn_ends().await;
    h.old_process_dies().await;
    h.new_session_runs().await;
    let mut sent = Vec::new();
    for expected in 1..=2 {
        for _ in 0..200 {
            sent.extend(texts(&mut h.new));
            if sent.len() == expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(sent.len(), expected, "{sent:?}");
        h.rig.turn_ends().await;
    }
    h.rig.bridge.deliver_pending_results().await;
    drain_pending_events(&h.rig.bridge).await;
    sent.extend(texts(&mut h.new));
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert!(
        sent[0][0].contains("request_id card"),
        "listed in the facts"
    );
    assert_eq!(sent[0][1], "{\"ok\":1}");
    assert!(sent[1][0].contains("Morning briefing"));
    assert!(h.rig.sent().is_empty());
}

/// The last tab closes during the replacement, with something in every store.
#[tokio::test]
async fn a_new_session_answers_everything_that_waited_before_a_due_stop() {
    let mut h = handoff(Start::Works).await;
    h.agent_calls().await;
    h.rig.bridge.send_message("first typed").await.unwrap();
    h.rig.turn_ends().await;
    h.rig.bridge.send_message("second typed").await.unwrap();
    h.rig.fill_every_store().await;
    h.rig.ask_every_store().await;
    h.rig.bridge.drain_on_idle.store(true, Ordering::SeqCst);
    h.old_process_dies().await;
    h.rig
        .assert_one_by_one(
            &mut h.new,
            &[
                &["<brenn-context-facts>", "first typed", "second typed"],
                &["ok"],
                &["Morning briefing", "repo advanced", "from the bus"],
            ],
        )
        .await;
    h.rig.turn_ends().await;
    assert!(!h.rig.is_registered().await);
    assert!(h.rig.lost_messages().await.is_none());
}

/// A task finishes during the first turn, and CC does not run the turn about it.
#[tokio::test]
async fn a_bus_message_does_not_wait_for_a_turn_that_never_comes() {
    let mut h = handoff(Start::Works).await;
    h.agent_calls().await;
    h.rig.bridge.send_message("held").await.unwrap();
    h.rig.turn_ends().await;
    h.old_process_dies().await;
    h.rig.assert_one_by_one(&mut h.new, &[&["held"]]).await;
    h.rig.publish("first on the bus").await;
    let bridge = h.rig.bridge.clone();
    bridge.follow_up_turn_due.store(true, Ordering::SeqCst);
    h.rig.turn_ends().await;
    h.rig
        .assert_one_by_one(&mut h.new, &[&["first on the bus"]])
        .await;
    h.rig.publish("second on the bus").await;
    h.rig.turn_ends().await;
    h.rig
        .assert_one_by_one(&mut h.new, &[&["second on the bus"]])
        .await;
}

#[tokio::test]
async fn the_call_is_refused_while_the_facts_cannot_carry_the_conversation() {
    let h = handoff(Start::Works).await;
    h.rig.bridge.set_background_tasks_for_test(&["bash-7"]);
    assert!(h.refusal().await.unwrap().contains("bash-7"));
    h.rig.bridge.set_background_tasks_for_test(&[]);
    for (list, expected) in [
        ("", "in the middle of"),
        ("<<<<<<< HEAD\nnonsense\n", "file line 2"),
    ] {
        h.write_facts(list);
        let refusal = h.refusal().await.unwrap();
        assert!(refusal.contains(expected), "{refusal}");
    }
    assert!(!h.rig.bridge.is_holding_messages());
}

#[tokio::test]
async fn the_call_is_refused_once_a_reload_has_moved_the_list() {
    let app = |target_chars, store| {
        single_app_table("test", |app| {
            app.singleton = true;
            app.context_handoff = Some(ContextHandoff {
                target_chars,
                ..ContextHandoff::with_defaults(store)
            });
        })
    };
    let h = handoff(Start::Works).await;
    let reload = |table: brenn_lib::config::AppTable| h.rig.bridge.apps.store(table.load());
    reload(app(10, FactsStore::Brenn));
    assert_eq!(h.refusal().await, None, "only the target changed");
    let file = FactsStore::AgentFile {
        host_root: "/srv/ws-alice".into(),
        relative: "context.facts".into(),
        agent_path: "/ws-alice/context.facts".into(),
        read_only: false,
    };
    for table in [app(25000, file), single_app_table("test", |_| {})] {
        reload(table);
        let refusal = h.refusal().await.unwrap();
        assert!(refusal.contains("has changed"), "{refusal}");
    }
}

#[tokio::test]
async fn the_call_is_allowed_as_the_answer_to_brenns_prompt_and_not_twice() {
    let h = handoff(Start::Works).await;
    h.rig.bridge.compaction.lock().await.phase = CompactionPhase::PersistingState;
    h.agent_calls().await;
    assert!(h.refusal().await.unwrap().contains("in progress"));
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum End {
    Interrupted,
    Failed,
    Command,
    TaskRunning,
    TaskFinished,
    ListMoved,
}

#[tokio::test]
async fn a_handoff_is_called_off_when_the_turn_leaves_something_behind() {
    for end in [
        End::Interrupted,
        End::Failed,
        End::Command,
        End::TaskRunning,
        End::TaskFinished,
        End::ListMoved,
    ] {
        let mut h = handoff(Start::Works).await;
        let bridge = h.rig.bridge.clone();
        if end == End::Command {
            bridge.send_message("/context").await.unwrap();
            h.rig.sent();
        }
        h.agent_calls().await;
        bridge.send_message("held").await.unwrap();
        match end {
            End::Interrupted => bridge.interrupt_sent.store(true, Ordering::SeqCst),
            End::TaskRunning => bridge.set_background_tasks_for_test(&["bash-7"]),
            End::TaskFinished => bridge.follow_up_turn_due.store(true, Ordering::SeqCst),
            End::ListMoved => bridge.apps.store(single_app_table("test", |_| {}).load()),
            End::Failed | End::Command => {}
        }
        // Above the hard threshold.
        set_context_usage(&bridge, 96);
        if end == End::Failed {
            h.rig
                .result(serde_json::json!({
                    "is_error": true, "num_turns": 1, "api_error": "rate_limit",
                }))
                .await;
        } else {
            h.rig.turn_ends().await;
        }
        assert_eq!(h.starts(), 0, "{end:?}");
        assert_eq!(h.phase().await, "Normal", "{end:?}");
        assert!(!bridge.is_holding_messages(), "{end:?}");
        assert!(!bridge.is_cc_idle(), "{end:?}");
        assert_eq!(h.stored_session().await.as_deref(), Some("old"));
        let sent = h.rig.sent();
        assert_eq!(sent.len(), 1, "{end:?}: {sent:?}");
        assert_eq!(sent[0][0], "held", "{end:?}");
        if matches!(end, End::Interrupted | End::Failed) {
            assert_eq!(sent[0].len(), 1, "{end:?}: {sent:?}");
            // Not even above the hard threshold, until a turn has succeeded.
            h.rig
                .result(serde_json::json!({"is_error": true, "num_turns": 1}))
                .await;
            assert!(h.rig.sent().is_empty(), "{end:?}");
            assert!(bridge.is_cc_idle(), "{end:?}");
            // A command of CC's own is not a turn that succeeded.
            h.rig.compact_command_ends().await;
            assert!(h.rig.sent().is_empty(), "{end:?}");
            if end == End::Interrupted {
                h.rig.turn_ends().await;
            } else {
                // CC has compacted, and the context has filled up again since.
                let boundary = SessionEvent::CompactBoundary { metadata: None };
                h.rig.event(boundary).await;
                set_context_usage(&bridge, 96);
                h.rig
                    .result(serde_json::json!({"is_error": true, "num_turns": 1}))
                    .await;
            }
            let prompt = h.rig.sent().concat().concat();
            assert!(prompt.contains("critically full"), "{end:?}: {prompt}");
        } else {
            assert_eq!(sent[0].len(), 2, "{end:?}: {sent:?}");
            assert!(sent[0][1].contains("was not started"), "{end:?}");
        }
    }
}

#[tokio::test]
async fn facts_released_to_the_old_session_are_not_confirmed() {
    for end in [End::Interrupted, End::Command] {
        let mut h = handoff(Start::Works).await;
        let bridge = h.rig.bridge.clone();
        if end == End::Command {
            bridge.send_message("/context").await.unwrap();
            h.rig.sent();
        }
        let boundary = SessionEvent::CompactBoundary { metadata: None };
        h.rig.event(boundary).await;
        h.agent_calls().await;
        bridge.send_message("held").await.unwrap();
        if end == End::Interrupted {
            bridge.interrupt_sent.store(true, Ordering::SeqCst);
        }
        h.rig.turn_ends().await;
        let sent = h.rig.sent();
        assert!(
            sent[0][0].starts_with("<brenn-context-facts>"),
            "{end:?}: {sent:?}"
        );
        assert_eq!(sent[0][1], "held", "{end:?}");
        for _ in 0..2 {
            h.rig.turn_ends().await;
            assert_eq!(h.informed_session().await, None, "{end:?}");
        }
        bridge.send_message("later").await.unwrap();
        assert_eq!(h.rig.sent(), [["later"]], "{end:?}");
    }
}

#[tokio::test]
async fn a_handoff_called_off_with_nothing_held_settles_the_turn() {
    for end in [End::Interrupted, End::Failed, End::TaskRunning] {
        let mut h = handoff(Start::Works).await;
        let bridge = h.rig.bridge.clone();
        h.agent_calls().await;
        bridge.drain_on_idle.store(true, Ordering::SeqCst);
        match end {
            End::Interrupted => bridge.interrupt_sent.store(true, Ordering::SeqCst),
            End::TaskRunning => bridge.set_background_tasks_for_test(&["bash-7"]),
            _ => {}
        }
        h.rig
            .result(serde_json::json!({"is_error": end == End::Failed, "num_turns": 1}))
            .await;
        assert_eq!(h.starts(), 0, "{end:?}");
        assert!(!bridge.is_holding_messages(), "{end:?}");
        let sent = h.rig.sent();
        if end == End::TaskRunning {
            assert!(sent[0][0].contains("was not started"), "{sent:?}");
            assert!(!bridge.is_cc_idle());
            assert!(h.rig.is_registered().await);
        } else {
            assert!(sent.is_empty(), "{end:?}: {sent:?}");
            assert!(!h.rig.is_registered().await, "{end:?}: the drain was due");
        }
    }
}

#[tokio::test]
async fn a_command_that_began_the_turn_does_not_stand_in_the_way() {
    let h = handoff(Start::Works).await;
    h.rig.turn_ends().await;
    h.rig.bridge.send_message("/review").await.unwrap();
    h.agent_calls().await;
    h.rig.turn_ends().await;
    assert_eq!(h.phase().await, "HandingOff");

    // The same for one that was held.
    let h = handoff(Start::Works).await;
    h.rig.context_full().await;
    h.rig.bridge.send_message("/review").await.unwrap();
    h.rig.compaction_succeeds().await;
    h.agent_calls().await;
    h.rig.turn_ends().await;
    assert_eq!(h.phase().await, "HandingOff");
}

/// A model chosen while the new process starts, by a sender that must not wait
/// for that.
#[tokio::test]
async fn a_model_chosen_during_the_replacement_is_set_before_the_held_messages() {
    let mut h = handoff(Start::Works).await;
    let bridge = h.rig.bridge.clone();
    bridge.set_last_set_model_for_test(Some("opus")).await;
    h.agent_calls().await;
    let (open, gate) = oneshot::channel();
    *h.host.gate.lock().unwrap() = Some(gate);
    h.rig.turn_ends().await;
    h.old_process_dies().await;
    until("the start is asked for", async || h.starts() == 1).await;
    tokio::time::timeout(Duration::from_secs(5), bridge.set_model("sonnet"))
        .await
        .expect("waited for the replacement")
        .unwrap();
    bridge.send_message("held").await.unwrap();
    open.send(()).unwrap();
    h.new_session_runs().await;
    let first = h.new.try_recv().unwrap().msg;
    assert!(format!("{first:?}").contains("sonnet"), "{first:?}");
    assert_eq!(texts(&mut h.new)[0][1], "held");
    assert_eq!(
        bridge.last_set_model_for_test().await.as_deref(),
        Some("sonnet")
    );
}

/// A profile change leaves the model to be asserted again, and an unattended
/// conversation may hand off before anybody does.
#[tokio::test]
async fn a_model_that_was_not_asserted_again_is_still_the_conversations() {
    let h = handoff(Start::Works).await;
    let bridge = h.rig.bridge.clone();
    bridge.set_last_set_model_for_test(Some("opus")).await;
    bridge.model.lock().await.asserted = false;
    h.agent_calls().await;
    h.rig.turn_ends().await;
    h.old_process_dies().await;
    h.new_session_runs().await;
    assert_eq!(
        *h.host.asked.lock().unwrap(),
        [(None, Some("opus".to_string()))]
    );
}

#[tokio::test]
async fn a_subagent_cannot_request_a_new_session() {
    let h = handoff(Start::Works).await;
    let subagent = brenn_ws_types::SubagentRef {
        parent_tool_use_id: "use-agent".to_string(),
        agent_id: None,
        subagent_type: None,
        description: None,
    };
    h.rig.bridge.pending_tool_uses.lock().await.insert(
        "use1".to_string(),
        PendingToolUse {
            tool_name: MCP_REQUEST_COMPACTION_TOOL.to_string(),
            tool_input: serde_json::json!({}),
            subagent: Some(subagent),
        },
    );
    assert!(h.refusal().await.unwrap().contains("Only the main agent"));
    assert!(!h.rig.bridge.is_holding_messages());
}

#[tokio::test]
async fn a_new_session_that_takes_no_message_reports_the_held_ones() {
    let (session, new) = CcSession::recording_for_test();
    drop(new);
    let mut h = handoff(Start::Works).await;
    *h.host.outcome.lock().unwrap() = Some(Some(session));
    h.agent_calls().await;
    h.rig.bridge.send_message("one").await.unwrap();
    h.rig.bridge.send_message("two").await.unwrap();
    h.rig.turn_ends().await;
    h.old_process_dies().await;
    until("the new process is installed", async || {
        h.starts() == 1 && !h.rig.bridge.swapping.load(Ordering::SeqCst)
    })
    .await;
    // Taken once the release is over.
    drop(h.rig.bridge.session.lock().await);
    assert!(h.rig.bridge.is_holding_messages());
    let died = SessionEvent::Died(CcError::ProcessDied { exit_status: None });
    h.rig.events.send(died).await.unwrap();
    h.is_gone().await;
    assert!(h.rig.lost_messages().await.unwrap().contains("2 waiting"));
    assert!(texts(&mut h.rig.sent).is_empty());
}

#[tokio::test]
async fn a_list_in_the_agents_repo_carries_a_handoff() {
    let repo = tempfile::tempdir().unwrap();
    let list = repo.path().join("context.facts");
    let store = FactsStore::AgentFile {
        host_root: repo.path().to_path_buf(),
        relative: "context.facts".into(),
        agent_path: "/ws-alice/context.facts".into(),
        read_only: false,
    };
    let mut h = handoff_with(
        Start::Works,
        TestBridgeConfig {
            apps: Some(single_app_table("test", |app| {
                app.singleton = true;
                app.context_handoff = Some(ContextHandoff::with_defaults(store.clone()));
            })),
            ..Default::default()
        },
    )
    .await;
    let refusal = h.refusal().await.unwrap();
    assert!(refusal.contains("/ws-alice/context.facts"), "{refusal}");
    assert!(
        refusal.contains("the file does not exist, and the first edit creates it."),
        "{refusal}"
    );

    let secret = repo.path().join("secret");
    std::fs::write(
        &secret,
        "// facts v1. Next ID: 2\n1 20261222 Not for the agent\n",
    )
    .unwrap();
    std::os::unix::fs::symlink(&secret, &list).unwrap();
    let refusal = h.refusal().await.unwrap();
    assert!(!refusal.contains("Not for the agent"), "{refusal}");
    std::fs::remove_file(&list).unwrap();

    std::fs::write(
        &list,
        "// facts v1. Next ID: 2\n1 20261222 The boiler is due\n",
    )
    .unwrap();
    h.agent_calls().await;
    h.rig.bridge.send_message("held").await.unwrap();
    // The new session is given the list as it is when it starts.
    std::fs::write(
        &list,
        "// facts v1. Next ID: 2\n1 20261222 The boiler is fixed\n",
    )
    .unwrap();
    h.rig.turn_ends().await;
    h.old_process_dies().await;
    h.new_session_runs().await;
    let sent = texts(&mut h.new);
    assert!(sent[0][0].contains("The boiler is fixed"), "{sent:?}");
    assert!(sent[0][0].contains("/ws-alice/context.facts"), "{sent:?}");
    assert_eq!(sent[0][1], "held");
    h.rig.assert_alerts(0).await;
}

#[tokio::test]
async fn an_unusable_list_in_the_agents_repo_is_alerted_with_its_path() {
    let repo = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink("/etc/hostname", repo.path().join("context.facts")).unwrap();
    let (dispatcher, captured, _drainer) = brenn_obs::alerting::make_capturing_alerter();
    let store = FactsStore::AgentFile {
        host_root: repo.path().to_path_buf(),
        relative: "context.facts".into(),
        agent_path: "/ws-alice/context.facts".into(),
        read_only: false,
    };
    let (bridge, _events, _chat, _bridges) =
        crate::active_bridge::test_support::test_bridge_with_config(
            TestBridgeConfig {
                apps: Some(single_app_table("test", |app| {
                    app.singleton = true;
                    app.context_handoff = Some(ContextHandoff::with_defaults(store.clone()));
                })),
                ..Default::default()
            },
            dispatcher.clone(),
        )
        .await;
    let mut sent = bridge.install_recording_session_for_test().await;
    bridge.set_facts_due(brenn_render::context_facts::FactsRecipient::NewSession);
    bridge.send_message("hello").await.unwrap();
    assert_eq!(texts(&mut sent)[0][1], "hello");
    dispatcher.flush().await;
    let captured = captured.lock().unwrap();
    assert_eq!(captured.len(), 1, "{captured:?}");
    let path = repo.path().join("context.facts");
    assert!(captured[0].1.contains(&path.display().to_string()));
}

#[tokio::test]
async fn a_requesting_turn_that_does_not_fit_is_compacted_instead() {
    let mut h = handoff(Start::Works).await;
    h.agent_calls().await;
    h.rig.bridge.send_message("held").await.unwrap();
    h.rig.context_full().await;
    assert_eq!(h.rig.sent(), [["/compact"]]);
    h.rig.compaction_succeeds().await;
    let sent = h.rig.sent();
    assert_eq!(sent.len(), 1);
    assert!(sent[0][0].starts_with("<brenn-context-facts>"));
    assert_eq!(sent[0][1], "held");
    assert_eq!(h.starts(), 0);
}

#[tokio::test]
async fn a_failed_start_is_one_alert_and_the_next_start_is_a_new_session() {
    for start in [Start::Fails, Start::Panics] {
        for drain in [false, true] {
            let h = handoff(start).await;
            h.agent_calls().await;
            h.rig.bridge.send_message("held").await.unwrap();
            h.rig.bridge.drain_on_idle.store(drain, Ordering::SeqCst);
            h.rig.turn_ends().await;
            h.old_process_dies().await;
            h.is_gone().await;
            assert_eq!(h.stored_session().await, None, "{start:?} {drain}");
            assert!(h.rig.lost_messages().await.is_some(), "{start:?} {drain}");
            h.rig.assert_alerts(1).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_death_that_is_never_acknowledged_keeps_the_old_session() {
    let h = handoff(Start::Works).await;
    h.agent_calls().await;
    h.rig.bridge.send_message("held").await.unwrap();
    h.rig.turn_ends().await;
    for _ in 0..1000 {
        if !h.rig.is_registered().await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!h.rig.is_registered().await);
    assert_eq!(h.starts(), 0);
    assert_eq!(h.stored_session().await.as_deref(), Some("old"));
    assert!(h.rig.lost_messages().await.is_some());
    h.rig.assert_alerts(1).await;
}

#[tokio::test]
async fn an_old_process_that_died_first_is_an_ordinary_death() {
    let h = handoff(Start::Works).await;
    h.agent_calls().await;
    h.rig.bridge.send_message("held").await.unwrap();
    h.rig
        .bridge
        .session
        .lock()
        .await
        .as_ref()
        .unwrap()
        .mark_dead_for_test();
    h.rig.turn_ends().await;
    let died = SessionEvent::Died(CcError::ProcessDied { exit_status: None });
    h.rig.events.send(died).await.unwrap();
    h.is_gone().await;
    assert_eq!(h.starts(), 0);
    assert_eq!(h.stored_session().await.as_deref(), Some("old"));
    assert!(h.rig.lost_messages().await.is_some());
    h.rig.assert_alerts(1).await;
}

/// Kills the process as a takeover does, in a task that has reached the session
/// lock, which the caller or the handoff holds.
async fn kill_waits(bridge: &Arc<ActiveBridge>) -> tokio::task::JoinHandle<()> {
    let bridge = bridge.clone();
    let kill = tokio::spawn(async move { bridge.kill_session(&bridge.active_bridges).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!kill.is_finished());
    kill
}

#[tokio::test]
async fn a_takeover_before_the_replacement_keeps_the_old_session_and_is_no_crash() {
    let h = handoff(Start::Works).await;
    h.agent_calls().await;
    h.rig.bridge.send_message("held").await.unwrap();
    let guard = h.rig.bridge.session.lock().await;
    let kill = kill_waits(&h.rig.bridge).await;
    h.rig.turn_ends().await;
    assert_eq!(h.phase().await, "HandingOff");
    drop(guard);
    kill.await.unwrap();
    h.rig.process_dies().await;
    assert_eq!(h.starts(), 0);
    assert_eq!(h.stored_session().await.as_deref(), Some("old"));
    assert!(h.rig.lost_messages().await.is_some());
    h.rig.assert_alerts(0).await;
}

#[tokio::test]
async fn a_takeover_during_the_replacement_hides_only_the_death_it_causes() {
    for start in [Start::Works, Start::Fails] {
        let works = matches!(start, Start::Works);
        let h = handoff(start).await;
        h.agent_calls().await;
        h.rig.turn_ends().await;
        until("the old process is retired", async || {
            h.rig.bridge.swapping.load(Ordering::SeqCst)
        })
        .await;
        let kill = kill_waits(&h.rig.bridge).await;
        let epoch = || *h.rig.bridge.event_loop_epoch.borrow();
        let before = epoch();
        h.old_process_dies().await;
        kill.await.unwrap();
        if works {
            h.rig.process_dies().await;
        }
        // The old process's death, the next one, and the teardown.
        until("the event loop has ended", async || epoch() == before + 3).await;
        assert_eq!(h.starts(), 1);
        assert_eq!(h.stored_session().await, None);
        h.rig.assert_alerts(u32::from(!works)).await;
    }
}

#[tokio::test]
async fn no_process_is_started_and_nothing_alerted_during_a_server_shutdown() {
    // Before the old process is retired, and after.
    for early in [true, false] {
        let h = handoff(Start::Works).await;
        let shutdown = || {
            h.rig
                .bridge
                .server_shutting_down
                .store(true, Ordering::SeqCst)
        };
        h.agent_calls().await;
        if early {
            shutdown();
            h.rig.turn_ends().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(h.stored_session().await.as_deref(), Some("old"));
        } else {
            h.rig.turn_ends().await;
            until("the old process is retired", async || {
                h.rig.bridge.swapping.load(Ordering::SeqCst)
            })
            .await;
            shutdown();
            h.old_process_dies().await;
            until("the replacement is given up", async || {
                !h.rig.bridge.swapping.load(Ordering::SeqCst)
            })
            .await;
            assert_eq!(h.stored_session().await, None);
        }
        assert_eq!(h.starts(), 0, "{early}");
        h.rig.assert_alerts(0).await;
    }
}

#[tokio::test]
async fn each_new_session_gets_the_chat_of_all_before_it_and_held_messages_once() {
    let mut h = handoff(Start::Works).await;
    let bridge = h.rig.bridge.clone();
    type_message(&bridge, "did the garage reply").await;
    assistant_says(&bridge, "They can come on Tuesday.").await;
    h.agent_calls().await;
    type_message(&bridge, "then take Tuesday").await;
    type_message(&bridge, "and tell Bob").await;
    assistant_says(&bridge, "Handing over.").await;
    h.rig.turn_ends().await;
    h.old_process_dies().await;
    h.new_session_runs().await;
    let sent = texts(&mut h.new);
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0][1..], ["then take Tuesday", "and tell Bob"]);
    let block = &sent[0][0];
    assert!(block.contains("User: did the garage reply"), "{block}");
    assert!(block.contains("They can come on Tuesday."), "{block}");
    assert!(block.contains("Handing over."), "{block}");
    assert!(!block.contains("then take Tuesday"), "{block}");
    assert!(!block.contains("and tell Bob"), "{block}");

    let (session, mut newest) = CcSession::recording_for_test();
    *h.host.outcome.lock().unwrap() = Some(Some(session));
    assistant_says(&bridge, "Bob knows.").await;
    h.agent_calls().await;
    h.rig.turn_ends().await;
    h.old_process_dies().await;
    h.new_session_runs().await;
    type_message(&bridge, "thanks").await;
    let sent = texts(&mut newest);
    let mut rest = sent[0][0].as_str();
    for turn in [
        "User: did the garage reply",
        "User: then take Tuesday",
        "User: and tell Bob",
        "Handing over.",
        "Bob knows.",
    ] {
        let Some((_, after)) = rest.split_once(turn) else {
            panic!("{turn} is missing or out of order in {}", sent[0][0]);
        };
        rest = after;
    }
    assert!(!rest.contains("thanks"), "{rest}");
}

#[tokio::test]
async fn a_held_command_goes_first_and_is_history_for_the_next_message() {
    let mut h = handoff(Start::Works).await;
    h.agent_calls().await;
    type_message(&h.rig.bridge, "/context").await;
    type_message(&h.rig.bridge, "held").await;
    h.rig.turn_ends().await;
    h.old_process_dies().await;
    let first = tokio::time::timeout(Duration::from_secs(5), h.new.recv());
    let first = format!("{:?}", first.await.unwrap().unwrap().msg);
    assert!(first.contains("/context"), "{first}");
    assert!(!first.contains("brenn-context-facts"), "{first}");
    h.rig.compact_command_ends().await;
    let sent = texts(&mut h.new);
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0][1], "held");
    assert!(sent[0][0].contains("User: /context"), "{sent:?}");
    assert!(!sent[0][0].contains("User: held"), "{sent:?}");
}

#[tokio::test]
async fn messages_lost_after_the_old_session_was_given_up_are_in_the_history() {
    let h = handoff(Start::Fails).await;
    h.agent_calls().await;
    type_message(&h.rig.bridge, "one").await;
    type_message(&h.rig.bridge, "two").await;
    h.rig.turn_ends().await;
    h.old_process_dies().await;
    h.is_gone().await;
    assert!(h.rig.lost_messages().await.is_some());

    let (bridge, _events, _chat, mut sent) = next_bridge(&h.rig.bridge).await;
    type_message(&bridge, "hello?").await;
    let sent = texts(&mut sent);
    let (_, chat) = sent[0][0].split_once("User: one").expect("the first");
    assert!(chat.contains("User: two"), "{chat}");
    assert!(!chat.contains("You:"), "{chat}");
    assert_eq!(sent[0][1], "hello?");
}

#[tokio::test]
async fn messages_lost_with_the_old_session_stored_are_passed_on_by_a_later_handoff() {
    let h = handoff(Start::Works).await;
    h.agent_calls().await;
    type_message(&h.rig.bridge, "lost").await;
    let died = SessionEvent::Died(CcError::ProcessDied { exit_status: None });
    h.rig.events.send(died).await.unwrap();
    h.is_gone().await;
    assert_eq!(h.stored_session().await.as_deref(), Some("old"));

    let (bridge, _events, _chat, mut sent) = next_bridge(&h.rig.bridge).await;
    type_message(&bridge, "hello?").await;
    let resumed = texts(&mut sent);
    assert!(!resumed[0][0].contains("chat-history"), "{resumed:?}");
    bridge.set_facts_due(brenn_render::context_facts::FactsRecipient::NewSession);
    type_message(&bridge, "later").await;
    let new = texts(&mut sent);
    assert!(new[0][0].contains("User: lost"), "{new:?}");
}
