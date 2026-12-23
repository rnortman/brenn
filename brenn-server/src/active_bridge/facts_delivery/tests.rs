use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use brenn_cc::protocol::CcOutgoing;
use brenn_cc::protocol::outgoing::UserContentBlock;
use brenn_cc::session::{OutgoingEnvelope, SessionEvent, SessionInfo};
use brenn_obs::alerting::{AlertDispatcher, CountingAlerter, RateLimiter, noop_alert_dispatcher};
use brenn_ws_types::{PermissionModeValue, SystemMessageCategory, WsServerMessage};
use tokio::sync::{broadcast, mpsc};

use super::*;
use crate::active_bridge::test_fixtures::{TestBridgeConfig, single_app_table};
use crate::active_bridge::test_support::{
    await_fence, drain_broadcast, event_fence, install_failing_session, install_recording_session,
    set_context_usage, test_bridge_with_config,
};
use crate::context_facts::apply_kept;

struct Rig {
    bridge: Arc<ActiveBridge>,
    events: mpsc::Sender<SessionEvent>,
    chat: broadcast::Receiver<WsServerMessage>,
    sent: mpsc::Receiver<OutgoingEnvelope>,
}

impl Rig {
    async fn event(&self, event: SessionEvent) {
        let fence = event_fence(&self.bridge);
        self.events.send(event).await.unwrap();
        await_fence(fence).await;
    }

    async fn initialized(&self, session_id: &str) {
        self.event(SessionEvent::Initialized(SessionInfo {
            session_id: session_id.to_string(),
            tools: vec![],
            model: "claude-sonnet-4-6".to_string(),
            cwd: "/ws".to_string(),
            claude_code_version: Some("2.1.123".to_string()),
            mcp_servers: vec![],
            permission_mode: Some(PermissionModeValue::Auto),
        }))
        .await;
    }

    async fn result(&self) {
        let result = serde_json::from_value(serde_json::json!({})).unwrap();
        self.event(SessionEvent::TurnCompleted(result)).await;
    }

    /// The text blocks of the only message sent since the last call.
    fn sent(&mut self) -> Vec<String> {
        let CcOutgoing::User { message } = self.sent.try_recv().expect("a message").msg else {
            panic!("expected a user message");
        };
        assert!(self.sent.try_recv().is_err(), "more than one message");
        message
            .content
            .into_iter()
            .map(|block| match block {
                UserContentBlock::Text { text } => text,
                other => panic!("expected text, got {other:?}"),
            })
            .collect()
    }

    /// Sends a message and returns whether the facts were ahead of it.
    async fn message_carries_facts(&mut self) -> bool {
        self.bridge.send_message("hello").await.unwrap();
        let blocks = self.sent();
        assert_eq!(blocks.last().unwrap(), "hello");
        blocks.len() == 2 && blocks[0].starts_with("<brenn-context-facts>")
    }

    fn cards(&mut self) -> usize {
        drain_broadcast(&mut self.chat)
            .iter()
            .filter(|message| {
                matches!(
                    message,
                    WsServerMessage::SystemMessageBroadcast {
                        category: SystemMessageCategory::ContextFacts,
                        ..
                    }
                )
            })
            .count()
    }

    fn due(&self) -> Option<FactsRecipient> {
        self.bridge.facts_delivery().due
    }

    async fn informed_session(&self) -> Option<String> {
        let conn = self.bridge.db.lock().await;
        conversation::get_facts_session_id(&conn, self.bridge.conversation_id)
    }
}

/// A bridge with one fact in `dir`, whose agent hands off if `handoff`.
async fn rig_with(dir: &Path, handoff: bool, alerts: AlertDispatcher) -> Rig {
    let apps = single_app_table("test", |app| {
        app.singleton = true;
        app.context_handoff = handoff.then_some(ContextHandoff {
            target_tokens: 8000,
            store: FactsStore::Brenn,
        });
    });
    let cfg = TestBridgeConfig {
        apps: Some(apps),
        context_facts_dir: dir.to_path_buf(),
        ..Default::default()
    };
    let (bridge, events, chat, _registry) = test_bridge_with_config(cfg, alerts).await;
    let kept = kept_file(dir, bridge.conversation_id);
    apply_kept(&kept, "+ Garage door fixed", "2026-12-22".parse().unwrap()).unwrap();
    let sent = install_recording_session(&bridge).await;
    Rig {
        bridge,
        events,
        chat,
        sent,
    }
}

async fn rig(dir: &Path) -> Rig {
    rig_with(dir, true, noop_alert_dispatcher().0).await
}

#[tokio::test]
async fn a_process_start_needs_the_facts_unless_its_session_has_them() {
    let db = crate::test_support::init_db_memory();
    let conn = db.lock().await;
    let user = brenn_db::auth::user::create_user(&conn, "alice", "$argon2id$fake");
    let id = conversation::create_conversation(&conn, user, "test", false);
    let handoff = ContextHandoff {
        target_tokens: 8000,
        store: FactsStore::Brenn,
    };
    let due = |resume| due_at_start(Some(&handoff), &conn, id, resume);

    assert_eq!(due(None), Some(FactsRecipient::NewSession));
    assert_eq!(due(Some("s1")), Some(FactsRecipient::SessionWithHistory));
    conversation::set_cc_session_id(&conn, id, "s1");
    conversation::mark_facts_in_session(&conn, id);
    assert_eq!(due(Some("s1")), None);
    assert_eq!(due(Some("s2")), Some(FactsRecipient::SessionWithHistory));
    assert_eq!(due_at_start(None, &conn, id, None), None);
}

#[tokio::test]
async fn every_sender_puts_the_facts_ahead_of_its_message_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig(dir.path()).await;
    let bridge = rig.bridge.clone();
    {
        let conn = bridge.db.lock().await;
        let id = bridge.conversation_id;
        brenn_db::insert_pending_tool_request(&conn, "open", id, "Propose", "{}", None, None);
        brenn_db::insert_pending_tool_request(&conn, "done", id, "Propose", "{}", None, None);
        brenn_db::resolve_pending_tool_request(&conn, "done", "completed", Some("{\"ok\":1}"));
    }
    for sender in ["typed", "cc-only", "system", "card"] {
        bridge.set_facts_due(FactsRecipient::NewSession);
        match sender {
            "typed" => bridge.send_message("hello").await.unwrap(),
            "cc-only" => bridge.send_cc_only_system_text("hello").await.unwrap(),
            "system" => {
                let mut render = brenn_render::system_message::render_compaction_failed();
                render.text = "hello".to_string();
                bridge.send_system_message(render, None).await.unwrap();
            }
            _ => bridge.deliver_pending_results().await,
        }
        let blocks = rig.sent();
        assert_eq!(blocks.len(), 2, "{sender}");
        assert!(blocks[0].contains("Garage door fixed"), "{sender}");
        let (open, answered) = blocks[0]
            .split_once("Cards the user has answered")
            .expect("the answer is not delivered before the last sender");
        assert!(open.contains("request_id open"), "{sender}");
        assert!(answered.contains("request_id done"), "{sender}");
        assert_eq!(rig.cards(), 1, "{sender}");
        assert!(!rig.message_carries_facts().await, "{sender}");
    }
}

#[tokio::test]
async fn a_command_leaves_the_facts_for_the_next_message() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig(dir.path()).await;
    rig.bridge.set_facts_due(FactsRecipient::NewSession);
    rig.bridge.send_message(" /clear").await.unwrap();
    assert_eq!(rig.sent(), [" /clear"]);
    assert!(rig.message_carries_facts().await);
}

#[tokio::test]
async fn a_failed_send_leaves_the_facts_due() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig(dir.path()).await;
    rig.bridge.set_facts_due(FactsRecipient::NewSession);
    install_failing_session(&rig.bridge).await;
    rig.bridge.send_message("hello").await.unwrap_err();
    assert_eq!(rig.due(), Some(FactsRecipient::NewSession));
    assert_eq!(rig.cards(), 0);
    rig.result().await;
    assert_eq!(rig.informed_session().await, None);
}

#[tokio::test]
async fn a_session_has_the_facts_once_the_turn_that_took_them_ends() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig(dir.path()).await;
    rig.initialized("s1").await;
    assert_eq!(rig.due(), None, "there was no other session before");
    rig.result().await;
    assert_eq!(rig.informed_session().await, None, "nothing was sent");

    rig.bridge.set_facts_due(FactsRecipient::NewSession);
    assert!(rig.message_carries_facts().await);
    assert_eq!(rig.informed_session().await, None, "a kill now loses them");
    rig.result().await;
    assert_eq!(rig.informed_session().await.as_deref(), Some("s1"));
    rig.initialized("s1").await;
    assert_eq!(rig.due(), None);
}

#[tokio::test]
async fn another_session_id_makes_the_facts_due() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig(dir.path()).await;
    rig.initialized("s1").await;
    rig.initialized("s2").await;
    assert_eq!(rig.due(), Some(FactsRecipient::NewSession));
    assert!(rig.message_carries_facts().await);
}

#[tokio::test]
async fn a_compaction_makes_the_facts_due_and_drops_the_old_fill() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig(dir.path()).await;
    rig.initialized("s1").await;
    rig.bridge.set_facts_due(FactsRecipient::NewSession);
    assert!(rig.message_carries_facts().await);
    set_context_usage(&rig.bridge, 90);

    // Inside the turn that took the facts up, whose end must not count.
    rig.event(SessionEvent::CompactBoundary { metadata: None })
        .await;
    assert!(rig.bridge.context_usage.lock().unwrap().is_none());
    rig.result().await;
    assert_eq!(rig.informed_session().await, None);
    assert_eq!(rig.due(), Some(FactsRecipient::SessionWithHistory));
    assert!(rig.message_carries_facts().await);
    rig.result().await;
    assert_eq!(rig.informed_session().await, None, "not the first message");
}

/// What was given to the process before the message with the facts.
#[derive(Clone, Copy, Debug)]
enum Before {
    RunningTurn,
    FinishedTurn,
    Command,
}

/// CC may read a message after other turns, so the end of a turn shows nothing
/// about any message but the first.
#[tokio::test]
async fn facts_with_a_later_message_are_due_again_at_the_next_start() {
    for before in [Before::RunningTurn, Before::FinishedTurn, Before::Command] {
        let dir = tempfile::tempdir().unwrap();
        let mut rig = rig(dir.path()).await;
        rig.initialized("s1").await;
        match before {
            Before::RunningTurn => assert!(!rig.message_carries_facts().await),
            Before::FinishedTurn => {
                assert!(!rig.message_carries_facts().await);
                rig.result().await;
            }
            Before::Command => {
                rig.bridge.send_message("/context").await.unwrap();
                rig.sent();
            }
        }
        rig.bridge.set_facts_due(FactsRecipient::SessionWithHistory);
        assert!(rig.message_carries_facts().await, "{before:?}");
        for _ in 0..2 {
            rig.result().await;
            assert_eq!(rig.informed_session().await, None, "{before:?}");
        }
        assert!(!rig.message_carries_facts().await, "{before:?}");

        let bridge = &rig.bridge;
        let conn = bridge.db.lock().await;
        let handoff = bridge.context_handoff.as_ref();
        assert_eq!(
            due_at_start(handoff, &conn, bridge.conversation_id, Some("s1")),
            Some(FactsRecipient::SessionWithHistory),
            "{before:?}"
        );
    }
}

#[tokio::test]
async fn without_the_block_nothing_is_due_but_a_compaction_is_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig_with(dir.path(), false, noop_alert_dispatcher().0).await;
    rig.initialized("s1").await;
    {
        let conn = rig.bridge.db.lock().await;
        conversation::mark_facts_in_session(&conn, rig.bridge.conversation_id);
    }
    set_context_usage(&rig.bridge, 10);
    rig.event(SessionEvent::CompactBoundary { metadata: None })
        .await;
    rig.initialized("s2").await;
    assert_eq!(rig.informed_session().await, None);
    assert!(rig.bridge.context_usage.lock().unwrap().is_some());
    assert_eq!(rig.due(), None);
    assert!(!rig.message_carries_facts().await);
}

/// The agent is told that the path is in the log.
#[tokio::test]
#[tracing_test::traced_test]
async fn a_prompt_with_an_unusable_list_logs_its_path() {
    let dir = tempfile::tempdir().unwrap();
    let rig = rig(dir.path()).await;
    let kept = kept_file(dir.path(), rig.bridge.conversation_id);
    rig.bridge.facts_to_update().await.unwrap();
    assert!(!logs_contain("cannot be used"));
    std::fs::write(&kept, "nonsense\n").unwrap();
    rig.bridge.facts_to_update().await.unwrap();
    assert!(logs_contain(&format!(
        "cannot be used: {}: it is malformed",
        kept.display()
    )));
}

#[tokio::test]
async fn an_unusable_list_is_sent_as_such_and_raises_an_alert() {
    let dir = tempfile::tempdir().unwrap();
    let count = Arc::new(AtomicU32::new(0));
    let (alerts, _drainer) =
        AlertDispatcher::new(CountingAlerter(count.clone()), RateLimiter::new(100, 60));
    let mut rig = rig_with(dir.path(), true, alerts).await;
    let kept = kept_file(dir.path(), rig.bridge.conversation_id);
    std::fs::write(kept, "<<<<<<< HEAD\n").unwrap();
    rig.bridge.set_facts_due(FactsRecipient::NewSession);
    rig.bridge.send_message("hello").await.unwrap();
    let block = rig.sent().remove(0);
    assert!(block.contains("The list is malformed."), "{block}");
    assert!(block.contains("<<<<<<< HEAD"), "{block}");
    for _ in 0..200 {
        if count.load(Ordering::SeqCst) > 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(count.load(Ordering::SeqCst), 1);
}
