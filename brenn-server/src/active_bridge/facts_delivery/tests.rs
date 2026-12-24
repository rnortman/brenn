use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use brenn_cc::protocol::CcOutgoing;
use brenn_cc::protocol::outgoing::UserContentBlock;
use brenn_cc::session::{OutgoingEnvelope, SessionEvent, SessionInfo};
use brenn_lib::messaging::MessageEnvelope;
use brenn_messaging::testutils::fixture_envelope;
use brenn_obs::alerting::{AlertDispatcher, CountingAlerter, RateLimiter, noop_alert_dispatcher};
use brenn_render::system_message::render_messages_received;
use brenn_ws_types::{PermissionModeValue, SystemMessageCategory, WsServerMessage};
use tokio::sync::{broadcast, mpsc};

use super::*;
use crate::active_bridge::test_fixtures::{TestBridgeConfig, single_app_table, swap_single_app};
use crate::active_bridge::test_support::{
    assistant_says, await_fence, drain_broadcast, event_fence, install_failing_session,
    install_recording_session, next_bridge, set_context_usage, test_bridge_with_config,
    type_message, typed_turn,
};
use crate::active_bridge::user_send::accept_user_send;
use crate::context_facts::{edit_list, kept_file};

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

    /// The block ahead of `text`, which is typed now.
    async fn block_ahead_of(&mut self, text: &str) -> String {
        type_message(&self.bridge, text).await;
        let blocks = self.sent();
        assert_eq!(blocks.len(), 2, "{blocks:?}");
        assert_eq!(blocks[1], text);
        blocks[0].clone()
    }

    async fn type_alone(&mut self, text: &str) {
        type_message(&self.bridge, text).await;
        assert_eq!(self.sent(), [text]);
    }

    async fn next(&self) -> Rig {
        let (bridge, events, chat, sent) = next_bridge(&self.bridge).await;
        Rig {
            bridge,
            events,
            chat,
            sent,
        }
    }

    async fn clears(&self) -> usize {
        let conn = self.bridge.db.lock().await;
        conversation::get_messages(&conn, self.bridge.conversation_id)
            .iter()
            .filter(|row| row.msg_type == conversation::SESSION_CLEARED)
            .count()
    }

    fn due(&self) -> Option<FactsRecipient> {
        self.bridge.facts_delivery().due
    }

    async fn informed_session(&self) -> Option<String> {
        let conn = self.bridge.db.lock().await;
        conversation::get_facts_record(&conn, self.bridge.conversation_id).0
    }
}

/// A bridge with one fact in `dir`, whose agent hands off if `handoff`.
async fn rig_with(dir: &Path, handoff: bool, alerts: AlertDispatcher) -> Rig {
    let handoff = handoff.then_some(ContextHandoff::with_defaults(FactsStore::Brenn));
    rig_of(dir, handoff, alerts).await
}

async fn rig_of(dir: &Path, handoff: Option<ContextHandoff>, alerts: AlertDispatcher) -> Rig {
    let apps = single_app_table("test", |app| {
        app.singleton = true;
        app.context_handoff = handoff;
    });
    let cfg = TestBridgeConfig {
        apps: Some(apps),
        context_facts_dir: dir.to_path_buf(),
        ..Default::default()
    };
    let (bridge, events, chat, _registry) = test_bridge_with_config(cfg, alerts).await;
    let kept = bridge.list_place(&FactsStore::Brenn);
    edit_list(&kept, "+ Garage door fixed", "2026-12-22".parse().unwrap()).unwrap();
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
    let handoff = ContextHandoff::with_defaults(FactsStore::Brenn);
    let due = |resume| due_at_start(Some(&handoff), &conn, id, resume);

    assert_eq!(due(None), Some(FactsRecipient::NewSession));
    assert_eq!(due(Some("s1")), Some(FactsRecipient::SessionWithHistory));
    conversation::set_cc_session_id(&conn, id, "s1", false);
    conversation::mark_facts_in_session(&conn, id, "brenn");
    assert_eq!(due(Some("s1")), None);
    assert_eq!(due(Some("s2")), Some(FactsRecipient::SessionWithHistory));
    assert_eq!(due_at_start(None, &conn, id, None), None);
    conn.execute("UPDATE conversations SET facts_list = NULL", [])
        .unwrap();
    assert_eq!(
        due(Some("s1")),
        Some(FactsRecipient::SessionWithHistory),
        "the row is older than the record of the list"
    );
    conversation::set_cc_session_id(&conn, id, "s3", true);
    assert_eq!(due(Some("s3")), Some(FactsRecipient::NewSession));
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
        conversation::mark_facts_in_session(&conn, rig.bridge.conversation_id, "brenn");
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

const CHAT: &str = "<brenn-chat-history>";

#[tokio::test]
#[tracing_test::traced_test]
async fn a_new_session_gets_the_chat_after_the_facts_and_the_card_names_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig(dir.path()).await;
    rig.type_alone("did the garage reply").await;
    assistant_says(&rig.bridge, "They did.").await;
    // More rows than are read at once, without any text.
    for _ in 0..250 {
        let conn = rig.bridge.db.lock().await;
        crate::active_bridge::bridge_io::persist_incoming_message_sync(
            &conn,
            rig.bridge.conversation_id,
            "result",
            None,
            None,
            &serde_json::json!({}),
        );
    }
    rig.bridge.set_facts_due(FactsRecipient::NewSession);
    let block = rig.block_ahead_of("ok tuesday").await;
    let (facts, chat) = block.split_once(CHAT).expect("a history");
    assert!(facts.contains("Garage door fixed"), "{facts}");
    assert!(facts.contains("except for the end of the chat"), "{facts}");
    let (_, chat) = chat.split_once("User: did the garage reply").unwrap();
    assert!(chat.contains("You: They did."), "{chat}");
    assert!(!chat.contains("ok tuesday"), "{chat}");
    assert!(logs_contain("turns=2 since="));
    assert!(logs_contain("not_given=1"));

    let card = {
        let conn = rig.bridge.db.lock().await;
        conversation::get_messages(&conn, rig.bridge.conversation_id)
            .into_iter()
            .map(|row| row.payload)
            .find(|payload| payload.contains("The last 2 turns of the chat"))
            .expect("the card")
    };
    assert!(card.contains("Garage door fixed"), "{card}");
    assert!(!card.contains("They did."), "{card}");
}

#[tokio::test]
async fn the_chat_names_who_typed_if_the_agent_is_told_so_live() {
    for prefix_username in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut rig = rig(dir.path()).await;
        swap_single_app(&rig.bridge.apps, "test", |app| {
            app.prefix_username = prefix_username;
        });
        rig.type_alone("earlier").await;
        rig.bridge.set_facts_due(FactsRecipient::NewSession);
        let block = rig.block_ahead_of("hello").await;
        assert_eq!(
            block.contains("User (testuser): earlier"),
            prefix_username,
            "{block}"
        );
        assert_eq!(block.contains("User: earlier"), !prefix_username, "{block}");
    }
}

#[tokio::test]
async fn the_first_message_of_a_conversation_is_not_its_history() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig(dir.path()).await;
    rig.bridge.set_facts_due(FactsRecipient::NewSession);
    let block = rig.block_ahead_of("hello").await;
    assert!(!block.contains(CHAT), "{block}");
    assert!(block.contains("the earlier ones; the user sees"), "{block}");
}

#[tokio::test]
async fn no_chat_goes_to_a_session_with_history_or_if_it_is_switched_off() {
    for (chars, recipient) in [
        (25000, FactsRecipient::SessionWithHistory),
        (0, FactsRecipient::NewSession),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let handoff = ContextHandoff {
            chat_history_chars: chars,
            ..ContextHandoff::with_defaults(FactsStore::Brenn)
        };
        let mut rig = rig_of(dir.path(), Some(handoff), noop_alert_dispatcher().0).await;
        rig.type_alone("earlier").await;
        rig.bridge.set_facts_due(recipient);
        let block = rig.block_ahead_of("hello").await;
        assert!(block.ends_with("</brenn-context-facts>"), "{block}");
        assert!(!block.contains("end of the chat"), "{block}");
    }
}

#[tokio::test]
async fn a_new_session_gets_as_much_chat_as_the_setting_says() {
    // A turn is its text after a head of 23 characters, `YYYY-MM-DD HH:MM User: `,
    // and there are 2 between turns.
    let (older, newer) = ("o".repeat(27), "n".repeat(27));
    let both = 50 + 2 + 50;
    for (chars, has_older) in [(both, true), (both - 1, false)] {
        let dir = tempfile::tempdir().unwrap();
        let handoff = ContextHandoff {
            chat_history_chars: chars,
            ..ContextHandoff::with_defaults(FactsStore::Brenn)
        };
        let mut rig = rig_of(dir.path(), Some(handoff), noop_alert_dispatcher().0).await;
        rig.type_alone(&older).await;
        rig.type_alone(&newer).await;
        rig.bridge.set_facts_due(FactsRecipient::NewSession);
        let block = rig.block_ahead_of("hello").await;
        assert!(
            block.contains(&format!("User: {newer}")),
            "{chars}: {block}"
        );
        assert_eq!(
            block.contains(&format!("User: {older}")),
            has_older,
            "{chars}: {block}"
        );
    }
}

#[tokio::test]
async fn a_message_not_yet_sent_is_not_history_and_one_that_failed_is() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig(dir.path()).await;
    let bridge = rig.bridge.clone();
    let (_, pending) = bridge
        .persist_user_message_with_attachments("pending", 1, None, None, None, |_| vec![])
        .await;
    rig.type_alone("earlier").await;
    bridge.set_facts_due(FactsRecipient::NewSession);
    let block = rig.block_ahead_of("overtakes").await;
    assert!(block.contains("User: earlier"), "{block}");
    assert!(!block.contains("pending"), "{block}");
    let msg = brenn_cc::protocol::user_message("pending");
    bridge.send_chat_message(msg, pending).await.unwrap();
    assert_eq!(rig.sent(), ["pending"]);

    install_failing_session(&bridge).await;
    assert!(
        accept_user_send(&bridge, typed_turn("failed"))
            .await
            .is_some()
    );
    rig.sent = install_recording_session(&bridge).await;
    bridge.set_facts_due(FactsRecipient::NewSession);
    let block = rig.block_ahead_of("later").await;
    for text in ["earlier", "overtakes", "pending", "failed"] {
        assert!(block.contains(&format!("User: {text}")), "{text}: {block}");
    }
    assert!(!block.contains("later"), "{block}");
}

#[tokio::test]
async fn nothing_from_before_a_clear_is_passed_on() {
    for torn_down in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut rig = rig(dir.path()).await;
        rig.initialized("s1").await;
        rig.type_alone("old talk").await;
        rig.type_alone("/clear").await;
        rig.initialized("s2").await;
        assert_eq!(rig.clears().await, 1);
        if torn_down {
            rig = rig.next().await;
        }
        let block = rig.block_ahead_of("new talk").await;
        assert!(block.contains("This is a new Claude session"), "{block}");
        assert!(!block.contains(CHAT), "{block}");
        rig.initialized("s2").await;
        assert_eq!(rig.clears().await, 1, "one clear, one row");

        rig.bridge.set_facts_due(FactsRecipient::NewSession);
        let block = rig.block_ahead_of("later").await;
        assert!(block.contains("User: new talk"), "{block}");
        assert!(!block.contains("old talk"), "{block}");
    }
}

/// Without `context_handoff` too, for the time it is switched on.
#[tokio::test]
#[tracing_test::traced_test]
async fn a_clear_is_recorded_without_the_block() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig_with(dir.path(), false, noop_alert_dispatcher().0).await;
    rig.initialized("s1").await;
    rig.type_alone("/clear").await;
    rig.initialized("s2").await;
    assert_eq!(rig.clears().await, 1);
    assert!(logs_contain("old_session_id=s1 session_id=s2 cleared=true"));
    let conn = rig.bridge.db.lock().await;
    let id = rig.bridge.conversation_id;
    assert!(!conversation::is_session_unbriefed(&conn, id));
}

#[tokio::test]
#[tracing_test::traced_test]
async fn a_session_that_was_not_resumed_gets_the_chat() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig(dir.path()).await;
    rig.initialized("s1").await;
    rig.type_alone("earlier").await;
    rig.initialized("s2").await;
    assert_eq!(rig.clears().await, 0);
    assert!(logs_contain("cleared=false"));
    let block = rig.block_ahead_of("later").await;
    assert!(block.contains("User: earlier"), "{block}");
}

#[tokio::test]
async fn a_session_given_only_a_command_is_still_new_on_the_next_bridge() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig(dir.path()).await;
    rig.type_alone("earlier").await;
    rig.bridge.set_facts_due(FactsRecipient::NewSession);
    rig.type_alone("/context").await;
    rig.initialized("s1").await;

    let mut rig = rig.next().await;
    let block = rig.block_ahead_of("later").await;
    assert!(block.contains("This is a new Claude session"), "{block}");
    assert!(block.contains("User: earlier"), "{block}");
    rig.initialized("s1").await;

    let mut rig = rig.next().await;
    let block = rig.block_ahead_of("last").await;
    assert!(!block.contains("new Claude session"), "{block}");
    assert!(!block.contains(CHAT), "{block}");
}

/// The turn of the command can report the session while the next message is
/// being composed.
#[tokio::test]
async fn a_session_is_new_until_the_block_is_written() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig(dir.path()).await;
    rig.type_alone("earlier").await;
    rig.bridge.set_facts_due(FactsRecipient::NewSession);
    rig.type_alone("/context").await;
    let block = rig.bridge.compose_due_facts().await.expect("a block");
    rig.initialized("s1").await;
    drop(block);

    let mut rig = rig.next().await;
    let block = rig.block_ahead_of("later").await;
    assert!(block.contains("This is a new Claude session"), "{block}");
    assert!(block.contains("User: earlier"), "{block}");
}

#[tokio::test]
async fn a_block_for_a_session_with_history_does_not_brief_one_that_replaced_it() {
    let dir = tempfile::tempdir().unwrap();
    let rig = rig(dir.path()).await;
    rig.bridge.set_facts_due(FactsRecipient::SessionWithHistory);
    let block = rig.bridge.compose_due_facts().await.expect("a block");
    rig.bridge.set_facts_due(FactsRecipient::NewSession);
    let _card = block.written(true);
    assert_eq!(rig.due(), Some(FactsRecipient::NewSession));
    rig.initialized("s1").await;
    rig.result().await;
    assert_eq!(rig.informed_session().await, None);
}

#[tokio::test]
async fn a_command_to_an_earlier_process_does_not_count_as_a_clear() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig(dir.path()).await;
    rig.initialized("s1").await;
    rig.type_alone("earlier").await;
    rig.type_alone("/context").await;
    rig.bridge.restart_facts_delivery(None);
    rig.sent = install_recording_session(&rig.bridge).await;
    rig.initialized("s2").await;
    assert_eq!(rig.clears().await, 0);
    let block = rig.block_ahead_of("later").await;
    assert!(block.contains("User: earlier"), "{block}");
}

/// The operator moves the list while no process runs.
#[tokio::test]
async fn a_resumed_session_is_given_a_list_that_has_moved_once() {
    let repo = tempfile::tempdir().unwrap();
    let in_repo = |name: &str| FactsStore::AgentFile {
        host_root: repo.path().to_path_buf(),
        relative: name.into(),
        agent_path: Path::new("/ws-alice").join(name),
        read_only: false,
    };
    let read_only = |name: &str| {
        let mut store = in_repo(name);
        if let FactsStore::AgentFile { read_only, .. } = &mut store {
            *read_only = true;
        }
        store
    };
    let other_repo = tempfile::tempdir().unwrap();
    let same_path_elsewhere = FactsStore::AgentFile {
        host_root: other_repo.path().to_path_buf(),
        relative: "a.facts".into(),
        agent_path: "/ws-alice/a.facts".into(),
        read_only: false,
    };
    let kept = || FactsStore::Brenn;
    for (from, to, expected) in [
        (
            in_repo("a.facts"),
            in_repo("new/{conversation}.facts"),
            Some("/ws-alice/new/1.facts"),
        ),
        (kept(), in_repo("a.facts"), Some("/ws-alice/a.facts")),
        (
            in_repo("a.facts"),
            same_path_elsewhere,
            Some("/ws-alice/a.facts"),
        ),
        (in_repo("a.facts"), kept(), Some("Garage door fixed")),
        (kept(), kept(), None),
        (in_repo("a.facts"), read_only("a.facts"), None),
        (
            in_repo("{conversation}.facts"),
            in_repo("{conversation}.facts"),
            None,
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let handoff = Some(ContextHandoff::with_defaults(from.clone()));
        let mut rig = rig_of(dir.path(), handoff, noop_alert_dispatcher().0).await;
        assert_eq!(rig.bridge.conversation_id, 1);
        rig.initialized("s1").await;
        rig.bridge.set_facts_due(FactsRecipient::NewSession);
        assert!(rig.message_carries_facts().await);
        rig.result().await;

        swap_single_app(&rig.bridge.apps, "test", |app| {
            app.context_handoff = Some(ContextHandoff::with_defaults(to.clone()));
        });
        let mut rig = rig.next().await;
        rig.initialized("s1").await;
        match expected {
            None => assert!(!rig.message_carries_facts().await, "{from:?} {to:?}"),
            Some(place) => {
                let block = rig.block_ahead_of("hello").await;
                assert!(block.contains(place), "{block}");
                assert!(block.contains("replace any earlier copy"), "{block}");
                rig.result().await;
                let mut rig = rig.next().await;
                rig.initialized("s1").await;
                assert!(!rig.message_carries_facts().await, "{from:?} {to:?}");
            }
        }
    }
}

async fn deliver_from_bus(bridge: &ActiveBridge, message: &MessageEnvelope) -> Result<(), String> {
    let card = render_messages_received(std::slice::from_ref(message)).unwrap();
    let delivery = bridge.begin_store_delivery().await.expect("open stores");
    delivery.send(card).await
}

#[tokio::test]
async fn a_bus_message_is_history_only_once_it_is_given() {
    let dir = tempfile::tempdir().unwrap();
    let mut rig = rig(dir.path()).await;
    let bridge = rig.bridge.clone();
    let message = MessageEnvelope {
        sender: "alice".into(),
        ..fixture_envelope("brenn:household", "dinner", "dinner at seven".into())
    };
    let turn = "Bus (brenn:household, from alice): dinner at seven";
    rig.type_alone("earlier").await;

    install_failing_session(&bridge).await;
    deliver_from_bus(&bridge, &message).await.unwrap_err();
    rig.sent = install_recording_session(&bridge).await;
    bridge.set_facts_due(FactsRecipient::NewSession);
    let block = rig.block_ahead_of("hello").await;
    assert!(block.contains("User: earlier"), "{block}");
    assert!(!block.contains(turn), "{block}");

    bridge.set_facts_due(FactsRecipient::NewSession);
    deliver_from_bus(&bridge, &message).await.unwrap();
    let blocks = rig.sent();
    assert_eq!(blocks.len(), 2, "{blocks:?}");
    assert!(blocks[0].contains("User: hello"), "{}", blocks[0]);
    assert!(!blocks[0].contains(turn), "{}", blocks[0]);

    bridge.set_facts_due(FactsRecipient::NewSession);
    let block = rig.block_ahead_of("later").await;
    assert_eq!(block.matches(turn).count(), 1, "{block}");
}
