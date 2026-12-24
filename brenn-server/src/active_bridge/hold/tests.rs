use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use brenn_cc::error::CcError;
use brenn_cc::protocol::outgoing::UserContentBlock;
use brenn_cc::session::{OutgoingEnvelope, SessionEvent};
use brenn_lib::config::{ContextHandoff, FactsStore};
use brenn_obs::alerting::make_counting_alerter;
use brenn_render::context_facts::FactsRecipient;
use brenn_ws_types::{CcState, SystemMessageCategory};
use tokio::sync::{broadcast, mpsc};

use brenn_ws_types::WsServerMessage;

use super::*;
use crate::active_bridge::cc_event_loop::tests::{drain_messenger, seed_pending_push};
use crate::active_bridge::cc_event_loop::{cc_event_loop, drain_pending_events};
use crate::active_bridge::compaction::set_idle_and_drain;
use crate::active_bridge::test_fixtures::{TestBridgeConfig, single_app_table};
use crate::active_bridge::test_support::{
    await_fence, drain_broadcast, event_fence, install_failing_session, install_recording_session,
    set_context_usage, thresholds, type_message,
};
use crate::active_bridge::{ActiveBridges, CompactionPhase, deliver_conversation_backlog};
use crate::messaging_router::{DeliveryBinding, WakeRouterImpl};

pub(in crate::active_bridge) struct Rig {
    pub(in crate::active_bridge) bridge: Arc<ActiveBridge>,
    pub(in crate::active_bridge) registry: ActiveBridges,
    pub(in crate::active_bridge) events: mpsc::Sender<SessionEvent>,
    pub(in crate::active_bridge) chat: broadcast::Receiver<WsServerMessage>,
    /// What the process is given that was running from the start.
    pub(in crate::active_bridge) sent: mpsc::Receiver<OutgoingEnvelope>,
    alerts: Arc<AtomicU32>,
    pub(in crate::active_bridge) facts_dir: Arc<tempfile::TempDir>,
}

/// The text blocks of each user message in `sent`.
pub(in crate::active_bridge) fn texts(
    sent: &mut mpsc::Receiver<OutgoingEnvelope>,
) -> Vec<Vec<String>> {
    let mut messages = Vec::new();
    while let Ok(envelope) = sent.try_recv() {
        let CcOutgoing::User { message } = envelope.msg else {
            panic!("expected a user message, got {:?}", envelope.msg);
        };
        messages.push(
            message
                .content
                .into_iter()
                .map(|block| match block {
                    UserContentBlock::Text { text } => text,
                    other => panic!("expected text, got {other:?}"),
                })
                .collect(),
        );
    }
    messages
}

async fn release(bridge: &ActiveBridge) -> Result<bool, String> {
    let session = bridge.session.lock().await;
    bridge.release_held_messages(session, false).await
}

pub(in crate::active_bridge) async fn set_impetus_pool(bridge: &ActiveBridge, remaining: u32) {
    let conn = bridge.db.lock().await;
    brenn_messaging_store::db::reset_send_budget(&conn, bridge.conversation_id, remaining);
}

/// A running bridge with compaction thresholds and a bus, whose agent hands off
/// if `handoff`.
async fn rig(handoff: bool) -> Rig {
    rig_with(handoff, TestBridgeConfig::default()).await
}

/// [`rig`], with what replaces the CC process, and the agent and its thresholds
/// if there are any, taken from `config`.
pub(in crate::active_bridge) async fn rig_with(handoff: bool, mut config: TestBridgeConfig) -> Rig {
    let apps = config.apps.take().unwrap_or_else(|| {
        single_app_table("test", |app| {
            app.singleton = true;
            app.context_handoff =
                handoff.then_some(ContextHandoff::with_defaults(FactsStore::Brenn));
        })
    });
    let db = crate::test_support::init_db_memory();
    let (user, conversation) = {
        let conn = db.lock().await;
        let user = brenn_db::auth::user::create_user(&conn, "alice", "$argon2id$fake");
        let id = brenn_db::conversation::create_conversation(&conn, user, "test", false);
        (user, id)
    };
    let messenger = drain_messenger(&db, "test", "alice", None).await;
    let shared = TestBridgeConfig {
        apps: Some(apps),
        messenger: Some(messenger),
        active_bridges: Some(ActiveBridges::new()),
        ..config
    };
    let facts_dir = Arc::new(tempfile::tempdir().unwrap());
    rig_in(db, user, conversation, facts_dir, shared).await
}

/// The running bridge of `conversation`. `config` has the agent, the bus and the
/// registry.
async fn rig_in(
    db: brenn_db::Db,
    user: i64,
    conversation: i64,
    facts_dir: Arc<tempfile::TempDir>,
    mut config: TestBridgeConfig,
) -> Rig {
    let registry = config.active_bridges.clone().expect("a registry");
    let (broadcast_tx, chat) = broadcast::channel(64);
    let (alert_dispatcher, alerts, _drainer) = make_counting_alerter();
    let (events, event_rx) = mpsc::channel(64);
    let bridge = ActiveBridge::inject_for_test_full(
        user,
        conversation,
        "test",
        db,
        broadcast_tx,
        alert_dispatcher.clone(),
        TestBridgeConfig {
            compaction_config: Some(config.compaction_config.take().unwrap_or_else(thresholds)),
            context_facts_dir: facts_dir.path().to_path_buf(),
            cc_event_tx: Some(events.clone()),
            ..config
        },
    );
    registry.insert(conversation, bridge.clone()).await;
    set_impetus_pool(&bridge, 100).await;
    let sent = install_recording_session(&bridge).await;
    let started = event_fence(&bridge);
    tokio::spawn(cc_event_loop(event_rx, bridge.clone(), alert_dispatcher));
    await_fence(started).await;
    Rig {
        bridge,
        registry,
        events,
        chat,
        sent,
        alerts,
        facts_dir,
    }
}

impl Rig {
    /// The running bridge of another conversation of the same agent and user.
    pub(in crate::active_bridge) async fn another(&self, config: TestBridgeConfig) -> Rig {
        let db = self.bridge.db.clone();
        let user = self.bridge.user_id;
        let conversation = {
            let conn = db.lock().await;
            brenn_db::conversation::create_conversation(&conn, user, "test", false)
        };
        let shared = TestBridgeConfig {
            apps: Some(self.bridge.apps.clone()),
            messenger: self.bridge.messenger().cloned(),
            active_bridges: Some(self.registry.clone()),
            ..config
        };
        rig_in(db, user, conversation, self.facts_dir.clone(), shared).await
    }

    pub(in crate::active_bridge) async fn event(&self, event: SessionEvent) {
        let fence = event_fence(&self.bridge);
        self.events.send(event).await.unwrap();
        await_fence(fence).await;
    }

    pub(in crate::active_bridge) async fn result(&self, result: serde_json::Value) {
        let result = serde_json::from_value(result).unwrap();
        self.event(SessionEvent::TurnCompleted(result)).await;
    }

    /// CC's notice of a request that the API refused, which comes before the
    /// `result` of the turn.
    pub(in crate::active_bridge) async fn api_error_notice(&self) {
        let notice = serde_json::from_value(serde_json::json!({
            "uuid": "u",
            "message": {
                "role": "assistant",
                "model": "<synthetic>",
                "content": [{"type": "text", "text": "Limit reached"}],
                "usage": {
                    "input_tokens": 0, "output_tokens": 0,
                    "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0,
                },
            },
        }))
        .unwrap();
        self.event(SessionEvent::AssistantMessage(notice)).await;
    }

    /// The turn of a message that did not fit.
    pub(in crate::active_bridge) async fn context_full(&self) {
        self.result(serde_json::json!({
            "is_error": true, "num_turns": 1, "result": "Prompt is too long",
        }))
        .await;
    }

    pub(in crate::active_bridge) async fn turn_ends(&self) {
        self.result(serde_json::json!({"is_error": false, "num_turns": 1}))
            .await;
    }

    pub(in crate::active_bridge) async fn process_dies(&self) {
        // The loop signals once for the death and once when it has torn down.
        let fence = event_fence(&self.bridge);
        let died = SessionEvent::Died(CcError::ProcessDied { exit_status: None });
        self.events.send(died).await.unwrap();
        crate::active_bridge::test_support::await_fence_n(fence, 2).await;
    }

    pub(in crate::active_bridge) async fn compact_result(&self, compact_result: &str) {
        self.event(SessionEvent::StatusChange {
            status: None,
            compact_result: Some(compact_result.to_string()),
        })
        .await;
    }

    pub(in crate::active_bridge) async fn compact_command_ends(&self) {
        self.result(serde_json::json!({"is_error": false, "num_turns": 0, "result": ""}))
            .await;
    }

    pub(in crate::active_bridge) async fn compaction_succeeds(&self) {
        self.compact_result("success").await;
        self.event(SessionEvent::CompactBoundary { metadata: None })
            .await;
        self.compact_command_ends().await;
    }

    /// The text blocks of each user message written since the last call.
    pub(in crate::active_bridge) fn sent(&mut self) -> Vec<Vec<String>> {
        texts(&mut self.sent)
    }

    pub(in crate::active_bridge) async fn is_compacting(&self) -> bool {
        matches!(
            self.bridge.compaction.lock().await.phase,
            CompactionPhase::Compacting
        )
    }

    pub(in crate::active_bridge) fn failure_cards(&mut self) -> usize {
        drain_broadcast(&mut self.chat)
            .iter()
            .filter(|message| {
                matches!(
                    message,
                    WsServerMessage::SystemMessageBroadcast {
                        category: SystemMessageCategory::CompactionFailed,
                        ..
                    }
                )
            })
            .count()
    }

    /// Asserts the number of alerts raised so far, delivered or not.
    pub(in crate::active_bridge) async fn assert_alerts(&self, expected: u32) {
        self.bridge.alert_dispatcher().flush().await;
        assert_eq!(self.alerts.load(Ordering::SeqCst), expected);
    }

    /// The stored card that reports lost messages, if there is one.
    pub(in crate::active_bridge) async fn lost_messages(&self) -> Option<String> {
        let conn = self.bridge.db.lock().await;
        let rows = brenn_db::conversation::get_messages(&conn, self.bridge.conversation_id);
        let lost: Vec<String> = rows
            .into_iter()
            .map(|row| row.payload)
            .filter(|payload| payload.contains("waiting message(s)"))
            .collect();
        assert!(lost.len() <= 1, "{lost:?}");
        lost.into_iter().next()
    }

    pub(in crate::active_bridge) async fn is_registered(&self) -> bool {
        self.registry
            .get(self.bridge.conversation_id)
            .await
            .is_some()
    }

    /// Stores an ingress event for the conversation.
    pub(in crate::active_bridge) async fn ingress(&self, summary: &str) {
        self.ingress_from("cron", summary).await;
    }

    pub(in crate::active_bridge) async fn ingress_from(&self, source: &str, summary: &str) {
        self.bridge
            .messenger()
            .unwrap()
            .submit_ingress(
                self.bridge.conversation_id,
                "test",
                source,
                summary,
                "{}",
                brenn_lib::messaging::Urgency::Normal,
            )
            .await;
    }

    /// Publishes on the channel that the conversation subscribes to.
    pub(in crate::active_bridge) async fn publish(&self, body: &str) {
        seed_pending_push(&self.bridge, body).await;
    }

    /// Asks every sender whose messages are in a store to deliver.
    pub(in crate::active_bridge) async fn ask_every_store(&self) {
        self.bridge.deliver_pending_results().await;
        deliver_conversation_backlog(&self.bridge).await.unwrap();
        self.route_ingress().await;
        self.inject_repo_sync().await;
        drain_pending_events(&self.bridge).await;
    }

    /// Delivers the waiting ingress events as the sender of each does.
    pub(in crate::active_bridge) async fn route_ingress(&self) {
        use brenn_lib::messaging::{ParticipantId, SubscriberEntryKind};
        use brenn_messaging::WakeRouter;

        let id = self.bridge.conversation_id;
        let subscriber = ParticipantId::for_conversation(id);
        let events = {
            let conn = self.bridge.db.lock().await;
            brenn_messaging_store::db::load_pending_ingress_for_drain(&conn, &subscriber)
        };
        let router = WakeRouterImpl::new(self.registry.clone());
        let key = SubscriberEntryKind::App("test".to_string());
        router.register_delivery_binding(key.clone(), DeliveryBinding::ConversationBridge);
        for (_, event) in events {
            router
                .deliver_ingress(&key, &subscriber, &event)
                .await
                .unwrap();
        }
    }

    /// Delivers the waiting repo-sync notices as a sync cycle does.
    pub(in crate::active_bridge) async fn inject_repo_sync(&self) {
        let (db, bridges) = (self.bridge.db.clone(), self.registry.clone());
        crate::repo_sync::inject_pending(db, bridges, self.bridge.conversation_id).await;
    }

    /// Asserts that CC is given one message with each of `expected`, whose parts
    /// are looked for in order and must not occur in the facts block, the next
    /// only when the turn of the one before has ended, whoever else wants to
    /// send. The last of them is left unanswered.
    pub(in crate::active_bridge) async fn assert_one_by_one(
        &mut self,
        sent: &mut mpsc::Receiver<OutgoingEnvelope>,
        expected: &[&[&str]],
    ) {
        for (n, parts) in expected.iter().enumerate() {
            if n > 0 {
                self.turn_ends().await;
            }
            // A handoff ends in a task of its own.
            let first = tokio::time::timeout(Duration::from_secs(5), sent.recv());
            let first = format!("{:?}", first.await.expect("nothing sent").unwrap().msg);
            let mut rest = first.as_str();
            for part in *parts {
                let Some((_, after)) = rest.split_once(part) else {
                    panic!("{n}: {part} is missing or out of order in {first}");
                };
                rest = after;
            }
            assert!(!self.bridge.is_cc_idle());
            assert!(self.is_registered().await, "{n}");
            drain_broadcast(&mut self.chat);
            self.ask_every_store().await;
            assert!(sent.try_recv().is_err(), "{n}");
            assert!(
                !drain_broadcast(&mut self.chat)
                    .iter()
                    .any(|shown| matches!(shown, WsServerMessage::SystemMessageBroadcast { .. })),
                "{n}: a card for a message that was refused"
            );
        }
    }

    pub(in crate::active_bridge) async fn fill_every_store(&self) {
        self.answered_card("card").await;
        self.publish("from the bus").await;
        self.ingress("Morning briefing").await;
        self.ingress_from(brenn_messaging::REPO_SYNC_SOURCE_PULLED, "repo advanced")
            .await;
    }

    /// What CC was given, to look at while the rig is borrowed.
    fn take_sent(&mut self) -> mpsc::Receiver<OutgoingEnvelope> {
        std::mem::replace(&mut self.sent, mpsc::channel(1).1)
    }

    /// Ends a `/compact` during which nothing was held, so that the running
    /// turn is that of `card`, an answer from a store.
    pub(in crate::active_bridge) async fn after_a_hold(&mut self) {
        self.context_full().await;
        self.answered_card("card").await;
        self.compaction_succeeds().await;
        assert_eq!(self.sent().last().unwrap()[1], "{\"ok\":1}");
        assert!(self.bridge.are_stores_closed());
        assert!(!self.bridge.is_holding_messages());
    }

    pub(in crate::active_bridge) async fn answered_card(&self, request_id: &str) {
        let conn = self.bridge.db.lock().await;
        let id = self.bridge.conversation_id;
        brenn_db::insert_pending_tool_request(&conn, request_id, id, "Propose", "{}", None, None);
        brenn_db::resolve_pending_tool_request(&conn, request_id, "completed", Some("{\"ok\":1}"));
    }
}

#[test]
fn held_messages_that_go_out_as_one_are_news_if_any_of_them_is() {
    let request = Prompting::of_card(SystemMessageCategory::CompactionIdlePrompt);
    let reminder = Prompting::of_card(SystemMessageCategory::IdleHook);
    let bus = Prompting::of_card(SystemMessageCategory::MessagesReceived);
    for (first, second, news) in [
        (request, bus, Some(true)),
        (bus, request, Some(true)),
        (reminder, bus, Some(true)),
        (request, reminder, Some(false)),
        (reminder, request, Some(false)),
        (reminder, reminder, None),
    ] {
        let held = VecDeque::from([first, second].map(|prompting| UserSend {
            msg: brenn_cc::protocol::user_message("held"),
            cc_busy_reason: "test",
            prompting,
            row_seqs: Vec::new(),
        }));
        let (next, count) = next_message(&held).unwrap();
        assert_eq!(count, 2);
        assert_eq!(
            next.prompting.leaves_news(false),
            news,
            "{first:?} {second:?}"
        );
    }
}

#[test]
fn only_a_request_after_the_idle_time_can_join_a_turn() {
    let after = |category| Prompting::of_card(category).leaves_news(true);
    assert_eq!(
        after(SystemMessageCategory::CompactionIdlePrompt),
        Some(true)
    );
    assert_eq!(
        after(SystemMessageCategory::CompactionHardTrigger),
        Some(false)
    );
}

#[tokio::test]
async fn a_turn_that_does_not_fit_is_followed_by_one_compact_and_one_alert() {
    for handoff in [false, true] {
        for full in [
            serde_json::json!({"is_error": true, "num_turns": 1, "api_error": "prompt_too_long"}),
            serde_json::json!({"is_error": true, "num_turns": 1, "result": "Prompt is too long"}),
        ] {
            let mut rig = rig(handoff).await;
            rig.bridge.send_message("too much").await.unwrap();
            assert_eq!(rig.sent(), [["too much"]]);
            rig.result(full).await;
            assert_eq!(rig.sent(), [["/compact"]]);
            assert!(rig.is_compacting().await);
            assert!(!rig.bridge.is_cc_idle());
            assert_eq!(rig.bridge.is_holding_messages(), handoff);
            rig.assert_alerts(1).await;
        }
    }
}

#[tokio::test]
async fn any_other_failure_sends_no_compact() {
    let mut rig = rig(true).await;
    rig.result(serde_json::json!({
        "is_error": true, "num_turns": 1, "api_error": "rate_limit", "result": "Rate limited",
    }))
    .await;
    // An answer that quotes the error is not the error.
    rig.result(serde_json::json!({
        "is_error": false, "num_turns": 1, "result": "Prompt is too long",
    }))
    .await;
    assert!(rig.sent().is_empty());
    assert!(!rig.is_compacting().await);
    assert!(rig.bridge.is_cc_idle());
}

#[tokio::test]
async fn messages_sent_during_the_compact_follow_it_with_the_facts_first() {
    let mut rig = rig(true).await;
    rig.context_full().await;
    rig.sent();
    rig.bridge.send_message("/context").await.unwrap();
    rig.bridge.send_message("one").await.unwrap();
    rig.bridge.send_cc_only_system_text("two").await.unwrap();
    rig.compact_result("success").await;
    assert!(rig.is_compacting().await, "the boundary is still to come");
    rig.event(SessionEvent::CompactBoundary { metadata: None })
        .await;
    assert!(rig.sent().is_empty());

    rig.compact_command_ends().await;
    let sent = rig.sent();
    assert_eq!(sent, [["/context"]], "a command goes alone");
    assert!(!rig.is_compacting().await);
    assert!(rig.bridge.is_holding_messages());
    assert!(!rig.bridge.is_cc_idle(), "CC has the released messages");
    assert!(
        drain_broadcast(&mut rig.chat)
            .iter()
            .any(|message| matches!(
                message,
                WsServerMessage::Status {
                    state: CcState::Thinking
                }
            ))
    );
    rig.compact_command_ends().await;
    let sent = rig.sent();
    assert_eq!(sent.len(), 1, "one message, so one result: {sent:?}");
    assert!(sent[0][0].starts_with("<brenn-context-facts>"));
    assert_eq!(sent[0][1..], ["one", "two"]);
    assert!(!rig.bridge.is_holding_messages());
    assert!(!rig.bridge.is_cc_idle());
    rig.turn_ends().await;
    assert!(rig.bridge.is_cc_idle());
    assert_eq!(rig.failure_cards(), 0);
}

#[tokio::test]
async fn a_failed_compact_shows_one_card_and_releases_without_the_facts() {
    for reports in [0, 1, 2] {
        let mut rig = rig(true).await;
        rig.context_full().await;
        rig.sent();
        rig.bridge.send_message("held").await.unwrap();
        for _ in 0..reports {
            rig.compact_result("failed").await;
        }
        assert!(rig.is_compacting().await, "{reports}");
        rig.compact_command_ends().await;
        assert_eq!(rig.failure_cards(), 1, "{reports}");
        assert_eq!(rig.sent(), [["held"]], "{reports}");

        rig.context_full().await;
        assert_eq!(rig.sent(), [["/compact"]], "{reports}");
    }
}

#[tokio::test]
async fn a_message_ahead_of_the_compact_changes_nothing() {
    let mut rig = rig(true).await;
    rig.context_full().await;
    rig.sent();
    rig.turn_ends().await;
    rig.context_full().await;
    // Another command, and a compaction of CC's own in the message's turn.
    rig.result(serde_json::json!({
        "is_error": false, "num_turns": 0, "local_command": "context",
    }))
    .await;
    rig.event(SessionEvent::CompactBoundary { metadata: None })
        .await;
    rig.turn_ends().await;
    assert!(rig.is_compacting().await);
    assert!(rig.bridge.is_holding_messages());
    assert!(rig.sent().is_empty());
    rig.assert_alerts(1).await;

    rig.result(serde_json::json!({
        "is_error": false, "num_turns": 0, "local_command": "compact",
    }))
    .await;
    assert!(!rig.is_compacting().await);
    assert_eq!(
        rig.failure_cards(),
        1,
        "that boundary was not the command's"
    );
}

/// Whatever a hold kept back, no message is with CC and unanswered when the
/// kill comes: each delivery is one message, and the next waits for its result.
#[tokio::test]
async fn everything_kept_back_is_answered_before_a_due_drain() {
    let mut rig = rig(true).await;
    rig.context_full().await;
    rig.sent();
    for text in ["one", "two", "/context", "three"] {
        rig.bridge.send_message(text).await.unwrap();
    }
    rig.answered_card("card-1").await;
    rig.answered_card("card-2").await;
    rig.ingress("Morning briefing").await;
    rig.bridge.drain_on_idle.store(true, Ordering::SeqCst);
    rig.compaction_succeeds().await;
    for expected in [
        &["one", "two"][..],
        &["/context"],
        &["three"],
        &["{\"ok\":1}", "{\"ok\":1}"],
        &["Morning briefing"],
    ] {
        let sent = rig.sent();
        assert_eq!(sent.len(), 1, "{expected:?}: {sent:?}");
        let blocks = &sent[0][sent[0].len() - expected.len()..];
        for (block, expected) in blocks.iter().zip(expected) {
            assert!(block.contains(expected), "{sent:?}");
        }
        assert!(rig.is_registered().await, "{expected:?}");
        rig.turn_ends().await;
    }
    assert!(!rig.is_registered().await);
}

/// CC is about to run a turn about a task that finished during the `/compact`.
#[tokio::test]
async fn a_due_drain_waits_for_the_turn_that_follows_the_compact() {
    let mut rig = rig(true).await;
    rig.context_full().await;
    rig.sent();
    rig.bridge.follow_up_turn_due.store(true, Ordering::SeqCst);
    rig.bridge.drain_on_idle.store(true, Ordering::SeqCst);
    rig.compact_command_ends().await;
    assert!(rig.sent().is_empty());
    assert!(!rig.bridge.is_holding_messages());
    assert!(!rig.bridge.is_cc_idle());
    assert!(rig.is_registered().await);
    rig.turn_ends().await;
    assert!(!rig.is_registered().await);
}

#[tokio::test]
async fn what_cannot_be_written_stays_held_and_is_reported_at_the_teardown() {
    let rig = rig(true).await;
    rig.bridge.set_facts_due(FactsRecipient::NewSession);
    rig.bridge.hold_messages();
    rig.bridge.send_message("one").await.unwrap();
    rig.bridge.send_message("two").await.unwrap();
    install_failing_session(&rig.bridge).await;
    release(&rig.bridge).await.unwrap_err();
    assert!(rig.bridge.is_holding_messages());
    assert!(
        rig.bridge.compose_due_facts().await.is_some(),
        "the facts are still due"
    );
    rig.process_dies().await;
    assert!(rig.lost_messages().await.unwrap().contains("2 waiting"));
}

/// Recovery is for agents that opted into compaction.
#[tokio::test]
async fn without_thresholds_a_full_context_sends_no_compact() {
    let mut rig = rig(false).await;
    let (bridge, events, _chat, _bridges) = crate::active_bridge::test_support::test_bridge().await;
    assert!(bridge.compaction_config.is_none());
    rig.sent = install_recording_session(&bridge).await;
    rig.bridge = bridge;
    rig.events = events;
    rig.bridge.send_message("too much").await.unwrap();
    rig.sent();
    rig.context_full().await;
    assert!(rig.sent().is_empty());
    assert!(!rig.is_compacting().await);
    assert!(rig.bridge.is_cc_idle());
    rig.assert_alerts(0).await;
}

#[tokio::test]
async fn a_due_drain_runs_at_the_end_of_the_compact_if_nothing_was_held() {
    let rig = rig(true).await;
    rig.context_full().await;
    rig.bridge.drain_on_idle.store(true, Ordering::SeqCst);
    rig.compact_result("failed").await;
    assert!(rig.is_registered().await);
    rig.compact_command_ends().await;
    assert!(!rig.is_registered().await);
}

#[tokio::test]
async fn a_process_that_dies_during_the_compact_reports_the_held_messages() {
    let mut rig = rig(true).await;
    rig.context_full().await;
    rig.bridge.send_message("one").await.unwrap();
    rig.bridge.send_message("two").await.unwrap();
    drain_broadcast(&mut rig.chat);
    rig.process_dies().await;
    assert!(rig.lost_messages().await.unwrap().contains("2 waiting"));
    let shown = drain_broadcast(&mut rig.chat)
        .iter()
        .filter(|message| {
            matches!(message, WsServerMessage::SystemMessageBroadcast { rendered_html, .. }
                if rendered_html.contains("2 waiting message(s)"))
        })
        .count();
    assert_eq!(shown, 1);
    rig.bridge.hold_messages();
    rig.bridge.send_message("three").await.unwrap_err();
}

#[tokio::test]
async fn a_sender_overtaken_by_the_hold_is_held() {
    let mut rig = rig(true).await;
    rig.bridge.set_facts_due(FactsRecipient::NewSession);
    {
        let session = rig.bridge.session.lock().await;
        let mut send = std::pin::pin!(type_message(&rig.bridge, "overtaken"));
        assert!(futures::poll!(&mut send).is_pending());
        rig.bridge.hold_messages();
        drop(session);
        send.await;
    }
    assert!(rig.sent().is_empty());
    assert_eq!(rig.bridge.not_given().len(), 1);
    release(&rig.bridge).await.unwrap();
    let sent = rig.sent();
    assert_eq!(sent.len(), 1);
    assert!(sent[0][0].starts_with("<brenn-context-facts>"));
    assert!(!sent[0][0].contains("overtaken"), "{}", sent[0][0]);
    assert_eq!(sent[0][1..], ["overtaken"]);
    assert!(rig.bridge.not_given().is_empty());
}

#[tokio::test]
async fn stop_reaches_cc_while_messages_are_held() {
    let mut rig = rig(true).await;
    rig.context_full().await;
    rig.sent();
    rig.bridge.send_message("held").await.unwrap();
    rig.bridge.interrupt().await.unwrap();
    let envelope = rig.sent.try_recv().unwrap();
    assert!(matches!(envelope.msg, CcOutgoing::ControlRequest { .. }));
}

#[tokio::test]
async fn stored_messages_wait_in_their_stores_and_arrive_once() {
    let mut rig = rig(true).await;
    rig.context_full().await;
    rig.sent();
    drain_broadcast(&mut rig.chat);
    rig.answered_card("card").await;
    rig.bridge.deliver_pending_results().await;
    rig.ingress("Morning briefing").await;
    drain_pending_events(&rig.bridge).await;
    assert!(rig.sent().is_empty());
    assert!(drain_broadcast(&mut rig.chat).is_empty(), "no card yet");

    rig.compaction_succeeds().await;
    let sent = rig.sent();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0][1], "{\"ok\":1}");
    assert!(!rig.bridge.is_cc_idle());
    rig.turn_ends().await;
    let sent = rig.sent();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(sent[0][0].contains("Morning briefing"));
    assert!(!rig.bridge.is_cc_idle());
    rig.bridge.deliver_pending_results().await;
    drain_pending_events(&rig.bridge).await;
    assert!(rig.sent().is_empty());
}

#[tokio::test]
async fn after_a_compact_the_stores_give_one_message_per_result() {
    let mut rig = rig(true).await;
    rig.context_full().await;
    rig.sent();
    rig.bridge.send_message("first typed").await.unwrap();
    rig.bridge.send_message("second typed").await.unwrap();
    rig.fill_every_store().await;
    rig.bridge.drain_on_idle.store(true, Ordering::SeqCst);
    rig.compaction_succeeds().await;
    let mut sent = rig.take_sent();
    rig.assert_one_by_one(
        &mut sent,
        &[
            &["first typed", "second typed"],
            &["ok"],
            &["Morning briefing", "repo advanced", "from the bus"],
        ],
    )
    .await;
    // One that arrives while the last is being answered.
    rig.publish("late").await;
    rig.ask_every_store().await;
    assert!(sent.try_recv().is_err());
    rig.turn_ends().await;
    rig.assert_one_by_one(&mut sent, &[&["late"]]).await;
    rig.turn_ends().await;
    assert!(!rig.is_registered().await);
}

#[tokio::test]
async fn messages_refused_in_the_last_turn_each_get_a_turn_before_the_stop() {
    let mut rig = rig(true).await;
    rig.after_a_hold().await;
    rig.bridge.drain_on_idle.store(true, Ordering::SeqCst);
    rig.answered_card("second").await;
    rig.publish("first on the bus").await;
    rig.ask_every_store().await;
    assert!(rig.sent().is_empty());
    rig.turn_ends().await;
    assert_eq!(rig.sent(), [["{\"ok\":1}"]]);
    rig.publish("second on the bus").await;
    rig.ask_every_store().await;
    assert!(rig.sent().is_empty());
    assert!(rig.is_registered().await);
    rig.turn_ends().await;
    let sent = rig.sent();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(sent[0][0].contains("first on the bus"), "{sent:?}");
    assert!(sent[0][0].contains("second on the bus"), "{sent:?}");
    assert!(rig.is_registered().await);
    rig.turn_ends().await;
    assert!(rig.sent().is_empty());
    assert!(!rig.is_registered().await);
}

#[tokio::test]
async fn a_look_that_waits_for_a_lock_finds_what_arrives_meanwhile() {
    let mut rig = rig(true).await;
    rig.after_a_hold().await;
    let bridge = rig.bridge.clone();
    {
        let delivering = bridge.bus_delivery.lock().await;
        let mut look = std::pin::pin!(set_idle_and_drain(&bridge));
        assert!(futures::poll!(&mut look).is_pending());
        assert!(bridge.card_delivery.try_lock().is_err(), "the look began");
        rig.answered_card("second").await;
        rig.publish("from the bus").await;
        drop(delivering);
        look.await;
    }
    assert_eq!(rig.sent(), [["{\"ok\":1}"]]);
    rig.turn_ends().await;
    let sent = rig.sent();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(sent[0][0].contains("from the bus"), "{sent:?}");
}

#[tokio::test]
async fn a_look_overtaken_by_a_typed_message_leaves_the_stores_to_the_next() {
    let mut rig = rig(true).await;
    rig.after_a_hold().await;
    rig.answered_card("second").await;
    let bridge = rig.bridge.clone();
    {
        let delivering = bridge.bus_delivery.lock().await;
        let mut look = std::pin::pin!(set_idle_and_drain(&bridge));
        assert!(futures::poll!(&mut look).is_pending());
        assert!(bridge.card_delivery.try_lock().is_err(), "the look began");
        bridge.send_message("typed").await.unwrap();
        drop(delivering);
        look.await;
    }
    assert_eq!(rig.sent(), [["typed"]]);
    assert!(bridge.are_stores_closed());
    bridge.drain_on_idle.store(true, Ordering::SeqCst);
    rig.turn_ends().await;
    assert_eq!(rig.sent(), [["{\"ok\":1}"]]);
    assert!(rig.is_registered().await);
    rig.turn_ends().await;
    assert!(!rig.is_registered().await);
}

#[tokio::test]
async fn a_look_overtaken_by_a_new_hold_sends_and_shows_nothing() {
    let mut rig = rig(true).await;
    rig.after_a_hold().await;
    rig.publish("from the bus").await;
    drain_broadcast(&mut rig.chat);
    let bridge = rig.bridge.clone();
    {
        let delivering = bridge.bus_delivery.lock().await;
        let mut look = std::pin::pin!(set_idle_and_drain(&bridge));
        assert!(futures::poll!(&mut look).is_pending());
        assert!(bridge.card_delivery.try_lock().is_err(), "the look began");
        bridge.hold_messages();
        drop(delivering);
        look.await;
    }
    assert!(rig.sent().is_empty());
    assert!(
        !drain_broadcast(&mut rig.chat)
            .iter()
            .any(|shown| matches!(shown, WsServerMessage::SystemMessageBroadcast { .. }))
    );
    assert!(bridge.is_holding_messages());
    assert!(!release(&bridge).await.unwrap());
    set_idle_and_drain(&bridge).await;
    let sent = rig.sent();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(sent[0][0].contains("from the bus"), "{sent:?}");
    rig.turn_ends().await;
    assert!(rig.sent().is_empty());
}

#[tokio::test]
async fn a_card_answered_behind_the_look_is_sent_when_the_look_has_ended() {
    let mut rig = rig(true).await;
    rig.after_a_hold().await;
    let mut sent = rig.take_sent();
    let bridge = rig.bridge.clone();
    let conn = bridge.db.lock().await;
    let mut look = std::pin::pin!(set_idle_and_drain(&bridge));
    assert!(futures::poll!(&mut look).is_pending());
    assert!(bridge.bus_delivery.try_lock().is_err(), "the look began");
    // Served between the look's read of the cards and its next use of the
    // database.
    let mut between = std::pin::pin!(rig.answered_card("second"));
    assert!(futures::poll!(&mut between).is_pending());
    drop(conn);
    assert!(futures::poll!(&mut look).is_pending());
    between.await;
    let mut click = std::pin::pin!(bridge.deliver_pending_results());
    assert!(futures::poll!(&mut click).is_pending());
    look.await;
    assert!(sent.try_recv().is_err(), "the look had read the cards");
    assert!(!bridge.are_stores_closed());
    click.await;
    assert_eq!(texts(&mut sent), [["{\"ok\":1}"]]);
}

/// CC is expected to run a turn of its own after the `/compact`, and does not.
#[tokio::test]
async fn a_stored_message_does_not_wait_for_a_turn_of_ccs_own() {
    let mut rig = rig(true).await;
    rig.context_full().await;
    rig.sent();
    rig.answered_card("card").await;
    rig.bridge.follow_up_turn_due.store(true, Ordering::SeqCst);
    rig.compact_command_ends().await;
    assert_eq!(rig.sent(), [["{\"ok\":1}"]]);
    rig.publish("from the bus").await;
    rig.ask_every_store().await;
    assert!(rig.sent().is_empty());
    rig.turn_ends().await;
    let sent = rig.sent();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(sent[0][0].contains("from the bus"), "{sent:?}");
}

#[tokio::test]
async fn empty_stores_open_although_a_turn_of_ccs_own_is_expected() {
    let mut rig = rig(true).await;
    rig.after_a_hold().await;
    rig.bridge.follow_up_turn_due.store(true, Ordering::SeqCst);
    rig.turn_ends().await;
    assert!(!rig.bridge.are_stores_closed());
    assert!(!rig.bridge.is_cc_idle());
    rig.publish("from the bus").await;
    deliver_conversation_backlog(&rig.bridge).await.unwrap();
    assert_eq!(rig.sent().len(), 1);
}

#[tokio::test]
async fn a_batch_without_impetus_does_not_keep_the_stores_closed() {
    let mut rig = rig(true).await;
    rig.after_a_hold().await;
    set_impetus_pool(&rig.bridge, 0).await;
    rig.publish("from the bus").await;
    rig.turn_ends().await;
    assert!(rig.sent().is_empty());
    assert!(!rig.bridge.are_stores_closed());
    assert!(rig.bridge.is_cc_idle());
    set_impetus_pool(&rig.bridge, 100).await;
    rig.bridge.deliver_refilled_backlog().await;
    let sent = rig.sent();
    assert!(sent[0][0].contains("from the bus"), "{sent:?}");
}

#[tokio::test]
async fn closed_stores_stop_neither_typed_messages_nor_prompts() {
    let mut rig = rig(true).await;
    rig.after_a_hold().await;
    rig.bridge.send_message("typed").await.unwrap();
    assert_eq!(rig.sent(), [["typed"]]);
    rig.publish("from the bus").await;
    set_context_usage(&rig.bridge, 96);
    rig.turn_ends().await;
    let sent = rig.sent();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(sent[0][0].contains("critically full"), "{sent:?}");
    assert!(rig.bridge.are_stores_closed());
}

#[tokio::test]
async fn a_hold_can_begin_while_the_stores_are_closed() {
    let mut rig = rig(true).await;
    rig.after_a_hold().await;
    rig.publish("from the bus").await;
    rig.context_full().await;
    assert_eq!(rig.sent(), [["/compact"]]);
    rig.bridge.send_message("typed").await.unwrap();
    assert!(rig.sent().is_empty());
    rig.compaction_succeeds().await;
    let mut sent = rig.take_sent();
    rig.assert_one_by_one(&mut sent, &[&["typed"], &["from the bus"]])
        .await;
    rig.turn_ends().await;
    assert!(!rig.bridge.are_stores_closed());
    assert!(rig.bridge.is_cc_idle());
}

#[tokio::test]
async fn a_card_whose_action_is_running_is_left_to_that_action() {
    let mut rig = rig(true).await;
    {
        let conn = rig.bridge.db.lock().await;
        let id = rig.bridge.conversation_id;
        brenn_db::insert_pending_tool_request(&conn, "running", id, "Propose", "{}", None, None);
        assert!(brenn_db::resolve_pending_tool_request(
            &conn,
            "running",
            "completed",
            None
        ));
    }
    rig.bridge.deliver_pending_results().await;
    assert!(rig.sent().is_empty());
}

#[tokio::test]
async fn without_the_block_messages_are_written_behind_the_compact() {
    let mut rig = rig(false).await;
    rig.context_full().await;
    rig.bridge.send_message("behind").await.unwrap();
    assert_eq!(rig.sent(), [["/compact"], ["behind"]]);
    rig.compact_result("failed").await;
    assert!(!rig.is_compacting().await);
    assert_eq!(rig.failure_cards(), 1);
}

#[tokio::test]
#[tracing_test::traced_test]
async fn the_log_shows_when_the_stores_close_and_open_and_who_was_refused() {
    let rig = rig(true).await;
    rig.publish("from the bus").await;
    rig.bridge.hold_messages();
    release(&rig.bridge).await.unwrap();
    assert!(logs_contain("stores stay closed"));
    deliver_conversation_backlog(&rig.bridge).await.unwrap();
    assert!(logs_contain("stored messages wait"));
    assert!(!logs_contain("stores open again"));
    drop(
        rig.bridge
            .begin_look_delivery()
            .await
            .expect("the look may send"),
    );
    rig.bridge.open_stores();
    rig.bridge.open_stores();
    logs_assert(|lines| {
        let opened = lines.iter().filter(|l| l.contains("stores open again"));
        match opened.count() {
            1 => Ok(()),
            n => Err(format!("the opening was logged {n} times")),
        }
    });
}
