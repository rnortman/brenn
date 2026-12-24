//! Brenn's prompts to hand off, and an agent that does not follow them.

use brenn_lib::config::CompactionConfig;
use brenn_render::context_facts::FactsRecipient;

use super::*;
use crate::active_bridge::test_support::{install_failing_session, thresholds};
use crate::active_bridge::{AcceptedSend, SendOrigin, accept_user_send};

/// A bridge above the hard threshold whose agent has just been prompted.
async fn prompted() -> Handoff {
    let mut h = handoff(Start::Works).await;
    set_context_usage(&h.rig.bridge, 96);
    h.rig.turn_ends().await;
    let prompt = h.prompt();
    assert!(prompt.contains("critically full (96% of limit)"));
    assert!(prompt.contains("1 item, 29 characters "), "{prompt}");
    assert!(
        prompt.contains("with the ContextFactsEdit tool"),
        "{prompt}"
    );
    assert_eq!(h.phase().await, "PersistingState");
    h
}

impl Handoff {
    /// The one message written since the last look.
    pub(super) fn prompt(&mut self) -> String {
        let sent = self.rig.sent().concat();
        assert_eq!(sent.len(), 1, "{sent:?}");
        sent[0].clone()
    }

    pub(super) async fn unanswered(&self) -> u32 {
        self.rig.bridge.compaction.lock().await.unanswered_prompts
    }

    /// Lets the idle timer run out, if it runs.
    pub(super) async fn idle_time_passes(&self) {
        tokio::time::sleep(Duration::from_secs(301)).await;
        // The prompt is composed off the runtime's threads.
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Ends the turn with a failure, or as the user's interrupt does.
    pub(super) async fn turn_breaks_off(&self, interrupted: bool) {
        if interrupted {
            self.rig.bridge.interrupt_sent.store(true, Ordering::SeqCst);
            self.rig.turn_ends().await;
        } else {
            self.rig.api_error_notice().await;
            self.rig
                .result(serde_json::json!({
                    "is_error": true, "num_turns": 1, "api_error": "rate_limit",
                }))
                .await;
        }
    }

    /// Ends a turn with a `result` whose `origin` is `kind`.
    async fn turn_of_kind_ends(&self, kind: &str) {
        self.rig
            .result(serde_json::json!({
                "is_error": false, "num_turns": 1, "origin": {"kind": kind},
            }))
            .await;
    }

    /// Gives CC a bus message, which starts a turn or joins the running one.
    pub(super) async fn bus_message_arrives(&mut self) {
        self.rig.publish("from the bus").await;
        drain_pending_events(&self.rig.bridge).await;
        let sent = self.prompt();
        assert!(sent.contains("from the bus"), "{sent}");
    }

    /// Asserts that Brenn sends nothing, however long the wait.
    pub(super) async fn nothing_follows(&mut self) {
        assert_eq!(self.phase().await, "Normal");
        for _ in 0..5 {
            self.idle_time_passes().await;
        }
        assert!(self.rig.sent().is_empty());
        assert!(self.rig.bridge.is_cc_idle());
    }

    /// Asserts that Brenn prompts once the idle time has passed and not before,
    /// and returns the prompt.
    pub(super) async fn prompt_after_the_idle_time(&mut self) -> String {
        assert_eq!(self.phase().await, "WaitingForIdle");
        tokio::time::sleep(Duration::from_secs(250)).await;
        assert!(self.rig.sent().is_empty());
        self.idle_time_passes().await;
        self.prompt()
    }
}

fn typed(text: &str) -> AcceptedSend<'_> {
    AcceptedSend {
        text,
        cc_text: text.to_string(),
        extra_blocks: Vec::new(),
        sender_user_id: 1,
        sender_tz: None,
        sender_device_id: None,
        attachments: Vec::new(),
        selected_tasks: Vec::new(),
        origin: SendOrigin::LegacyWs {
            username: "alice".to_string(),
            timestamp: "now".to_string(),
        },
        interstitial: None,
        restores_impetus_pool: false,
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum TurnEnds {
    Well,
    Interrupted,
    Failed,
}

#[tokio::test(start_paused = true)]
async fn brenn_does_not_ask_again_if_nothing_has_happened() {
    for pct in [80, 96] {
        for end in [TurnEnds::Well, TurnEnds::Interrupted, TurnEnds::Failed] {
            let mut h = handoff(Start::Works).await;
            set_context_usage(&h.rig.bridge, pct);
            h.rig.turn_ends().await;
            if pct == 96 {
                assert!(h.prompt().contains("critically full"));
            } else {
                h.prompt_after_the_idle_time().await;
            }
            match end {
                TurnEnds::Well => h.rig.turn_ends().await,
                _ => h.turn_breaks_off(end == TurnEnds::Interrupted).await,
            }
            assert_eq!(h.unanswered().await, 1, "{pct} {end:?}");
            assert!(!h.rig.bridge.is_holding_messages());
            h.nothing_follows().await;
            assert_eq!(h.starts(), 0);
            h.rig.assert_alerts(0).await;
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum News {
    Typed,
    FromTheBus,
    Event,
    Card,
    /// The user asks for a new session, and the agent does not follow.
    UserAsks,
    /// An error that only the agent is told of.
    ReportedError,
    /// CC runs a turn by itself, of this kind.
    OwnTurn(&'static str),
}

#[tokio::test(start_paused = true)]
async fn anything_new_brings_one_more_request_in_the_same_words() {
    for news in [
        News::Typed,
        News::FromTheBus,
        News::Event,
        News::Card,
        News::UserAsks,
        News::ReportedError,
        News::OwnTurn("task-notification"),
        News::OwnTurn("peer"),
    ] {
        let mut h = handoff(Start::Works).await;
        let bridge = h.rig.bridge.clone();
        set_context_usage(&bridge, 80);
        h.rig.turn_ends().await;
        let first = h.prompt_after_the_idle_time().await;
        h.rig.turn_ends().await;
        h.nothing_follows().await;

        match news {
            News::Typed => {
                assert_eq!(accept_user_send(&bridge, typed("hello")).await, None);
                assert_eq!(h.prompt(), "hello");
            }
            News::FromTheBus => h.bus_message_arrives().await,
            News::Event => {
                h.rig.ingress("Morning briefing").await;
                drain_pending_events(&bridge).await;
                assert!(h.prompt().contains("Morning briefing"));
            }
            News::Card => {
                h.rig.answered_card("card").await;
                bridge.deliver_pending_results().await;
                assert_eq!(h.prompt(), "{\"ok\":1}");
            }
            News::UserAsks => {
                user_asks(&bridge).await;
                h.prompt();
            }
            News::ReportedError => {
                bridge.send_cc_only_system_text("lint error").await.unwrap();
                assert_eq!(h.prompt(), "lint error");
            }
            News::OwnTurn(_) => {}
        }
        match news {
            News::OwnTurn(kind) => h.turn_of_kind_ends(kind).await,
            _ => h.rig.turn_ends().await,
        }
        assert_eq!(h.prompt_after_the_idle_time().await, first, "{news:?}");
        h.rig.turn_ends().await;
        h.nothing_follows().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_turn_of_an_unknown_kind_is_not_new() {
    let mut h = handoff(Start::Works).await;
    set_context_usage(&h.rig.bridge, 80);
    h.rig.turn_ends().await;
    h.prompt_after_the_idle_time().await;
    h.turn_of_kind_ends("stamped-on-every-result").await;
    h.nothing_follows().await;
    // The operator is told of the kind, also if no request waits for its answer.
    h.rig.assert_alerts(1).await;
    h.turn_of_kind_ends("unknown-while-idle").await;
    h.nothing_follows().await;
    h.rig.assert_alerts(2).await;
}

#[tokio::test(start_paused = true)]
async fn brenns_other_prompts_are_not_new() {
    let mut h = handoff(Start::Works).await;
    let bridge = h.rig.bridge.clone();
    set_context_usage(&bridge, 80);
    h.rig.turn_ends().await;
    h.prompt_after_the_idle_time().await;

    h.agent_calls().await;
    bridge.set_background_tasks_for_test(&["bash-7"]);
    h.rig.turn_ends().await;
    assert!(h.prompt().contains("was not started"));
    h.rig.turn_ends().await;
    h.nothing_follows().await;

    let files = serde_json::Map::from_iter([("git_dirty".to_string(), serde_json::json!({}))]);
    let reminder = brenn_render::system_message::render_idle_hook(&files);
    bridge.send_system_message(reminder, None).await.unwrap();
    h.prompt();
    h.rig.turn_ends().await;
    h.nothing_follows().await;
}

#[tokio::test(start_paused = true)]
async fn a_request_follows_the_suggestion_without_anything_new() {
    let mut h = handoff(Start::Works).await;
    set_context_usage(&h.rig.bridge, 65);
    h.rig.turn_ends().await;
    assert!(h.prompt().contains("Context is at 65%"));
    set_context_usage(&h.rig.bridge, 80);
    h.rig.turn_ends().await;
    h.prompt_after_the_idle_time().await;
}

#[tokio::test(start_paused = true)]
async fn a_request_that_joins_a_running_turn_is_followed_by_one_more() {
    let mut h = handoff(Start::Works).await;
    set_context_usage(&h.rig.bridge, 80);
    h.rig.turn_ends().await;
    h.bus_message_arrives().await;
    h.prompt_after_the_idle_time().await;
    h.rig.turn_ends().await;
    h.prompt_after_the_idle_time().await;
    h.rig.turn_ends().await;
    h.nothing_follows().await;
}

#[tokio::test(start_paused = true)]
async fn a_request_that_cannot_be_written_does_not_count_as_asked() {
    let h = handoff(Start::Works).await;
    let bridge = &h.rig.bridge;
    set_context_usage(bridge, 80);
    h.rig.turn_ends().await;
    install_failing_session(bridge).await;
    h.idle_time_passes().await;
    assert_eq!(h.phase().await, "Normal");
    assert!(bridge.news_since_request.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn the_alert_comes_once_after_three_requests() {
    let mut h = handoff(Start::Works).await;
    set_context_usage(&h.rig.bridge, 80);
    for unanswered in 1..=5 {
        h.bus_message_arrives().await;
        h.rig.turn_ends().await;
        h.prompt_after_the_idle_time().await;
        h.rig.turn_ends().await;
        assert_eq!(h.unanswered().await, unanswered);
        h.rig.assert_alerts(u32::from(unanswered >= 3)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn at_the_hard_threshold_only_the_first_prompt_comes_at_once() {
    let mut h = prompted().await;
    let bridge = h.rig.bridge.clone();
    h.rig.turn_ends().await;
    for _ in 0..2 {
        h.bus_message_arrives().await;
        h.rig.turn_ends().await;
        let prompt = h.prompt_after_the_idle_time().await;
        assert!(prompt.contains("currently 96% full"), "{prompt}");
        assert!(prompt.contains("only add items"), "{prompt}");
        h.rig.turn_ends().await;
    }
    assert_eq!(accept_user_send(&bridge, typed("hello")).await, None);
    assert_eq!(h.prompt(), "hello");
    h.rig.turn_ends().await;
    assert!(h.prompt().contains("critically full"));
}

#[tokio::test(start_paused = true)]
async fn a_new_session_has_not_been_asked() {
    let mut h = prompted().await;
    h.agent_calls().await;
    h.rig.turn_ends().await;
    h.old_process_dies().await;
    h.new_session_runs().await;
    until("CC is idle", async || h.rig.bridge.is_cc_idle()).await;
    assert!(texts(&mut h.new).is_empty());
    assert!(h.rig.bridge.news_since_request.load(Ordering::SeqCst));
    set_context_usage(&h.rig.bridge, 80);
    h.rig.turn_ends().await;
    h.idle_time_passes().await;
    let sent = texts(&mut h.new).concat().concat();
    assert!(sent.contains("currently 80% full"), "{sent}");
}

#[tokio::test(start_paused = true)]
async fn after_a_turn_that_broke_off_the_next_prompt_waits_for_the_idle_time() {
    for pct in [80, 96] {
        for interrupted in [false, true] {
            let mut h = handoff(Start::Works).await;
            let bridge = h.rig.bridge.clone();
            h.rig.turn_ends().await;
            set_context_usage(&bridge, pct);
            // The user's message sets the count to zero.
            for _ in 0..2 {
                assert_eq!(accept_user_send(&bridge, typed("hello")).await, None);
                assert_eq!(h.prompt(), "hello");
                h.turn_breaks_off(interrupted).await;
                assert_eq!(h.unanswered().await, 0);
                assert!(bridge.is_cc_idle());
                h.prompt_after_the_idle_time().await;
                h.rig.turn_ends().await;
                h.nothing_follows().await;
            }
            h.rig.assert_alerts(0).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn after_a_handoff_that_was_called_off_brenn_asks_once_the_idle_time_has_passed() {
    for pct in [80, 96] {
        for interrupted in [false, true] {
            for held in [false, true] {
                let mut h = handoff(Start::Works).await;
                let bridge = h.rig.bridge.clone();
                h.agent_calls().await;
                set_context_usage(&bridge, pct);
                if held {
                    bridge.send_message("held").await.unwrap();
                }
                h.turn_breaks_off(interrupted).await;
                assert_eq!(h.unanswered().await, 1);
                if held {
                    assert_eq!(h.prompt(), "held");
                    h.rig.turn_ends().await;
                }
                h.prompt_after_the_idle_time().await;

                // The same in the turn of Brenn's request.
                h.agent_calls().await;
                h.turn_breaks_off(interrupted).await;
                h.nothing_follows().await;
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn brenn_asks_once_during_a_background_task_and_once_after_it() {
    let mut h = handoff(Start::Works).await;
    let bridge = h.rig.bridge.clone();
    bridge.set_background_tasks_for_test(&["bash-7"]);
    set_context_usage(&bridge, 80);
    h.rig.turn_ends().await;
    h.prompt_after_the_idle_time().await;
    assert!(h.refusal().await.unwrap().contains("bash-7"));
    h.rig.turn_ends().await;
    h.nothing_follows().await;

    bridge.set_background_tasks_for_test(&[]);
    h.turn_of_kind_ends("task-notification").await;
    h.prompt_after_the_idle_time().await;
    h.agent_calls().await;
    h.rig.turn_ends().await;
    assert_eq!(h.phase().await, "HandingOff");
}

/// CC takes the prompt up in the turn that runs, and no other `result` comes.
#[tokio::test(start_paused = true)]
async fn a_prompt_taken_up_in_a_turn_of_ccs_own_is_followed_by_the_next() {
    for kind in ["task-notification", "peer"] {
        let mut h = handoff(Start::Works).await;
        set_context_usage(&h.rig.bridge, 80);
        h.rig.turn_ends().await;
        for unanswered in 1..=4 {
            h.prompt_after_the_idle_time().await;
            h.turn_of_kind_ends(kind).await;
            assert_eq!(h.unanswered().await, unanswered, "{kind}");
            assert!(h.rig.bridge.is_cc_idle(), "{kind}");
            h.rig.assert_alerts(u32::from(unanswered >= 3)).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_prompt_answered_after_a_turn_of_ccs_own_counts_once() {
    let mut h = handoff(Start::Works).await;
    set_context_usage(&h.rig.bridge, 80);
    h.rig.turn_ends().await;
    h.prompt_after_the_idle_time().await;
    h.turn_of_kind_ends("task-notification").await;
    h.rig.turn_ends().await;
    assert_eq!(h.unanswered().await, 1);
    h.prompt_after_the_idle_time().await;

    // The answer can still be the call.
    h.turn_of_kind_ends("task-notification").await;
    h.agent_calls().await;
    h.rig.turn_ends().await;
    assert_eq!(h.phase().await, "HandingOff");
}

#[tokio::test]
async fn a_notice_of_ccs_own_clears_the_context_figure_only_without_a_handoff() {
    for handoff in [true, false] {
        let rig = rig_with(handoff, TestBridgeConfig::default()).await;
        let bridge = &rig.bridge;
        *bridge.active_model_slug.lock().unwrap() = Some("claude-opus-4-7".to_string());
        set_context_usage(bridge, 80);
        rig.api_error_notice().await;
        let pct = bridge
            .context_usage
            .lock()
            .unwrap()
            .as_ref()
            .map(|usage| usage.usage_pct);
        assert_eq!(pct, handoff.then_some(80));
    }
}

#[tokio::test]
async fn a_prompt_that_does_not_fit_is_followed_by_a_compact() {
    let mut h = prompted().await;
    h.rig.api_error_notice().await;
    h.rig.context_full().await;
    assert_eq!(h.rig.sent(), [["/compact"]]);
    assert!(h.rig.is_compacting().await);
    assert!(h.rig.bridge.is_holding_messages());
    h.rig.compaction_succeeds().await;
    assert_eq!(h.unanswered().await, 0);
    assert!(h.rig.sent().is_empty());
    assert!(h.rig.bridge.is_cc_idle());
}

#[tokio::test]
async fn a_handoff_or_a_compaction_starts_the_count_again() {
    let h = prompted().await;
    h.rig.turn_ends().await;
    assert_eq!(h.unanswered().await, 1);
    let boundary = SessionEvent::CompactBoundary { metadata: None };
    h.rig.event(boundary).await;
    assert_eq!(h.unanswered().await, 0);

    let h = prompted().await;
    h.rig.turn_ends().await;
    h.agent_calls().await;
    h.rig.turn_ends().await;
    assert_eq!(h.phase().await, "HandingOff");
    h.old_process_dies().await;
    h.new_session_runs().await;
    assert_eq!(h.unanswered().await, 0);
}

#[tokio::test]
async fn an_answered_prompt_hands_off() {
    let h = prompted().await;
    h.agent_calls().await;
    h.rig.turn_ends().await;
    assert_eq!(h.phase().await, "HandingOff");
    h.old_process_dies().await;
    h.new_session_runs().await;
    assert_eq!(h.starts(), 1);
    h.rig.assert_alerts(0).await;
}

#[tokio::test]
async fn a_refused_call_is_remembered_with_the_count_in_any_phase() {
    let h = handoff(Start::Works).await;
    h.rig.bridge.set_background_tasks_for_test(&["bash-7"]);
    let last = async || h.rig.bridge.compaction.lock().await.last_refusal.clone();
    for phase in [CompactionPhase::Normal, CompactionPhase::PersistingState] {
        h.rig.bridge.compaction.lock().await.phase = phase;
        let refusal = h.refusal().await;
        assert!(refusal.as_deref().unwrap().contains("bash-7"));
        assert_eq!(last().await, refusal);
        h.rig.turn_ends().await;
        assert_eq!(last().await, refusal);
        assert_eq!(accept_user_send(&h.rig.bridge, typed("hello")).await, None);
        assert_eq!(last().await, None);
    }
}

async fn user_asks(bridge: &ActiveBridge) {
    let request = brenn_render::system_message::render_user_compaction_request(
        "alice",
        None,
        &chrono::Utc::now().with_timezone(&chrono_tz::UTC),
        false,
        false,
        false,
        bridge.facts_to_update().await.as_ref(),
    );
    bridge.send_compaction_request(request, None).await.unwrap();
}

#[tokio::test]
async fn a_request_does_not_count_as_giving_the_facts() {
    let mut h = handoff(Start::Works).await;
    let bridge = h.rig.bridge.clone();
    h.rig.turn_ends().await;
    {
        // The record names neither the current session nor none, so both setting
        // and clearing it would show.
        let conn = bridge.db.lock().await;
        conversation::mark_facts_in_session(&conn, bridge.conversation_id, "brenn");
        conversation::set_cc_session_id(&conn, bridge.conversation_id, "current", false);
    }
    user_asks(&bridge).await;
    let prompt = h.prompt();
    assert!(!prompt.contains("Garage door"), "{prompt}");
    h.rig.turn_ends().await;
    assert_eq!(h.informed_session().await.as_deref(), Some("old"));

    bridge.set_facts_due(FactsRecipient::SessionWithHistory);
    user_asks(&bridge).await;
    let sent = h.rig.sent().concat();
    let [facts, prompt] = sent.as_slice() else {
        panic!("expected the facts and the prompt, got {sent:?}");
    };
    assert!(facts.starts_with("<brenn-context-facts>"), "{facts}");
    assert!(prompt.starts_with("<brenn-system-reminder>"), "{prompt}");
    assert!(facts.ends_with("Garage door fixed\n</brenn-context-facts>"));
    assert!(!prompt.contains("Garage door"), "{prompt}");
    bridge.send_message("later").await.unwrap();
    assert_eq!(h.prompt(), "later", "the facts are no longer due");
}

#[tokio::test(start_paused = true)]
async fn below_the_hard_threshold_a_prompt_points_to_the_description() {
    for pct in [80, 94] {
        let mut h = handoff(Start::Works).await;
        set_context_usage(&h.rig.bridge, pct);
        h.rig.turn_ends().await;
        assert!(h.rig.sent().is_empty(), "the idle timer runs first");
        h.idle_time_passes().await;
        let prompt = h.prompt();
        assert!(
            prompt.contains(&format!("currently {pct}% full")),
            "{prompt}"
        );
        assert!(prompt.contains("the full description of"), "{prompt}");
        assert!(!prompt.contains("Garage door"), "{prompt}");
        assert!(!prompt.contains("only add items"), "{prompt}");
    }
}

#[tokio::test]
async fn at_the_hard_threshold_a_request_carries_only_facts_that_are_due() {
    // By percentage, and by tokens far below it.
    for (pct, hard_tokens) in [(96, None), (50, Some(100_000))] {
        let config = TestBridgeConfig {
            compaction_config: Some(CompactionConfig {
                hard_tokens,
                ..thresholds()
            }),
            ..Default::default()
        };
        let mut h = handoff_with(Start::Works, config).await;
        let bridge = h.rig.bridge.clone();
        set_context_usage(&bridge, pct);
        user_asks(&bridge).await;
        let prompt = h.prompt();
        assert!(prompt.contains("only add items"), "{prompt}");
        assert!(!prompt.contains("Garage door"), "{prompt}");

        bridge.set_facts_due(FactsRecipient::SessionWithHistory);
        user_asks(&bridge).await;
        let sent = h.rig.sent().concat();
        assert_eq!(sent.len(), 2, "{sent:?}");
        assert!(sent[0].contains("Garage door"));
        assert!(!sent[1].contains("Garage door"));
    }
}

#[tokio::test]
async fn a_reminder_asks_for_the_facts() {
    let mut h = handoff(Start::Works).await;
    set_context_usage(&h.rig.bridge, 65);
    h.rig.turn_ends().await;
    let prompt = h.prompt();
    assert!(prompt.contains("Context is at 65%"), "{prompt}");
    assert!(!prompt.contains("Garage door"), "{prompt}");
    assert!(prompt.contains("the full description of"), "{prompt}");
}
