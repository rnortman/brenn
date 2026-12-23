//! Brenn's prompts to hand off, and an agent that does not follow them.

use brenn_lib::config::CompactionConfig;
use brenn_render::context_facts::FactsRecipient;

use super::*;
use crate::active_bridge::test_support::thresholds;
use crate::active_bridge::{AcceptedSend, SendOrigin, accept_user_send};

/// A bridge above the hard threshold whose agent has just been prompted.
async fn prompted() -> Handoff {
    let mut h = handoff(Start::Works).await;
    set_context_usage(&h.rig.bridge, 96);
    h.rig.turn_ends().await;
    let prompt = h.prompt();
    assert!(prompt.contains("critically full (96% of limit)"));
    assert!(prompt.contains("1 item, 29 characters "), "{prompt}");
    assert!(prompt.contains("with the ContextFacts tool"), "{prompt}");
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

    async fn unanswered(&self) -> u32 {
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

    async fn turn_fails(&self) {
        self.rig
            .result(serde_json::json!({
                "is_error": true, "num_turns": 1, "api_error": "rate_limit",
            }))
            .await;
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

#[tokio::test(start_paused = true)]
async fn an_agent_that_ignores_three_prompts_is_alerted_and_left_alone() {
    let mut h = prompted().await;
    let bridge = h.rig.bridge.clone();
    for unanswered in 1..=3 {
        h.rig.turn_ends().await;
        assert_eq!(h.unanswered().await, unanswered);
        assert!(h.rig.sent().is_empty(), "no prompt at once, no /compact");
        assert!(bridge.is_cc_idle());
        assert!(!bridge.is_holding_messages());
        h.rig.assert_alerts(u32::from(unanswered == 3)).await;
        h.idle_time_passes().await;
        if unanswered < 3 {
            let prompt = h.prompt();
            assert!(prompt.contains("currently 96% full"), "{prompt}");
            assert!(prompt.contains("only add items"), "{prompt}");
            assert!(!prompt.contains("Garage door"), "{prompt}");
            assert!(prompt.contains("with the ContextFacts tool"), "{prompt}");
        }
    }
    assert!(h.rig.sent().is_empty());
    bridge.send_message("from the bus").await.unwrap();
    h.rig.sent();
    h.rig.turn_ends().await;
    h.idle_time_passes().await;
    assert!(h.rig.sent().is_empty());
    assert_eq!(h.starts(), 0);

    assert_eq!(accept_user_send(&bridge, typed("hello")).await, None);
    assert_eq!(h.prompt(), "hello");
    h.rig.turn_ends().await;
    assert!(h.prompt().contains("critically full"));
    h.rig.assert_alerts(1).await;
}

#[tokio::test(start_paused = true)]
async fn a_prompt_whose_turn_failed_or_was_stopped_is_not_counted() {
    for interrupted in [false, true] {
        let mut h = prompted().await;
        let bridge = h.rig.bridge.clone();
        if interrupted {
            bridge.interrupt_sent.store(true, Ordering::SeqCst);
            h.rig.turn_ends().await;
        } else {
            h.turn_fails().await;
        }
        assert_eq!(h.unanswered().await, 0);
        assert_eq!(h.phase().await, "Normal");
        assert!(bridge.is_cc_idle());
        bridge.send_message("later").await.unwrap();
        h.turn_fails().await;
        h.idle_time_passes().await;
        assert_eq!(h.rig.sent(), [["later"]], "{interrupted}");

        bridge.send_message("again").await.unwrap();
        h.rig.sent();
        h.rig.turn_ends().await;
        assert!(h.prompt().contains("critically full"), "{interrupted}");
        h.rig.assert_alerts(0).await;
    }
}

#[tokio::test]
async fn a_prompt_that_does_not_fit_is_followed_by_a_compact() {
    let mut h = prompted().await;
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
async fn the_list_in_a_prompt_does_not_count_as_giving_the_facts() {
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
    assert!(prompt.contains("1 20261222 Garage door fixed"), "{prompt}");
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
    for copy in [facts, prompt] {
        assert!(copy.ends_with("Garage door fixed\n</brenn-context-facts>"));
    }
    bridge.send_message("later").await.unwrap();
    assert_eq!(h.prompt(), "later", "the facts are no longer due");
}

#[tokio::test(start_paused = true)]
async fn below_the_hard_threshold_a_prompt_carries_the_list() {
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
        assert!(prompt.contains("follows this message"), "{prompt}");
        assert!(prompt.contains("1 20261222 Garage door fixed"), "{prompt}");
        assert!(!prompt.contains("only add items"), "{prompt}");
    }
}

/// The agent may be editing the list in that turn.
#[tokio::test(start_paused = true)]
async fn a_prompt_sent_into_a_turn_does_not_carry_the_list() {
    let mut h = handoff(Start::Works).await;
    let bridge = h.rig.bridge.clone();
    user_asks(&bridge).await;
    let request = h.prompt();

    set_context_usage(&bridge, 80);
    h.rig.turn_ends().await;
    // This must start a turn and leave the idle timer running.
    bridge.send_cc_only_system_text("an event").await.unwrap();
    h.rig.sent();
    h.idle_time_passes().await;
    for prompt in [request, h.prompt()] {
        assert!(prompt.contains("may be out of date"), "{prompt}");
        assert!(!prompt.contains("Garage door"), "{prompt}");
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
    assert!(prompt.contains("with the ContextFacts tool"), "{prompt}");
}
