//! The last tab leaves a conversation that is over the soft threshold.

use std::sync::atomic::AtomicU32;

use super::*;
use crate::active_bridge::test_support::install_failing_session;
use crate::idle_hooks::IdleHook;

const USER: i64 = 1;

/// Has nothing to say, and counts how often it is asked.
#[derive(Default)]
struct SilentHook(AtomicU32);

impl IdleHook for SilentHook {
    fn name(&self) -> &str {
        "silent"
    }
    fn check<'a>(
        &'a self,
        _bridge: &'a ActiveBridge,
    ) -> std::pin::Pin<Box<dyn Future<Output = Option<serde_json::Value>> + Send + 'a>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { None })
    }
    fn on_delivered(&self) {}
    fn on_resolved(&self) {}
    fn has_pending_work(&self) -> bool {
        true
    }
}

fn agent(handoff: bool, single_instance: bool) -> TestBridgeConfig {
    TestBridgeConfig {
        apps: Some(single_app_table("test", |app| {
            app.context_handoff =
                handoff.then_some(ContextHandoff::with_defaults(FactsStore::Brenn));
            app.single_instance = single_instance;
        })),
        ..Default::default()
    }
}

/// A conversation with one tab, in a turn that leaves it over the soft threshold.
async fn full(handoff: bool, config: TestBridgeConfig) -> Handoff {
    let (host, new) = host(Start::Works);
    let config = TestBridgeConfig {
        swap_host: Some(host.clone()),
        ..config
    };
    let h = Handoff::begin(rig_with(handoff, config).await, host, new).await;
    h.rig.bridge.add_subscriber(USER, "alice").await;
    set_context_usage(&h.rig.bridge, 80);
    h
}

impl Handoff {
    /// The tab goes away, which must not take any time.
    async fn tab_leaves(&self) {
        let before = tokio::time::Instant::now();
        self.rig.bridge.remove_subscriber(USER).await;
        assert_eq!(before.elapsed(), Duration::ZERO);
    }

    fn stop_is_due(&self) -> bool {
        self.rig.bridge.drain_on_idle.load(Ordering::SeqCst)
    }

    /// Asserts that the process is gone and that CC was not asked for anything
    /// since the last look.
    async fn stopped_without_a_prompt(&mut self) {
        assert!(!self.rig.is_registered().await);
        assert_eq!(self.phase().await, "Normal");
        self.idle_time_passes().await;
        assert!(self.rig.sent().is_empty());
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Leaves {
    InTheTurn,
    WhileTheTimerRuns,
    /// The agent is `persistent`, for less time than the timer takes.
    Persistent,
}

#[tokio::test(start_paused = true)]
async fn the_agent_is_prompted_and_the_process_stops_afterwards() {
    for handoff in [true, false] {
        for leaves in [
            Leaves::InTheTurn,
            Leaves::WhileTheTimerRuns,
            Leaves::Persistent,
        ] {
            let config = TestBridgeConfig {
                idle_timeout: (leaves == Leaves::Persistent).then_some(Duration::from_secs(60)),
                ..agent(handoff, false)
            };
            let mut h = full(handoff, config).await;
            let hook = Arc::new(SilentHook::default());
            h.rig.bridge.register_idle_hook(hook.clone());
            if leaves == Leaves::InTheTurn {
                h.tab_leaves().await;
                h.rig.turn_ends().await;
            } else {
                h.rig.turn_ends().await;
                h.tab_leaves().await;
            }
            if leaves == Leaves::Persistent {
                assert!(!h.stop_is_due());
                tokio::time::sleep(Duration::from_secs(61)).await;
            }
            assert!(h.stop_is_due(), "{leaves:?}");
            assert!(h.rig.is_registered().await, "{leaves:?}");
            assert_eq!(h.phase().await, "WaitingForIdle");
            assert!(h.rig.sent().is_empty());

            h.idle_time_passes().await;
            assert!(h.prompt().contains("80%"), "{leaves:?}");
            assert!(h.rig.is_registered().await);
            assert_eq!(hook.0.load(Ordering::SeqCst), 0);
            if handoff {
                h.agent_calls().await;
                h.rig.turn_ends().await;
                h.old_process_dies().await;
            } else {
                h.rig.turn_ends().await;
                assert_eq!(h.rig.sent(), [["/compact"]]);
                assert!(h.rig.is_registered().await);
                h.rig.compaction_succeeds().await;
            }
            h.is_gone().await;
            assert_eq!(h.starts(), usize::from(handoff));
            assert_eq!(hook.0.load(Ordering::SeqCst), 1, "{leaves:?}");
            h.rig.assert_alerts(0).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn after_a_handoff_that_was_called_off_a_due_stop_waits_for_the_next_prompt() {
    for interrupted in [false, true] {
        let mut h = full(true, agent(true, false)).await;
        h.agent_calls().await;
        h.tab_leaves().await;
        assert!(h.stop_is_due());
        h.turn_breaks_off(interrupted).await;
        assert!(h.rig.is_registered().await);
        h.prompt_after_the_idle_time().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_prompt_that_is_being_written_is_waited_for() {
    // Also where the timer could not hold the process.
    for single_instance in [false, true] {
        let h = full(true, agent(true, single_instance)).await;
        let bridge = &h.rig.bridge;
        bridge.mark_cc_idle();
        bridge.compaction.lock().await.phase = CompactionPhase::PersistingState;
        h.tab_leaves().await;
        assert!(!bridge.maybe_drain().await);
        assert!(h.stop_is_due());
        assert!(h.rig.is_registered().await);
        assert_eq!(h.phase().await, "PersistingState");
    }
}

#[tokio::test(start_paused = true)]
async fn the_process_stops_if_the_prompt_cannot_be_sent() {
    let h = full(true, agent(true, false)).await;
    h.rig.turn_ends().await;
    h.tab_leaves().await;
    install_failing_session(&h.rig.bridge).await;
    h.idle_time_passes().await;
    assert!(!h.rig.is_registered().await);
}

#[tokio::test(start_paused = true)]
async fn a_tab_that_comes_back_keeps_the_process_and_a_message_cancels_the_prompt() {
    for writes in [false, true] {
        let mut h = full(true, agent(true, false)).await;
        h.rig.turn_ends().await;
        h.tab_leaves().await;
        tokio::time::sleep(Duration::from_secs(100)).await;
        h.rig.bridge.add_subscriber(USER, "alice").await;
        assert!(!h.stop_is_due());
        assert_eq!(h.phase().await, "WaitingForIdle");
        if writes {
            h.rig.bridge.send_message("back").await.unwrap();
        }
        h.idle_time_passes().await;
        assert!(h.rig.is_registered().await);
        let sent = h.prompt();
        assert_eq!(sent == "back", writes, "{sent}");
    }
}

#[tokio::test(start_paused = true)]
async fn background_work_and_the_timer_both_hold_the_process() {
    let mut h = full(true, agent(true, false)).await;
    let bridge = h.rig.bridge.clone();
    bridge.set_background_tasks_for_test(&["task-1"]);
    h.rig.turn_ends().await;
    h.tab_leaves().await;
    assert!(h.rig.is_registered().await);

    // The work ends, and so does CC's turn about it.
    bridge.set_background_tasks_for_test(&[]);
    h.rig.turn_ends().await;
    assert!(h.rig.is_registered().await);
    h.idle_time_passes().await;
    h.prompt();
}

#[tokio::test(start_paused = true)]
async fn a_reload_stops_the_process_although_the_timer_runs() {
    let mut h = full(true, agent(true, false)).await;
    h.rig.turn_ends().await;
    h.tab_leaves().await;
    let id = h.rig.bridge.conversation_id;
    let registry = h.rig.bridge.active_bridges.clone();
    let outcome = registry.retire_for_reload("test", true, None).await;
    assert_eq!(outcome.retired, [id]);
    h.stopped_without_a_prompt().await;
}

#[tokio::test(start_paused = true)]
async fn a_condemned_process_and_one_of_a_kind_stop_at_the_turn_end_that_starts_the_timer() {
    for case in ["reload", "superseded", "single_instance"] {
        let mut h = full(true, agent(true, case == "single_instance")).await;
        match case {
            "reload" => h.rig.bridge.mark_reload_stale(),
            "superseded" => h.rig.bridge.mark_superseded(),
            _ => {}
        }
        h.tab_leaves().await;
        assert!(h.rig.is_registered().await, "{case}: a turn runs");
        h.rig.turn_ends().await;
        h.stopped_without_a_prompt().await;
    }
}

/// The agent of [`agent`], whose goal is the account `spare`.
fn agent_with_accounts(handoff: bool) -> TestBridgeConfig {
    TestBridgeConfig {
        cc_profiles: Some(goal_for("test", &["spare", "main"])),
        ..agent(handoff, false)
    }
}

#[tokio::test(start_paused = true)]
async fn a_due_stop_waits_for_the_handoff_only_on_the_right_account() {
    for (handoff, account) in [(true, "spare"), (true, "main"), (false, "main")] {
        let mut h = full(handoff, agent_with_accounts(handoff)).await;
        let bridge = h.rig.bridge.clone();
        bridge.set_cc_profile_for_test(Some("spare"));
        h.rig.turn_ends().await;
        h.tab_leaves().await;
        assert!(h.stop_is_due());
        assert!(h.rig.is_registered().await);

        bridge.set_cc_profile_for_test(Some(account));
        // This must start a turn and leave the idle timer running.
        bridge.send_cc_only_system_text("an event").await.unwrap();
        h.rig.sent();
        h.rig.turn_ends().await;
        if handoff && account == "main" {
            h.stopped_without_a_prompt().await;
            assert_eq!(h.starts(), 0);
            continue;
        }
        assert!(h.rig.is_registered().await, "{handoff} {account}");
        h.idle_time_passes().await;
        assert!(h.prompt().contains("80%"), "{handoff} {account}");
        h.rig.turn_ends().await;
        if handoff {
            // One request without a handoff is all that the stop waits for.
            h.stopped_without_a_prompt().await;
            assert_eq!(h.starts(), 0);
        }
    }
}

/// No tab was ever open, as when only the bus woke the process.
#[tokio::test(start_paused = true)]
async fn with_no_stop_due_a_process_on_the_wrong_account_switches_and_is_asked_there() {
    let mut h = handoff_with(Start::Works, agent_with_accounts(true)).await;
    let bridge = h.rig.bridge.clone();
    bridge.set_cc_profile_for_test(Some("main"));
    h.host.resumes.store(true, Ordering::SeqCst);
    set_context_usage(&bridge, 80);
    h.rig.turn_ends().await;
    h.old_process_dies().await;
    until("the account has changed", async || {
        h.starts() == 1 && !bridge.swapping.load(Ordering::SeqCst)
    })
    .await;
    assert_eq!(bridge.cc_profile_name().as_deref(), Some("spare"));
    assert!(!h.stop_is_due());
    h.idle_time_passes().await;
    let sent = texts(&mut h.new).concat().concat();
    assert!(sent.contains("currently 80% full"), "{sent}");
    assert!(h.rig.sent().is_empty());
}

#[tokio::test(start_paused = true)]
async fn with_no_stop_due_an_agent_with_one_process_is_asked_like_any_other() {
    let mut h = handoff_with(Start::Works, agent(true, true)).await;
    set_context_usage(&h.rig.bridge, 80);
    for _ in 0..3 {
        h.rig.turn_ends().await;
        h.idle_time_passes().await;
        assert!(h.prompt().contains("currently 80% full"));
        h.rig.turn_ends().await;
        h.nothing_follows().await;
        h.bus_message_arrives().await;
    }
    assert!(h.rig.is_registered().await);
}

/// Nobody is watching, so the alert is all that tells of the crash.
#[tokio::test(start_paused = true)]
async fn a_crash_before_the_due_stop_raises_an_alert() {
    for prompted in [false, true] {
        let mut h = full(true, agent(true, false)).await;
        h.rig.turn_ends().await;
        h.tab_leaves().await;
        if prompted {
            h.idle_time_passes().await;
            h.prompt();
        }
        assert!(h.stop_is_due());
        h.rig.process_dies().await;
        h.rig.assert_alerts(1).await;
        assert!(!h.rig.is_registered().await);
    }
}

/// Somebody opens the conversation while the hook is asked.
struct TabComesBack;

impl IdleHook for TabComesBack {
    fn name(&self) -> &str {
        "tab-comes-back"
    }
    fn check<'a>(
        &'a self,
        bridge: &'a ActiveBridge,
    ) -> std::pin::Pin<Box<dyn Future<Output = Option<serde_json::Value>> + Send + 'a>> {
        Box::pin(async {
            bridge.add_subscriber(USER, "alice").await;
            None
        })
    }
    fn on_delivered(&self) {}
    fn on_resolved(&self) {}
    fn has_pending_work(&self) -> bool {
        true
    }
}

#[tokio::test(start_paused = true)]
async fn a_tab_that_comes_back_while_the_idle_hooks_run_keeps_the_process() {
    let h = full(true, agent(true, false)).await;
    set_context_usage(&h.rig.bridge, 10);
    h.rig.turn_ends().await;
    h.rig.bridge.register_idle_hook(Arc::new(TabComesBack));
    h.tab_leaves().await;
    assert!(!h.stop_is_due());
    assert!(h.rig.is_registered().await);
}
