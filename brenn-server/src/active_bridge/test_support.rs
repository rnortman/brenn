#![cfg(test)]
//! Shared test helpers used across active_bridge submodules' test blocks: bridge constructors with various service configurations, broadcast helpers, mount fixtures, and approval-request fixtures.

use std::sync::Arc;
use std::time::{Duration, Instant};

use brenn_cc::session::SessionEvent;
use brenn_cc::session::{ApprovalKind, ApprovalRequest};
use brenn_lib::config::{CompactionConfig, PathMapper};

use crate::active_bridge::test_fixtures::TestBridgeConfig;
use brenn_db::conversation;
use brenn_obs::alerting::{AlertDispatcher, noop_alert_dispatcher};
use brenn_ws_types::WsServerMessage;
use tokio::sync::broadcast::error::TryRecvError;
use tokio::sync::oneshot;
use tokio::sync::{broadcast, mpsc, watch};

use super::bridge_io::persist_incoming_message;
use super::cc_event_loop::cc_event_loop;
use super::compaction::{CompactionPhase, ContextUsage, handle_turn_completed};
use super::facts_delivery::due_at_start;
use super::user_send::{AcceptedSend, SendOrigin, accept_user_send};
use super::{ActiveBridge, ActiveBridges};

/// The conversation's send-budget row, `None` when no send has touched it.
pub(crate) async fn send_budget_row(bridge: &ActiveBridge) -> Option<u32> {
    let conn = bridge.db.lock().await;
    brenn_messaging_store::db::read_send_budget(&conn, bridge.conversation_id)
}

/// A one-model `model_usage_since_last_result` map stating `cost`.
pub(in crate::active_bridge) fn stated_cost_map(
    cost: f64,
) -> std::collections::BTreeMap<String, brenn_cc::protocol::incoming::ModelUsageEntry> {
    std::collections::BTreeMap::from([(
        "claude-sonnet-4-6".to_string(),
        brenn_cc::protocol::incoming::ModelUsageEntry {
            context_window: None,
            max_output_tokens: None,
            cost_usd: Some(cost),
            extra: serde_json::json!({}),
        },
    )])
}

/// Core no-spawn bridge constructor: runs the shared 5-step init
/// (db, user, conversation, broadcast channel, mpsc channel) and returns the
/// full superset of handles. Callers destructure what they need and add extras.
///
/// When `cfg.active_bridges` is `None` (the default), a fresh `ActiveBridges::new()`
/// is minted and returned. When `cfg.active_bridges` is `Some(registry)`, that
/// caller-supplied registry is used, enabling two bridges to share one `ActiveBridges`
/// instance in a single test (e.g. the cross-bridge isolation test). The resolved
/// registry is always returned as the last tuple element regardless of which path
/// was taken.
///
/// Parts A and B share `TestBridgeConfig`/`inject_for_test_full` but **not**
/// this helper — the automation helpers (`test_new_with_automation*`) own their
/// own `broadcast::channel(16)` and do not call `make_bridge_no_loop`.
pub(in crate::active_bridge) async fn make_bridge_no_loop(
    app_slug: &str,
    alert_dispatcher: AlertDispatcher,
    mut cfg: TestBridgeConfig,
) -> (
    Arc<ActiveBridge>,
    mpsc::Sender<SessionEvent>,
    mpsc::Receiver<SessionEvent>,
    broadcast::Receiver<WsServerMessage>,
    AlertDispatcher,
    ActiveBridges,
) {
    let db = crate::test_support::init_db_memory();
    // Honor a caller-supplied shared registry; mint a fresh one if None.
    let active_bridges = cfg.active_bridges.take().unwrap_or_default();

    let (user_id, conv_id) = {
        let conn = db.lock().await;
        let uid = brenn_db::auth::user::create_user(&conn, "testuser", "$argon2id$fake");
        let cid = conversation::create_conversation(&conn, uid, app_slug, false);
        (uid, cid)
    };

    let (broadcast_tx, broadcast_rx) = broadcast::channel(64);
    let (event_tx, event_rx) = mpsc::channel(64);
    // Pass the resolved registry directly via struct update — no mutation of cfg.
    // Clone the dispatcher onto the bridge; the original is still returned in the
    // tuple so callers (e.g. `test_bridge_with_dispatcher`) can wire a
    // `CountingAlerter` and assert on `&self`-handler-emitted security signals.
    let bridge = ActiveBridge::inject_for_test_full(
        user_id,
        conv_id,
        app_slug,
        db,
        broadcast_tx,
        alert_dispatcher.clone(),
        TestBridgeConfig {
            active_bridges: Some(active_bridges.clone()),
            cc_event_tx: Some(event_tx.clone()),
            ..cfg
        },
    );

    (
        bridge,
        event_tx,
        event_rx,
        broadcast_rx,
        alert_dispatcher,
        active_bridges,
    )
}

/// Helper: create a test bridge with event channels for testing event routing.
pub(in crate::active_bridge) async fn test_bridge() -> (
    Arc<ActiveBridge>,
    mpsc::Sender<SessionEvent>,
    broadcast::Receiver<WsServerMessage>,
    ActiveBridges,
) {
    let (alert_dispatcher, _handle) = noop_alert_dispatcher();
    test_bridge_with_dispatcher(alert_dispatcher).await
}

/// Core bridge constructor used by all test-bridge helpers.
///
/// Delegates init to `make_bridge_no_loop`, then spawns the event loop.
///
/// When `cfg.active_bridges` is `None` (the default for all current single-bridge
/// callers), a fresh per-bridge `ActiveBridges::new()` is minted. When it is
/// `Some(registry)`, the caller's registry is honored, enabling tests that need
/// two bridges in one shared registry. The resolved registry is always returned.
pub(in crate::active_bridge) async fn test_bridge_with_config(
    cfg: TestBridgeConfig,
    alert_dispatcher: AlertDispatcher,
) -> (
    Arc<ActiveBridge>,
    mpsc::Sender<SessionEvent>,
    broadcast::Receiver<WsServerMessage>,
    ActiveBridges,
) {
    let (bridge, event_tx, event_rx, broadcast_rx, alert_dispatcher, active_bridges) =
        make_bridge_no_loop("test", alert_dispatcher, cfg).await;
    tokio::spawn(cc_event_loop(event_rx, bridge.clone(), alert_dispatcher));
    (bridge, event_tx, broadcast_rx, active_bridges)
}

/// Variant of `test_bridge` that accepts a pre-built alert dispatcher so
/// tests can use a `CountingAlerter` to assert on alert dispatch.
pub(in crate::active_bridge) async fn test_bridge_with_dispatcher(
    alert_dispatcher: AlertDispatcher,
) -> (
    Arc<ActiveBridge>,
    mpsc::Sender<SessionEvent>,
    broadcast::Receiver<WsServerMessage>,
    ActiveBridges,
) {
    test_bridge_with_config(TestBridgeConfig::default(), alert_dispatcher).await
}

/// Receive the next broadcast message with a timeout.
pub(in crate::active_bridge) async fn recv_broadcast(
    rx: &mut broadcast::Receiver<WsServerMessage>,
) -> WsServerMessage {
    tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
        .await
        .expect("broadcast recv timed out")
        .expect("broadcast channel closed")
}

/// Subscribe to the event-loop epoch channel. Call BEFORE sending the event or
/// triggering the action under test. Await the returned receiver with
/// `await_fence` AFTER.
///
/// The two-step ordering is required: creating the fence after sending risks
/// the event loop advancing the epoch before `subscribe()` runs, causing
/// `changed()` to wait indefinitely for the next-next epoch.
///
/// **Failure mode:** If the fence is created after the action has already caused
/// an epoch increment (e.g., after consuming the action's broadcast with
/// `recv_broadcast`), `changed()` blocks until the next unrelated epoch increment
/// or the 2-second timeout — whichever comes first. Tests that consume a broadcast
/// before creating the fence are at risk of this: always create the fence before
/// sending the event, not after observing its effects.
pub(in crate::active_bridge) fn event_fence(bridge: &ActiveBridge) -> watch::Receiver<u64> {
    bridge.event_loop_epoch.subscribe()
}

/// Block until the event loop processes at least one event after the fence was
/// created. 2-second timeout matches `recv_broadcast`.
pub(in crate::active_bridge) async fn await_fence(mut rx: watch::Receiver<u64>) {
    tokio::time::timeout(std::time::Duration::from_secs(2), rx.changed())
        .await
        .expect("event loop did not process event within 2s")
        .expect("event loop epoch channel closed");
}

/// Block until the event loop has incremented the epoch `n` times past the
/// value when the fence was subscribed. Use when the action under test triggers
/// exactly `n` epoch increments (e.g. startup-drain + teardown = 2).
pub(in crate::active_bridge) async fn await_fence_n(mut rx: watch::Receiver<u64>, n: u64) {
    let target = *rx.borrow() + n;
    while *rx.borrow() < target {
        tokio::time::timeout(std::time::Duration::from_secs(2), rx.changed())
            .await
            .expect("event loop did not reach expected epoch within 2s")
            .expect("event loop epoch channel closed");
    }
}

/// Drain all available broadcast messages.
///
/// Panics on `Lagged` — a lagged receiver means the test channel is too small
/// or the code under test emitted unexpectedly many messages. Silently
/// swallowing lag would allow assertions to pass for the wrong reason.
pub(in crate::active_bridge) fn drain_broadcast(
    rx: &mut broadcast::Receiver<WsServerMessage>,
) -> Vec<WsServerMessage> {
    let mut msgs = Vec::new();
    loop {
        match rx.try_recv() {
            Ok(msg) => msgs.push(msg),
            Err(TryRecvError::Empty) => break,
            Err(TryRecvError::Lagged(n)) => panic!(
                "broadcast receiver lagged by {n} — test channel too small or drain emitted \
                 unexpectedly many messages"
            ),
            Err(TryRecvError::Closed) => break,
        }
    }
    msgs
}

/// Shut down a test event loop and drain its capturing alerter.
///
/// Drops both `AlertDispatcher` clones — the one held by `cc_event_loop` and the
/// one stored on `bridge.alert_dispatcher` — then awaits the drainer `handle`.
/// Both clones must be gone before the alert mpsc closes, otherwise
/// `handle.await` blocks forever. Awaiting also flushes pending broadcasts as a
/// side effect of the loop completing, so callers may `drain_broadcast`
/// afterward.
///
/// A death ends the loop, and only a death does: the bridge holds its own clone
/// of the event sender for profile swaps, so dropping this one leaves the
/// channel open. The death sent here is an intentional one — it fires no alert
/// and errors nothing, so an alert count asserted afterward is the caller's own.
/// It fails harmlessly when the caller already ended the loop with a death of
/// its own.
pub(in crate::active_bridge) async fn drop_and_drain_alerts(
    event_tx: mpsc::Sender<SessionEvent>,
    bridge: Arc<ActiveBridge>,
    handle: tokio::task::JoinHandle<()>,
) {
    // Flush first. The channel is FIFO, so once a marker event has been
    // processed every event the caller sent has been too — including a death
    // whose alert the caller is about to count. `UnrecognizedMessage` is the
    // marker because it alerts nothing (its alert fires in the reader task).
    // A send that fails means the caller already ended the loop.
    let fence = event_fence(&bridge);
    if event_tx
        .send(SessionEvent::UnrecognizedMessage {
            raw_line: "test-support flush marker".to_string(),
        })
        .await
        .is_ok()
    {
        await_fence(fence).await;
    }
    bridge
        .server_shutting_down
        .store(true, std::sync::atomic::Ordering::SeqCst);
    if event_tx
        .send(SessionEvent::Died(brenn_cc::error::CcError::SendFailed))
        .await
        .is_err()
    {
        tracing::debug!("event loop already ended; teardown has nothing to send a death to");
    }
    drop(event_tx);
    drop(bridge);
    handle.await.unwrap();
}

/// Helper: create a test bridge with a non-empty `allowed_users` list.
pub(in crate::active_bridge) async fn test_bridge_with_allowed_users(
    allowed_users: Vec<String>,
) -> (
    Arc<ActiveBridge>,
    mpsc::Sender<SessionEvent>,
    broadcast::Receiver<WsServerMessage>,
    ActiveBridges,
) {
    let (alert_dispatcher, _handle) = noop_alert_dispatcher();
    test_bridge_with_config(
        TestBridgeConfig {
            allowed_users,
            ..Default::default()
        },
        alert_dispatcher,
    )
    .await
}

/// Helper: create a shared test bridge (shared=true) for testing shared-bridge guards.
pub(in crate::active_bridge) async fn test_shared_bridge() -> (
    Arc<ActiveBridge>,
    mpsc::Sender<SessionEvent>,
    broadcast::Receiver<WsServerMessage>,
    ActiveBridges,
) {
    let (alert_dispatcher, _handle) = noop_alert_dispatcher();
    test_bridge_with_config(
        TestBridgeConfig {
            shared: true,
            ..Default::default()
        },
        alert_dispatcher,
    )
    .await
}

/// Asserts that `answer` refuses a call without `username` in a shared
/// conversation, and says why and what to do.
pub(in crate::active_bridge) fn assert_asks_for_username(answer: &serde_json::Value) {
    assert_eq!(answer["error"], "username_required", "{answer}");
    let hint = answer["hint"].as_str().expect("the refusal has a hint");
    assert!(hint.contains("`username`"), "{hint}");
    assert!(
        hint.contains("Several users share this conversation"),
        "{hint}"
    );
}

/// Overwrite `bridge.session` with `CcSession::dummy_for_test()`: alive flag = true,
/// send channel closed → all sends return `Err(CcError::SendFailed)`.
///
/// Composable: works after any bridge constructor. No broadcasts are emitted by the
/// overwrite, so a `broadcast::Receiver` subscribed before this call is safe for
/// post-action assertions.
pub(in crate::active_bridge) async fn install_failing_session(bridge: &Arc<ActiveBridge>) {
    let mut guard = bridge.session.lock().await;
    *guard = Some(brenn_cc::session::CcSession::dummy_for_test());
}

/// Push a line into the installed session's stderr tail.
///
/// Test sessions have no child writing to them, so their tail is empty and the
/// death and wedge reporters take their "nothing to attach" branch. Seeding one
/// is the only way to exercise the branch that actually carries CC's own error
/// text to the operator.
pub(in crate::active_bridge) async fn seed_session_stderr(bridge: &Arc<ActiveBridge>, line: &str) {
    let guard = bridge.session.lock().await;
    guard
        .as_ref()
        .expect("a session must be installed before seeding its stderr")
        .push_stderr_line_for_test(line);
}

/// Overwrite `bridge.session` with a session whose I/O tasks are installed but
/// whose reader task has already finished: `is_alive() = true`, `io_alive() =
/// false`. Reproduces the conv45 incident signature — the reader exited via the
/// "consumer gone" branch without flipping `alive` — so watchdog tests can
/// exercise the `!io_alive()` wedge predicate.
pub(in crate::active_bridge) async fn install_dead_io_session(bridge: &Arc<ActiveBridge>) {
    let mut guard = bridge.session.lock().await;
    *guard = Some(brenn_cc::session::CcSession::dummy_with_dead_io_for_test().await);
}

/// Overwrite `bridge.session` with `CcSession::recording_for_test()`: alive flag = true,
/// live outgoing channel — sends succeed and the returned receiver captures every
/// `OutgoingEnvelope` delivered to the session. Access the `CcOutgoing` via `.msg`;
/// the `.ack` sender (if present) may be resolved manually in tests exercising the
/// flush-ack path.
///
/// Composable: works after any bridge constructor.
pub(in crate::active_bridge) async fn install_recording_session(
    bridge: &Arc<ActiveBridge>,
) -> tokio::sync::mpsc::Receiver<brenn_cc::session::OutgoingEnvelope> {
    let (session, rx) = brenn_cc::session::CcSession::recording_for_test();
    let mut guard = bridge.session.lock().await;
    *guard = Some(session);
    rx
}

/// Overwrite `bridge.session` with `CcSession::stalling_for_test()`: alive flag = true,
/// live outgoing channel (cap 64), `auto_ack = false` — acks are held hostage.
///
/// Returns `rx` that receives every `OutgoingEnvelope`. Envelopes for acked sends carry
/// `ack: Some(tx)`; the test manually fires `tx.send(Ok(()))` to unblock the awaiting
/// `persist_broadcast_send`, or fires `Err` to simulate a flush failure, or drops `tx`
/// to simulate the writer task exiting (RecvError → flush failure).
///
/// Use this in tests validating the lock-release-before-await property: the
/// session lock is released after enqueue, so a second caller can proceed while the
/// first is blocked awaiting its ack.
pub(in crate::active_bridge) async fn install_stalling_session(
    bridge: &Arc<ActiveBridge>,
) -> tokio::sync::mpsc::Receiver<brenn_cc::session::OutgoingEnvelope> {
    let (session, rx) = brenn_cc::session::CcSession::stalling_for_test();
    let mut guard = bridge.session.lock().await;
    *guard = Some(session);
    rx
}

/// Helper: create a test bridge whose CC session is alive but immediately fails all sends.
///
/// Built on top of `test_bridge()`, then the session is overwritten with
/// `CcSession::dummy_for_test()` via `install_failing_session` (alive flag = true,
/// send channel closed → Err). The broadcast receiver is subscribed before the
/// session overwrite; no broadcasts are emitted during the overwrite, so it is safe
/// to use for post-action assertions.
pub(in crate::active_bridge) async fn test_bridge_with_failing_session() -> (
    Arc<ActiveBridge>,
    mpsc::Sender<SessionEvent>,
    broadcast::Receiver<WsServerMessage>,
    ActiveBridges,
) {
    let (bridge, event_tx, broadcast_rx, active_bridges) = test_bridge().await;
    install_failing_session(&bridge).await;
    (bridge, event_tx, broadcast_rx, active_bridges)
}

/// Helper: create a test bridge with cwd set (for artifact tests).
pub(in crate::active_bridge) async fn test_bridge_with_cwd(
    cwd: &str,
) -> (
    Arc<ActiveBridge>,
    mpsc::Sender<SessionEvent>,
    broadcast::Receiver<WsServerMessage>,
) {
    test_bridge_with_cwd_and_mounts(cwd, vec![]).await
}

/// Helper: create a test bridge with cwd and a list of repo mounts.
/// Delegates to `test_bridge_with_cwd_and_mounts_and_mapper` with `PathMapper::Identity`.
pub(in crate::active_bridge) async fn test_bridge_with_cwd_and_mounts(
    cwd: &str,
    mounts: Vec<brenn_lib::config::ResolvedMount>,
) -> (
    Arc<ActiveBridge>,
    mpsc::Sender<SessionEvent>,
    broadcast::Receiver<WsServerMessage>,
) {
    test_bridge_with_cwd_and_mounts_and_mapper(cwd, mounts, PathMapper::Identity).await
}

// -----------------------------------------------------------------------
// Device virtual tool integration tests
// -----------------------------------------------------------------------

/// Helper: create a real device row + device_users membership and return the device_id.
pub(in crate::active_bridge) async fn create_test_device_for_user(
    db: &brenn_db::Db,
    user_id: i64,
    user_agent: &str,
) -> i64 {
    let conn = db.lock().await;
    let resolved =
        brenn_db::auth::device::resolve_or_create_device(&conn, None, user_id, user_agent);
    resolved.id
}

/// The bus messages that the conversation's rows record as sent, oldest first.
pub(crate) async fn sent_messages(
    bridge: &ActiveBridge,
) -> Vec<brenn_render::bus_messages::SentMessage> {
    let conn = bridge.db.lock().await;
    brenn_db::conversation::get_messages(&conn, bridge.conversation_id)
        .iter()
        .filter(|row| row.msg_type == brenn_db::conversation::BUS_SENT)
        .map(|row| serde_json::from_str(&row.payload).expect("a sent message"))
        .collect()
}

/// Build an `ApprovalRequest` for a `PostToolUse` of the given tool.
///
/// `tool_response` is the stub's content array,
/// `[{"type": "text", "text": "__NOOP__"}]`, the form observed from CC 2.1.357.
///
/// Each call gets a fresh `tool_use_id` (`use_post_<n>`), as CC gives each
/// tool call its own, so a test may send several on one bridge. See
/// [`post_tool_use_req_with_id`] for a caller-chosen `tool_use_id`.
pub(crate) fn post_tool_use_req(tool_name: &str, tool_input: serde_json::Value) -> ApprovalRequest {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    post_tool_use_req_with_id(tool_name, tool_input, &format!("use_post_{n}"))
}

/// Build an `ApprovalRequest` for a `PostToolUse` of the given tool with the
/// given `tool_use_id`, for tests that track several calls on one bridge.
///
/// `request_id` is `req_{tool_use_id}`; `callback_id` is `cb1`; the response
/// is the `__NOOP__` content array, as in [`post_tool_use_req`].
pub(crate) fn post_tool_use_req_with_id(
    tool_name: &str,
    tool_input: serde_json::Value,
    tool_use_id: &str,
) -> ApprovalRequest {
    let (tx, _rx) = oneshot::channel();
    ApprovalRequest {
        request_id: format!("req_{tool_use_id}"),
        kind: ApprovalKind::PostToolUse {
            callback_id: "cb1".into(),
            tool_name: tool_name.to_string(),
            tool_input,
            tool_use_id: tool_use_id.to_string(),
            tool_response: serde_json::json!([{"type": "text", "text": "__NOOP__"}]),
        },
        response_tx: tx,
    }
}

/// A CC `user` message carrying one `tool_result` block built from `block`.
pub(crate) fn tool_result_msg(
    block: serde_json::Value,
) -> brenn_cc::protocol::incoming::UserMessage {
    brenn_cc::protocol::incoming::UserMessage {
        message: serde_json::json!({"role": "user", "content": [block]}),
        uuid: None,
        session_id: None,
        tool_use_result: None,
        extra: serde_json::json!({}),
        attribution: brenn_cc::protocol::incoming::SubagentFields::default(),
    }
}

/// Build an `ApprovalRequest` for a `PreToolUse` of the given tool.
///
/// Fixture IDs: `req1` / `cb1` / `use1`. `tool_input` is `{}`.
///
/// Shared by `send`, `automation_intercept`, and `pwa_push_intercept`
/// test modules.
pub(crate) fn pre_tool_use_req(tool_name: &str) -> ApprovalRequest {
    let (tx, _rx) = oneshot::channel();
    ApprovalRequest {
        request_id: "req1".into(),
        kind: ApprovalKind::PreToolUse {
            callback_id: "cb1".into(),
            tool_name: tool_name.to_string(),
            tool_input: serde_json::json!({}),
            tool_use_id: "use1".to_string(),
        },
        response_tx: tx,
    }
}

/// Panics if `msg` is not `CcOutgoing::User` or contains no `Text` block.
pub(in crate::active_bridge) fn user_text(envelope: &brenn_cc::session::OutgoingEnvelope) -> &str {
    match &envelope.msg {
        brenn_cc::protocol::CcOutgoing::User { message } => message
            .content
            .iter()
            .find_map(|b| match b {
                brenn_cc::protocol::outgoing::UserContentBlock::Text { text } => {
                    Some(text.as_str())
                }
                _ => None,
            })
            .expect("CcOutgoing::User must contain a Text block"),
        other => panic!("expected CcOutgoing::User, got: {other:?}"),
    }
}

/// Build an RW `ResolvedMount` with both a host and container path.
/// Used in containerized-bridge tests.
pub(in crate::active_bridge) fn mk_rw_mount_with_container(
    host_path: std::path::PathBuf,
    container_path: std::path::PathBuf,
) -> brenn_lib::config::ResolvedMount {
    brenn_lib::config::ResolvedMount {
        slug: "test-repo".to_string(),
        host_path,
        container_path: Some(container_path),
        access: brenn_lib::config::AccessLevel::ReadWrite,
        auto_pull: false,
        is_working_dir: false,
        primary: false,
    }
}

/// Variant of `test_bridge_with_cwd_and_mounts` that sets a custom `PathMapper`.
///
/// Delegates to `test_bridge_with_config` and records `cwd` via a post-construction
/// `conversation::set_init_metadata` call.
pub(in crate::active_bridge) async fn test_bridge_with_cwd_and_mounts_and_mapper(
    cwd: &str,
    mounts: Vec<brenn_lib::config::ResolvedMount>,
    path_mapper: PathMapper,
) -> (
    Arc<ActiveBridge>,
    mpsc::Sender<SessionEvent>,
    broadcast::Receiver<WsServerMessage>,
) {
    let (alert_dispatcher, _handle) = noop_alert_dispatcher();
    let (bridge, event_tx, broadcast_rx, _active_bridges) = test_bridge_with_config(
        TestBridgeConfig {
            mounts,
            path_mapper,
            ..Default::default()
        },
        alert_dispatcher,
    )
    .await;

    {
        let conn = bridge.db.lock().await;
        conversation::set_init_metadata(&conn, bridge.conversation_id, "sonnet", cwd);
    }

    (bridge, event_tx, broadcast_rx)
}

/// The standard compaction thresholds of the tests: percentages only.
pub(in crate::active_bridge) fn thresholds() -> CompactionConfig {
    CompactionConfig {
        reminder_pct: 60,
        soft_pct: 75,
        red_pct: 80,
        hard_pct: 95,
        reminder_tokens: None,
        soft_tokens: None,
        red_tokens: None,
        hard_tokens: None,
        idle_duration: Duration::from_secs(300),
    }
}

/// Set `bridge.context_usage` to a synthetic fill at `pct` percent
/// (`pct * 2000` tokens against a 200_000-token window).
///
/// Shared by the trigger, compaction, and watchdog test modules — the single
/// source of truth for the `pct → ContextUsage` derivation.
pub(in crate::active_bridge) fn set_context_usage(bridge: &ActiveBridge, pct: u8) {
    *bridge.context_usage.lock().expect("context_usage lock") = Some(ContextUsage {
        current_tokens: pct as u64 * 2000,
        max_tokens: 200_000,
        usage_pct: pct,
        checked_at: Instant::now(),
    });
}

/// Set `bridge.compaction` to `WaitingForIdle` with a long-running timer.
///
/// Shared by tests that need to assert on the WaitingForIdle cancellation postcondition
/// (`send_outgoing_cancels_waiting_for_idle`, `send_message_cancels_waiting_for_idle`,
/// `compaction_pre_tool_use_allowed_during_waiting_for_idle`, and any future additions).
/// Spawns a 9999-second sleep as the idle timer so the test runs without the timer firing.
pub(in crate::active_bridge) async fn set_waiting_for_idle(bridge: &ActiveBridge) {
    let mut state = bridge.compaction.lock().await;
    state.phase = CompactionPhase::WaitingForIdle;
    // Simulate a timer by spawning a long sleep.
    state.idle_timer = Some(tokio::spawn(async {
        tokio::time::sleep(Duration::from_secs(9999)).await;
    }));
}

/// The registered bridge of an agent with [`thresholds`], idle over the soft one
/// with the idle timer running. The receiver has what CC is given.
pub(crate) async fn bridge_with_running_idle_timer(
    (user_id, conversation_id): (i64, i64),
    app_slug: &str,
    db: brenn_db::Db,
    apps: brenn_lib::config::AppTable,
    active_bridges: &ActiveBridges,
) -> (
    Arc<ActiveBridge>,
    mpsc::Receiver<brenn_cc::session::OutgoingEnvelope>,
) {
    let (broadcast_tx, _) = broadcast::channel(64);
    let alerts = noop_alert_dispatcher().0;
    let bridge = ActiveBridge::inject_for_test_full(
        user_id,
        conversation_id,
        app_slug,
        db,
        broadcast_tx,
        alerts.clone(),
        TestBridgeConfig {
            apps: Some(apps),
            active_bridges: Some(active_bridges.clone()),
            compaction_config: Some(thresholds()),
            ..Default::default()
        },
    );
    active_bridges.insert(conversation_id, bridge.clone()).await;
    let sent = install_recording_session(&bridge).await;
    set_context_usage(&bridge, 80);
    let result = serde_json::from_value(serde_json::json!({"is_error": false, "num_turns": 1}));
    handle_turn_completed(&bridge, &result.unwrap(), &alerts).await;
    assert!(matches!(
        bridge.compaction.lock().await.phase,
        CompactionPhase::WaitingForIdle
    ));
    (bridge, sent)
}

/// The registered bridge of a conversation whose CC is in a turn, with its event
/// loop running. With `stop_due`, the last tab has left it. The handle ends with
/// the event loop.
pub(crate) async fn bridge_in_a_turn(
    (user_id, conversation_id): (i64, i64),
    app_slug: &str,
    db: brenn_db::Db,
    alerts: AlertDispatcher,
    active_bridges: &ActiveBridges,
    stop_due: bool,
) -> (mpsc::Sender<SessionEvent>, tokio::task::JoinHandle<()>) {
    let (broadcast_tx, _) = broadcast::channel(64);
    let (events, event_rx) = mpsc::channel(64);
    let bridge = ActiveBridge::inject_for_test_full(
        user_id,
        conversation_id,
        app_slug,
        db,
        broadcast_tx,
        alerts.clone(),
        TestBridgeConfig {
            active_bridges: Some(active_bridges.clone()),
            cc_event_tx: Some(events.clone()),
            ..Default::default()
        },
    );
    active_bridges.insert(conversation_id, bridge.clone()).await;
    install_failing_session(&bridge).await;
    bridge.set_cc_busy("test turn");
    if stop_due {
        bridge.add_subscriber(user_id, "alice").await;
        bridge.remove_subscriber(user_id).await;
    }
    assert_eq!(
        bridge
            .drain_on_idle
            .load(std::sync::atomic::Ordering::SeqCst),
        stop_due
    );
    (
        events,
        tokio::spawn(cc_event_loop(event_rx, bridge, alerts)),
    )
}

/// `cc_text` as typed into a browser by a user without a message prefix.
pub(in crate::active_bridge) fn typed_turn(cc_text: &str) -> AcceptedSend<'_> {
    AcceptedSend {
        text: cc_text,
        cc_text: cc_text.to_string(),
        extra_blocks: Vec::new(),
        sender_user_id: 1,
        sender_tz: Some("UTC"),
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

/// Stores a chat message and sends it, or holds it.
pub(in crate::active_bridge) async fn type_message(bridge: &Arc<ActiveBridge>, text: &str) {
    assert_eq!(accept_user_send(bridge, typed_turn(text)).await, None);
}

/// Stores `text` as a reply of the primary agent.
pub(in crate::active_bridge) async fn assistant_says(bridge: &ActiveBridge, text: &str) {
    let payload = serde_json::json!({
        "uuid": "u",
        "message": {"role": "assistant", "content": [{"type": "text", "text": text}]},
    });
    persist_incoming_message(bridge, "assistant", None, None, &payload).await;
}

/// The bridge that follows `old` for its conversation, with a recording session
/// that resumes the stored one, or is new without one.
pub(in crate::active_bridge) async fn next_bridge(
    old: &ActiveBridge,
) -> (
    Arc<ActiveBridge>,
    mpsc::Sender<SessionEvent>,
    broadcast::Receiver<WsServerMessage>,
    mpsc::Receiver<brenn_cc::session::OutgoingEnvelope>,
) {
    let (broadcast_tx, chat) = broadcast::channel(64);
    let (events, event_rx) = mpsc::channel(64);
    let bridge = ActiveBridge::inject_for_test_full(
        old.user_id,
        old.conversation_id,
        "test",
        old.db.clone(),
        broadcast_tx,
        noop_alert_dispatcher().0,
        TestBridgeConfig {
            apps: Some(old.apps.clone()),
            context_facts_dir: old.context_facts_dir.clone(),
            ..Default::default()
        },
    );
    {
        let conn = bridge.db.lock().await;
        let resumed = conversation::get_conversation(&conn, bridge.conversation_id).cc_session_id;
        bridge.restart_facts_delivery(due_at_start(
            bridge.context_handoff.as_ref(),
            &conn,
            bridge.conversation_id,
            resumed.as_deref(),
        ));
    }
    let sent = install_recording_session(&bridge).await;
    tokio::spawn(cc_event_loop(
        event_rx,
        bridge.clone(),
        noop_alert_dispatcher().0,
    ));
    (bridge, events, chat, sent)
}
