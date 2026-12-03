//! Off-loop WASM consumer dispatch task.
//!
//! One task per `[[wasm_consumer]]`. Each task owns its consumer's
//! `ProcessorComponent` + a `Notify` clone and runs a serialized drain loop:
//!
//!   1. Mount activation: run one drain step unconditionally, which is the
//!      crash-recovery trigger.
//!   2. `loop { drain_fully(); notified.await; }` — coalesced wakes.
//!
//! The task never invokes the guest via the unified dispatcher (`dispatch_row`
//! gates Wasm rows to `spawn_eager_wake`, never calls `deliver` for them); it is
//! the sole owner of guest invocation for its slug, which is what makes the
//! serialized-drain invariant hold.
//!
//! Nothing here reads a server type — a server edit must not re-run these tests.

use std::collections::HashMap;
use std::sync::Arc;

mod mqtt;
pub use mqtt::mqtt_publisher_over;

use chrono::{DateTime, Utc};

use brenn_activation::sync::{SyncAnswer, SyncRefusal, sync_request};
use brenn_envelope::MessageBody;
use brenn_envelope::addressing::TOOL_REQUEST_INPUT_PORT;
use brenn_lib::messaging::config::{ActivationPacing, WasmInputPort, WasmOutputPort};
use brenn_lib::messaging::{ParticipantId, Urgency};
use brenn_lib::token_bucket::{TokenBucket, TokenBucketOutcome};
use brenn_messaging::{
    Messenger, MountDebt, Wake, WasmBatchFailure, WasmMqtt, WasmMqttPublish, WasmPublish,
};
use brenn_messaging_store::store::{DeferralOutcome, MessageSeq, instant_of, release_time_of};
use brenn_obs::alerting::{AlertDispatcher, AlertSeverity};
use brenn_obs::security::{SecurityEventType, log_component_security_event};
use brenn_tool_registry::{ProvidedRequest, ProviderRuntime};
use brenn_wasm::ProcessorDeferredOp;
use brenn_wasm::{
    GuestAlertSeverity, HostActivation, HostDeferredEntry, HostDeferredWindow, HostPortWindow,
    PROCESSOR_MAX_DIAG_BYTES, ProcessorAlerter, ProcessorComponent, ProcessorMqtt,
    ProcessorOutcome, ProcessorUrgency,
};
use tokio::sync::Notify;
use tokio::time::Instant;
use tracing::{error, info, warn};
use uuid::Uuid;

/// Map a `ProcessorUrgency` (from `brenn-wasm`) to the messaging `Urgency` type.
///
/// 1:1 ladder mapping; exists to decouple the WASM-boundary enum from the
/// messaging enum so `brenn-wasm` does not depend on `brenn-lib`.
fn processor_urgency_to_messaging(u: ProcessorUrgency) -> Urgency {
    match u {
        ProcessorUrgency::VeryLow => Urgency::VeryLow,
        ProcessorUrgency::Low => Urgency::Low,
        ProcessorUrgency::Normal => Urgency::Normal,
        ProcessorUrgency::High => Urgency::High,
    }
}

/// Apply an activation's buffered deferred-message control ops (defer-cancel /
/// defer-edit).
///
/// Each op names a message by `(port, index)`. `index` resolves against
/// `deferred_ids` — the identities captured in this activation's drain-time
/// snapshot — so a message released between drain and flush is targeted by the
/// identity the guest saw, never retargeted by index. The guest host validated
/// the port binding and the index range at buffer time against the very window
/// captured here, so an unbound port or an index outside the captured snapshot is
/// a host invariant violation (the two disagree about the delivered window) and
/// panics. A [`DeferralOutcome::NotDeferred`] is a target past its release time
/// at flush: logged with that instant and this flush's `now`, not a failure.
/// The instant is what tells the two ways to get here apart — a target that
/// matured between the drain and the flush, which any component can lose, and a
/// component acting on an entry its own deferred window already showed as due,
/// which the doctrine forbids. A [`DeferralOutcome::WrongSender`] is the same class of
/// violation as a bad index — the snapshot this host built named a message parked
/// under someone else — and panics too.
pub async fn apply_deferred_ops(
    cfg: &WasmConsumerConfig,
    sender: &str,
    deferred_ids: &HashMap<String, Vec<Uuid>>,
    ops: &[ProcessorDeferredOp],
    now: DateTime<Utc>,
) {
    for op in ops {
        let (port, index) = match op {
            ProcessorDeferredOp::Cancel { port, index } => (port, *index),
            ProcessorDeferredOp::Edit { port, index, .. } => (port, *index),
        };
        let out = cfg
            .outputs
            .iter()
            .find(|o| &o.port == port)
            .unwrap_or_else(|| {
                panic!(
                    "wasm_dispatch: deferred op names unbound port {port:?} — the guest host must \
                 reject an unbound port at buffer time"
                )
            });
        let uuid = *deferred_ids
            .get(port)
            .and_then(|ids| ids.get(index as usize))
            .unwrap_or_else(|| {
                panic!(
                    "wasm_dispatch: deferred op index {index} out of range for port {port:?} \
                     snapshot — the guest host validated it against this same window"
                )
            });
        let outcome = match op {
            ProcessorDeferredOp::Cancel { .. } => {
                cfg.messenger
                    .cancel_deferred_for_sender(&out.channel_address, sender, uuid, now)
                    .await
            }
            ProcessorDeferredOp::Edit {
                body,
                deliver_after,
                ..
            } => {
                let release_at = deliver_after.map(instant_of);
                cfg.messenger
                    .edit_deferred_for_sender(
                        &out.channel_address,
                        sender,
                        uuid,
                        body.clone(),
                        release_at,
                        now,
                    )
                    .await
            }
        };
        match outcome {
            DeferralOutcome::Applied => {}
            DeferralOutcome::NotDeferred { deliver_after } => {
                cfg.messenger
                    .record_deferred_control_race(&cfg.slug, &out.channel_address);
                info!(
                    slug = %cfg.slug,
                    port = %port,
                    deliver_after = ?deliver_after,
                    now = %now,
                    "wasm_dispatch: deferred control op is a no-op — the target is past its \
                     release time at flush"
                );
            }
            DeferralOutcome::WrongSender => panic!(
                "wasm_dispatch: deferred op names message {uuid} on {} parked by another sender \
                 — the snapshot this host built for {} carried an id it does not own",
                out.channel_address, cfg.slug
            ),
        }
    }
}

/// Configuration for a single WASM consumer dispatch task.
///
/// `Clone` because the config is moved into its task: restarting a consumer over
/// the same component, messenger and ports needs a second one, which is what a
/// remount is.
#[derive(Clone)]
pub struct WasmConsumerConfig {
    pub slug: String,
    pub component: Arc<ProcessorComponent>,
    pub notify: Arc<Notify>,
    pub messenger: Arc<Messenger>,
    pub alert_dispatcher: AlertDispatcher,
    /// Resolved input ports for this consumer (one per subscribed channel).
    pub inputs: Vec<WasmInputPort>,
    /// Resolved output ports for this consumer (one per bound publish channel).
    pub outputs: Vec<WasmOutputPort>,
    /// The `sync` port vocabulary this consumer's specification declares. A
    /// request naming anything else is a caller that bypassed the static
    /// checks, which is why [`drain_step_sync`] asserts on it rather than
    /// refusing.
    pub sync_ports: std::collections::BTreeSet<String>,
    /// Per-component activation pacing. The consumer task builds its
    /// `ActivationPacer` (a `TokenBucket` over activations) from this and gates
    /// every drain step through it.
    pub activation_pacing: ActivationPacing,
    /// The process's pending provided-tool calls, `Some` iff this consumer
    /// provides tools. A failed activation answers at once every pending call
    /// whose request it was handed as new.
    pub provider: Option<Arc<ProviderRuntime>>,
}

/// Per-consumer activation pacing gate.
///
/// Wraps a `TokenBucket` over *activations* (capacity = `burst`, one token
/// refilled per `min_period`) plus episode-based throttle hysteresis owned here —
/// not the bucket's own per-window signals, which would close and reopen on every
/// single paced activation under a sustained flood and spam the logs.
///
/// The gate **delays** activations, it never drops them: when the bucket is empty
/// `admit` sleeps one `min_period` and then proceeds. It is the sole owner of the
/// bucket (task-local, no locking); nothing else consumes tokens.
struct ActivationPacer {
    bucket: TokenBucket,
    pacing: ActivationPacing,
    /// Consumer slug — attributes the throttle security event/alert. Owned by the
    /// pacer (captured at construction) rather than read from the config on every
    /// `admit`, so the gate needs no `WasmConsumerConfig` reference: the only
    /// state it touches is its own.
    slug: String,
    /// Alert sink for the once-per-process throttle-entry page.
    /// A cheap `AlertDispatcher` clone; shares the process-lifetime dedup set.
    alert_dispatcher: AlertDispatcher,
    /// `Some` while activations are being delayed (a throttle episode is open);
    /// `None` when unthrottled. Drives entry/exit logging exactly once per episode.
    episode: Option<ThrottleEpisode>,
}

/// State for one open throttle episode (unthrottled → throttled → unthrottled).
struct ThrottleEpisode {
    /// Number of activations delayed since this episode opened.
    delayed: u64,
    /// When this episode opened (tokio clock, for paused-time compatibility).
    started: Instant,
}

impl ActivationPacer {
    fn new(pacing: ActivationPacing, slug: String, alert_dispatcher: AlertDispatcher) -> Self {
        // capacity = burst, one token per min_period. Config resolve validates
        // both `burst >= 1` and `min_period >= 1ms`, but enforce both invariants
        // at the value's own boundary too, so a construction that ever bypasses
        // resolve fails fast *clearly* here: a zero interval panics in
        // `TokenBucket::new`, and a zero capacity would make the bucket unable to
        // ever grant — every `try_consume` denies, so `admit` would sleep and then
        // fire its post-sleep assert with a misleading "invariant violation"
        // message that blames the soundness argument rather than the bad config.
        assert!(
            pacing.burst >= 1,
            "ActivationPacer::new: burst must be >= 1 (got {}) for slug {slug:?}",
            pacing.burst,
        );
        Self {
            bucket: TokenBucket::new(pacing.burst, pacing.min_period, 1),
            pacing,
            slug,
            alert_dispatcher,
            episode: None,
        }
    }

    /// Admit one activation, delaying (never dropping) when the bucket is empty.
    /// Called before every `drain_step` (the mount activation + each notified wake).
    /// Blocks for at most ~`min_period` per call.
    async fn admit(&mut self) {
        match self.bucket.try_consume() {
            TokenBucketOutcome::Granted | TokenBucketOutcome::GrantedAfterSuppression { .. } => {
                // Admitted without delay. If a throttle episode was open, close it
                // (this is the first unthrottled activation after the flood). The
                // bucket's own suppression signals are ignored — we track episodes
                // ourselves.
                self.close_episode();
            }
            TokenBucketOutcome::Denied { .. } => {
                // Bucket empty: this activation is delayed. Open a throttle episode
                // (once per unthrottled → throttled transition; logs + alerts), then
                // sleep one refill interval and retry.
                self.open_episode();
                // `open_episode` leaves an episode open unconditionally; a missing
                // one is a broken invariant, not a stat to silently undercount —
                // fail fast (matches the same-function post-sleep assert below).
                self.episode
                    .as_mut()
                    .expect("open_episode leaves an episode open")
                    .delayed += 1;
                tokio::time::sleep(self.pacing.min_period).await;
                // The post-sleep consume MUST grant: `refill_amount = 1`, a full
                // `refill_interval` has elapsed on the same `tokio::time` clock the
                // bucket reads, and this bucket is task-local (nothing else consumes
                // from it), so a full interval's refill is always available. A
                // denial here is an invariant violation — fail-fast (panic).
                let retry = self.bucket.try_consume();
                assert!(
                    matches!(
                        retry,
                        TokenBucketOutcome::Granted
                            | TokenBucketOutcome::GrantedAfterSuppression { .. }
                    ),
                    "ActivationPacer::admit: post-sleep try_consume denied ({retry:?}) for \
                     slug {:?} — the bucket refills 1 token per min_period, a full interval \
                     elapsed on the tokio clock, and the bucket is task-local; a denial is an \
                     invariant violation",
                    self.slug,
                );
            }
        }
    }

    /// Open a throttle episode on the unthrottled → throttled transition:
    /// `warn!` + component security event + a once-per-process phone alert
    /// No-op if an episode is already open.
    fn open_episode(&mut self) {
        if self.episode.is_some() {
            return;
        }
        let burst = self.pacing.burst;
        let min_period_ms = self.pacing.min_period.as_millis() as u64;
        warn!(
            slug = %self.slug,
            burst,
            min_period_ms,
            "wasm_dispatch: activation pacing engaged — consumer is being throttled"
        );
        // Component-attributed security event (no `ip`; fail2ban never matches —
        // the "attacker" is an out-of-tree guest, not a bannable peer).
        let detail = format!("burst={burst} min_period_ms={min_period_ms}");
        log_component_security_event(
            SecurityEventType::WasmActivationThrottled,
            &self.slug,
            &detail,
        );
        // Phone alert once per process per slug. Dedup key is namespaced
        // `component:<slug>:...`, matching the existing component-attributed alert
        // convention (`signal_publish_denial`, `obs::security`), so component
        // dedup keys share one shape. Title must be stable
        // (`Security: wasm_activation_throttled`) so the per-slug key keys the slot
        // correctly. A runaway loop alerts exactly once; the security
        // log still records each episode.
        self.alert_dispatcher.alert_once_per_process(
            AlertSeverity::Warning,
            format!("Security: {}", SecurityEventType::WasmActivationThrottled),
            &format!("component:{}:activation_throttled", self.slug),
            format!(
                "WASM consumer {} is being activation-throttled: sustained activation rate \
                 capped at 1 per {min_period_ms} ms after a burst of {burst}. Likely a \
                 self-echo/runaway loop or an over-active consumer. Deliveries are delayed, \
                 not dropped.",
                self.slug
            ),
        );
        self.episode = Some(ThrottleEpisode {
            delayed: 0,
            started: Instant::now(),
        });
    }

    /// Close an open throttle episode on the first unthrottled activation after a
    /// flood: `info!` with the delayed count + episode duration. No-op if no
    /// episode is open. Fires on the next wake after the flood stops, which may be
    /// much later — the entry alert is the actionable signal.
    fn close_episode(&mut self) {
        if let Some(ep) = self.episode.take() {
            info!(
                slug = %self.slug,
                delayed = ep.delayed,
                episode_ms = ep.started.elapsed().as_millis() as u64,
                "wasm_dispatch: activation pacing episode ended"
            );
        }
    }
}

// TODO(guest-alert-damping): every guest alert is forwarded undamped; a
// guest reporting a persistent fault floods the shared limiter.
/// Bridge from `ProcessorAlerter` to the host's `AlertDispatcher`.
///
/// Wraps a per-component child `AlertDispatcher` (pre-seeded with `wasm_slug`
/// context) and the component slug. Title is host-prefixed so a guest cannot
/// impersonate another component or a host alert source.
pub struct DispatcherAlerter {
    dispatcher: AlertDispatcher,
    slug: String,
}

impl DispatcherAlerter {
    pub fn new(dispatcher: AlertDispatcher, slug: String) -> Self {
        Self { dispatcher, slug }
    }
}

impl ProcessorAlerter for DispatcherAlerter {
    fn alert(&self, severity: GuestAlertSeverity, title: &str, body: &str) {
        let alert_severity = match severity {
            GuestAlertSeverity::Info => AlertSeverity::Info,
            GuestAlertSeverity::Warning => AlertSeverity::Warning,
            GuestAlertSeverity::Critical => AlertSeverity::Critical,
        };
        // Title is host-prefixed so a guest cannot impersonate another component
        // or a host alert source. `alert()` (not `try_alert()`) panics on a dead
        // alert task — invariant violation; fail-fast preserved.
        self.dispatcher.alert(
            alert_severity,
            format!("WASM {}: {title}", self.slug),
            body.to_string(),
        );
    }
}

/// A running consumer task and the stop signal that ends it.
///
/// The loop is process-lifetime by default and unsupervised — a panic is logged
/// and Critical-alerted by the global panic hook, and manual restart is the
/// decided mitigation, so do NOT add per-task supervision. What this handle
/// adds is the one orderly exit: a holder that means to take the consumer out
/// of service signals `stop` and awaits `join`, which resolves once the loop has
/// finished whatever drain step it was in.
pub struct ConsumerHandle {
    /// Send `true` to end the loop. Dropping the sender ends it too: a receiver
    /// whose sender is gone reads the closure as the signal.
    pub stop: tokio::sync::watch::Sender<bool>,
    pub join: tokio::task::JoinHandle<()>,
}

impl ConsumerHandle {
    /// Signal the loop and wait for it to finish its current step.
    ///
    /// Unbounded on purpose: the step is a guest activation under
    /// `epoch_interruption` and fuel, so a runaway traps rather than spins, and
    /// the caller wants the step's publishes to have gone out before it treats
    /// the consumer as gone. A guest that wedges anyway wedges this await, which
    /// the caller reports rather than works around.
    ///
    /// A task that had already died of a panic before the stop was sent is
    /// treated as stopped: its death was logged and `Critical`-alerted when it
    /// happened, an operator taking the consumer out of service is the accepted
    /// response to that, and re-raising a panic from before this call would
    /// unwind the stopper for something the stopper did not do.
    ///
    /// # Panics
    ///
    /// If the task panicked *during* the stop, re-raising its panic here — the
    /// loop's death is a host bug and the stopper is the first thing positioned
    /// to see it.
    pub async fn stop_and_join(self) {
        let died_before_the_stop = self.join.is_finished();
        // The send fails only when the task is already gone, which is the state
        // the send is asking for.
        let _ = self.stop.send(true);
        match self.join.await {
            Ok(()) => {}
            Err(join) if join.is_panic() && died_before_the_stop => error!(
                error = %join,
                "wasm_dispatch: consumer task had already died before it was stopped; treating \
                 it as stopped"
            ),
            Err(join) if join.is_panic() => std::panic::resume_unwind(join.into_panic()),
            Err(join) => panic!("wasm_dispatch: consumer task ended abnormally: {join}"),
        }
    }
}

/// One sync call waiting to be served by a consumer's task.
///
/// The request half of the facility on this host: a caller hands one of these
/// to the consumer's own loop, which is the sole owner of guest invocation for
/// its slug, and blocks on `reply`. That is the whole re-entrancy story on the
/// backend — a request is served between two drain steps, never inside one.
pub struct SyncRequest {
    /// The declared `sync` port of the target the request is addressed to.
    pub port: String,
    /// The request body, which becomes the one envelope in that port's window.
    pub body: MessageBody,
    /// The slugs already running in this call's chain, caller-first. The target
    /// appearing in it would be a cycle the document was supposed to refuse.
    pub chain: Vec<String>,
    /// Where the answer goes. Answered exactly once, after the activation's own
    /// flush on the ok path.
    pub reply: tokio::sync::oneshot::Sender<SyncAnswer>,
}

/// Why one drain step is running.
///
/// The two causes assemble the same activation and differ in one thing each:
/// the gate may decide there is nothing to do, and a request may not be
/// refused — somebody is blocked on it.
enum Cause {
    /// The async gate: a mount is owed, or a bound port is ready. May assemble
    /// nothing at all.
    Gate(MountDebt),
    /// A sync call. Always assembles, and always answers.
    Sync(SyncRequest),
}

/// How many unserved sync requests a consumer's task will hold before a caller
/// waits to hand one over.
///
/// A sender that has to wait is not backpressure on anything: the caller of a
/// sync call is blocked on the reply regardless, so waiting to be enqueued and
/// waiting to be served are the same wait. The bound exists so a runaway caller
/// cannot grow this queue without limit.
const SYNC_REQUEST_QUEUE_DEPTH: usize = 32;

/// Mint the request channel one consumer's callers and its task share.
///
/// Both halves are minted together and away from either end, because the sender
/// is registered with the router before the task that owns the receiver exists.
#[must_use]
pub fn sync_request_channel() -> (
    tokio::sync::mpsc::Sender<SyncRequest>,
    tokio::sync::mpsc::Receiver<SyncRequest>,
) {
    tokio::sync::mpsc::channel(SYNC_REQUEST_QUEUE_DEPTH)
}

/// The blob seam a consumer holding the `blobs` grant is loaded with, or
/// `None` when `messenger` has no blob store.
///
/// `retain` blocks on [`Messenger::retain_blob`] through the runtime handle
/// captured here, from the guest's blocking thread: a blob nothing holds is
/// `None`, and any other error panics. `create` is the store's own. Here
/// rather than beside the host's other seams so this crate's suites drive the
/// production body instead of a copy of it.
///
/// # Panics
///
/// If no tokio runtime is entered — the handle is captured here, not at the
/// call.
#[must_use]
pub fn blob_host_over(messenger: &Arc<Messenger>) -> Option<brenn_wasm::BlobHostFn> {
    use brenn_messaging_store::blob::{BlobError, BlobHold, BlobStore, BlobWriter};

    struct MessengerBlobs {
        messenger: Arc<Messenger>,
        store: Arc<BlobStore>,
        handle: tokio::runtime::Handle,
    }
    impl brenn_wasm::BlobHost for MessengerBlobs {
        fn retain(&self, id: &brenn_envelope::BlobId) -> Option<BlobHold> {
            match self.handle.block_on(self.messenger.retain_blob(id)) {
                Ok(hold) => Some(hold),
                Err(BlobError::NotFound) => None,
                Err(e) => panic!("retaining blob {id} for a component: {e}"),
            }
        }

        fn create(&self, content_type: &str) -> Result<BlobWriter, BlobError> {
            self.store.create(content_type)
        }
    }
    let store = messenger.blob_store()?.clone();
    Some(Arc::new(MessengerBlobs {
        messenger: messenger.clone(),
        store,
        handle: tokio::runtime::Handle::current(),
    }))
}

/// Spawn the off-loop dispatch task for one WASM consumer.
///
/// `sync_rx` is the receiving half of [`sync_request_channel`] — the task is its
/// sole owner, which is what serializes a sync call against every other
/// activation of the same consumer. It is not a [`WasmConsumerConfig`] field
/// because that value is cloned to remount a consumer over the same component
/// and ports, and a receiver has exactly one owner.
pub fn spawn_wasm_consumer_task(
    cfg: WasmConsumerConfig,
    sync_rx: tokio::sync::mpsc::Receiver<SyncRequest>,
) -> ConsumerHandle {
    let (stop, stop_rx) = tokio::sync::watch::channel(false);
    let join = tokio::spawn(async move { run_consumer(cfg, sync_rx, stop_rx).await });
    ConsumerHandle { stop, join }
}

/// Main body of the consumer task. Delivers the mount activation, then enters
/// the drain loop.
async fn run_consumer(
    cfg: WasmConsumerConfig,
    mut sync_rx: tokio::sync::mpsc::Receiver<SyncRequest>,
    mut stop: tokio::sync::watch::Receiver<bool>,
) {
    let subscriber = ParticipantId::for_wasm(&cfg.slug);

    // Per-component activation pacer. Every drain step — the mount activation
    // and each notified wake — is admitted through this single gate, so the
    // mount and external eager wakes are all paced. The bucket starts full, so
    // the mount activation and any burst below `burst` never delay.
    let mut pacer = ActivationPacer::new(
        cfg.activation_pacing,
        cfg.slug.clone(),
        cfg.alert_dispatcher.clone(),
    );

    // The mount activation: this consumer's task starting is the host putting
    // the instance into service, and every mount is owed one activation whether
    // or not a bound channel happens to hold anything. A mount activation
    // windows every allowed port, so undelivered rows left by a prior crash and
    // the backlog a reload primed both arrive in it — and it is what a
    // component with nothing but a self-tick chain arms from.
    pacer.admit().await;
    drain(&cfg, &subscriber, Cause::Gate(MountDebt::Owed), NO_OVERRIDE).await;

    // Serialized drain loop, woken by external eager wakes (`spawn_eager_wake`).
    // A wake sets a one-permit flag; any wakes that arrive during a drain step
    // coalesce into one pending permit and the next iteration consumes it. Two
    // drain steps for the same consumer never overlap.
    //
    // The stop arm is the only exit. It is armed on the wait and not around the
    // step: a step that has begun is owed to whoever published into it, so its
    // publishes go out and the loop leaves afterwards.
    loop {
        let cause = tokio::select! {
            () = cfg.notify.notified() => Cause::Gate(MountDebt::Settled),
            // A closed-and-empty request channel disables this arm rather than
            // ending the loop: the stop signal is the only exit, and a consumer
            // whose callers have all gone still serves its bound inputs.
            Some(req) = sync_rx.recv() => Cause::Sync(req),
            result = stop.changed() => {
                // Either a signal or a dropped sender: both mean nobody is
                // holding this consumer in service any more.
                if result.is_err() || *stop.borrow_and_update() {
                    info!(slug = %cfg.slug, "wasm_dispatch: consumer task stopping");
                    refuse_pending_sync_requests(&cfg.slug, &mut sync_rx);
                    return;
                }
                continue;
            }
        };
        pacer.admit().await;
        drain(&cfg, &subscriber, cause, NO_OVERRIDE).await;
    }
}

/// Answer every request this task will never serve, on its way out.
///
/// A caller blocked on a consumer that left service is owed the fact, not a
/// wait that ends when its own process does. The channel is closed first, so a
/// request racing the stop fails at the send and the caller API turns that into
/// the same refusal.
fn refuse_pending_sync_requests(
    slug: &str,
    sync_rx: &mut tokio::sync::mpsc::Receiver<SyncRequest>,
) {
    sync_rx.close();
    while let Ok(req) = sync_rx.try_recv() {
        let port = req.port.clone();
        if req
            .reply
            .send(SyncAnswer::Refused(SyncRefusal::Unregistered))
            .is_err()
        {
            info!(
                slug = %slug,
                port = %port,
                "wasm_dispatch: a pending sync caller had already gone when its consumer stopped"
            );
        }
    }
}

/// One drain step: assemble a multi-port activation snapshot → invoke guest once
/// → dispose.
///
/// `mount` is where this consumer stands with the activation every mount is
/// owed: `Owed` for the first step of a consumer task, `Settled` for every step
/// after it. A `Wake::Mount` step windows every allowed port whatever it holds,
/// so it can carry nothing new; a `Wake::Delivery` step always carries
/// something.
///
/// [`drain_step_sync`] is the other cause, and shares this whole body.
///
/// Returns immediately (no-op) when `load_activation_snapshot` returns `None`
/// (the mount debt is settled and no triggering port has pending rows).
///
/// Single-scan design: `load_activation_snapshot` performs one subscriber-scoped
/// pending-push scan under one DB lock hold covering all K input ports (AC 7).
pub async fn drain_step(cfg: &WasmConsumerConfig, subscriber: &ParticipantId, mount: MountDebt) {
    drain(cfg, subscriber, Cause::Gate(mount), NO_OVERRIDE).await;
}

/// Limits one test activation runs under in place of the production ones.
///
/// One at a time: the component offers no entry that overrides more than one.
#[cfg(any(test, feature = "testutils"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivationLimits {
    /// The fuel grant, and the epoch deadline in ticks of the processor's
    /// epoch clock.
    Fuel { fuel: u64, epoch_ticks: u64 },
    /// `numerator / denominator` of the production fuel grant for the
    /// activation, under the production epoch deadline.
    FuelShare { numerator: u64, denominator: u64 },
    /// The guest's memory limit in bytes.
    Memory(usize),
}

/// [`drain_step`] with the activation run under `limits` — test use only.
///
/// Every other step of the drain is the production one; only the guest's
/// fuel and epoch deadline, or its memory limit, are replaced.
#[cfg(any(test, feature = "testutils"))]
pub async fn drain_step_with_limits(
    cfg: &WasmConsumerConfig,
    subscriber: &ParticipantId,
    mount: MountDebt,
    limits: ActivationLimits,
) {
    drain(cfg, subscriber, Cause::Gate(mount), Some(limits)).await;
}

/// The limits override a drain step carries: always none outside test builds.
#[cfg(any(test, feature = "testutils"))]
type LimitsOverride = Option<ActivationLimits>;
#[cfg(not(any(test, feature = "testutils")))]
type LimitsOverride = ();

#[cfg(any(test, feature = "testutils"))]
const NO_OVERRIDE: LimitsOverride = None;
#[cfg(not(any(test, feature = "testutils")))]
const NO_OVERRIDE: LimitsOverride = ();

/// Run one activation on the component, under the override when there is one.
///
/// An override drops `inbound_chain`: only the async gate takes one, and an
/// async activation starts a chain of its own.
#[cfg(any(test, feature = "testutils"))]
fn run_activation(
    component: &ProcessorComponent,
    activation: HostActivation,
    inbound_chain: Vec<String>,
    limits: LimitsOverride,
) -> ProcessorOutcome {
    match limits {
        None => component.handle_in_chain(activation, inbound_chain),
        Some(ActivationLimits::Fuel { fuel, epoch_ticks }) => {
            component.handle_with_limits(activation, epoch_ticks, fuel)
        }
        Some(ActivationLimits::FuelShare {
            numerator,
            denominator,
        }) => component.handle_with_fuel_share(activation, numerator, denominator),
        Some(ActivationLimits::Memory(bytes)) => {
            component.handle_with_memory_limit(activation, bytes)
        }
    }
}

#[cfg(not(any(test, feature = "testutils")))]
fn run_activation(
    component: &ProcessorComponent,
    activation: HostActivation,
    inbound_chain: Vec<String>,
    (): LimitsOverride,
) -> ProcessorOutcome {
    component.handle_in_chain(activation, inbound_chain)
}

/// One sync-call drain step: assemble the same activation with the request
/// windowed last, invoke the guest once, dispose, and answer the caller.
///
/// The answer is sent after the ok arm's flush, never before: a caller that has
/// the reply has the callee's publishes too.
pub async fn drain_step_sync(
    cfg: &WasmConsumerConfig,
    subscriber: &ParticipantId,
    request: SyncRequest,
) {
    drain(cfg, subscriber, Cause::Sync(request), NO_OVERRIDE).await;
}

async fn drain(
    cfg: &WasmConsumerConfig,
    subscriber: &ParticipantId,
    cause: Cause,
    limits: LimitsOverride,
) {
    // Step 1: assemble the multi-port snapshot. It is fixed before the guest
    // runs, but the ports are windowed one after another, not at one instant:
    // a publish landing between two port reads can be in the later port's
    // window and missing from the earlier one's.
    // The gate returns None when the debt is settled and no triggering input has
    // pending rows → no activation. A request has no gate in front of it: the
    // caller is already blocked, every allowed port is windowed as an owed
    // mount's is, and the debt this settles is settled by the activation
    // happening at all.
    let (wake, snapshots, mut sync) = match cause {
        Cause::Gate(mount) => {
            let Some((wake, snapshots)) = cfg
                .messenger
                .load_activation_snapshot(subscriber, &cfg.inputs, mount)
                .await
            else {
                return;
            };
            (wake, snapshots, None)
        }
        Cause::Sync(req) => {
            // Both are caller bugs, not guest input: a native caller names a
            // port the specification declares, and a component caller is wired
            // by a document that refused cycles. Reaching either means the
            // static checks and this host disagree about the wiring, which is
            // not a state to carry on from.
            assert!(
                cfg.sync_ports.contains(&req.port),
                "wasm_dispatch: sync request for {} names port {:?}, which its specification \
                 does not declare sync",
                cfg.slug,
                req.port
            );
            assert!(
                !req.chain.contains(&cfg.slug),
                "wasm_dispatch: sync request for {} arrives with {} already in its own call \
                 chain ({:?}) — the document's acyclicity check was bypassed",
                cfg.slug,
                cfg.slug,
                req.chain
            );
            // The request body becomes the one envelope in the fabricated
            // window, so it takes the deployment's body cap. Without this the
            // request side would be the one path into a window that no cap
            // guards.
            let cap = cfg.component.max_payload_bytes();
            assert!(
                brenn_activation::sync::within_body_cap(req.body.as_bytes(), cap),
                "wasm_dispatch: sync request for {} on port {:?} carries {} bytes, over the \
                 deployment's {cap}-byte body cap — a caller may not hand a guest an envelope \
                 its own host would refuse to publish",
                cfg.slug,
                req.port,
                req.body.len(),
            );
            // A callee that reads only text has no way to read a non-text
            // request. Refused before anything advances, so the callee does not
            // run and its ports are as they were.
            if !req.body.is_text() && !cfg.component.contract().carries_non_text_bodies() {
                let refusal = SyncRefusal::TextOnlyTarget;
                info!(
                    slug = %cfg.slug,
                    "wasm_dispatch: {}",
                    refusal.describe(&cfg.slug, &req.port)
                );
                answer_sync(&cfg.slug, Some(req), SyncAnswer::Refused(refusal));
                return;
            }
            let snapshots = cfg
                .messenger
                .load_sync_activation_snapshot(subscriber, &cfg.inputs)
                .await;
            (Wake::Sync, snapshots, Some(req))
        }
    };

    // What the guest is handed: everything new on a delivery, and whatever the
    // ports hold on a mount, which may be nothing at all.
    let carried_new = snapshots.iter().any(|s| s.new_len() > 0);
    // A mount is owed whatever its ports hold; a delivery is caused by new
    // messages and cannot have none. The second is an invariant of the store and
    // the gate, not a condition, so it is checked on every build: a delivery with
    // nothing new means the snapshot disagrees with the positions it was read
    // from, and continuing would disposition an activation against messages
    // nobody can name.
    assert!(
        wake != Wake::Delivery || carried_new,
        "drain_step: a delivery snapshot has no port with new messages — invariant violated"
    );
    debug_assert_eq!(
        snapshots.len(),
        cfg.inputs.len(),
        "drain_step: snapshot len {} != inputs len {}",
        snapshots.len(),
        cfg.inputs.len()
    );

    // Step 2: advance every port's position over the window it just served,
    // BEFORE the guest executes. At-most-once; a crash between here and the
    // guest completing means the batch is gone (decided semantics).
    //
    // Each channel advances on its own, so the grain is per channel, not per
    // activation: a crash between two iterations leaves the advanced ports
    // passed and the rest unseen, and the next activation carries only the
    // remainder. The guest has not run at this point, so nothing is delivered
    // twice — a multi-port batch can simply arrive split.
    //
    // What the advance passed unserved is this port's `dropped` figure, so the
    // count the guest reads names exactly what its own window skipped — nothing
    // arrives an activation late and there is no delta to keep.
    let mut dropped_per_port: Vec<u64> = Vec::with_capacity(snapshots.len());
    for (snap, input) in snapshots.iter().zip(&cfg.inputs) {
        let Some((through, seen_floor)) = snap.advance_span() else {
            dropped_per_port.push(0);
            continue;
        };
        // A WASM port's position outlives every activation — no dynamic
        // unsubscribe path targets a WASM subscriber — so a span produced by
        // the read above and refused here is a wiring bug: a port that was
        // never attached, or one advanced while sampled.
        let outcome = cfg
            .messenger
            .advance_subscriber(
                &snap.channel_address,
                subscriber,
                through,
                seen_floor,
                input.sub.noise,
            )
            .await
            .unwrap_or_else(|| {
                panic!(
                    "wasm dispatch: no position for {} on {} to advance",
                    subscriber.as_str(),
                    snap.channel_address
                )
            });
        dropped_per_port.push(outcome.dropped);
    }

    // Step 3: assemble one window per snapshot. The envelopes go to the
    // component as they are; lowering them to what its contract reads is the
    // component's host's business.
    let mut ports: Vec<HostPortWindow> = snapshots
        .iter()
        .zip(&dropped_per_port)
        .map(|(snap, dropped)| {
            let envelopes: Vec<_> = snap
                .entries
                .iter()
                .map(|(_, env)| Arc::clone(env))
                .collect();

            HostPortWindow {
                port: snap.port.clone(),
                envelopes,
                new_from: snap.new_from as u32,
                dropped: *dropped,
            }
        })
        .collect();

    // One clock read for both the deferred-view boundary and the guest's `now`,
    // so a component's view of what is still deferred agrees with the clock it is
    // handed to compute new release times against.
    let now = Utc::now();
    // A guest has no clock; it computes deliver_after from this value.
    let now_ms =
        u64::try_from(now.timestamp_millis()).expect("system clock is before the Unix epoch");

    // Scoped to this component's `wasm:<slug>` sender identity: a shared output
    // channel still shows only this component's schedule.
    let sender = subscriber.as_str();
    let mut deferred: Vec<HostDeferredWindow> = Vec::with_capacity(cfg.outputs.len());
    // Per output port, the message identities behind each deferred-window entry,
    // in the same index order the guest sees. Captured at drain so a
    // `defer-cancel`/`defer-edit` names the identity the guest actually saw — a
    // message that releases between here and flush cannot be retargeted by index.
    let mut deferred_ids: HashMap<String, Vec<Uuid>> = HashMap::with_capacity(cfg.outputs.len());
    // TODO(substrate-deferred-view-count-shortcut): this queries every bound
    // output port's deferred view per activation; for a durable port that is a
    // SQL read under the db mutex, paid even when nothing is parked. Short-circuit
    // the empty case with a maintained per-channel deferred count.
    for out in &cfg.outputs {
        let parked = cfg
            .messenger
            .deferred_view_for_sender(&out.channel_address, sender)
            .await;
        let entries: Vec<HostDeferredEntry> = parked
            .iter()
            .enumerate()
            .map(|(i, dm)| HostDeferredEntry {
                index: i as u32,
                payload: Arc::clone(&dm.envelope),
                deliver_after: release_time_of(dm.release_at),
            })
            .collect();
        deferred_ids.insert(
            out.port.clone(),
            parked.iter().map(|dm| dm.message_uuid()).collect(),
        );
        deferred.push(HostDeferredWindow {
            port: out.port.clone(),
            entries,
        });
    }

    // The request rides last in `ports`, in a window of its own that no channel
    // backs: one envelope, all of it new, nothing dropped. Minted here because
    // this is the edge that reads entropy and the clock; `now` is the same
    // single reading the rest of the assembly used.
    if let Some(req) = &sync {
        let request = sync_request(&cfg.slug, &req.port, req.body.clone(), Uuid::new_v4(), now);
        ports.push(HostPortWindow {
            port: req.port.clone(),
            envelopes: vec![Arc::new(request)],
            new_from: 0,
            dropped: 0,
        });
    }

    let activation = HostActivation {
        ports,
        deferred,
        now: Some(now_ms),
        sync: sync.as_ref().map(|req| req.port.clone()),
    };

    // Step 4: invoke the guest. CPU-bound → spawn_blocking.
    //
    // The chain a request arrived with is handed on: a peer this activation
    // calls is told every slug already running above it, which is how a cycle
    // the document was supposed to refuse is recognized. An async activation
    // starts a chain of its own.
    let inbound_chain = sync.as_ref().map_or_else(Vec::new, |req| req.chain.clone());
    let component = cfg.component.clone();
    let join_result = tokio::task::spawn_blocking(move || {
        run_activation(&component, activation, inbound_chain, limits)
    })
    .await;
    let outcome = match join_result {
        Ok(outcome) => outcome,
        Err(join_err) => {
            // Format the channel list for the JoinError context (best-effort, pre-panic).
            let channel_list: Vec<&str> = cfg
                .inputs
                .iter()
                .map(|inp| inp.sub.channel_address.as_str())
                .collect();
            error!(
                slug = %cfg.slug,
                channels = ?channel_list,
                %join_err,
                "wasm_dispatch: spawn_blocking task died (JoinError)"
            );
            cfg.alert_dispatcher.try_alert(
                AlertSeverity::Critical,
                format!("WASM consumer {} task died", cfg.slug),
                format!(
                    "Consumer handle task panicked (JoinError). \
                     slug={} channels={channel_list:?}\n{join_err}",
                    cfg.slug
                ),
            );
            panic!("wasm_dispatch: spawn_blocking join error: {join_err}");
        }
    };

    // Step 5: disposition (activation-scoped). Positions already advanced above.
    match outcome {
        ProcessorOutcome::Ok {
            publishes,
            deferred_ops,
            reply,
        } => {
            // `now` is the same drain-time instant the deferred view was taken
            // against, keeping the snapshot boundary consistent.
            apply_deferred_ops(cfg, sender, &deferred_ids, &deferred_ops, now).await;
            // A defer-edit can move a release time earlier than the dispatcher's
            // current sleep target (computed before this flush); wake it so an
            // edited-to-now message releases immediately rather than at the next
            // unrelated kick or the poll interval. Kicks are cheap and coalesced,
            // so an unconditional wake whenever any op ran is fine.
            if !deferred_ops.is_empty() {
                cfg.messenger.dispatch_kick();
            }
            if !publishes.is_empty() {
                let wasm_publishes: Vec<WasmPublish<'_>> = publishes
                    .iter()
                    .map(|p| WasmPublish {
                        channel_address: &p.channel_address,
                        body: p.body.clone(),
                        urgency: processor_urgency_to_messaging(p.urgency),
                        reply_to: p.reply_to.as_deref(),
                        // Representability was validated at buffer time
                        // (`do_publish`), where the guest still held the error
                        // channel, so a non-representable value here is a host
                        // invariant violation, not guest input.
                        deliver_after: p.deliver_after.map(|ms| {
                            DateTime::<Utc>::from_timestamp_millis(
                                i64::try_from(ms)
                                    .expect("deliver_after was range-validated at buffer time"),
                            )
                            .expect("deliver_after was range-validated at buffer time")
                        }),
                        attachments: &p.attachments,
                        message_id: p.message_id,
                        parameters: p.parameters.clone(),
                        mqtt: p.mqtt.as_ref().map(|stated| match stated {
                            ProcessorMqtt::Publish(m) => WasmMqtt::Publish(WasmMqttPublish {
                                client: &m.target.client,
                                topic: &m.target.topic,
                                options: mqtt::mqtt_options(&m.target, &m.props),
                                response_topic: m.response_topic.as_deref(),
                            }),
                            ProcessorMqtt::Port(options) => WasmMqtt::Port(*options),
                        }),
                    })
                    .collect();
                cfg.messenger
                    .publish_from_wasm(&cfg.slug, &wasm_publishes)
                    .await;
            }
            // Log per-port batch sizes on success.
            let port_batches: Vec<(&str, usize)> = cfg
                .inputs
                .iter()
                .zip(snapshots.iter())
                .map(|(inp, snap)| (inp.port.as_str(), snap.new_len()))
                .collect();
            info!(
                slug = %cfg.slug,
                wake = ?wake,
                ports = ?port_batches,
                publish_count = publishes.len(),
                "wasm_dispatch: activation consumed successfully"
            );
            // After the flush, never before: a caller holding the reply holds a
            // callee whose publishes have already gone out.
            answer_sync(&cfg.slug, sync.take(), SyncAnswer::Ok(reply));
        }
        ProcessorOutcome::Err(err) => {
            let diag =
                brenn_common::sanitize_untrusted_str(&format!("{err:?}"), PROCESSOR_MAX_DIAG_BYTES);
            let triggering_summary = format_triggering_summary(&snapshots);
            warn!(
                slug = %cfg.slug,
                wake = ?wake,
                triggering_ports = ?triggering_summary,
                diagnostic = %diag,
                "wasm_dispatch: guest returned error — quarantining activation"
            );
            cfg.alert_dispatcher.alert(
                AlertSeverity::Warning,
                format!(
                    "WASM consumer {} {} activation failed (err)",
                    cfg.slug,
                    wake_word(wake)
                ),
                format!("{}\ndiagnostic={diag}", triggering_summary.join("\n")),
            );
            record_activation_failure(cfg, subscriber, &snapshots, wake, carried_new, "err", &diag)
                .await;
            fail_delivered_requests(cfg, &snapshots, &diag);
            answer_sync(&cfg.slug, sync.take(), SyncAnswer::Err(diag));
        }
        ProcessorOutcome::Trap(msg) => {
            let diag = brenn_common::sanitize_untrusted_str(&msg, PROCESSOR_MAX_DIAG_BYTES);
            let triggering_summary = format_triggering_summary(&snapshots);
            warn!(
                slug = %cfg.slug,
                wake = ?wake,
                triggering_ports = ?triggering_summary,
                trap = %diag,
                "wasm_dispatch: guest trapped — quarantining activation"
            );
            cfg.alert_dispatcher.alert(
                AlertSeverity::Warning,
                format!(
                    "WASM consumer {} {} activation trapped",
                    cfg.slug,
                    wake_word(wake)
                ),
                format!("{}\ntrap={diag}", triggering_summary.join("\n")),
            );
            record_activation_failure(
                cfg,
                subscriber,
                &snapshots,
                wake,
                carried_new,
                "trap",
                &diag,
            )
            .await;
            fail_delivered_requests(cfg, &snapshots, &diag);
            answer_sync(&cfg.slug, sync.take(), SyncAnswer::Trap);
        }
    }
    debug_assert!(
        sync.is_none(),
        "drain: a sync-call activation finished without answering its caller"
    );
}

/// Hand one answer back, when this activation had a caller.
///
/// A send that fails is a caller that went away while its callee ran — the
/// answer has nowhere to go and nothing is owed, which is the one outcome here
/// that is neither a bug nor worth an alert.
fn answer_sync(slug: &str, request: Option<SyncRequest>, answer: SyncAnswer) {
    let Some(request) = request else {
        return;
    };
    let port = request.port.clone();
    if request.reply.send(answer).is_err() {
        info!(
            slug = %slug,
            port = %port,
            "wasm_dispatch: sync caller had gone before its answer was ready"
        );
    }
}

/// How a wake kind reads in an alert title and a warn line.
///
/// A mount activation that fails is the error path an operator meets at every
/// boot and every reload converge, and it writes no failure rows — the alert and
/// the warn line are the whole record, so they have to say which kind of
/// activation died. Without it a mount over empty windows is indistinguishable
/// from an ordinary delivery whose ports happened to carry nothing new.
fn wake_word(wake: Wake) -> &'static str {
    match wake {
        Wake::Mount => "mount",
        Wake::Delivery => "delivery",
        Wake::Sync => "sync call",
    }
}

/// Quarantine the messages a failed activation consumed, if it consumed any.
///
/// A mount activation can carry nothing new. Nothing was consumed then, so there
/// is no message to quarantine and `build_activation_failure_refs` has no
/// message ids to name — the alert and the log above are the whole record. The
/// failure rows exist to say which messages a component choked on, not that it
/// choked.
async fn record_activation_failure(
    cfg: &WasmConsumerConfig,
    subscriber: &ParticipantId,
    snapshots: &[brenn_messaging::PortSnapshot],
    wake: Wake,
    carried_new: bool,
    disposition: &'static str,
    diag: &str,
) {
    // A mount and a sync call can both legitimately carry nothing new. A
    // delivery that reaches here without `carried_new` would mean the assertion
    // in `drain` was bypassed; skipping its rows would hide the bug.
    if wake != Wake::Delivery && !carried_new {
        return;
    }
    let backing = collect_failure_backing(snapshots);
    debug_assert!(
        !backing.is_empty(),
        "drain_step: collect_failure_backing returned empty for an activation that carried new \
         messages — invariant violated"
    );
    let failures = build_activation_failure_refs(&backing, subscriber, disposition, diag);
    cfg.messenger
        .record_wasm_activation_failure(&failures)
        .await;
}

// TODO(provider-result-activation-trap-strands-request): a result handed new
// to a failed activation fails no request; its caller waits out the ceiling.
/// Answer `internal` every provided-tool call whose request a failed activation
/// was handed as new.
///
/// The provider will not answer those requests: their only delivery as new was
/// to this activation. Ids already completed, expired or from before a restart
/// are not pending and are left alone. A request handed only as context was
/// delivered as new to an earlier activation, which may still answer it from a
/// later one, so it is not failed here.
///
/// # Panics
///
/// If a new envelope on the request port is not a [`ProvidedRequest`]: the host
/// builds every body on that channel, so one that does not parse is a host bug.
fn fail_delivered_requests(
    cfg: &WasmConsumerConfig,
    snapshots: &[brenn_messaging::PortSnapshot],
    diag: &str,
) {
    let Some(runtime) = &cfg.provider else {
        return;
    };
    let ids: Vec<String> = snapshots
        .iter()
        .filter(|snap| snap.port == TOOL_REQUEST_INPUT_PORT)
        .flat_map(|snap| snap.new_entries())
        .map(|(_, env)| match env.body.as_text().map(ProvidedRequest::parse) {
            Some(Ok(request)) => request.id,
            None => panic!(
                "BUG: wasm_dispatch: request {} on {}'s {TOOL_REQUEST_INPUT_PORT:?} port is not \
                 text ({}) — the host builds every body on that channel",
                env.message_id,
                cfg.slug,
                env.body.summary()
            ),
            Some(Err(err)) => panic!(
                "BUG: wasm_dispatch: request {} on {}'s {TOOL_REQUEST_INPUT_PORT:?} port is not \
                 a provided-tool request ({err}) — the host builds every body on that channel",
                env.message_id, cfg.slug
            ),
        })
        .collect();
    if ids.is_empty() {
        return;
    }
    runtime.fail_delivered(&cfg.slug, &ids, diag);
}

fn format_triggering_summary(snapshots: &[brenn_messaging::PortSnapshot]) -> Vec<String> {
    snapshots
        .iter()
        .filter(|s| s.new_len() > 0)
        .map(|s| {
            let new = s.new_entries();
            let first = new
                .first()
                .map(|(_, e)| e.message_id.to_string())
                .unwrap_or_default();
            let last = new
                .last()
                .map(|(_, e)| e.message_id.to_string())
                .unwrap_or_default();
            format!(
                "channel={} batch={} first={first} last={last}",
                s.channel_address,
                new.len()
            )
        })
        .collect()
}

/// Owned backing for one per-port failure record; WasmBatchFailure borrows from this.
struct PortFailureBacking {
    channel: String,
    first_message_id: String,
    last_message_id: String,
    /// The retention seqs this port's batch spanned, oldest first.
    seq_span: (MessageSeq, MessageSeq),
}

/// Build owned backing + `WasmBatchFailure` slices for all triggering ports in a
/// failed activation. The backing Vec must stay alive as long as the returned
/// `WasmBatchFailure` refs are used — both are returned together and consumed
/// in the same call to `record_wasm_activation_failure`.
fn build_activation_failure_refs<'a>(
    backing: &'a [PortFailureBacking],
    subscriber: &'a ParticipantId,
    outcome: &'static str,
    diagnostic: &'a str,
) -> Vec<WasmBatchFailure<'a>> {
    backing
        .iter()
        .map(|b| WasmBatchFailure {
            channel: &b.channel,
            subscriber,
            first_message_id: &b.first_message_id,
            last_message_id: &b.last_message_id,
            seq_span: b.seq_span,
            outcome,
            diagnostic,
        })
        .collect()
}

fn collect_failure_backing(snapshots: &[brenn_messaging::PortSnapshot]) -> Vec<PortFailureBacking> {
    snapshots
        .iter()
        .filter(|s| s.new_len() > 0)
        .map(|s| {
            let new = s.new_entries();
            let fid = new
                .first()
                .map(|(_, e)| e.message_id.to_string())
                .unwrap_or_default();
            let lid = new
                .last()
                .map(|(_, e)| e.message_id.to_string())
                .unwrap_or_default();
            PortFailureBacking {
                channel: s.channel_address.clone(),
                first_message_id: fid,
                last_message_id: lid,
                seq_span: s
                    .new_seq_span()
                    .expect("wasm_dispatch: a triggering port has a new span"),
            }
        })
        .collect()
}

#[cfg(any(test, feature = "testutils"))]
pub mod tests;
