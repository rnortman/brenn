//! The front door: what the platform half holds, and what it may ask for
//! without waiting.
//!
//! [`crate::turn`] says what happens to a page and [`crate::runner`] performs it,
//! but neither can be called from the DOM listener, the log path or the resize
//! observer that actually produce the asking. Those run on the platform half's
//! own stack, synchronously, at rates the kernel does not bound. So the seam
//! between them is a set of channels and a snapshot: [`SurfaceHandle`] composes
//! one command and hands it over, and [`SurfaceGate`] answers the questions a
//! publish can be refused for before it costs anything.
//!
//! # Four channels, three contracts
//!
//! - **Control** — mounts, unmounts, the kernel's own confined planes, the close.
//!   Kernel-produced and low-rate, so a full channel is a kernel bug and panics.
//! - **Publish** — one component's publish, answered later by
//!   [`crate::session::Event::PublishResult`]. A full channel is answered
//!   synchronously with [`PublishReject::Busy`]: one component out-running its own
//!   publishes must not kill the page.
//! - **Alert** and **telemetry** — best-effort. A full or closed channel drops the
//!   command silently, because both already drop when there is no attachment, and
//!   a paging event must not be starved by a publish flood.
//!
//! Error reports ride the publish channel: a report *is* an ordinary publish on
//! an ordinary channel, and giving it its own channel would give an error-looping
//! component a second budget to flood from.
//!
//! # Why there is a gate at all
//!
//! The page answers every publish authoritatively, and it will refuse an unbound
//! port, an oversized body and an unconfigured attachment whether or not this
//! layer looks first. The gate exists so a component flooding refusals pays for
//! them on its own stack instead of filling the publish channel and the event
//! sink with doomed traffic. It is a snapshot, re-taken from the page rather than
//! composed here, and it is never the source of truth: a publish that slips past
//! a stale one is refused by the page and answered like any other.
//!
//! # The fifth seam: the in-flight buffer
//!
//! A `dom` component publishes by dispatching an event, which surfaces on the
//! kernel's root listener — a stack with no way to reach the buffer the driver is
//! holding across the entry call. So the buffer is shared through
//! [`InFlightSlot`], which is a stack: a driver pushes a buffer for exactly the
//! duration of an invocation, a peer's call pushes another on top of it, and
//! [`SurfaceHandle::try_buffered_publish`] and its siblings route into whichever
//! is innermost. Wasm-only, for the same reason: nothing else can be
//! mid-activation and dispatching an event at the same time.

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;

use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use brenn_attach_proto::AlertSeverity;
use brenn_envelope::{GuestBody, Urgency};
use brenn_surface_schema::telemetry::{InstanceReport, StatusCounters};
use brenn_surface_schema::{LogLevel, MAX_SURFACE_COMPONENTS};
use futures_channel::mpsc;
use futures_util::Stream;
use serde_json::Number;

use crate::bindings::{channel_is_transportable, port_declares_parameters};
use crate::blob_scope::BlobScope;
use crate::outbound::{PublishCheckReject, check_publish};
use crate::page::SurfacePage;
use crate::publish_buffer::PublishBuffer;
use crate::runner::RunnerCommand;
use crate::session::{Effect, Event};

/// The event sink's capacity. This traffic is low-rate by construction — an
/// attachment's lifecycle, a component's fate, an answer to something asked for —
/// so a full sink is a platform half that stopped draining, which the runner
/// panics on.
pub const EVENT_CHANNEL_CAPACITY: usize = 256;

/// What the largest correct mount burst leaves room for beyond the mounts
/// themselves: the kernel's own control-plane statements in the same synchronous
/// stretch — one per reserved `local:brenn/*` plane, with room to spare — and the
/// close.
const CONTROL_BURST_HEADROOM: usize = 16;

/// The control channel's capacity, sized off the one per-surface bound the
/// operator's configuration carries.
///
/// A full control channel is a kernel bug and panics, so the number has to cover
/// the largest burst a *correct* kernel produces: every component of a
/// boot-accepted surface registering its activation entry in one synchronous
/// stretch, plus the headroom above. Assumes the peer boot-validates the
/// component count against the same shared bound; a config the peer accepted
/// must not out-run this channel.
pub const CONTROL_CHANNEL_CAPACITY: usize = MAX_SURFACE_COMPONENTS + CONTROL_BURST_HEADROOM;

/// The publish channel's capacity. A backpressure bound, not a panic bound: a
/// full channel is one component out-running its own publishes, and the answer is
/// a synchronous [`PublishReject::Busy`] to that component alone.
pub const PUBLISH_CHANNEL_CAPACITY: usize = 256;

/// The alert channel's capacity. Small on purpose: an alert pages a human, the
/// peer rate-limits paging tightly, and its own channel is what keeps it off the
/// publish backlog.
pub const ALERT_CHANNEL_CAPACITY: usize = 16;

/// The telemetry channel's capacity. The kernel paces both documents itself — a
/// debounced resize, a fixed status interval — so only a handful can be in flight
/// between turns.
pub const TELEMETRY_CHANNEL_CAPACITY: usize = 16;

/// The capacity of the channel the sync door's already-taken turns hand their
/// effects back on.
///
/// A full one panics, like control: the producer is the kernel itself and its
/// rate is a human's, one request per gesture, so a backlog this deep is the run
/// having stopped enacting rather than a user having clicked too fast. Every
/// stretch of the run drains it — the live wait, the terminal drain, and the
/// connect attempt, which buffers it exactly as it buffers control — so the depth
/// covers a burst between two drains and not an outage.
pub const EFFECTS_CHANNEL_CAPACITY: usize = 64;

/// One component's publish, on its way to the page.
///
/// The correlation is assigned here so [`SurfaceHandle::publish`] can hand it back
/// before the page has seen anything; the page mints its own wire correlation and
/// carries this one on the answer.
pub struct PublishCommand {
    pub correlation: u64,
    pub instance: String,
    pub port: String,
    pub body: String,
    /// The caller's per-message urgency override, or `None` for the port's
    /// configured default.
    pub urgency: Option<Urgency>,
}

/// One report from the kernel's log path, on its way to the page.
///
/// Rides the publish channel rather than the control channel: it is an ordinary
/// publish on an ordinary channel, and its producers include the components.
pub struct ReportCommand {
    pub level: LogLevel,
    pub source: String,
    pub message: String,
    /// The component the report is about, or `None` for the kernel's own
    /// breadcrumbs.
    pub subject: Option<String>,
}

/// What the publish channel carries: a component's publish, or a report.
pub enum PublishSlot {
    Publish(PublishCommand),
    Report(ReportCommand),
}

/// One alert, on its way to the page. Best-effort end to end.
pub struct AlertCommand {
    /// The component this alert is *from*, which becomes its sender
    /// sub-identity on the wire; `None` when the kernel itself is paging.
    pub attribution: Option<String>,
    pub severity: AlertSeverity,
    pub title: String,
    pub body: String,
}

/// One of the two documents the surface writes about itself.
///
/// The viewport's device-pixel ratio is already a JSON number here: a reading that
/// is not one is not a reading, and refusing it at the boundary is what keeps the
/// page's input vocabulary totally comparable.
pub enum TelemetryCommand {
    Geometry {
        width: u32,
        height: u32,
        device_pixel_ratio: Number,
    },
    Status {
        instances: Vec<InstanceReport>,
        uptime_secs: u64,
        counters: StatusCounters,
    },
}

/// The buffer of one activation on the stack, and whose it is.
///
/// Exists only so the kernel's publish route can tell a publish that belongs in a
/// buffer from one that belongs nowhere, and reach the buffer for the former.
/// Activations are serialized per instance and synchronous on the one JS thread,
/// so a publish whose resolved instance **is** the innermost occupant is
/// buffered; anything else is refused.
///
/// The type and the stack it lives on are built on both targets even though only
/// the browser has a driver that pushes one: the rules they carry — which frame a
/// publish joins, which frame a call may be admitted from, which frame's effects
/// come back when — have no second enforcer anywhere, so they are stated where a
/// native test can reach them.
pub struct InFlightPublish {
    /// The instance whose entry is on the stack.
    pub instance: String,
    /// That activation's buffer — the sole quota authority for the call.
    pub buffer: PublishBuffer,
    /// The attachments that activation may open, and the handles it holds.
    /// Dropped with the frame, so no handle outlives the activation.
    pub blobs: BlobScope,
    /// What the peers this entry called have already asked the page to enact.
    ///
    /// A nested call turns the page twice — the callee's assembly and its
    /// completion — and both turns' effects are owed to whichever driver is
    /// running this entry. It cannot be handed to that driver directly (the
    /// driver is blocked inside the entry call, holding its effect list on its
    /// own stack), and it cannot be sent to the loop on its own, because the
    /// driver enacts its list *after* the entry returns and the callee committed
    /// first: sending would put the caller's frames on the wire ahead of the
    /// callee's. So it rides on the caller's own frame and is drained by the
    /// invocation that pops it, into that driver's list, in commit order.
    pub effects: Vec<Effect>,
}

/// The in-flight **stack**: the buffers of the activations whose entries are on
/// the stack right now, innermost last.
///
/// A stack and not a slot because an entry may call a peer: the callee's
/// activation is assembled and invoked from inside the caller's, so the callee's
/// buffer sits on top while the caller's waits underneath, and each returns to
/// the top as its own entry returns. Empty means no activation is on the stack at
/// all. The depth is bounded by the document's acyclic call graph.
#[derive(Default)]
pub struct InFlightStack(Vec<InFlightPublish>);

impl InFlightStack {
    /// Put `instance`'s buffer and blob scope on the stack for the duration of
    /// its entry call.
    pub fn push(&mut self, instance: &str, buffer: PublishBuffer, blobs: BlobScope) {
        self.0.push(InFlightPublish {
            instance: instance.to_string(),
            buffer,
            blobs,
            effects: Vec::new(),
        });
    }

    /// Take `instance`'s frame back off: its buffer, and whatever the peers it
    /// called stashed on it.
    ///
    /// # Panics
    ///
    /// If the top of the stack is not `instance`'s. Every frame this entry
    /// pushed popped itself on the way out, so a top belonging to somebody else
    /// means a driver lost track of its own invocation — and the buffer about to
    /// be flushed would be another component's.
    pub fn pop_of(&mut self, instance: &str) -> (PublishBuffer, Vec<Effect>) {
        let frame = self
            .0
            .pop()
            .expect("surface runner: the in-flight buffer vanished during an activation");
        assert_eq!(
            frame.instance, instance,
            "surface runner: the in-flight stack top belongs to another activation"
        );
        (frame.buffer, frame.effects)
    }

    /// Run `f` against the innermost in-flight activation's frame — its buffer
    /// and its blob scope — but only when that activation is `instance`'s.
    ///
    /// The innermost and no other: a caller blocked in a `call` is not the entry
    /// on the stack, and a publish, open or read it could still reach from there
    /// would act on its frame while somebody else's activation runs. Its own
    /// frame becomes the top again when the callee returns, which is when it can
    /// act again.
    pub fn with_innermost<R>(
        &mut self,
        instance: &str,
        f: impl FnOnce(&mut InFlightPublish) -> R,
    ) -> Option<R> {
        let frame = self.0.last_mut()?;
        if frame.instance != instance {
            return None;
        }
        Some(f(frame))
    }

    /// The chain a call raised from inside the innermost activation carries:
    /// every instance whose entry is on the stack, outermost first.
    pub fn chain(&self) -> Vec<String> {
        self.0.iter().map(|frame| frame.instance.clone()).collect()
    }

    /// Park a nested turn's effects on the innermost frame, for the reason
    /// [`InFlightPublish::effects`] gives.
    ///
    /// # Panics
    ///
    /// If no activation is on the stack: a peer call turned the page from
    /// outside any activation, which the seam refuses before the door is asked.
    pub fn stash(&mut self, effects: Vec<Effect>) {
        if effects.is_empty() {
            return;
        }
        self.0
            .last_mut()
            .expect("surface kernel: a peer call turned the page outside any activation")
            .effects
            .extend(effects);
    }
}

/// One invocation's stack discipline: the buffer goes on for exactly the
/// duration of the entry call and comes back off with whatever the peers this
/// entry called stashed on it.
///
/// Popped unconditionally — the entry returned, and a trap here is an exception
/// the wrapper already caught and classified, so leaving the buffer on the stack
/// would let a publish made after it join an activation that is over.
///
/// Over a `&RefCell` and a closure rather than inside the browser's invocation,
/// so the ordering this encodes — the callee's effects before the caller's own,
/// which is the order the two turns committed in — is a statement a native test
/// can drive.
pub fn invoke_over_stack(
    slot: &std::cell::RefCell<InFlightStack>,
    instance: &str,
    buffer: PublishBuffer,
    blobs: BlobScope,
    entry: impl FnOnce() -> crate::activation::ActivationOutcome<GuestBody>,
) -> (
    crate::activation::ActivationOutcome<GuestBody>,
    PublishBuffer,
    Vec<Effect>,
) {
    slot.borrow_mut().push(instance, buffer, blobs);
    let outcome = entry();
    let (buffer, effects) = slot.borrow_mut().pop_of(instance);
    (outcome, buffer, effects)
}

/// The stack as the drivers and the handle share it.
///
/// `Rc<RefCell<…>>` and wasm-only: one JS thread, nothing to make `Send` for.
/// Borrow discipline is safe by construction — the entry is synchronous, and the
/// kernel's listener runs only via DOM dispatch from inside it, so no driver
/// touches the cell while an entry is on the stack.
#[cfg(target_arch = "wasm32")]
pub type InFlightSlot = std::rc::Rc<std::cell::RefCell<InFlightStack>>;

/// The other side of the front door: everything the layer that owns the page
/// serves it through.
///
/// Bundled rather than passed one by one so a channel added later does not change
/// every constructor's shape. The gate rides along because it has two owners with
/// opposite jobs — the handle only reads it, this side only refreshes it — and
/// neither half is derivable from the other. The in-flight slot rides along for
/// the same reason, with the halves the other way round.
pub struct FrontChannels {
    pub events_tx: mpsc::Sender<Event>,
    pub control_rx: mpsc::Receiver<RunnerCommand>,
    pub publish_rx: mpsc::Receiver<PublishSlot>,
    pub alert_rx: mpsc::Receiver<AlertCommand>,
    pub telemetry_rx: mpsc::Receiver<TelemetryCommand>,
    #[cfg(target_arch = "wasm32")]
    pub in_flight: InFlightSlot,
    pub gate: Arc<Mutex<SurfaceGate>>,
}

/// Build the front door: the handle the platform half holds, the events it
/// drains, and everything the layer that owns the page serves them with.
pub fn new() -> (SurfaceHandle, EventStream, FrontChannels) {
    let (events_tx, events_rx) = mpsc::channel(EVENT_CHANNEL_CAPACITY);
    let (control_tx, control_rx) = mpsc::channel(CONTROL_CHANNEL_CAPACITY);
    let (publish_tx, publish_rx) = mpsc::channel(PUBLISH_CHANNEL_CAPACITY);
    let (alert_tx, alert_rx) = mpsc::channel(ALERT_CHANNEL_CAPACITY);
    let (telemetry_tx, telemetry_rx) = mpsc::channel(TELEMETRY_CHANNEL_CAPACITY);
    let gate = Arc::new(Mutex::new(SurfaceGate::default()));
    #[cfg(target_arch = "wasm32")]
    let in_flight: InFlightSlot = Default::default();
    let handle = SurfaceHandle {
        control_tx: Mutex::new(control_tx),
        publish_tx: Mutex::new(publish_tx),
        alert_tx: Mutex::new(alert_tx),
        telemetry_tx: Mutex::new(telemetry_tx),
        gate: gate.clone(),
        #[cfg(target_arch = "wasm32")]
        in_flight: in_flight.clone(),
        next_correlation: AtomicU64::new(0),
    };
    (
        handle,
        EventStream(events_rx),
        FrontChannels {
            events_tx,
            control_rx,
            publish_rx,
            alert_rx,
            telemetry_rx,
            #[cfg(target_arch = "wasm32")]
            in_flight,
            gate,
        },
    )
}

/// One instance's activation entry: the runner calls this once per activation.
///
/// Synchronous by construction, not by convenience. The flush rule is "publishes
/// commit iff the handler returns ok", and a boundary you can `await` across is
/// not a boundary — the page would have to decide what a half-finished
/// activation's buffer means, and there is no honest answer. The backend's guest
/// call is synchronous for the same reason.
///
/// Ok carries the entry's reply: `Some` answers the sync port the activation's
/// `sync` field names, `None` is an ordinary completion.
///
/// `Send` natively, not on wasm — the bound tracks the executor, not the seam.
/// The runner is `tokio::spawn`ed on a multi-threaded runtime natively, so
/// everything it holds must be `Send` (as the rest of it already is); on wasm it
/// is `spawn_local`ed on the single JS thread, where a DOM-touching closure can
/// never be `Send` and requiring it would forbid the SDK's entire purpose. Same
/// seam, two executors, one honest bound each.
#[cfg(not(target_arch = "wasm32"))]
pub type ActivationEntry = Box<
    dyn Fn(
            &brenn_surface_contract::Activation,
            &mut crate::publish_buffer::PublishBuffer,
        ) -> Result<Option<String>, brenn_surface_contract::ActivationError>
        + Send,
>;

/// The wasm build's entry. See the native definition above for the `Send` split.
///
/// Two further differences from the native shape, both forced by the JS boundary
/// this entry wraps:
///
/// - **No `&mut PublishBuffer` argument.** A `dom` component publishes by
///   dispatching [`brenn_surface_contract::PORT_PUBLISH`] from inside its entry;
///   that event surfaces on the kernel's root listener, a code path with no way
///   to reach a buffer sitting on the runner's stack. So the buffer moves into
///   the shared [`InFlightSlot`] for the duration of the call, and the kernel's
///   route borrows it from there.
/// - **`ActivationOutcome`, not `Result`.** The wrapper calls a JS function and
///   can see what it did: a returned string is an err, a *thrown* exception is a
///   trap. `catch_unwind` cannot observe a wasm panic, so this boundary is the
///   only place the two are distinguishable — collapsing them into `Result` would
///   throw the distinction away here and never get it back.
///
/// It is handed the page's own [`PageActivation`](crate::activation::PageActivation)
/// and lowers it for the contract it was registered with.
#[cfg(target_arch = "wasm32")]
pub type ActivationEntry = Box<
    dyn Fn(&crate::activation::PageActivation) -> crate::activation::ActivationOutcome<GuestBody>,
>;

/// The platform half's handle on a running page.
///
/// Every sender is one long-lived value behind a mutex rather than a clone per
/// call. A bounded `futures` sender reports `Full` only once *its own* guaranteed
/// slot is taken, so a fresh clone per send would hand out a new slot every time
/// and neither the panic bound nor the [`Busy`](PublishReject::Busy) bound would
/// ever be reached. The mutex is uncontended on the one browser thread.
pub struct SurfaceHandle {
    control_tx: Mutex<mpsc::Sender<RunnerCommand>>,
    publish_tx: Mutex<mpsc::Sender<PublishSlot>>,
    alert_tx: Mutex<mpsc::Sender<AlertCommand>>,
    telemetry_tx: Mutex<mpsc::Sender<TelemetryCommand>>,
    /// The publish pre-check, refreshed by the layer that owns the page.
    gate: Arc<Mutex<SurfaceGate>>,
    /// The in-flight activations' buffers, innermost last, pushed by the layer
    /// that owns the page and read synchronously by
    /// [`try_buffered_publish`](Self::try_buffered_publish).
    #[cfg(target_arch = "wasm32")]
    in_flight: InFlightSlot,
    /// The caller-facing correlation space, monotone for the handle's life. Only
    /// uniqueness is asked of it, so an unused one — a publish the gate refused —
    /// costs nothing.
    next_correlation: AtomicU64,
}

impl SurfaceHandle {
    /// Register `instance`'s activation entry: the page invokes it once per
    /// activation with every bound input port windowed, buffers the publishes it
    /// makes, and flushes them atomically iff it returns ok.
    ///
    /// Admitted before the page has any wiring — a component can mount while the
    /// document is still in flight — and wired in by the reconcile that document
    /// runs.
    ///
    /// `mount` asks for the mount activation: a rendering instance is invoked
    /// once, on the reserved sync port, the moment its entry is installed, and
    /// that call is where it builds its UI. Headless instances pass `false` and
    /// wait for input like anything else.
    ///
    /// # Panics
    ///
    /// If the control channel is full (an unbounded synchronous burst) or closed
    /// (the run is over).
    ///
    /// A native entry is handed the string form of every activation, so it is
    /// registered on `brenn:processor@0.1.0`.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn register_activation(&self, instance: &str, entry: ActivationEntry, mount: bool) {
        self.control(RunnerCommand::RegisterActivation {
            instance: instance.to_owned(),
            entry,
            contract: brenn_envelope::grants::ProcessorContract::V0_1,
            mount,
        });
    }

    /// The wasm build's registration: `contract` is the one the wrapped entry
    /// was built for. See the native definition above for the rest.
    #[cfg(target_arch = "wasm32")]
    pub fn register_activation(
        &self,
        instance: &str,
        entry: ActivationEntry,
        contract: brenn_envelope::grants::ProcessorContract,
        mount: bool,
    ) {
        self.control(RunnerCommand::RegisterActivation {
            instance: instance.to_owned(),
            entry,
            contract,
            mount,
        });
    }

    /// Withdraw `instance`'s activation entry. Its positions, its subscription
    /// references and its outbox go with it; the channels' stores do not.
    ///
    /// # Panics
    ///
    /// As [`register_activation`](Self::register_activation).
    pub fn deregister_activation(&self, instance: &str) {
        self.control(RunnerCommand::DeregisterActivation {
            instance: instance.to_owned(),
        });
    }

    /// State one of the kernel's own confined planes — link state, surface state,
    /// theme, a toast.
    ///
    /// **Kernel-only, and there is no component-facing route to it.** A component
    /// reaches a plane by declaring an output binding and publishing on its own
    /// port, which is what makes the grant checkable at boot. Naming a channel the
    /// kernel does not own panics inside the page's router.
    ///
    /// Unacknowledged: a confined append is the delivery, so there is nothing to
    /// wait for.
    ///
    /// # Panics
    ///
    /// As [`register_activation`](Self::register_activation).
    pub fn publish_control(&self, channel: &str, body: String) {
        self.control(RunnerCommand::PublishControl {
            channel: channel.to_owned(),
            body,
        });
    }

    /// Publish `body` from the output `(instance, port)`, at the port's configured
    /// urgency.
    ///
    /// `Ok(correlation)` means the publish is on its way; the disposition arrives
    /// later as [`Event::PublishResult`](crate::session::Event::PublishResult)
    /// carrying the same correlation. Every `Err` is answered here, on the
    /// caller's own stack, with nothing queued and nothing to wait for.
    pub fn publish(&self, instance: &str, port: &str, body: String) -> Result<u64, PublishReject> {
        self.queue_publish(instance, port, body, None)
    }

    /// Publish at an explicit urgency, overriding the port's configured default
    /// for this one message.
    ///
    /// The counterpart of the backend guest's `publish-with-urgency`: the same
    /// sender-intent-over-configured-default model, so a component's publish
    /// semantics do not change with where it is hosted.
    pub fn publish_with_urgency(
        &self,
        instance: &str,
        port: &str,
        body: String,
        urgency: Urgency,
    ) -> Result<u64, PublishReject> {
        self.queue_publish(instance, port, body, Some(urgency))
    }

    /// The path both publish entry points share: pre-check, take a correlation,
    /// queue.
    ///
    /// # Panics
    ///
    /// If the publish channel is closed — the run is over and the caller is
    /// holding a handle to nothing. A *full* channel is not a panic: that is the
    /// [`Busy`](PublishReject::Busy) answer.
    fn queue_publish(
        &self,
        instance: &str,
        port: &str,
        body: String,
        urgency: Option<Urgency>,
    ) -> Result<u64, PublishReject> {
        self.gate
            .lock()
            .expect("surface client: the publish gate mutex is poisoned")
            .check(instance, port, &body)?;
        let correlation = self.next_correlation.fetch_add(1, Ordering::Relaxed);
        let command = PublishSlot::Publish(PublishCommand {
            correlation,
            instance: instance.to_owned(),
            port: port.to_owned(),
            body,
            urgency,
        });
        match self.publish_sender().try_send(command) {
            Ok(()) => Ok(correlation),
            Err(err) if err.is_full() => Err(PublishReject::Busy),
            Err(_) => panic!("surface client: the run is over (publish channel closed)"),
        }
    }

    /// Report something at `level`, best-effort — the wire half of the kernel's
    /// log path.
    ///
    /// Published only when the wiring states an error-report floor and this report
    /// clears it; below the floor, or on a surface that declares no error channel,
    /// the caller's console copy is the only record, by design. `subject` names the
    /// component the report is *about* and becomes its sender sub-identity, so it
    /// draws down that component's budget rather than its neighbours'; `None` is
    /// the kernel's own breadcrumb.
    ///
    /// Fire-and-forget in every direction: a floor that has moved, a full publish
    /// channel or a finished run all drop it silently, and its own outcome is
    /// answered to nobody — a report about a failed report is the loop that
    /// swallowing closes.
    pub fn report(&self, level: LogLevel, source: &str, message: &str, subject: Option<&str>) {
        let floor = self
            .gate
            .lock()
            .expect("surface client: the publish gate mutex is poisoned")
            .error_report_floor();
        // No floor means the surface declares no error channel, so the page would
        // drop it: refusing here keeps a log-looping component off the publish
        // channel entirely.
        let Some(floor) = floor else { return };
        if level < floor {
            return;
        }
        let command = PublishSlot::Report(ReportCommand {
            level,
            source: source.to_owned(),
            message: message.to_owned(),
            subject: subject.map(str::to_owned),
        });
        let _ = self.publish_sender().try_send(command);
    }

    /// Page an operator, best-effort.
    ///
    /// **Callers must pre-gate on the right the alert is raised under**: the
    /// attachment's alert grant
    /// ([`Event::Connected`](crate::session::Event::Connected)'s `alert_granted`)
    /// for the kernel's own paging, and the component's own `alert` grant for an
    /// attributed one. An ungranted alert is dropped by the page with a
    /// breadcrumb — the peer would close the attachment over the frame — and one
    /// raised while detached is dropped silently, since the alert rides the same
    /// socket as everything else and there is no other sink for it.
    pub fn alert(
        &self,
        attribution: Option<&str>,
        severity: AlertSeverity,
        title: &str,
        body: &str,
    ) {
        let command = AlertCommand {
            attribution: attribution.map(str::to_owned),
            severity,
            title: title.to_owned(),
            body: body.to_owned(),
        };
        let _ = self
            .alert_tx
            .lock()
            .expect("surface client: the alert sender mutex is poisoned")
            .try_send(command);
    }

    /// Report the viewport, best-effort.
    ///
    /// A device-pixel ratio that is not a JSON number — infinite, or NaN — is not
    /// a reading of a physical display, so it is refused here rather than carried
    /// into a document. The page refuses implausible-but-representable readings
    /// itself; this is only the boundary that keeps the vocabulary comparable.
    pub fn send_geometry(&self, width: u32, height: u32, device_pixel_ratio: f64) {
        let Some(device_pixel_ratio) = Number::from_f64(device_pixel_ratio) else {
            tracing::warn!(
                device_pixel_ratio,
                "surface client: dropped a viewport reading whose device-pixel ratio is not a number"
            );
            return;
        };
        self.send_telemetry(TelemetryCommand::Geometry {
            width,
            height,
            device_pixel_ratio,
        });
    }

    /// Report the mount-status snapshot the platform half keeps, best-effort.
    ///
    /// The health summary and the overlay are deliberately not parameters: the
    /// page derives the first from its own wiring and records the second from its
    /// own overlay plane, so a reporter can assert neither.
    pub fn send_status(
        &self,
        instances: Vec<InstanceReport>,
        uptime_secs: u64,
        counters: StatusCounters,
    ) {
        self.send_telemetry(TelemetryCommand::Status {
            instances,
            uptime_secs,
            counters,
        });
    }

    /// Shut the page down in an orderly way: the attachment closes, every caller
    /// awaiting a publish is answered, and nothing reconnects.
    ///
    /// # Panics
    ///
    /// As [`register_activation`](Self::register_activation).
    pub fn close(&self) {
        self.control(RunnerCommand::Close);
    }

    /// Route a publish into the in-flight activation's buffer, if it belongs
    /// there.
    ///
    /// `Some(result)` — the caller is the instance whose entry is on the stack, so
    /// this is a **buffered** publish: it was offered to that activation's buffer
    /// (the sole quota authority for the call) and answered inline. Nothing
    /// reaches the router or the wire until the entry returns ok. An ok answer
    /// carries the [`Admission`](crate::publish_buffer::Admission) — whether the
    /// message joined the buffer or was dropped for want of a sink — which the
    /// component is not told but the page's counters are.
    ///
    /// `None` — no activation is in flight, or a different instance's is. There
    /// is no second path: the caller is refused (`not-permitted`), because a
    /// component-origin publish exists only inside an activation's buffer.
    #[cfg(target_arch = "wasm32")]
    pub fn try_buffered_publish(
        &self,
        instance: &str,
        port: &str,
        body: brenn_envelope::GuestBody,
        urgency: Option<Urgency>,
    ) -> Option<Result<crate::publish_buffer::Admission, crate::publish_buffer::PublishFault>> {
        self.with_in_flight(instance, |frame| {
            let buffer = &mut frame.buffer;
            let before = buffer.dropped();
            let answered = match urgency {
                Some(urgency) => buffer.publish_with_urgency(port, body, urgency),
                None => buffer.publish(port, body),
            };
            answered.map(|()| crate::publish_buffer::Admission::of(before, buffer.dropped()))
        })
    }

    /// Route a `blobs.publish` into the in-flight activation's buffer, its
    /// attachments named by the activation's own blob handles, if it belongs
    /// there. `grants` is the core's verdict on the caller's grants, which the
    /// buffer answers after charging the call; `door` is the blob door the most
    /// recent attachment advertised.
    ///
    /// The same routing rule and `None` meaning as
    /// [`try_buffered_publish`](Self::try_buffered_publish). The inner `Err` is
    /// a handle the activation's scope does not hold as a blob, which the
    /// caller traps on. `members` builds what the call gave beyond a generic
    /// publish from the activation's buffer, which is what derives an answered
    /// id; it runs only when the publish belongs there.
    #[cfg(target_arch = "wasm32")]
    #[allow(clippy::too_many_arguments)]
    pub fn try_blobs_publish(
        &self,
        instance: &str,
        grants: crate::publish_buffer::GrantVerdict,
        door: Option<&brenn_attach_proto::BlobFacts>,
        port: &str,
        body: brenn_envelope::GuestBody,
        attachments: &[(String, u32)],
        urgency: Option<Urgency>,
        deliver_after: Option<u64>,
        members: impl FnOnce(&PublishBuffer) -> crate::publish_buffer::PortPublishMembers,
    ) -> crate::publish_buffer::BlobsPublishAnswer {
        self.with_in_flight(instance, |frame| {
            let buffer = &mut frame.buffer;
            let members = members(buffer);
            let before = buffer.dropped();
            let answered = buffer.publish_attached(
                &frame.blobs,
                grants,
                door,
                port,
                body,
                attachments,
                urgency,
                deliver_after,
                members,
            )?;
            Ok(answered.map(|()| crate::publish_buffer::Admission::of(before, buffer.dropped())))
        })
    }

    /// Route a deferred publish into the in-flight activation's buffer, if it
    /// belongs there. `deliver_after` is epoch milliseconds UTC.
    ///
    /// Same routing rule and same `None` meaning as
    /// [`try_buffered_publish`](Self::try_buffered_publish): only the instance
    /// whose entry is on the stack can buffer, and a schedule staged outside one
    /// would escape the flush-iff-ok rule that makes an err schedule nothing.
    #[cfg(target_arch = "wasm32")]
    pub fn try_buffered_publish_deferred(
        &self,
        instance: &str,
        port: &str,
        body: brenn_envelope::GuestBody,
        deliver_after: u64,
    ) -> Option<Result<crate::publish_buffer::Admission, crate::publish_buffer::PublishFault>> {
        self.with_in_flight(instance, |frame| {
            let buffer = &mut frame.buffer;
            let before = buffer.dropped();
            let answered = buffer.publish_deferred(port, body, deliver_after);
            answered.map(|()| crate::publish_buffer::Admission::of(before, buffer.dropped()))
        })
    }

    /// Route a cancel of one of this instance's parked messages into the in-flight
    /// activation's buffer, if it belongs there. `index` names the message by its
    /// position in the deferred window this activation delivered for `port`.
    #[cfg(target_arch = "wasm32")]
    pub fn try_buffered_defer_cancel(
        &self,
        instance: &str,
        port: &str,
        index: u32,
    ) -> Option<Result<(), crate::publish_buffer::DeferFault>> {
        self.with_in_flight(instance, |frame| frame.buffer.defer_cancel(port, index))
    }

    /// Route an edit of one of this instance's parked messages into the in-flight
    /// activation's buffer, if it belongs there. `body` and `deliver_after` are
    /// each `Some` to change and `None` to leave alone.
    #[cfg(target_arch = "wasm32")]
    pub fn try_buffered_defer_edit(
        &self,
        instance: &str,
        port: &str,
        index: u32,
        body: Option<brenn_envelope::GuestBody>,
        deliver_after: Option<u64>,
    ) -> Option<Result<(), crate::publish_buffer::DeferFault>> {
        self.with_in_flight(instance, |frame| {
            frame.buffer.defer_edit(port, index, body, deliver_after)
        })
    }

    /// Admit one synchronous call to a peer against the caller's own activation
    /// budgets, but only when the caller is the entry on the stack.
    ///
    /// `Some(result)` — the caller is the innermost in-flight activation, and its
    /// buffer has ruled on the call's cost ([`PublishBuffer::admit_call`]).
    ///
    /// `None` — no activation is in flight, or the innermost is somebody else's.
    /// A caller blocked in a `call` of its own is the second case: its frame is
    /// underneath the callee's, and a call it could still make from there would
    /// spend a budget while another component's activation runs. The seam answers
    /// `not-permitted`, exactly as it does for a publish from the same place.
    #[cfg(target_arch = "wasm32")]
    pub fn try_call_admission(
        &self,
        instance: &str,
        body: GuestBody,
    ) -> Option<Result<brenn_envelope::MessageBody, brenn_surface_contract::CallError>> {
        self.with_in_flight(instance, |frame| frame.buffer.admit_call(body))
    }

    /// [`InFlightStack::with_innermost`] over the shared stack: `instance`'s
    /// frame when its activation is the innermost; `None` otherwise — no
    /// activation in flight, or another instance's.
    ///
    /// A short synchronous borrow. No driver can be holding this cell — each
    /// pushed its frame and is blocked in the entry call this dispatch came
    /// from — and `f` must not reach the stack again.
    #[cfg(target_arch = "wasm32")]
    pub fn with_in_flight<R>(
        &self,
        instance: &str,
        f: impl FnOnce(&mut InFlightPublish) -> R,
    ) -> Option<R> {
        self.in_flight.borrow_mut().with_innermost(instance, f)
    }

    /// The publish sender, held across the call for the reason the struct's own
    /// doc gives.
    fn publish_sender(&self) -> std::sync::MutexGuard<'_, mpsc::Sender<PublishSlot>> {
        self.publish_tx
            .lock()
            .expect("surface client: the publish sender mutex is poisoned")
    }

    /// Queue a best-effort telemetry document. A full channel (a resize storm
    /// out-running the page) or a closed one (the run is over) drops it: the
    /// document is latest-wins, so the next tick or resize states a fresh one.
    fn send_telemetry(&self, command: TelemetryCommand) {
        let _ = self
            .telemetry_tx
            .lock()
            .expect("surface client: the telemetry sender mutex is poisoned")
            .try_send(command);
    }

    /// Queue a control command.
    ///
    /// # Panics
    ///
    /// If the channel is full — the kernel issued an unbounded synchronous burst
    /// — or closed, meaning the run is over. Both are unrecoverable: this plane
    /// carries the mounts every later delivery depends on, so a dropped command
    /// would leave a component that believes itself mounted receiving nothing.
    fn control(&self, command: RunnerCommand) {
        let mut control_tx = self
            .control_tx
            .lock()
            .expect("surface client: the control sender mutex is poisoned");
        match control_tx.try_send(command) {
            Ok(()) => {}
            Err(err) if err.is_full() => panic!(
                "surface client: the control channel is full (the kernel issued an unbounded \
                 synchronous burst)"
            ),
            Err(_) => panic!("surface client: the run is over (control channel closed)"),
        }
    }
}

/// The event stream the platform half drains.
///
/// Dropping it is how the platform half says it has left: the layer that owns the
/// page reads exactly that off its own sink and winds the run down.
pub struct EventStream(mpsc::Receiver<Event>);

impl Stream for EventStream {
    type Item = Event;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Event>> {
        Pin::new(&mut self.0).poll_next(cx)
    }
}

/// Why a publish was refused here rather than by the page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishReject {
    /// `(instance, port)` is not a bound output of the wiring in force.
    UnboundPort,
    /// The body is over the cap the most recent attachment stated.
    BodyTooLarge {
        /// The rejected body's length in bytes.
        len: u64,
        /// The attachment's advertised cap.
        max: u64,
    },
    /// A transportable port with no configured attachment to publish on.
    NotConnected,
    /// The publish channel is full: this component out-ran its own publishes.
    /// Contained to it — one component must not kill the page.
    Busy,
    /// The port declares parameters, which this publish cannot give.
    ParameterizedPort,
}

/// Spell the page's own refusal in the vocabulary a caller of this layer holds.
///
/// A free function rather than a `From` impl: the page's reject type is
/// crate-private and a trait impl over it would put a private type in this
/// module's public surface.
fn reject(reject: PublishCheckReject) -> PublishReject {
    match reject {
        PublishCheckReject::NotConnected => PublishReject::NotConnected,
        PublishCheckReject::UnboundPort => PublishReject::UnboundPort,
        PublishCheckReject::ParameterizedPort => PublishReject::ParameterizedPort,
        PublishCheckReject::BodyTooLarge { len, max } => PublishReject::BodyTooLarge { len, max },
    }
}

/// One bound output pair in [`SurfaceGate`]'s snapshot.
#[derive(Debug)]
struct GateOutput {
    instance: String,
    port: String,
    /// The channel never touches the wire.
    confined: bool,
    /// The port declares parameters, which a single publish cannot give.
    parameterized: bool,
}

/// The handle-side snapshot of everything a publish can be refused for.
///
/// Shared as `Arc<Mutex<SurfaceGate>>`: the handle reads it on every publish, the
/// layer that owns the page refreshes it from the page. Every field is the page's
/// own answer to the same question, taken wholesale in [`refresh`](Self::refresh)
/// rather than assembled here — two derivations of one authority would be two
/// things to keep in agreement.
///
/// It can be one turn stale against a page another task is driving. That is
/// inherent to a cross-thread snapshot and it is safe in one direction only: a
/// publish it wrongly *admits* is refused by the page and answered like any other,
/// where one it wrongly refuses is simply lost. So every predicate here is the
/// page's own, spelled the same way and in the same order.
#[derive(Debug, Default)]
pub struct SurfaceGate {
    /// Each bound output pair, whether its channel is confined, and whether
    /// its port declares parameters, as a small `Vec` scanned linearly rather
    /// than a hashed set. `check` runs on the flood
    /// path this gate exists to keep cheap and holds borrowed keys; a hashed probe
    /// would allocate an owned pair per call, and the table is a handful of ports.
    ///
    /// Confinement is resolved once here rather than by re-parsing the address per
    /// publish. Only the answer is kept, not the address: the page does the
    /// routing.
    outputs: Vec<GateOutput>,
    /// The publish body cap the most recent attachment stated. Retained across a
    /// detach exactly as the page retains it — a component's body-size contract
    /// must not change because the link dropped.
    body_cap: u64,
    /// Whether a configured attachment is in force. Not "attached": a page between
    /// phase 1 and phase 2 has an attachment but not the wiring its peer is
    /// judging against, and a publish composed out of the previous document is
    /// exactly what must not go out.
    configured: bool,
    /// The wiring's error-report floor, read by [`SurfaceHandle::report`]. `None`
    /// means the surface declares no error channel and publishes no reports.
    error_report_floor: Option<LogLevel>,
}

impl SurfaceGate {
    /// Pre-check a publish of `body` to `(instance, port)`.
    ///
    /// Delegates to the page's own [`check_publish`] so the predicate set and its
    /// order — reachable, then bound, then parameterless, then within the cap —
    /// have one spelling.
    ///
    /// A confined port is reachable whether or not the link is: its traffic never
    /// touches the wire, so refusing it while detached would defeat the offline
    /// correctness of the class before the page's router ever saw it.
    pub fn check(&self, instance: &str, port: &str, body: &str) -> Result<(), PublishReject> {
        // One scan answers both questions asked of the table — is this pair bound,
        // and is it confined — on the path this gate exists to keep cheap.
        let bound = self
            .outputs
            .iter()
            .find(|output| output.instance == instance && output.port == port);
        let confined = bound.is_some_and(|output| output.confined);
        check_publish(
            self.configured || confined,
            || bound.is_some(),
            || bound.is_some_and(|output| output.parameterized),
            body.len() as u64,
            self.body_cap,
        )
        .map_err(reject)
    }

    /// The floor a report must clear to be published at all.
    pub fn error_report_floor(&self) -> Option<LogLevel> {
        self.error_report_floor
    }

    /// Re-take the snapshot from the page.
    ///
    /// The outputs table is read off the wiring *in force*, which outlives a
    /// detach, while reachability is read off the *configured* wiring, which does
    /// not — the same split the page's own publish path makes, so a page-local
    /// publish stays admitted through an outage and a wire publish does not.
    pub fn refresh(&mut self, page: &SurfacePage) {
        self.body_cap = page.body_cap;
        self.configured = page.connect.configured_bindings().is_some();
        let Some(bindings) = page.connect.bindings() else {
            self.outputs.clear();
            self.error_report_floor = None;
            return;
        };
        self.outputs.clear();
        self.outputs.extend(
            bindings
                .document()
                .outputs
                .iter()
                .map(|binding| GateOutput {
                    instance: binding.instance.clone(),
                    port: binding.port.clone(),
                    confined: !channel_is_transportable(&binding.channel),
                    parameterized: port_declares_parameters(
                        bindings,
                        &binding.instance,
                        &binding.port,
                    ),
                }),
        );
        self.error_report_floor = bindings.platform().error_report_floor;
    }
}
