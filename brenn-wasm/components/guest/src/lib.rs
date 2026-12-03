// brenn-guest — guest SDK for Brenn WASM processor components.
//
// Provides typed ergonomics on top of the raw WIT bindings:
// - `Error` / `Processor` trait / `Activation` / `PortWindow` — dispatch
// - `Body` / `BodyRef` / `Message` / `Attachment` — bodies as bytes with an
//   optional content type, window entries, and the attachments one names
// - `MessageEnvelopeExt` — typed envelope helpers
// - `publish` / `publish_json` / `publish_with_urgency` / `OutPort<T>` — ports
// - `publish_with_attachments` — a publish carrying named blobs (`ports` and
//   `blobs`)
// - `store::Transaction` RAII guard — eliminates the leaked-tx trap footgun
// - `log` / `alert` modules — fire-and-forget diagnostics
// - `config` module — operator config access
// - `RetainedState<T, C>` / `StateCodec` — a component's state on a retained
//   `io` port, which is where it lives: linear memory is activation-scoped
// - `calls` module — call a peer component and read its reply inline
// - `tools` module — async tool calls, with or without attachments, and the
//   result envelope they answer with
// - `provides` module — serve the tools the class declares, acting for the
//   requesting user, completing with or without attachments
// - `blobs` module — open a received attachment, read it by byte range, and
//   make a blob by positional writes
// - `mqtt_port` module — publish on a port the class declares `on mqtt`,
//   stating QoS, retain and lifetime per message, and read where the port's
//   outcome reports arrive
// - `dom` module — element handles and mutators, for a page-hosted component
// - `export_processor!` macro — wires `Processor` impl to the WIT export
//
// Host-enforced limits (documented, not re-implemented here):
// Port attenuation (not-permitted), per-sink publish token buckets (per output
// port and per MQTT client; default fill 1.0 + input amplification 1.0 per new
// envelope, capacity 1.0 carried over between activations — operator-tunable via
// publish_per_activation / publish_capacity / amplification), backed by global
// per-activation backstops (512 calls / 256 messages / 4 MiB), max_payload_bytes,
// fuel/epoch caps (trap), store size
// cap (quota-exceeded), single-transaction rule (nested begin → backend error),
// log/alert per-activation quotas (256 log / 4 alert), truncation caps
// (4 KiB message/body, 256 B title), config-map contract (process-lifetime-
// fixed, "brenn." prefix host-injected), publish provenance caveat
// (`ports.publish` in `processor.wit`). This crate propagates structured errors as `Error`;
// it never retries or falls back. Every generated path is named in `contract`
// and nowhere else.
//
// **Publish-failure scope**: returning `Err` from `receive` discards ALL
// buffered publishes for the activation — across all port-windows (atomic
// activation-scoped flush, `ports.publish` in `processor.wit`). Log/alert emissions are NOT
// discarded (immediate by contract).

use core::marker::PhantomData;

#[doc(hidden)]
pub mod bindings;
#[doc(hidden)]
pub mod contract;

mod body;

#[doc(hidden)]
pub use bindings::export;
use body::UNTYPED_TEXT;
pub use body::{Attachment, Body, BodyRef, Message};

// ── re-exports ────────────────────────────────────────────────────────────────

pub use brenn_envelope::{
    AttachmentName, BodyError, ChannelScheme, MessageBody, MessageEnvelope, MqttTransport,
    PublishParameters, TransportMeta, Urgency, WebhookTransport, is_text_content_type,
};
pub use serde;
pub use serde_json;
pub use uuid;

// ── error ─────────────────────────────────────────────────────────────────────

/// Activation processing error. Maps 1:1 onto the WIT `receive-error` variant.
///
/// Returning `Err` from `receive` discards ALL buffered publishes for the
/// activation (across all port-windows). Log/alert emissions are kept.
#[derive(Debug)]
pub enum Error {
    /// Guest could not parse an envelope JSON value.
    MalformedEnvelope(String),
    /// Guest-defined processing failure with a diagnostic message.
    ProcessingFailed(String),
    /// A host refusal for want of quota: the activation's publish or defer bucket
    /// is empty, and buckets refill per activation.
    ///
    /// Named apart from the rest because it is the *only* refusal a conforming
    /// deployment produces transiently. Every other one — an unbound port, an
    /// unrepresentable instant, an index this activation's window never carried —
    /// is structural: no later activation repairs it, so a component that logs
    /// and carries on from it has hidden a permanent fault. Deciding between the
    /// two needs the variant, not a diagnostic string.
    QuotaExceeded(String),
    /// The host does not hold the named pending request for this component: it
    /// was already completed, expired at the host's ceiling, delivered before a
    /// restart, or was never this component's. Structural for that request and
    /// harmless for the component — a provider drops the request rather than
    /// failing the activation.
    NotPending(String),
    /// A publish, park or edit of a non-text body onto a channel not declared
    /// `non_text`. The diagnostic names the port, the body's content type and
    /// length, and the fix. Structural: no later activation repairs it.
    TextOnlyChannel(String),
    /// The host refused a body as malformed — a content type that does not
    /// parse, or a text-typed body that is not UTF-8 — with its diagnostic.
    InvalidBody(String),
}

impl Error {
    /// Construct a `MalformedEnvelope` error with a formatted message.
    pub fn malformed(msg: impl core::fmt::Display) -> Self {
        Error::MalformedEnvelope(format!("{msg}"))
    }

    /// Construct a `ProcessingFailed` error with a formatted message.
    pub fn failed(msg: impl core::fmt::Display) -> Self {
        Error::ProcessingFailed(format!("{msg}"))
    }

    /// Whether this is the transient refusal — a bucket that refills — rather
    /// than a structural one.
    pub fn is_quota(&self) -> bool {
        matches!(self, Error::QuotaExceeded(_))
    }
}

/// The diagnostic message alone, without the variant: the SDK writes each
/// message to name what failed, so it reads as text a model or an operator
/// is shown.
impl core::fmt::Display for Error {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Error::MalformedEnvelope(msg)
            | Error::ProcessingFailed(msg)
            | Error::QuotaExceeded(msg)
            | Error::NotPending(msg)
            | Error::TextOnlyChannel(msg)
            | Error::InvalidBody(msg) => f.write_str(msg),
        }
    }
}

// ── activation / dispatch ─────────────────────────────────────────────────────

/// A port the specification declares `sync`, or the reserved mount cause.
///
/// Implemented by the scaffold's generated `SyncPort` enum and by [`Mount`]; a
/// guest never implements it. It is what holds the two halves of a gesture to
/// one spelling — [`dom::listen`] wires a port and [`Activation::sync_is`]
/// matches on the same item — and what holds both halves to the specification,
/// since the only inhabited implementor a guest can name is generated from it.
pub trait SyncPortName: Copy {
    /// The port name as the host spells it.
    fn name(self) -> &'static str;
}

/// A sync port a gesture may be wired to: one the specification declares
/// `sync`.
///
/// Implemented by the scaffold's generated `SyncPort` enum and by nothing else.
/// [`Mount`] is a [`SyncPortName`] — it is a cause [`Activation::sync_is`] asks
/// about — and deliberately not a `ListenPort`: the mount cause is the host's
/// to mint, no specification declares it, and every host refuses a listen on
/// it. Separating the two bounds is what makes that refusal a compile error at
/// the [`dom::listen`] call instead of a dead instance in a browser.
pub trait ListenPort: SyncPortName {}

/// The reserved cause of a mount activation: the instance's first call, where a
/// `dom`-granted component builds its UI, and the one sync cause no
/// specification declares.
///
/// It lives at the crate root rather than in [`dom`] because a backend host
/// mints mount activations too, and a backend guest holds no `dom` grant.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Mount;

// The one spelling of the mount cause on this side of the ABI. The host's half
// is `MOUNT_SYNC_PORT` in `brenn-surface-contract`, held equal to this line by
// `the_guest_half_of_the_mount_port_spells_the_same_string`. Reserved by its
// colon, which no specification identifier can spell.
const MOUNT_PORT_NAME: &str = "brenn:mount";

/// The mount cause, to pass to [`Activation::sync_is`].
pub const MOUNT: Mount = Mount;

impl SyncPortName for Mount {
    fn name(self) -> &'static str {
        MOUNT_PORT_NAME
    }
}

// TODO(surface-guest-mount-idiom): every UI kind hand-copies the same mount
// bookkeeping around this constant — an `Option<View>` field, an identical
// `expect`, and a mount arm in its handler. The SDK should own the lifecycle;
// which shape it takes is a `Processor`-trait decision. There is an out-of-tree
// copy, so the shape is one an author outside this repository reproduces from
// an example.

/// Trait for processor logic. Implement this and wire with `export_processor!`.
pub trait Processor {
    /// Process one activation. Published messages are buffered and flushed
    /// atomically iff this returns `Ok`; `Err` discards all buffered publishes.
    ///
    /// The `Ok` payload is the reply to a **sync-call** activation — one whose
    /// [`Activation::sync`] names a port. Answer `Some` only there: a reply on
    /// an ordinary activation is a host trap, because a component replying to a
    /// cause that asked nothing has lost track of why it was called. Ordinary
    /// activations return `Ok(None)`. A text reply is
    /// `Ok(Some(text.into()))`.
    fn receive(activation: Activation) -> Result<Option<Body>, Error>;
}

/// One activation: a snapshot of all bound input ports.
///
/// Contains one `PortWindow` per bound input port, in config order
/// (`cfg.inputs` order). Every bound port appears in every activation;
/// a port with no new messages arrives as a pure-context window
/// (`new_from == envelopes.len()`).
pub struct Activation {
    windows: Vec<PortWindow>,
    deferred: Vec<DeferredWindow>,
    now: Option<u64>,
    sync: Option<String>,
}

impl Activation {
    /// Iterate over all port windows in config order.
    pub fn port_windows(&self) -> impl Iterator<Item = &PortWindow> {
        self.windows.iter()
    }

    /// Iterate over all output-port deferred windows in config order. Each
    /// window holds this component's own parked messages on that output's
    /// channel, soonest release first.
    pub fn deferred_windows(&self) -> impl Iterator<Item = &DeferredWindow> {
        self.deferred.iter()
    }

    /// The deferred window for one output port by name, if that port is bound.
    pub fn deferred_for(&self, port: &str) -> Option<&DeferredWindow> {
        self.deferred.iter().find(|w| w.port == port)
    }

    /// The host's wall clock at drain, epoch milliseconds UTC. Use it to compute
    /// an absolute `deliver_after` for [`publish_deferred`] without holding a
    /// clock. `None` where the host exposes no UTC clock; decline to schedule
    /// rather than invent an instant.
    pub fn now(&self) -> Option<u64> {
        self.now
    }

    /// The live sync port's name when this is a sync-call activation, `None`
    /// otherwise — which is every activation a message delivery causes, and
    /// every activation a backend host mints.
    ///
    /// The named port is in [`Activation::port_windows`] like any other,
    /// carrying exactly the one live request. Answering it is the `Ok(Some(..))`
    /// return of [`Processor::receive`].
    pub fn sync(&self) -> Option<&str> {
        self.sync.as_deref()
    }

    /// Is this a sync-call activation on `port`?
    ///
    /// The comparison a handler writes against the same [`SyncPortName`] item
    /// it passed to [`dom::listen`], so the two halves of a gesture share one
    /// spelling instead of two string literals. [`MOUNT`] is the item a
    /// mounting kind asks about first.
    pub fn sync_is<P: SyncPortName>(&self, port: P) -> bool {
        self.sync() == Some(port.name())
    }

    /// The live request's window on a sync-call activation — the [`Self::sync`]
    /// port's entry among the windows — or `None` on an asynchronous one.
    ///
    /// Panics when `sync` names a port the activation does not carry. The host
    /// assembles both halves together, so their disagreement is a host bug, and
    /// windowing a request that is not there is not a state to carry on from.
    pub fn sync_window(&self) -> Option<&PortWindow> {
        let port = self.sync.as_deref()?;
        Some(
            self.windows
                .iter()
                .find(|window| window.port() == port)
                .expect("a sync-call activation carries the window of the port it names"),
        )
    }

    /// The live request on a sync-call activation — the sync port's name and the
    /// one envelope carrying the request — or `None` on an asynchronous one.
    ///
    /// This is half of the gesture idiom; [`Self::delivered_windows`] is the
    /// other half. A handler reads the request here and folds deliveries there,
    /// and never sees the request twice.
    ///
    /// Panics when the window carries other than exactly one new envelope. The
    /// host mints the request and windows it alone, so any other count is a host
    /// bug, and answering a gesture from the wrong request — or from none — is
    /// not a state to carry on from.
    pub fn sync_request(&self) -> Option<(&str, Result<MessageEnvelope, Error>)> {
        let window = self.sync_window()?;
        assert_eq!(
            window.new_messages().len(),
            1,
            "a sync-call activation's window on port {:?} carries the one live request, not {} \
             of them",
            window.port(),
            window.new_messages().len(),
        );
        let request = window
            .new_envelopes()
            .next()
            .expect("the window carries one new envelope");
        Some((window.port(), request))
    }

    /// The live request of a sync-call activation, parsed as the gesture a
    /// `dom::listen` listener synthesized, or `None` on an asynchronous one.
    ///
    /// For a handler on a port it listened with: the request on any other sync
    /// port is not a gesture, and parsing it as one is the `Err`.
    pub fn gesture(&self) -> Option<Result<dom::Gesture, Error>> {
        let (port, request) = self.sync_request()?;
        Some(request.and_then(|envelope| {
            serde_json::from_str(envelope.text_body()?).map_err(|e| {
                Error::malformed(format!("the gesture request on sync port {port:?}: {e}"))
            })
        }))
    }

    /// Every window this activation *delivered*: its ports, minus the sync
    /// request's. The request is not a message anyone published, so it belongs
    /// in no delivery fold.
    ///
    /// The whole window list on an asynchronous activation, so a handler that
    /// folds through this reads the same worldview either way and cannot forget
    /// the exclusion the day it grows a gesture.
    pub fn delivered_windows(&self) -> impl Iterator<Item = &PortWindow> {
        let sync = self.sync.as_deref();
        self.windows
            .iter()
            .filter(move |window| Some(window.port()) != sync)
    }

    /// Take one port's window out, so a component folding through
    /// [`Self::delivered_windows`] never sees it.
    ///
    /// The one caller is [`RetainedState::load`], which reads the state body
    /// out of the window it takes: the port is the SDK's own mechanism, and a
    /// component asked to recognize and skip it every time would have one more
    /// thing to forget on every activation.
    fn take_window(&mut self, port: &str) -> Option<PortWindow> {
        let at = self
            .windows
            .iter()
            .position(|window| window.port() == port)?;
        Some(self.windows.remove(at))
    }
}

/// One output port's view onto this component's own parked (deferred) messages,
/// soonest release first — a snapshot at drain.
pub struct DeferredWindow {
    port: String,
    entries: Vec<DeferredEntry>,
}

impl DeferredWindow {
    /// Logical output port name from host config.
    pub fn port(&self) -> &str {
        &self.port
    }

    /// This component's parked messages on the port's channel, release-ordered.
    pub fn entries(&self) -> &[DeferredEntry] {
        &self.entries
    }
}

/// One parked message in a [`DeferredWindow`].
pub struct DeferredEntry {
    index: u32,
    body: Body,
    deliver_after: u64,
}

impl DeferredEntry {
    /// Position within the window (release-ordered) — the handle a future
    /// cancel/edit will name. Snapshot-relative to the window it arrived in.
    pub fn index(&self) -> u32 {
        self.index
    }

    /// The body this component published for deferred delivery.
    pub fn body(&self) -> &Body {
        &self.body
    }

    /// Scheduled release time, epoch milliseconds UTC.
    pub fn deliver_after(&self) -> u64 {
        self.deliver_after
    }
}

// TODO(guest-envelope-accessors): no whole-window accessor; consumers chain
// `context_messages` and `new_messages` (or the envelope halves) by hand to
// read context then new in order.
/// Messages and context for one logical input port.
pub struct PortWindow {
    port: String,
    dropped: u32,
    /// All messages: context (..new_from) then new (new_from..).
    messages: Vec<Message>,
    new_from: usize,
}

impl Activation {
    /// The window of a reserved input port the host wires, or
    /// `Err(MalformedEnvelope)` when this component has none.
    fn reserved_window(&self, port: &str) -> Result<&PortWindow, Error> {
        self.windows
            .iter()
            .find(|window| window.port == port)
            .ok_or_else(|| Error::malformed(format!("no `{port}` port in this activation")))
    }
}

impl PortWindow {
    /// Logical input port name from host config.
    pub fn port(&self) -> &str {
        &self.port
    }

    /// Within-host-lifetime gap signal only; always 0 for sampled ports.
    /// `dropped == 0` is NOT proof of no-gap across a host restart.
    /// See the caveats on `port-window.dropped` in `processor.wit`.
    pub fn dropped(&self) -> u32 {
        self.dropped
    }

    /// New (unprocessed) envelopes for this activation, parsed by
    /// [`Message::envelope`].
    ///
    /// Parse failure yields `Err(Error::MalformedEnvelope)` for that item;
    /// the caller decides whether to skip (`filter_map`) or fail the batch
    /// (`env?`).
    pub fn new_envelopes(&self) -> impl Iterator<Item = Result<MessageEnvelope, Error>> + '_ {
        self.new_messages().iter().map(Message::envelope)
    }

    /// Retained context envelopes (channel-wide most-recent, NOT a
    /// per-subscriber delivery log), parsed by
    /// [`Message::envelope`].
    pub fn context_envelopes(&self) -> impl Iterator<Item = Result<MessageEnvelope, Error>> + '_ {
        self.context_messages().iter().map(Message::envelope)
    }

    /// New (unprocessed) messages for this activation, as handed over.
    pub fn new_messages(&self) -> &[Message] {
        &self.messages[self.new_from..]
    }

    /// Retained context messages, as handed over.
    pub fn context_messages(&self) -> &[Message] {
        &self.messages[..self.new_from]
    }
}

/// A message's port and index in this activation's windows, kept by a value
/// parsed from it so the value can open the message's attachments.
#[derive(Clone, Debug, PartialEq, Eq)]
struct WindowPlace {
    port: String,
    index: u32,
}

impl WindowPlace {
    fn of(message: &Message) -> WindowPlace {
        WindowPlace {
            port: message.port().to_owned(),
            index: message.index(),
        }
    }

    fn open(&self, name: &str) -> Result<blobs::Blob, blobs::OpenError> {
        blobs::open_at(&self.port, self.index, name)
    }
}

/// Export glue macro: implements the WIT `Guest` trait for a shim that
/// validates the activation and delegates to your `Processor` impl.
///
/// ```rust,ignore
/// struct MyProcessor;
/// impl brenn_guest::Processor for MyProcessor {
///     fn receive(
///         a: brenn_guest::Activation,
///     ) -> Result<Option<brenn_guest::Body>, brenn_guest::Error> {
///         // ...
///         Ok(None)
///     }
/// }
/// brenn_guest::export_processor!(MyProcessor);
/// ```
#[macro_export]
macro_rules! export_processor {
    ($ty:ty) => {
        struct __BrennGuestShim;
        impl $crate::bindings::Guest for __BrennGuestShim {
            fn receive(a: $crate::contract::RawActivation) -> $crate::contract::RawReply {
                $crate::contract::receive::<$ty>(a)
            }
        }
        $crate::export!(__BrennGuestShim with_types_in $crate::bindings);
    };
}

// ── envelope helpers ──────────────────────────────────────────────────────────

/// Extension methods for `MessageEnvelope`.
///
/// An `mqtt:` or `webhook:` message's body is the transport's payload itself
/// and its `transport` holds the metadata, which the `*_transport` accessors
/// read. A payload too large for a body is the message's `payload` attachment
/// instead, its body empty text; [`blobs::payload`] reads either.
pub trait MessageEnvelopeExt {
    /// The body's text.
    ///
    /// Returns `Err(MalformedEnvelope)` if the body is not text — a body on a
    /// channel declared `non_text`, which a component reads through
    /// [`Message::body`].
    fn text_body(&self) -> Result<&str, Error>;

    /// Deserialize the `body` field as `T`.
    ///
    /// Returns `Err(MalformedEnvelope)` with context on parse failure.
    fn json_body<T: serde::de::DeserializeOwned>(&self) -> Result<T, Error>;

    /// The MQTT metadata of an `mqtt:` message.
    ///
    /// Returns `Err(ProcessingFailed)` if `envelope_type != "mqtt"` or the
    /// message carries no MQTT `transport`.
    // TODO(ingress-wrapped-shape-out-of-tree-readers): the owner's out-of-tree
    // component repository that builds `profile-switcher` and `fleet-processor`
    // still reads the retired wrapper; its readers move to this accessor.
    fn mqtt_transport(&self) -> Result<&MqttTransport, Error>;

    /// The webhook metadata of a `webhook:` message.
    ///
    /// Returns `Err(ProcessingFailed)` if `envelope_type != "webhook"` or the
    /// message carries no webhook `transport`.
    fn webhook_transport(&self) -> Result<&WebhookTransport, Error>;
}

/// `Err(ProcessingFailed)` unless the envelope's scheme is `expected`.
fn require_scheme(envelope: &MessageEnvelope, expected: ChannelScheme) -> Result<(), Error> {
    if envelope.envelope_type != expected {
        return Err(Error::failed(format!(
            "expected {expected:?} envelope, got {:?}",
            envelope.envelope_type
        )));
    }
    Ok(())
}

/// `Err(ProcessingFailed)` for an ingress message with no transport metadata.
fn missing_transport(scheme: &str) -> Error {
    Error::failed(format!("{scheme} message carries no transport metadata"))
}

impl MessageEnvelopeExt for MessageEnvelope {
    fn text_body(&self) -> Result<&str, Error> {
        self.body
            .as_text()
            .ok_or_else(|| Error::malformed(format!("body is not text: {}", self.body.summary())))
    }

    fn json_body<T: serde::de::DeserializeOwned>(&self) -> Result<T, Error> {
        serde_json::from_str(self.text_body()?)
            .map_err(|e| Error::malformed(format!("body JSON: {e}")))
    }

    fn mqtt_transport(&self) -> Result<&MqttTransport, Error> {
        require_scheme(self, ChannelScheme::Mqtt)?;
        match &self.transport {
            Some(TransportMeta::Mqtt(transport)) => Ok(transport),
            Some(other) => Err(Error::failed(format!(
                "mqtt message carries {:?} transport metadata",
                other.scheme()
            ))),
            None => Err(missing_transport("mqtt")),
        }
    }

    fn webhook_transport(&self) -> Result<&WebhookTransport, Error> {
        require_scheme(self, ChannelScheme::Webhook)?;
        match &self.transport {
            Some(TransportMeta::Webhook(transport)) => Ok(transport),
            Some(other) => Err(Error::failed(format!(
                "webhook message carries {:?} transport metadata",
                other.scheme()
            ))),
            None => Err(missing_transport("webhook")),
        }
    }
}

// ── ports ─────────────────────────────────────────────────────────────────────

/// Buffer a message on the named output port using the port's configured
/// default urgency.
///
/// **Requires grant:** `"ports"` in `[[wasm_consumer]]` grants.
///
/// `body` is anything that converts to a [`BodyRef`]: a `&str` or `&String`
/// is an untyped text body; bytes are
/// `BodyRef::typed("application/octet-stream", &bytes)`, and need a channel
/// declared `non_text` ([`Error::TextOnlyChannel`] otherwise).
///
/// Diagnostic on error: `"publish to {port}: {variant}"`.
pub fn publish<'a>(port: &str, body: impl Into<BodyRef<'a>>) -> Result<(), Error> {
    contract::publish(port, body.into())
}

/// Serialize `value` to JSON and publish it on the named output port.
///
/// **Requires grant:** `"ports"` in `[[wasm_consumer]]` grants.
///
/// The body is untyped text, as every JSON convenience in this crate
/// publishes: stating `application/json` would change what every reader of
/// the channel is shown — a conversation is shown a typed body's content type
/// — for nothing a reader that parses the body gains. A component that wants
/// the type stated publishes
/// `BodyRef::typed("application/json", json.as_bytes())` itself.
pub fn publish_json<T: serde::Serialize>(port: &str, value: &T) -> Result<(), Error> {
    let payload =
        serde_json::to_string(value).map_err(|e| Error::failed(format!("serialize: {e}")))?;
    publish(port, &payload)
}

/// Buffer a message with an explicit urgency override.
///
/// **Requires grant:** `"ports"` in `[[wasm_consumer]]` grants.
///
/// Use when per-message urgency intent differs from the port default.
/// `Urgency` variants bridge exhaustively to WIT urgency — adding a variant
/// on either side fails compilation.
pub fn publish_with_urgency<'a>(
    port: &str,
    body: impl Into<BodyRef<'a>>,
    urgency: Urgency,
) -> Result<(), Error> {
    contract::publish_with_urgency(port, body.into(), urgency)
}

/// Buffer a message on the named output port to become observable only at
/// `deliver_after` (epoch milliseconds UTC). A `deliver_after` at or before the
/// activation's `now` publishes immediately. This is the timer idiom: schedule
/// a message to yourself at a future instant, most often to wake yourself again.
///
/// **Requires grant:** `"ports"` in `[[wasm_consumer]]` grants.
///
/// Compute `deliver_after` from [`Activation::now`] plus your delay; a guest has
/// no clock of its own.
pub fn publish_deferred<'a>(
    port: &str,
    body: impl Into<BodyRef<'a>>,
    deliver_after: u64,
) -> Result<(), Error> {
    contract::publish_deferred(port, body.into(), deliver_after)
}

/// How a [`publish_with_attachments`] message is published: `None` in a field
/// is what [`publish`] does — the port's configured default urgency, and
/// publication at the flush.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PublishOptions {
    /// The message's urgency, or `None` for the port's default.
    pub urgency: Option<Urgency>,
    /// Hold the message until this instant, epoch milliseconds UTC, as
    /// [`publish_deferred`]; `None` publishes at the flush.
    pub deliver_after: Option<u64>,
}

/// Why [`publish_with_attachments`] refused a message. The first five mean
/// what the matching [`publish`] refusals mean.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PublishAttachmentsError {
    /// The component lacks the `ports` grant, or the bound channel fails the
    /// host's output ACL.
    NotPermitted,
    /// The body is over the size cap, with the host's diagnostic. The body
    /// alone is weighed, never the attachments.
    InvalidPayload(String),
    /// The body is malformed, with the host's diagnostic.
    InvalidBody(String),
    /// A non-text body on a channel not declared `non_text`. A text body may
    /// carry attachments of any content type.
    TextOnlyChannel,
    /// This activation's publish budget is spent.
    QuotaExceeded,
    /// An attachment name outside the grammar of [`AttachmentName::new`],
    /// with the name.
    InvalidAttachmentName(String),
    /// The same attachment name given twice, with the name.
    DuplicateAttachmentName(String),
    /// More than [`brenn_envelope::MAX_ATTACHMENTS_PER_MESSAGE`] attachments.
    TooManyAttachments,
}

impl From<PublishAttachmentsError> for Error {
    fn from(e: PublishAttachmentsError) -> Error {
        contract::publish_attachments_error(e)
    }
}

/// Buffer a message on the named output port carrying `body` and each named
/// blob, with `options`.
///
/// **Requires grants:** `"ports"` to publish, and `"blobs"` for the interface
/// this calls and for any [`blobs::Blob`] to pass. Without `"ports"` every
/// call is [`PublishAttachmentsError::NotPermitted`]. A component that calls
/// this imports the `ports` interface for its error type, whether or not it
/// calls [`publish`], so its class requires `ports`.
///
/// The message takes its place in call order among the other publishes of
/// the activation and is flushed with them, iff `receive` returns `Ok`. It
/// holds its blobs from this call: the handles may be dropped after it.
/// Forwarding a received attachment is opening it with [`blobs::open`] and
/// passing the handle, which copies no byte. The same blob may appear under
/// two names. An empty list publishes as [`publish`] does.
pub fn publish_with_attachments<'a>(
    port: &str,
    body: impl Into<BodyRef<'a>>,
    attachments: &[(&str, &blobs::Blob)],
    options: PublishOptions,
) -> Result<(), PublishAttachmentsError> {
    contract::publish_with_attachments(
        port,
        body.into(),
        &blobs::raw_attachments(attachments),
        options,
    )
}

/// Why [`publish_parameterized`] refused a message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PublishParameterizedError {
    /// A refusal [`publish_with_attachments`] gives, with its meaning.
    Plain(PublishAttachmentsError),
    /// A parameter value outside the grammar, with the host's diagnostic
    /// naming the parameter.
    InvalidParameter(String),
}

impl From<PublishParameterizedError> for Error {
    fn from(e: PublishParameterizedError) -> Error {
        match e {
            PublishParameterizedError::Plain(plain) => plain.into(),
            PublishParameterizedError::InvalidParameter(why) => Error::ProcessingFailed(format!(
                "publish with parameters: invalid-parameter: {why}"
            )),
        }
    }
}

/// Buffer a message on the named output port, giving a value for each
/// parameter the port's declaration names, as [`publish_with_attachments`]
/// otherwise does; returns the id the message is committed under.
///
/// **Requires grants:** as [`publish_with_attachments`].
///
/// `parameters` names exactly the parameters the specification declares on
/// `port`, each once, in any order; a port that declares none takes an empty
/// slice. Any other set traps the activation, as a publish to an undeclared
/// port does, and so does a parameterless publish ([`publish`] and its
/// siblings) on a port that declares parameters. A value is 1 to 128 bytes
/// with no control character, none of `/`, `+` and `#`, and no leading `$`;
/// any other is [`PublishParameterizedError::InvalidParameter`].
///
/// The id is what a delivery status's `message_id` names when the deployer's
/// binding reports outcomes ([`delivery`]). On a declared, unwired port the
/// message is dropped and the id names nothing.
///
/// # Panics
///
/// If the host returns an id that is not a UUID: a host contract violation.
pub fn publish_parameterized<'a>(
    port: &str,
    body: impl Into<BodyRef<'a>>,
    attachments: &[(&str, &blobs::Blob)],
    parameters: &[(&str, &str)],
    options: PublishOptions,
) -> Result<uuid::Uuid, PublishParameterizedError> {
    contract::publish_parameterized(
        port,
        body.into(),
        &blobs::raw_attachments(attachments),
        parameters,
        options,
    )
}

/// Why [`publish_parameterized_json`] refused a message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PublishParameterizedJsonError {
    /// The value did not serialize, with the serializer's diagnostic; nothing
    /// reached the host.
    Serialize(String),
    /// What [`publish_parameterized`] refused, with its meaning.
    Publish(PublishParameterizedError),
}

impl From<PublishParameterizedJsonError> for Error {
    fn from(e: PublishParameterizedJsonError) -> Error {
        match e {
            PublishParameterizedJsonError::Serialize(why) => {
                Error::failed(format!("serialize: {why}"))
            }
            PublishParameterizedJsonError::Publish(publish) => publish.into(),
        }
    }
}

/// Serialize `value` to JSON and publish it on the named output port with
/// `parameters`, as [`publish_parameterized`] does with no attachments;
/// returns the id the message is committed under.
///
/// **Requires grants:** `"ports"` and `"blobs"`, as [`publish_parameterized`].
///
/// This is to [`publish_parameterized`] what [`publish_json`] is to
/// [`publish`]: the body is untyped text, and everything else — the parameter
/// rules, the traps, the id — is [`publish_parameterized`]'s.
///
/// The error stays typed because one refusal depends on the data: a component
/// that fills a parameter from an inbound message matches
/// `Err(PublishParameterizedJsonError::Publish(PublishParameterizedError::InvalidParameter(_)))`
/// to drop that message, and sends every other error through `?`.
///
/// # Panics
///
/// As [`publish_parameterized`].
pub fn publish_parameterized_json<T: serde::Serialize>(
    port: &str,
    value: &T,
    parameters: &[(&str, &str)],
    options: PublishOptions,
) -> Result<uuid::Uuid, PublishParameterizedJsonError> {
    let payload = serde_json::to_string(value)
        .map_err(|e| PublishParameterizedJsonError::Serialize(e.to_string()))?;
    publish_parameterized(port, &payload, &[], parameters, options)
        .map_err(PublishParameterizedJsonError::Publish)
}

/// Cancel one of this component's own parked messages on `port`, named by its
/// `index` into the deferred window this activation delivered
/// ([`DeferredWindow::entries`]). Buffered and applied atomically iff `receive`
/// returns `Ok`; a message that released between drain and flush is a benign
/// no-op, not an error.
///
/// **Requires grant:** `"ports"` in `[[wasm_consumer]]` grants.
pub fn defer_cancel(port: &str, index: u32) -> Result<(), Error> {
    contract::defer_cancel(port, index)
}

/// Edit one of this component's own parked messages on `port`, named by its
/// `index` into the deferred window this activation delivered. `body` and
/// `deliver_after` are each `Some` to change, `None` to leave alone. Buffered and
/// applied atomically iff `receive` returns `Ok`; same index and race semantics
/// as [`defer_cancel`].
///
/// **Requires grant:** `"ports"` in `[[wasm_consumer]]` grants.
pub fn defer_edit(
    port: &str,
    index: u32,
    body: Option<BodyRef<'_>>,
    deliver_after: Option<u64>,
) -> Result<(), Error> {
    contract::defer_edit(port, index, body, deliver_after)
}

/// Cancel every standing wake this activation's window carries on `port`, and
/// park the next one where there is one.
///
/// The timer idiom in one call: a component that wakes itself keeps at most one
/// parked message on its own port, so it cancels what the window shows before it
/// parks the next. `release_at` is `None` where there is no next instant — a
/// fixed mode with no boundary, a display with no expiry — and then nothing is
/// parked.
///
/// **Requires grant:** `"ports"` in `[[wasm_consumer]]` grants.
///
/// # Panics
///
/// On any refusal but an exhausted quota. A ticker that fails to re-park stops
/// ticking, and for every reason but the quota it stops *forever*: the port is
/// not a bound output of this instance, or the index is not one this
/// activation's own window carried, or the release instant is not
/// representable. Each is a deployment or a component fault that no later
/// activation repairs, and a log line on a page that then silently stops
/// tracking time is that fault hidden rather than reported. A quota is the one
/// refusal a conforming deployment produces transiently — buckets refill per
/// activation — so it is logged and the activation carries on.
pub fn repark<'a>(
    activation: &Activation,
    port: &str,
    body: impl Into<BodyRef<'a>>,
    release_at: Option<u64>,
) {
    if let Some(window) = activation.deferred_for(port) {
        for entry in window.entries() {
            if let Err(err) = defer_cancel(port, entry.index()) {
                assert!(
                    err.is_quota(),
                    "brenn-guest: the stale tick on {port:?} could not be cancelled: {err:?}"
                );
                log::error(format!(
                    "stale tick on {port:?} could not be cancelled: quota exceeded"
                ));
            }
        }
    }
    let Some(deliver_after) = release_at else {
        return;
    };
    if let Err(err) = publish_deferred(port, body, deliver_after) {
        assert!(
            err.is_quota(),
            "brenn-guest: the tick on {port:?} could not be scheduled: {err:?}"
        );
        log::error(format!(
            "tick on {port:?} could not be scheduled: quota exceeded"
        ));
    }
}

/// Typed publish handle: the type parameter is the payload type, and a handle
/// publishes nothing else.
///
/// **Requires grant:** `"ports"` in `[[wasm_consumer]]` grants.
///
/// An owned payload binds through a `const`:
///
/// ```rust,ignore
/// const OUT: brenn_guest::OutPort<MyMessage> = brenn_guest::OutPort::new("out");
/// OUT.publish(&my_message)?;
/// ```
///
/// A payload that borrows cannot be named in a `const` — its lifetime has no
/// spelling there — so construct the handle at the call instead, where the
/// lifetime is inferred:
///
/// ```rust,ignore
/// brenn_guest::OutPort::new("out").publish(&MyMessage { text })?;
/// ```
///
/// A guest with a specification-generated module reaches both idioms through
/// its handle accessors rather than through `new`, and there the type parameter
/// is bounded by the port's own payload marker trait — so the payload type is
/// bound to the port once, by an impl, and every publish site is checked
/// against that binding.
pub struct OutPort<T> {
    name: &'static str,
    _marker: PhantomData<fn() -> T>,
}

impl<T: serde::Serialize> OutPort<T> {
    /// Create a typed port handle. `name` is the logical output port name
    /// from host config.
    pub const fn new(name: &'static str) -> Self {
        OutPort {
            name,
            _marker: PhantomData,
        }
    }

    /// The logical output port name this handle publishes on.
    pub const fn name(&self) -> &'static str {
        self.name
    }

    /// Serialize `value` and publish it, untyped text as [`publish_json`]
    /// publishes, with the port's configured default urgency.
    pub fn publish(&self, value: &T) -> Result<(), Error> {
        publish_json(self.name, value)
    }

    /// Serialize `value` and publish with an explicit urgency override.
    pub fn publish_with_urgency(&self, value: &T, urgency: Urgency) -> Result<(), Error> {
        let payload =
            serde_json::to_string(value).map_err(|e| Error::failed(format!("serialize: {e}")))?;
        publish_with_urgency(self.name, &payload, urgency)
    }
}

// ── retained state ────────────────────────────────────────────────────────────

/// How a [`RetainedState`] body is written and read: a content type, and the
/// bytes a value encodes to.
///
/// [`Json`] is the default, publishing JSON as untyped text. A binary state is
/// an author's own codec — a type implementing this for the state type, with a
/// non-text `CONTENT_TYPE` such as `application/octet-stream` — and the SDK
/// prescribes no layout. The state port's channel must then be declared
/// `non_text` (see [`RetainedState`]).
pub trait StateCodec<T> {
    /// The content type the state body is published with; `None` is untyped
    /// text. [`RetainedState::load`] refuses a stored body whose content type
    /// is not exactly this one, before `decode` sees it.
    const CONTENT_TYPE: Option<&'static str>;

    /// Encode `value` to the body's bytes. Must encode an unchanged value to
    /// the same bytes every time: the unchanged-state skip compares bytes.
    ///
    /// An `Err` means this activation's state is not stored. Inside
    /// [`RetainedState::around_on`], [`StateLoss`] answers for it as it does for
    /// a store the host refused: `FailActivation` fails the activation,
    /// `Recover` logs the codec's error on every activation that hits it and
    /// leaves the last stored body in place.
    fn encode(value: &T) -> Result<Vec<u8>, Error>;

    /// Decode a stored body's bytes. An `Err` is an unreadable state, which
    /// [`StateLoss`] answers for.
    fn decode(bytes: &[u8]) -> Result<T, Error>;
}

/// The default [`StateCodec`]: the value as JSON, published as untyped text.
pub struct Json;

impl<T: serde::Serialize + serde::de::DeserializeOwned> StateCodec<T> for Json {
    const CONTENT_TYPE: Option<&'static str> = None;

    fn encode(value: &T) -> Result<Vec<u8>, Error> {
        serde_json::to_vec(value)
            .map_err(|e| Error::failed(format!("retained state serialize: {e}")))
    }

    fn decode(bytes: &[u8]) -> Result<T, Error> {
        serde_json::from_slice(bytes)
            .map_err(|e| Error::malformed(format!("retained state body JSON: {e}")))
    }
}

/// A component's state, kept on a retained `io` port instead of in linear
/// memory, written and read through the codec `C`.
///
/// Linear memory is activation-scoped: an instance's statics, `thread_local!`s
/// and heap live for exactly one activation, so a value a component wants on
/// the next one has to go back out onto the bus. The channel carrying it is the
/// state variable — `retain_depth = 1` so the newest body is always in the
/// port's context window, `push_depth = 0` so writing it never wakes its own
/// author.
///
/// The port is an ordinary `io` port in the specification:
///
/// ```text
/// io state;
/// ```
///
/// It declares no parameters: a state cell stores through the parameterless
/// publish, which traps on a port that declares any.
///
/// and an ordinary binding in the document that stamps the instance:
///
/// ```text
/// io state { push_depth = 0; retain_depth = 1; }
/// ```
///
/// Those two depths are this helper's, not an operator's choice, and nothing
/// checks them: a wider `retain_depth` keeps dead bodies alive behind the one
/// `load` reads, and a `push_depth` above zero makes every state write wake its
/// own author.
// TODO(retained-state-port-attribute): the pair belongs on the port in the
// specification, so no document transcribes it and no binding can override it.
///
/// **A binary state needs a `non_text` channel.** With a codec whose
/// `CONTENT_TYPE` is not a text type, the channel must be declared to carry
/// non-text bodies — on a surface, in the binding:
///
/// ```text
/// io state { push_depth = 0; retain_depth = 1; non_text = true; }
/// ```
///
/// and on the backend, on the channel itself. Without it the first store fails
/// the activation with [`Error::TextOnlyChannel`], under either [`StateLoss`].
///
/// **A state body is one message**, so it is bounded by the channel's
/// `max_body_bytes` (65,536 bytes unless the channel or surface raises it,
/// applied on a page to page-local publishes too) and by the 4 MiB of
/// publishes one activation may make.
///
/// The idiom is load, work, store, and [`RetainedState::around`] (or
/// [`RetainedState::around_on`] for a codec of your own) is all three — a
/// component's `receive` is one call to it. [`RetainedState::load`] and
/// [`RetainedState::store`] are underneath it, for a component whose shape
/// `around` does not fit.
///
/// `store` publishes through the ordinary buffer, so a state write is discarded
/// with everything else when the activation returns `Err` — the state a failed
/// activation would have left behind is exactly the state nobody wants kept.
/// It also skips the publish outright when the encoded bytes match what `load`
/// read, so an activation that changed nothing costs no message and no budget.
/// The comparison is against the body `load` took out of the activation, so
/// no second copy of the state is kept for it. That skip is a byte comparison,
/// so a state must encode the same way twice: a `std::collections::HashMap` in
/// a JSON body iterates in an order seeded per instance and defeats it, where a
/// `BTreeMap` does not.
///
/// Host resources the component holds by handle — DOM elements — are owned by
/// the mount and not by the memory, so a [`dom::Node`] stored in a state body
/// names the same element on the next activation.
pub struct RetainedState<T, C = Json> {
    port: &'static str,
    /// The encoded body `load` read, so `store` can tell an unchanged state
    /// from a changed one. `None` before a `load` that read a body of this
    /// codec's type, which makes the next `store` unconditional.
    seen: Option<Vec<u8>>,
    _marker: PhantomData<fn() -> (T, C)>,
}

/// What a component does when a retained state body is lost — one it cannot
/// decode, a value its codec will not encode, or a write the host refused to
/// accept. The one decision
/// [`RetainedState::around`] leaves to its caller.
///
/// Which answer is right depends on what the state holds. A component whose
/// state carries [`dom::Node`] handles cannot carry on without them — it would
/// build a second view over the first — so it fails the activation. One whose
/// state is a recomputable summary loses a recomputation and nothing else, so
/// it carries on.
///
/// All three losses are ordinary events rather than host faults: an unreadable
/// body is a version skew across a deploy — a changed type, or a changed codec
/// whose content type no longer matches the stored body's; a value the codec
/// will not encode depends on that value, so a later activation may leave one
/// that encodes; and a refused write is a body over the host's per-message cap
/// or a spent publish budget.
///
/// A write refused for its *shape* is none of these, and no answer here covers
/// it: [`Error::TextOnlyChannel`] (a non-text codec on a channel not declared
/// `non_text`) and [`Error::InvalidBody`] fail the activation either way,
/// because under `Recover` the state would never persist and the log would say
/// so on every activation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StateLoss {
    /// Fail the activation: an unreadable body is refused before `body` runs,
    /// and a value that will not encode or a refused write is refused after it.
    FailActivation,
    /// Log it and carry on: an unreadable body starts from `T::default()`, and
    /// a value that will not encode or a refused write leaves the last body
    /// that was accepted for the next activation to reconcile from.
    Recover,
}

impl<T: serde::Serialize + serde::de::DeserializeOwned> RetainedState<T, Json> {
    /// Bind a JSON state cell to a port handle — normally the specification's
    /// own, `spec::state()`.
    pub const fn new(port: OutPort<T>) -> Self {
        RetainedState::on(port.name())
    }

    /// Run one activation around a JSON state cell: load the state, hand it to
    /// `body` along with the activation, store what `body` left.
    ///
    /// This is the whole idiom, so a component's `receive` is the call and
    /// nothing else:
    ///
    /// ```rust,ignore
    /// fn receive(activation: Activation) -> Result<Option<Body>, Error> {
    ///     RetainedState::around(
    ///         activation,
    ///         spec::state::<Panel>(),
    ///         StateLoss::FailActivation,
    ///         |activation, panel| {
    ///             on_activation(activation, panel)?;
    ///             Ok(None)
    ///         },
    ///     )
    /// }
    /// ```
    ///
    /// [`RetainedState::around_on`] over the port's name, with [`Json`]; its
    /// documentation is the contract.
    ///
    /// **Requires grant:** `"ports"`.
    pub fn around<R>(
        activation: Activation,
        port: OutPort<T>,
        loss: StateLoss,
        body: impl FnOnce(&Activation, &mut T) -> Result<R, Error>,
    ) -> Result<R, Error>
    where
        T: Default,
    {
        RetainedState::<T, Json>::around_on(activation, port.name(), loss, body)
    }
}

impl<T, C: StateCodec<T>> RetainedState<T, C> {
    /// Bind a state cell to the port named `port`, with the codec `C` —
    /// normally `RetainedState::<MyState, MyCodec>::on(spec::port::STATE)`.
    pub const fn on(port: &'static str) -> Self {
        RetainedState {
            port,
            seen: None,
            _marker: PhantomData,
        }
    }

    /// Take the state port's window out of `activation` and decode its newest
    /// body.
    ///
    /// `Ok(None)` where the window holds nothing at all: a first mount, or a
    /// realm that did not survive whatever came before. `Err` where a body is
    /// there and is not this state — a content type other than the codec's
    /// `CONTENT_TYPE` (`MalformedEnvelope`, naming both), or bytes the codec
    /// refuses. Either is a version skew across a deploy, an ordinary event, so
    /// the caller decides (typically: log it, start from a default, and let the
    /// next `store` overwrite).
    ///
    /// The window is gone from `activation` afterwards, whatever the answer:
    /// the port is this helper's own mechanism. The newest body's bytes are
    /// kept, moved, as the baseline [`RetainedState::store`] compares with.
    ///
    /// An unbound state port is a deployment fault, not a first mount, and
    /// is an `Err`: a component that silently started from a default every
    /// time would look exactly like one whose state never persists.
    pub fn load(&mut self, activation: &mut Activation) -> Result<Option<T>, Error> {
        let name = self.port;
        let window = activation.take_window(name).ok_or_else(|| {
            Error::failed(format!(
                "retained state: no window for port {name:?}; the port is not bound"
            ))
        })?;
        // A window is context then new, so its last entry is the newest body.
        let Some(newest) = window.messages.into_iter().next_back() else {
            return Ok(None);
        };
        let body = newest.into_body();
        if body.content_type() != C::CONTENT_TYPE {
            return Err(Error::malformed(format!(
                "retained state on port {name:?} is a body of {}, not of this codec's content \
                 type {}",
                body.describe(),
                C::CONTENT_TYPE.unwrap_or(UNTYPED_TEXT),
            )));
        }
        let value = C::decode(body.as_bytes())?;
        self.seen = Some(body.into_bytes());
        Ok(Some(value))
    }

    /// Publish `value` as the port's new retained body, unless it encodes to
    /// the bytes [`RetainedState::load`] already read.
    ///
    /// **Requires grant:** `"ports"`.
    pub fn store(&mut self, value: &T) -> Result<(), Error> {
        self.store_encoded(C::encode(value)?)
    }

    fn store_encoded(&mut self, bytes: Vec<u8>) -> Result<(), Error> {
        if self.seen.as_deref() == Some(bytes.as_slice()) {
            return Ok(());
        }
        publish(self.port, BodyRef::from_parts(C::CONTENT_TYPE, &bytes))?;
        self.seen = Some(bytes);
        Ok(())
    }

    /// Publish `value`, reporting a refusal the way `loss` asks for.
    ///
    /// A refusal for size or budget is not a deployment fault the component
    /// can be sure of: the per-message cap is measured against a body whose
    /// size is driven by what the component was sent, and the publish budget
    /// is a bucket that refills. So neither kind traps. What both mean is that
    /// this activation's state did not land, which is the loss [`StateLoss`]
    /// answers for. A refusal of the body's shape is returned as it stands.
    ///
    /// A value the codec will not encode is the same loss — nothing is
    /// published — and `loss` answers for it too, reported as the codec's
    /// failure rather than as a refusal.
    fn store_or_report(&mut self, value: &T, loss: StateLoss) -> Result<(), Error> {
        // TODO(test-missing-codec-encode-failure-loss-path): no test makes a
        // codec refuse to encode, under either `StateLoss`.
        let detail = match C::encode(value) {
            Err(err) => format!(
                "retained state on port {:?} failed to encode: {err:?}",
                self.port,
            ),
            Ok(encoded) => {
                let bytes = encoded.len();
                let Err(err) = self.store_encoded(encoded) else {
                    return Ok(());
                };
                if matches!(err, Error::TextOnlyChannel(_) | Error::InvalidBody(_)) {
                    return Err(err);
                }
                format!(
                    "retained state publish on port {:?} ({bytes} bytes) was refused: {err:?}",
                    self.port,
                )
            }
        };
        match loss {
            StateLoss::FailActivation => Err(Error::failed(detail)),
            StateLoss::Recover => {
                log::error(detail);
                Ok(())
            }
        }
    }

    /// Run one activation around a state cell on the port named `port`, with
    /// the codec `C`: load the state, hand it to `body` along with the
    /// activation, store what `body` left.
    ///
    /// ```rust,ignore
    /// RetainedState::<Canvas, CanvasCodec>::around_on(
    ///     activation,
    ///     spec::port::STATE,
    ///     StateLoss::FailActivation,
    ///     |activation, canvas| { /* ... */ Ok(None) },
    /// )
    /// ```
    ///
    /// The activation `body` is handed has **no window on the state port**: the
    /// port is this helper's own mechanism, the body has already been read off
    /// it, and a component folding through
    /// [`Activation::delivered_windows`] would otherwise have to recognize and
    /// skip its own state on every activation. Nothing else about the
    /// activation changes.
    ///
    /// `body`'s answer is the activation's — `Ok(None)` for one that answers
    /// nothing, the reply for a sync call that does. An `Err` from `body` is
    /// returned as it stands and **nothing is stored**: a page discards a failed
    /// activation's publishes anyway, and the state a failed activation would
    /// have left is exactly the state nobody wants kept.
    ///
    /// On an activation that found no state, what `body` leaves is stored
    /// unconditionally — `T::default()` too, when `body` changed nothing —
    /// because there is no stored body to compare it with. A component whose
    /// default is not a state it wants kept calls this only on activations that
    /// have a state to keep or create one.
    ///
    /// A value the codec will not encode, and a host that refuses the store — a
    /// body over its per-message cap, a spent publish budget — are the other
    /// ways this activation's state is lost, and `loss` answers for them on the
    /// same terms as an unreadable body. None traps: a state's value and its
    /// body's size are driven by what the component was sent, so a crafted or
    /// large message would otherwise be a way to kill an instance. A store
    /// refused [`Error::TextOnlyChannel`] or [`Error::InvalidBody`] fails the
    /// activation with that error whatever `loss` says.
    ///
    /// **Requires grant:** `"ports"`.
    pub fn around_on<R>(
        mut activation: Activation,
        port: &'static str,
        loss: StateLoss,
        body: impl FnOnce(&Activation, &mut T) -> Result<R, Error>,
    ) -> Result<R, Error>
    where
        T: Default,
    {
        let mut cell = Self::on(port);
        let mut state = match cell.load(&mut activation) {
            Ok(state) => state.unwrap_or_default(),
            Err(err) => match loss {
                StateLoss::FailActivation => {
                    return Err(Error::failed(format!(
                        "retained state on port {port:?} is unreadable: {err:?}"
                    )));
                }
                StateLoss::Recover => {
                    log::error(format!(
                        "retained state on port {port:?} is unreadable, starting from the \
                         default: {err:?}"
                    ));
                    T::default()
                }
            },
        };
        let answer = body(&activation, &mut state)?;
        cell.store_or_report(&state, loss)?;
        Ok(answer)
    }
}

// ── store ─────────────────────────────────────────────────────────────────────

pub mod store {
    //! Transactional KV store access.
    //!
    //! **Requires grant:** `"store"` in `[[wasm_consumer]]` grants. Also requires
    //! `store_path` in the consumer config. If the grant is absent the host does
    //! not link the `brenn:processor/store` interface and any import of it causes
    //! a load-time panic.
    //!
    //! # Footgun elimination
    //!
    //! `Transaction::drop` calls `rollback()` on a live transaction before the
    //! resource handle is released, preventing the host's "leaked-tx" trap on
    //! error-return paths. On a genuine guest trap, `Drop` does not run
    //! (no unwinding in release WASM); the host's existing leaked-tx cleanup
    //! covers that path.
    //!
    //! # Commit semantics
    //!
    //! `commit()` empties the guard before invoking the binding, so a failed
    //! commit does not trigger `Drop`-rollback against a transaction the host
    //! already rolled back — avoiding the host's rollback-after-commit warning.

    use super::Error;
    use crate::contract::store::{self as raw, StoreError};

    fn store_err(op: &str, e: StoreError) -> Error {
        Error::failed(format!("store {op}: {e:?}"))
    }

    /// RAII transaction guard. `Drop` rolls back a live transaction.
    pub struct Transaction {
        inner: Option<raw::Transaction>,
    }

    /// Begin a new transaction.
    ///
    /// Error diagnostic: `"store begin: {e:?}"`.
    pub fn begin() -> Result<Transaction, Error> {
        raw::begin()
            .map(|tx| Transaction { inner: Some(tx) })
            .map_err(|e| store_err("begin", e))
    }

    impl Transaction {
        /// Read a value for `(ns, key)`. `None` if absent.
        pub fn get(&self, ns: &str, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
            self.inner
                .as_ref()
                .unwrap()
                .get(ns, key)
                .map_err(|e| store_err("get", e))
        }

        /// Write or replace a value.
        pub fn put(&self, ns: &str, key: &[u8], value: &[u8]) -> Result<(), Error> {
            self.inner
                .as_ref()
                .unwrap()
                .put(ns, key, value)
                .map_err(|e| store_err("put", e))
        }

        /// Delete a key. Absent key is a no-op.
        pub fn delete(&self, ns: &str, key: &[u8]) -> Result<(), Error> {
            self.inner
                .as_ref()
                .unwrap()
                .delete(ns, key)
                .map_err(|e| store_err("delete", e))
        }

        /// List `(key, value)` pairs in `ns` in ascending key order,
        /// from `start` (inclusive) to `end` (exclusive). `end = None` means
        /// to-the-end; `limit = 0` means unlimited.
        #[allow(clippy::type_complexity)]
        pub fn scan(
            &self,
            ns: &str,
            start: &[u8],
            end: Option<&[u8]>,
            limit: u32,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Error> {
            self.inner
                .as_ref()
                .unwrap()
                .scan(ns, start, end, limit)
                .map_err(|e| store_err("scan", e))
        }

        /// Commit the transaction, consuming the guard.
        ///
        /// Takes `inner` out before calling the binding so that a failed
        /// commit does not trigger `Drop`-rollback (which would emit a
        /// spurious host warning on a transaction the host already rolled back).
        pub fn commit(mut self) -> Result<(), Error> {
            // Invariant: `inner` is `Some` for the full lifetime of a live
            // `Transaction`. These consuming methods (`commit`/`rollback`) are
            // the only callers of `take()`; by-value `self` means they can
            // each be called at most once. `Drop` only clears via `take()` when
            // the guard is still live (Some), never after a consuming call.
            let tx = self.inner.take().unwrap();
            tx.commit().map_err(|e| store_err("commit", e))
        }

        /// Rollback the transaction, consuming the guard.
        pub fn rollback(mut self) {
            // Invariant: same as `commit` — `inner` is `Some` here because
            // `rollback` consumes `self` by value and cannot be called after
            // `commit`, `rollback`, or `Drop` has already cleared it.
            let tx = self.inner.take().unwrap();
            tx.rollback();
        }
    }

    impl Drop for Transaction {
        /// Roll back a live transaction. No-op if already committed or rolled back.
        fn drop(&mut self) {
            if let Some(tx) = self.inner.take() {
                tx.rollback();
            }
        }
    }
}

// ── blobs ─────────────────────────────────────────────────────────────────────

pub mod blobs {
    //! Reading a received attachment by byte range, and making a blob.
    //!
    //! **Requires grant:** `"blobs"` in the component's grants. If the grant is
    //! absent the host does not link the `brenn:processor/blobs` interface and
    //! any import of it causes a load-time panic. The backend host serves the
    //! whole interface. A surface host serves [`limits`], [`open`], [`Blob`],
    //! [`create`], [`Writer`] and [`crate::publish_with_attachments`], and
    //! refuses at boot a component that imports the interface's `open-request`,
    //! `call-async`, `call-async-for` or `complete` — reached through
    //! [`crate::provides::open_request_attachment`],
    //! [`crate::tools::call_async_with_attachments`],
    //! [`crate::provides::call_async_for_with_attachments`] and
    //! [`crate::provides::complete_with_attachments`]; there a [`Blob::read`]
    //! answers [`ReadError::Unavailable`] for an attachment whose bytes the
    //! page did not fetch.
    //!
    //! A component names a blob only by a [`Blob`] handle, and gets one in
    //! exactly three ways: [`open`], for an attachment of a message in this
    //! activation's input port windows;
    //! [`crate::provides::open_request_attachment`], for an attachment of a
    //! request pending for this component; and [`Writer::seal`], for a blob it
    //! made in this activation. A handle is a hold: the blob is not deleted
    //! under it. Nothing outlives the activation: on `Ok` the messages it
    //! published hold their blobs, and every other handle and writer drops, so
    //! a sealed blob no message names and an unsealed writer's bytes are
    //! deleted. On `Err` or a trap nothing is published and every blob the
    //! activation made is deleted.
    //!
    //! Publishing a blob is [`crate::publish_with_attachments`], at the crate
    //! root with every other publish, because it also needs `"ports"`.
    //!
    //! The host bounds the size of one read and one write ([`limits`]), the
    //! live handles, the blob calls and the bytes written per activation; each
    //! bound is a typed refusal, `QuotaExceeded` or `TooLarge`, never a wait.

    use std::borrow::Cow;

    use super::{Error, Message};
    use crate::contract::{self, RawBlob, RawWriter};

    pub use brenn_envelope::PAYLOAD_ATTACHMENT;

    /// The payload of an `mqtt:` or `webhook:` message: the body's bytes, or,
    /// when the message carries a [`PAYLOAD_ATTACHMENT`], that attachment's
    /// bytes read whole (see [`Blob::read_all`] for the memory this needs).
    ///
    /// A component that calls this imports the `blobs` interface, so it loads
    /// only with the `"blobs"` grant; one that reads only payloads within the
    /// body cap reads [`Message::body`] and needs no grant.
    pub fn payload(message: &Message) -> Result<Cow<'_, [u8]>, Error> {
        let carried = message
            .attachments()?
            .iter()
            .any(|attachment| attachment.name().as_str() == PAYLOAD_ATTACHMENT);
        if !carried {
            return Ok(Cow::Borrowed(message.body().as_bytes()));
        }
        let blob = open(message, PAYLOAD_ATTACHMENT)?;
        Ok(Cow::Owned(blob.read_all()?))
    }

    /// The host's per-call bounds, in bytes.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct BlobLimits {
        /// The largest single [`Blob::read`].
        pub max_read_bytes: u32,
        /// The largest single [`Writer::write`].
        pub max_write_bytes: u32,
    }

    /// The host's per-call bounds, so a guest chunks without learning them by
    /// failing. [`Blob::read_all`] and [`Writer::write_all`] chunk by them.
    pub fn limits() -> BlobLimits {
        contract::blob_limits()
    }

    /// Why [`open`] gave no handle.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum OpenError {
        /// The message carries no attachment of that name, or is not one this
        /// activation delivered.
        NotPermitted,
        /// The message names the blob and nothing holds it any longer.
        NotFound,
        /// The activation holds as many handles, or has made as many blob
        /// calls, as the host allows.
        QuotaExceeded,
    }

    /// Why [`Blob::read`] returned no bytes.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum ReadError {
        /// The range passes the blob's size. Never a short read.
        OutOfRange,
        /// The length is over [`BlobLimits::max_read_bytes`].
        TooLarge,
        /// The host's filesystem refused the read, with its diagnostic.
        StorageFailed(String),
        /// The activation has made as many blob calls as the host allows.
        QuotaExceeded,
        /// The host does not hold these bytes and cannot fetch them inside the
        /// call. The backend host never answers this; a surface page answers it
        /// for an attachment it has not fetched, and a later activation may
        /// find the bytes.
        Unavailable,
    }

    /// Why [`create`] gave no writer.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum CreateError {
        /// Not a well-formed media type, with the diagnostic.
        InvalidContentType(String),
        /// The host is over its budget for blob bytes.
        BudgetExhausted,
        /// The host's filesystem refused to create the blob, with its
        /// diagnostic. Nothing was created.
        StorageFailed(String),
        /// The activation holds as many handles, or has made as many blob
        /// calls, as the host allows.
        QuotaExceeded,
    }

    /// Why [`Writer::write`] wrote nothing. A refused write changes nothing.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum WriteError {
        /// The bytes are longer than [`BlobLimits::max_write_bytes`].
        TooLarge,
        /// The write would take the blob past the largest blob the host
        /// accepts.
        BlobTooLarge,
        /// The write would take the host past its budget for blob bytes.
        BudgetExhausted,
        /// The write would leave the blob with more disjoint written ranges
        /// than the host tracks.
        TooFragmented,
        /// The host's filesystem refused the write, with its diagnostic. The
        /// range counts as unwritten and the writer stays usable.
        StorageFailed(String),
        /// The activation has made as many blob calls, or written as many
        /// bytes, as the host allows.
        QuotaExceeded,
    }

    /// A range of a blob no write has covered.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct Gap {
        pub offset: u64,
        pub len: u64,
    }

    /// Why [`Writer::seal`] did not seal.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum SealError {
        /// The first range below the highest byte written that no write
        /// covered.
        Gap(Gap),
        /// The activation has made as many blob calls as the host allows.
        QuotaExceeded,
    }

    /// A refused [`Writer::seal`]: the writer, still open, and why.
    pub struct SealRefused {
        pub writer: Writer,
        pub error: SealError,
    }

    impl core::fmt::Debug for SealRefused {
        fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
            f.debug_struct("SealRefused")
                .field("error", &self.error)
                .finish_non_exhaustive()
        }
    }

    /// A blob refusal as the crate's `Error`: `QuotaExceeded` stays the
    /// transient refusal, every other fails the activation.
    fn failed(call: &str, variant: impl core::fmt::Display) -> Error {
        Error::ProcessingFailed(format!("blobs {call}: {variant}"))
    }

    fn quota(call: &str) -> Error {
        Error::QuotaExceeded(format!("blobs {call}: quota-exceeded"))
    }

    impl From<OpenError> for Error {
        fn from(e: OpenError) -> Error {
            match e {
                OpenError::NotPermitted => failed("open", "not-permitted"),
                OpenError::NotFound => failed("open", "not-found"),
                OpenError::QuotaExceeded => quota("open"),
            }
        }
    }

    impl From<ReadError> for Error {
        fn from(e: ReadError) -> Error {
            match e {
                ReadError::OutOfRange => failed("read", "out-of-range"),
                ReadError::TooLarge => failed("read", "too-large"),
                ReadError::StorageFailed(m) => failed("read", format_args!("storage-failed: {m}")),
                ReadError::QuotaExceeded => quota("read"),
                ReadError::Unavailable => failed("read", "unavailable"),
            }
        }
    }

    impl From<CreateError> for Error {
        fn from(e: CreateError) -> Error {
            match e {
                CreateError::InvalidContentType(m) => {
                    failed("create", format_args!("invalid-content-type: {m}"))
                }
                CreateError::BudgetExhausted => failed("create", "budget-exhausted"),
                CreateError::StorageFailed(m) => {
                    failed("create", format_args!("storage-failed: {m}"))
                }
                CreateError::QuotaExceeded => quota("create"),
            }
        }
    }

    impl From<WriteError> for Error {
        fn from(e: WriteError) -> Error {
            match e {
                WriteError::TooLarge => failed("write", "too-large"),
                WriteError::BlobTooLarge => failed("write", "blob-too-large"),
                WriteError::BudgetExhausted => failed("write", "budget-exhausted"),
                WriteError::TooFragmented => failed("write", "too-fragmented"),
                WriteError::StorageFailed(m) => {
                    failed("write", format_args!("storage-failed: {m}"))
                }
                WriteError::QuotaExceeded => quota("write"),
            }
        }
    }

    impl From<SealRefused> for Error {
        fn from(e: SealRefused) -> Error {
            match e.error {
                SealError::Gap(g) => failed(
                    "seal",
                    format_args!("gap of {} bytes at offset {}", g.len, g.offset),
                ),
                SealError::QuotaExceeded => quota("seal"),
            }
        }
    }

    /// A sealed, immutable blob this activation holds.
    pub struct Blob {
        raw: RawBlob,
    }

    /// A handle to the attachment `name` of `message`, which must be one this
    /// activation delivered in an input port window.
    ///
    /// Takes a hold and reads no byte: forwarding the handle with
    /// [`crate::publish_with_attachments`] copies nothing.
    pub fn open(message: &Message, name: &str) -> Result<Blob, OpenError> {
        open_at(message.port(), message.index(), name)
    }

    /// [`open`] by the port and window index of a message this activation
    /// delivered.
    pub(crate) fn open_at(port: &str, index: u32, name: &str) -> Result<Blob, OpenError> {
        contract::blob_open(port, index, name).map(|raw| Blob { raw })
    }

    /// A handle to attachment `name` of the request `id`, pending for this
    /// component.
    pub(crate) fn open_request(
        id: &str,
        name: &str,
    ) -> Result<Blob, crate::provides::RequestAttachmentError> {
        contract::blob_open_request(id, name).map(|raw| Blob { raw })
    }

    /// Each attachment's name and raw handle, as the contract takes them.
    pub(crate) fn raw_attachments<'a>(
        attachments: &[(&'a str, &'a Blob)],
    ) -> Vec<(&'a str, &'a RawBlob)> {
        attachments
            .iter()
            .map(|(name, blob)| (*name, blob.raw()))
            .collect()
    }

    impl Blob {
        pub(crate) fn raw(&self) -> &RawBlob {
            &self.raw
        }

        /// The blob's size in bytes.
        pub fn size(&self) -> u64 {
            self.raw.size()
        }

        /// The content type the blob was created with.
        pub fn content_type(&self) -> String {
            self.raw.content_type()
        }

        /// Exactly the bytes `[offset, offset + len)`.
        pub fn read(&self, offset: u64, len: u32) -> Result<Vec<u8>, ReadError> {
            contract::blob_read(&self.raw, offset, len)
        }

        /// The whole blob, read in chunks of [`BlobLimits::max_read_bytes`].
        ///
        /// Every chunk is a blob call against the activation's bound. The
        /// result is allocated at the blob's size before the first read, so
        /// reading whole needs free guest memory for the blob plus one chunk.
        ///
        /// For blobs the caller knows are small. The host caps guest memory
        /// (16 MiB on the backend) and accepts blobs far larger, and the size
        /// of a received attachment is the producer's choice; bound
        /// [`Blob::size`] before calling, and read a larger blob by range.
        ///
        /// # Traps
        ///
        /// If the blob does not fit the guest's free memory: the host traps a
        /// memory growth it refuses, so the activation ends with no `Err` to
        /// handle.
        pub fn read_all(&self) -> Result<Vec<u8>, ReadError> {
            let size = self.size();
            let chunk = u64::from(limits().max_read_bytes.max(1));
            let mut bytes = Vec::with_capacity(
                usize::try_from(size).expect("a blob read whole fits the guest's address space"),
            );
            let mut offset = 0;
            while offset < size {
                let len = (size - offset).min(chunk);
                let len32 = u32::try_from(len).expect("a chunk is at most a u32");
                bytes.extend_from_slice(&self.read(offset, len32)?);
                offset += len;
            }
            Ok(bytes)
        }
    }

    /// A blob being written. Dropped unsealed, its bytes are deleted.
    pub struct Writer {
        raw: RawWriter,
    }

    /// Start a blob with `content_type`.
    pub fn create(content_type: &str) -> Result<Writer, CreateError> {
        contract::blob_create(content_type).map(|raw| Writer { raw })
    }

    impl Writer {
        /// Write `bytes` at `offset`, in any order, over bytes already
        /// written.
        pub fn write(&self, offset: u64, bytes: &[u8]) -> Result<(), WriteError> {
            contract::blob_write(&self.raw, offset, bytes)
        }

        /// Write `bytes` from offset 0, in chunks of
        /// [`BlobLimits::max_write_bytes`].
        pub fn write_all(&self, bytes: &[u8]) -> Result<(), WriteError> {
            let chunk = usize::try_from(limits().max_write_bytes.max(1))
                .expect("a u32 fits a wasm32 usize");
            let mut offset = 0u64;
            for piece in bytes.chunks(chunk) {
                self.write(offset, piece)?;
                offset += piece.len() as u64;
            }
            Ok(())
        }

        /// Seal the blob. Refused, the writer comes back open with why, to be
        /// filled and sealed again.
        pub fn seal(self) -> Result<Blob, SealRefused> {
            match contract::blob_seal(&self.raw) {
                Ok(raw) => Ok(Blob { raw }),
                Err(error) => Err(SealRefused {
                    writer: self,
                    error,
                }),
            }
        }
    }
}

// ── log ───────────────────────────────────────────────────────────────────────

pub mod log {
    //! Guest-side logging.
    //!
    //! **Requires grant:** `"log"` in `[[wasm_consumer]]` grants.
    //!
    //! Fire-and-forget, IMMEDIATE: unlike `ports::publish`, log emission is
    //! NOT buffered and NOT transactional with the activation outcome. Lines
    //! emitted before a later trap/err are kept. Calls beyond the per-activation
    //! quota (256) are dropped silently; the host warns once per activation.
    //! The wrappers return `()` — inventing a `Result` would imply delivery
    //! tracking that the WIT contract deliberately omits.

    pub use crate::contract::log::Level;

    /// Emit one log line at the given level.
    pub fn log(level: Level, msg: impl core::fmt::Display) {
        crate::contract::log::log(level, &format!("{msg}"));
    }

    /// Emit a TRACE log line.
    pub fn trace(msg: impl core::fmt::Display) {
        log(Level::Trace, msg);
    }

    /// Emit a DEBUG log line.
    pub fn debug(msg: impl core::fmt::Display) {
        log(Level::Debug, msg);
    }

    /// Emit an INFO log line.
    pub fn info(msg: impl core::fmt::Display) {
        log(Level::Info, msg);
    }

    /// Emit a WARN log line.
    pub fn warn(msg: impl core::fmt::Display) {
        log(Level::Warn, msg);
    }

    /// Emit an ERROR log line.
    ///
    /// Note: `log::error` does NOT escalate to an alert. Use `alert::alert`
    /// for conditions a human should act on.
    pub fn error(msg: impl core::fmt::Display) {
        log(Level::Error, msg);
    }
}

// ── alert ─────────────────────────────────────────────────────────────────────

pub mod alert {
    //! Operator alerting.
    //!
    //! **Requires grant:** `"alert"` in `[[wasm_consumer]]` grants.
    //!
    //! Fire-and-forget: delivery is subject to the host's alert rate limiter
    //! and queue. Calls beyond the per-activation quota (4) are dropped; host
    //! logs the suppressed count. Use for human-actionable conditions only.
    //! There is NO implicit log-level→alert escalation.

    pub use crate::contract::alert::Severity;

    /// Page the operator.
    ///
    /// `title` and `body` are truncated and control-escaped by the host (256 B
    /// and 4 KiB limits respectively). The host prefixes title with the
    /// component identity.
    pub fn alert(
        severity: Severity,
        title: impl core::fmt::Display,
        body: impl core::fmt::Display,
    ) {
        crate::contract::alert::alert(severity, &format!("{title}"), &format!("{body}"));
    }
}

// ── config ────────────────────────────────────────────────────────────────────

pub mod config {
    //! Operator config access.
    //!
    //! **Requires grant:** `"config"` in the consumer's `grants`.
    //!
    //! The config map is fixed for the process lifetime (seeded from the host
    //! config at startup; changes require a host restart). Keys under the
    //! reserved prefix `"brenn."` are host-injected facts; an operator config
    //! cannot set them.

    use super::Error;
    use core::str::FromStr;

    /// Raw config lookup. Absent key is a normal condition (`None`).
    pub fn get(key: &str) -> Option<String> {
        crate::contract::config::get(key)
    }

    /// Parse a config value as `T`. Absent key → `Ok(None)`; parse failure
    /// → `Err(ProcessingFailed("config {key}: {e}"))`.
    pub fn get_parsed<T: FromStr>(key: &str) -> Result<Option<T>, Error>
    where
        T::Err: core::fmt::Display,
    {
        match get(key) {
            None => Ok(None),
            Some(s) => s
                .parse::<T>()
                .map(Some)
                .map_err(|e| Error::failed(format!("config {key}: {e}"))),
        }
    }

    /// Like `get_parsed`, but absent key → `Err(ProcessingFailed("config {key}: missing"))`.
    pub fn require<T: FromStr>(key: &str) -> Result<T, Error>
    where
        T::Err: core::fmt::Display,
    {
        match get_parsed::<T>(key)? {
            Some(v) => Ok(v),
            None => Err(Error::failed(format!("config {key}: missing"))),
        }
    }
}

// ── calls ─────────────────────────────────────────────────────────────────────

pub mod calls {
    //! Calling a peer component and reading its reply inline.
    //!
    //! **Requires grant:** `"calls"` in the component's grants. If the grant is
    //! absent the host does not link the `brenn:processor/calls` interface and
    //! any import of it causes a load-time panic.
    //!
    //! A [`CallPort`] names a `call` port the specification declares and the
    //! document wires to a peer's `sync` port; the specification's generated
    //! module hands out one handle per declared port. A name the specification
    //! does not declare ends the activation, exactly as a publish to an
    //! undeclared port does; a declared port the deployer left unbound answers
    //! [`CallError::Unwired`].
    //!
    //! **Not transactional with the activation outcome.** The peer's activation
    //! runs to completion and its ok flushes its own buffer before the call
    //! returns; a later err or trap here does not retract it. A guest needing
    //! all-or-nothing semantics across a call and its own publishes must not
    //! mix the two.
    //!
    //! A call is weighed against this activation's own call budget, beside
    //! `publish`: one counter over both. It bounds how many calls an activation
    //! makes, not what one costs — a call runs a whole activation of the peer,
    //! uncoalesced and with the peer's own budgets.

    use super::{Body, BodyRef, Error};

    /// Why a call did not answer, for a guest that classifies before it gives
    /// up. [`CallPort::call`] flattens this into an [`Error`]; reach for
    /// [`CallPort::try_call`] to keep it.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum CallError {
        /// The component holds no grant for this port.
        NotPermitted,
        /// The port is declared but the deployment wired no peer to it.
        Unwired,
        /// The peer did not run: mid-mount, mid-reload or out of service.
        Refused,
        /// The peer ran and failed.
        Failed,
        /// The request was refused for its size, with the host's diagnostic.
        InvalidPayload(String),
        /// The request body was malformed — a content type that does not
        /// parse, or a text-typed body that is not UTF-8 — with the
        /// diagnostic.
        InvalidBody(String),
        /// The request is not text and the peer reads text only.
        TextOnlyPeer,
        /// This activation's call budget is spent.
        QuotaExceeded,
    }

    /// Whether a later activation may retry this failure. Only a peer that did
    /// not run is transient — it may be mid-mount, mid-reload or briefly out of
    /// service. An ungranted or unwired port, an oversize or malformed
    /// request, a text-only peer and an exhausted budget are all permanent for
    /// this activation, and a peer that ran and failed will fail again on the
    /// same input.
    pub fn is_transient(e: &CallError) -> bool {
        matches!(e, CallError::Refused)
    }

    /// Human-readable rendering of a `CallError` for a diagnostic message.
    fn call_err(port: &str, e: CallError) -> Error {
        let variant = match e {
            CallError::NotPermitted => String::from("not-permitted"),
            CallError::Unwired => String::from("unwired"),
            CallError::Refused => String::from("refused"),
            CallError::Failed => String::from("failed"),
            CallError::InvalidPayload(m) => format!("invalid-payload: {m}"),
            CallError::InvalidBody(m) => format!("invalid-body: {m}"),
            CallError::TextOnlyPeer => String::from("text-only-peer"),
            CallError::QuotaExceeded => String::from("quota-exceeded"),
        };
        Error::failed(format!("call {port}: {variant}"))
    }

    /// A `call` port the specification declares, and the only way to make one.
    ///
    /// Shaped as [`crate::OutPort`], and public on the same terms: the
    /// scaffold's generated handle accessors call [`CallPort::new`], and a
    /// fixture with no specification of its own writes it directly. A port name
    /// the specification does not declare ends the activation at the host, so
    /// reaching a port through its generated handle is what makes a typo a
    /// compile error.
    pub struct CallPort {
        name: &'static str,
    }

    impl CallPort {
        /// Create a handle on the `call` port named `name`.
        pub const fn new(name: &'static str) -> CallPort {
            CallPort { name }
        }

        /// The port name this handle calls out through.
        pub const fn name(&self) -> &'static str {
            self.name
        }

        /// Call the peer wired to this port, keeping the failure variant.
        ///
        /// `body` converts as a publish's does: a `&str` is an untyped text
        /// request. `Ok(None)` is a peer that ran and answered nothing, which
        /// is a conforming answer and not a failure.
        pub fn try_call<'a>(
            &self,
            body: impl Into<BodyRef<'a>>,
        ) -> Result<Option<Body>, CallError> {
            crate::contract::call(self.name, body.into())
        }

        /// Call the peer wired to this port.
        ///
        /// Diagnostic on error: `"call {port}: {variant}"`.
        pub fn call<'a>(&self, body: impl Into<BodyRef<'a>>) -> Result<Option<Body>, Error> {
            self.try_call(body).map_err(|e| call_err(self.name, e))
        }

        /// Call the peer wired to this port with a JSON-serialized request, and
        /// deserialize its reply.
        ///
        /// The request is untyped text, as every JSON convenience publishes. A
        /// peer that answers nothing is `Ok(None)`; a reply that is not text,
        /// or does not deserialize, is an [`Error::MalformedEnvelope`], because
        /// the two ends of a call agree on a dialect the same way two ends of a
        /// channel do.
        // TODO(wasm-guest-tests-unrun): the refusal of a non-text reply has no
        // test of its own; no fixture holds `calls` with a non-text callee.
        pub fn call_json<Req: serde::Serialize, Rep: serde::de::DeserializeOwned>(
            &self,
            request: &Req,
        ) -> Result<Option<Rep>, Error> {
            let port = self.name;
            let body = serde_json::to_string(request)
                .map_err(|e| Error::failed(format!("call {port}: serialize request: {e}")))?;
            match self.call(&body)? {
                None => Ok(None),
                Some(reply) => serde_json::from_str(
                    reply
                        .as_text()
                        .map_err(|e| Error::malformed(format!("call {port}: reply: {e}")))?,
                )
                .map(Some)
                .map_err(|e| {
                    Error::MalformedEnvelope(format!("call {port}: deserialize reply: {e}"))
                }),
            }
        }
    }
}

// ── mqtt ──────────────────────────────────────────────────────────────────────

pub mod mqtt {
    //! MQTT publishing through the client's egress channel.
    //!
    //! **Requires grant:** `"mqtt"` in `[[wasm_consumer]]` grants, and an
    //! `mqtt_publish` ACL whose entries — a client and a topic filter each —
    //! admit every topic this component publishes to. If the
    //! grant is absent the host does not link the `brenn:processor/mqtt`
    //! interface and any import of it causes a load-time panic.
    //!
    //! A publish is buffered like [`crate::publish`]: when the activation
    //! returns ok it is committed with the activation's other publishes, in
    //! call order, and when it errs or traps it is discarded with them. The
    //! call returns the host's decision that the publish may be made; nothing
    //! has been sent, and no broker outcome is ever returned. A client that is
    //! not connected is not an error: the committed message waits on the
    //! client's egress channel and is sent when the client connects, within
    //! the window the operator sizes for that client. QoS 1 may be delivered
    //! twice after a reconnect.
    //!
    //! Two families of call. [`publish`] and its wrappers give the message a
    //! lifetime of forever, or a number of seconds through the `_expiring`
    //! ones; they cannot ask for a delivery status or name a reply topic, and
    //! a failure after commit — a broker refusal, a packet over the broker's
    //! maximum, a message lost or dropped — is reported to the operator, not
    //! to the component. [`publish_tracked`] states the lifetime, and
    //! optionally a status port the host reports on and a reply topic, and
    //! returns the message's id.
    //!
    //! `client` is the `[[mqtt_client]]` slug; `topic` is a concrete topic
    //! under that client and must contain no wildcard.

    use core::num::NonZeroU32;

    use super::Error;
    use crate::contract::mqtt::{self as raw};

    pub mod connection {
        //! Reading a client's connection state off a received message.
        //!
        //! The host publishes every declared client's state on
        //! `brenn:mqtt-connection.<client>`; each message is the whole state
        //! and subsumes the one before. A component reads it on an `in` port
        //! the deployer binds, `retain_depth = 1` being enough. The one use
        //! the SDK names is [`outcome_will_never_come`]: settling a `handed`
        //! status that has no outcome.

        use crate::{Error, Message};

        pub use brenn_envelope::mqtt_connection::{
            Connection, MqttConnectionState, PreviousEnd, PreviousSession,
        };

        /// The state `message` carries, or `None` when it is not from the
        /// host's connection-state sender.
        ///
        /// `Err(MalformedEnvelope)` when the header does not read, or when a
        /// message from that sender does not decode — a body version this SDK
        /// does not know.
        pub fn read(message: &Message) -> Result<Option<MqttConnectionState>, Error> {
            if message.origin()?.sender != brenn_envelope::mqtt_connection::MQTT_CONNECTION_SENDER {
                return Ok(None);
            }
            let text = message.body().as_text()?;
            brenn_envelope::mqtt_connection::decode(text)
                .map(Some)
                .map_err(|e| Error::malformed(format!("mqtt connection state: {e}")))
        }

        /// Whether a `handed` status published at `handed_published_ms`
        /// ([`crate::delivery::Received::published_ms`]) will never be
        /// followed by an outcome, judged against the client's newest
        /// `state`: true when it was published before this process found the
        /// previous session's end, so it was handed by a session that has
        /// ended.
        ///
        /// False says only that the message may still be in flight on the
        /// current session; it promises no outcome.
        pub fn outcome_will_never_come(
            handed_published_ms: i64,
            state: &MqttConnectionState,
        ) -> bool {
            handed_published_ms < state.previous_session.found_at_ms
        }
    }

    /// How long the host keeps a message it has not yet sent, counted from
    /// commit.
    ///
    /// Judged when the host reaches the message to send it: what is left is
    /// sent as the MQTT 5 Message Expiry Interval, and a message reached past
    /// its lifetime is not sent. A message already handed to the MQTT library
    /// when the connection is lost may be sent after its lifetime when the
    /// client reconnects.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum Lifetime {
        /// Kept this many seconds from commit.
        Seconds(NonZeroU32),
        /// Kept until sent, within the client's egress window, where the
        /// oldest messages are dropped first.
        Forever,
    }

    /// The id of a message [`publish_tracked`] returned: the type of
    /// [`crate::delivery::DeliveryStatus::message_id`], so a status is matched
    /// with `==`.
    ///
    /// Name it as `brenn_guest::uuid::Uuid` (or through this alias). A
    /// component that declares a `uuid` dependency of its own gets a second
    /// crate instance whose `Uuid` is not this type; a Bazel build names the
    /// SDK's `uuid` alias target instead.
    pub type MessageId = crate::uuid::Uuid;

    /// The options of a [`publish_tracked`]: the three every publish states,
    /// and three it may.
    ///
    /// ```ignore
    /// let options = TrackedPublish::new(1, false, Lifetime::Forever)
    ///     .status_port("delivery")
    ///     .reply_topic("lights/replies");
    /// ```
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct TrackedPublish<'a> {
        qos: u8,
        retain: bool,
        lifetime: Lifetime,
        content_type: Option<&'a str>,
        status_port: Option<&'a str>,
        reply_topic: Option<&'a str>,
    }

    impl<'a> TrackedPublish<'a> {
        /// QoS 0, 1 or 2; whether the broker retains the message; and its
        /// lifetime. No content type, no status port, no reply topic.
        pub fn new(qos: u8, retain: bool, lifetime: Lifetime) -> Self {
            TrackedPublish {
                qos,
                retain,
                lifetime,
                content_type: None,
                status_port: None,
                reply_topic: None,
            }
        }

        /// The MQTT 5 content type sent with the message.
        pub fn content_type(mut self, content_type: &'a str) -> Self {
            self.content_type = Some(content_type);
            self
        }

        /// One of this component's own `out` or `io` ports, on whose channel
        /// the host reports what became of the message.
        ///
        /// Declared and wired: the host reports on the wired channel, unless
        /// that channel cannot take the statuses
        /// ([`TrackedPublishError::StatusPortUnusable`]). Declared and left
        /// unwired by the deployer: the publish is admitted and its statuses
        /// go nowhere. Not declared `out` or `io`: the activation traps.
        /// Naming a port costs none of that port's publish budget. A failure
        /// reported on the status port is logged and not alerted to the
        /// operator, a broker's rejection excepted.
        pub fn status_port(mut self, port: &'a str) -> Self {
            self.status_port = Some(port);
            self
        }

        /// A concrete topic on the publish's own client, sent as the MQTT 5
        /// Response Topic: no wildcard, and admitted by the consumer's
        /// `mqtt_publish` ACL on that client. A bare topic, never an address.
        pub fn reply_topic(mut self, topic: &'a str) -> Self {
            self.reply_topic = Some(topic);
            self
        }
    }

    /// Why the host refused a [`publish_tracked`]. Every case is the host's
    /// decision at the call; none is a broker outcome.
    ///
    /// Only [`TrackedPublishError::QuotaExceeded`] can be outlived: the
    /// ceilings it reports are per activation. Every other case is permanent
    /// for this configuration, and a component that retries it on a later
    /// activation retries it forever.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum TrackedPublishError {
        /// No entry of the consumer's `mqtt_publish` ACL admits the topic on
        /// the client.
        NotPermitted,
        /// The publish is malformed or too large, with the host's diagnostic:
        /// an address the host cannot parse, a wildcard in the topic, a QoS
        /// above 2, a malformed content type, a payload over the bus's body
        /// cap or the client's outbound cap, a reply topic that is not a
        /// concrete topic name, or a topic so long that a status about it
        /// would not fit the bus's body cap while the status port is wired.
        InvalidPublish(String),
        /// A per-activation ceiling is reached.
        QuotaExceeded,
        /// The reply topic is well formed and no entry of the consumer's
        /// `mqtt_publish` ACL admits it on the client.
        ReplyTopicNotPermitted,
        /// The channel the deployer wired to the status port cannot take this
        /// component's delivery statuses; the operator's log names the cause.
        StatusPortUnusable,
    }

    impl core::fmt::Display for TrackedPublishError {
        fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
            match self {
                Self::NotPermitted => f.write_str("not-permitted"),
                Self::InvalidPublish(m) => write!(f, "invalid-publish: {m}"),
                Self::QuotaExceeded => f.write_str("quota-exceeded"),
                Self::ReplyTopicNotPermitted => f.write_str("reply-topic-not-permitted"),
                Self::StatusPortUnusable => f.write_str("status-port-unusable"),
            }
        }
    }

    /// `QuotaExceeded` to [`Error::QuotaExceeded`], every other case to
    /// [`Error::ProcessingFailed`], each carrying the case's rendering.
    impl From<TrackedPublishError> for Error {
        fn from(e: TrackedPublishError) -> Error {
            let msg = format!("mqtt publish: {e}");
            match e {
                TrackedPublishError::QuotaExceeded => Error::QuotaExceeded(msg),
                _ => Error::ProcessingFailed(msg),
            }
        }
    }

    /// Publish `payload` to `topic` on `client` under `options`, returning
    /// the message's id.
    ///
    /// **The return.** The host's decision and the id, equal to `message_id`
    /// in every delivery status about the message. The publish is buffered
    /// with the activation, committed in call order with the activation's
    /// other publishes when it returns ok, and discarded when it errs or
    /// traps; the id then names nothing. Nothing has been sent, no broker
    /// outcome is returned and the call never waits. The grant, the ACL and
    /// the budgets are those of [`publish`].
    ///
    /// **Statuses and their order.** On the status port, read with
    /// [`crate::delivery::read`]: `handed` when the message goes to the MQTT
    /// library, then one outcome — `delivered`, `rejected`, `expired`,
    /// `unknown` or `dropped`. `expired` and `dropped` can come with no
    /// `handed`; an outcome can come without its `handed`; a `handed` can
    /// come twice; a message the egress window dropped before it was reached
    /// gets nothing; not every publish gets an outcome. `rejected` is the
    /// broker's refusal or a packet over the broker's maximum, and does not
    /// say the broker never took the message. A broker that stays connected
    /// and never answers leaves a `handed` with no outcome for as long as the
    /// connection lasts.
    ///
    /// **A `handed` with no outcome** is either still in flight or lost to an
    /// unclean restart. A `restarted` status for its client on the same port,
    /// after it, says the second. Without one, the client's connection state
    /// settles it: [`connection::outcome_will_never_come`].
    ///
    /// **Matching.** A status concerns this component only if its
    /// `message_id` is one this component's publishes returned: other
    /// publishers may name the same channel, and a consumer re-added under the
    /// same name is told of its predecessor's messages. A status binding too
    /// shallow for the statuses owed between activations hands over only the
    /// newest as new; read the window's context as well when it reports
    /// drops, and treat a missing status as proof of nothing.
    ///
    /// Imports `mqtt-publish-tracked`, which a host that predates it does not
    /// provide: a component calling this does not link there.
    ///
    /// # Panics
    ///
    /// If the host returns an id that is not a UUID: a host contract
    /// violation.
    pub fn publish_tracked(
        client: &str,
        topic: &str,
        payload: &[u8],
        options: &TrackedPublish<'_>,
    ) -> Result<MessageId, TrackedPublishError> {
        let lifetime = match options.lifetime {
            Lifetime::Seconds(n) => raw::MessageLifetime::Seconds(n.get()),
            Lifetime::Forever => raw::MessageLifetime::Forever,
        };
        let raw_options = raw::TrackedPublishOptions {
            content_type: options.content_type,
            qos: options.qos,
            retain: options.retain,
            lifetime,
            status_port: options.status_port,
            reply_topic: options.reply_topic,
        };
        match raw::mqtt_publish_tracked(client, topic, payload, raw_options) {
            Ok(id) => Ok(MessageId::parse_str(&id).unwrap_or_else(|e| {
                panic!("the host returned a message id {id:?} that is not a UUID: {e}")
            })),
            Err(raw::TrackedPublishError::NotPermitted) => Err(TrackedPublishError::NotPermitted),
            Err(raw::TrackedPublishError::InvalidPublish(m)) => {
                Err(TrackedPublishError::InvalidPublish(m))
            }
            Err(raw::TrackedPublishError::QuotaExceeded) => Err(TrackedPublishError::QuotaExceeded),
            Err(raw::TrackedPublishError::ReplyTopicNotPermitted) => {
                Err(TrackedPublishError::ReplyTopicNotPermitted)
            }
            Err(raw::TrackedPublishError::StatusPortUnusable) => {
                Err(TrackedPublishError::StatusPortUnusable)
            }
        }
    }

    /// Why the host refused a publish, for a guest that classifies before it
    /// gives up. [`publish`] flattens this into an [`Error`]; reach
    /// for [`try_publish`] to keep it. [`publish_tracked`] answers its own
    /// [`TrackedPublishError`] instead.
    pub use crate::contract::mqtt::MqttPublishError as PublishError;

    /// Whether a later activation may retry this failure: true only for
    /// `broker`, which no host at or after the release that buffers MQTT
    /// publishes returns. A host before it returned `broker` for a broker
    /// that was not connected, failed the submit or did not answer in time,
    /// and such a publish may still have been delivered, so a retry could
    /// deliver twice. A denial, an absent service, a malformed address, an
    /// exhausted quota and a broker-side rejection are all permanent for this
    /// config.
    pub fn is_transient(e: &PublishError) -> bool {
        matches!(e, PublishError::Broker(_))
    }

    /// Human-readable rendering of a `PublishError` for a diagnostic message.
    fn mqtt_err(client: &str, topic: &str, e: PublishError) -> Error {
        let variant = match e {
            PublishError::NotPermitted => String::from("not-permitted"),
            PublishError::NoConnector => String::from("no-connector"),
            PublishError::InvalidPayload(m) => format!("invalid-payload: {m}"),
            PublishError::QuotaExceeded => String::from("quota-exceeded"),
            PublishError::Broker(m) => format!("broker: {m}"),
            PublishError::BrokerRejected(m) => format!("broker-rejected: {m}"),
        };
        Error::failed(format!("mqtt publish {client}/{topic}: {variant}"))
    }

    /// Publish `payload` to `topic` on `client`, keeping the refusal.
    ///
    /// The whole WIT surface, for the guest that needs `content_type` or wants
    /// to classify the failure with [`is_transient`].
    ///
    /// The message's lifetime is forever. This cannot ask for a delivery
    /// status or name a reply topic; [`publish_tracked`] can.
    pub fn try_publish(
        client: &str,
        topic: &str,
        payload: &[u8],
        content_type: Option<&str>,
        qos: u8,
        retain: bool,
    ) -> Result<(), PublishError> {
        raw::mqtt_publish(client, topic, payload, content_type, qos, retain)
    }

    /// Publish `payload` to `topic` on `client`.
    ///
    /// Diagnostic on error: `"mqtt publish {client}/{topic}: {variant}"`.
    pub fn publish(
        client: &str,
        topic: &str,
        payload: &[u8],
        content_type: Option<&str>,
        qos: u8,
        retain: bool,
    ) -> Result<(), Error> {
        try_publish(client, topic, payload, content_type, qos, retain)
            .map_err(|e| mqtt_err(client, topic, e))
    }

    /// [`try_publish`] with a lifetime: the message is kept for
    /// `message_expiry_s` seconds from commit, and what is left of that when
    /// it is handed to the broker is sent as the MQTT 5 message-expiry
    /// interval. A message whose lifetime passes before it is sent is not
    /// sent. A message already handed to the MQTT library when the
    /// connection is lost may be sent after its lifetime, when the client
    /// reconnects, with the expiry interval it was first sent with. Zero is
    /// refused as `invalid-payload`. This cannot ask for a delivery status or
    /// name a reply topic; [`publish_tracked`] can.
    ///
    /// Imports `mqtt-publish-expiring`, which a host that predates it does not
    /// provide: a component calling this does not link there.
    pub fn try_publish_expiring(
        client: &str,
        topic: &str,
        payload: &[u8],
        content_type: Option<&str>,
        qos: u8,
        retain: bool,
        message_expiry_s: u32,
    ) -> Result<(), PublishError> {
        raw::mqtt_publish_expiring(
            client,
            topic,
            payload,
            content_type,
            qos,
            retain,
            message_expiry_s,
        )
    }

    /// Publish a UTF-8 body as `text/plain` with a message-expiry interval
    /// (see [`try_publish_expiring`]).
    ///
    /// Diagnostic on error: `"mqtt publish {client}/{topic}: {variant}"`.
    pub fn publish_text_expiring(
        client: &str,
        topic: &str,
        body: &str,
        qos: u8,
        retain: bool,
        message_expiry_s: u32,
    ) -> Result<(), Error> {
        try_publish_expiring(
            client,
            topic,
            body.as_bytes(),
            Some("text/plain"),
            qos,
            retain,
            message_expiry_s,
        )
        .map_err(|e| mqtt_err(client, topic, e))
    }

    /// Publish a UTF-8 body as `text/plain`.
    pub fn publish_text(
        client: &str,
        topic: &str,
        body: &str,
        qos: u8,
        retain: bool,
    ) -> Result<(), Error> {
        publish(
            client,
            topic,
            body.as_bytes(),
            Some("text/plain"),
            qos,
            retain,
        )
    }

    /// Serialize `value` to JSON and publish it as `application/json`.
    ///
    /// A serialization failure is a guest bug and maps to
    /// `Err(ProcessingFailed("serialize: {e}"))` before anything is buffered.
    pub fn publish_json<T: serde::Serialize>(
        client: &str,
        topic: &str,
        value: &T,
        qos: u8,
        retain: bool,
    ) -> Result<(), Error> {
        let payload = crate::serde_json::to_vec(value)
            .map_err(|e| Error::failed(format!("serialize: {e}")))?;
        publish(
            client,
            topic,
            &payload,
            Some("application/json"),
            qos,
            retain,
        )
    }
}

// ── mqtt_port ─────────────────────────────────────────────────────────────────

pub mod mqtt_port {
    //! Publishing on a port the class declares `on mqtt`, stating MQTT options
    //! per message.
    //!
    //! **Requires grants:** `"mqtt-port"` for this module, and `"ports"` and
    //! `"blobs"` for the publish: [`publish`] is
    //! [`crate::publish_parameterized`] on a typed port, with the three
    //! options, and imports the interfaces that function imports. Without
    //! `"ports"` every publish is refused `not-permitted`.
    //!
    //! A typed port is bound to an `mqtt:` address, always: the deployer's
    //! binding names the client, the topic template, the reply topic and
    //! where outcome reports go, and states a QoS, a retain flag and a
    //! lifetime. A publish here may state any of those three for its own
    //! message; each it leaves `None` is the binding's as it stands when the
    //! host sends the message. Every other publish on a typed port —
    //! [`crate::publish`] and its siblings, [`crate::publish_with_attachments`],
    //! [`crate::publish_parameterized`] — is legal and sends with the
    //! binding's options.
    //!
    //! A port name that is not one the class declares `on mqtt` traps the
    //! activation, in [`publish`] and in [`outcome_port`] alike.
    //!
    //! The interface this module calls is not yet declared stable: its shapes
    //! may change, with each change announced in the release notes.

    use core::num::NonZeroU32;

    use crate::{BodyRef, Error, PublishAttachmentsError, Urgency, blobs, contract};

    /// How long the host keeps a message it has not yet sent.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum Lifetime {
        /// This many seconds from when the message became sendable: its
        /// release time when it was deferred, its commit otherwise. What is
        /// left of it when the message is handed to the broker is sent as the
        /// MQTT 5 Message Expiry Interval; a message whose lifetime passes
        /// before it is sent is not sent.
        Seconds(NonZeroU32),
        /// Kept until sent; no Message Expiry Interval is sent.
        Forever,
    }

    /// How a [`publish`] message is published. `Default` states nothing: the
    /// port's default urgency, publication at the flush, and the binding's
    /// QoS, retain flag and lifetime.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub struct PublishOptions {
        /// The message's urgency, or `None` for the port's default.
        pub urgency: Option<Urgency>,
        /// Hold the message until this instant, epoch milliseconds UTC, as
        /// [`crate::publish_deferred`]; `None` publishes at the flush.
        pub deliver_after: Option<u64>,
        /// 0, 1 or 2; `None` is the binding's. Any other value is
        /// [`PublishError::InvalidOption`].
        pub qos: Option<u8>,
        /// `None` is the binding's.
        pub retain: Option<bool>,
        /// `None` is the binding's.
        pub lifetime: Option<Lifetime>,
    }

    /// Why [`publish`] refused a message.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum PublishError {
        /// A refusal [`crate::publish_with_attachments`] gives, with its
        /// meaning.
        Plain(PublishAttachmentsError),
        /// A parameter value outside the grammar, with the host's diagnostic
        /// naming the parameter, as
        /// [`crate::PublishParameterizedError::InvalidParameter`].
        InvalidParameter(String),
        /// A stated option the host refuses — a QoS above 2 — with the host's
        /// diagnostic naming the option.
        InvalidOption(String),
    }

    impl From<PublishError> for Error {
        fn from(e: PublishError) -> Error {
            match e {
                PublishError::Plain(plain) => plain.into(),
                PublishError::InvalidParameter(why) => Error::ProcessingFailed(format!(
                    "publish on a typed port: invalid-parameter: {why}"
                )),
                PublishError::InvalidOption(why) => Error::ProcessingFailed(format!(
                    "publish on a typed port: invalid-option: {why}"
                )),
            }
        }
    }

    /// Buffer a message on the typed port `port`, with `parameters` and
    /// `options`; returns the id the message is committed under.
    ///
    /// **Requires grants:** `"ports"`, `"blobs"` and `"mqtt-port"`.
    ///
    /// This is [`crate::publish_parameterized`] with the three MQTT options:
    /// the body, the attachments, the parameters and their rules, the
    /// buffering and the flush, the id and the budgets are that function's.
    /// A port that declares no parameters takes an empty slice. Each of
    /// `options.qos`, `.retain` and `.lifetime` that is `Some` is this
    /// message's whatever the binding states, fixed at this call;
    /// [`crate::defer_edit`] leaves it as published. The topic, the client,
    /// the reply topic and the outcome destination are the binding's; the
    /// content type is the body's, or the one attachment's.
    ///
    /// On a declared typed port the deployer left unwired, every check that
    /// needs no channel runs, the message is dropped and the id names
    /// nothing.
    ///
    /// # Panics
    ///
    /// If the host returns an id that is not a UUID: a host contract
    /// violation.
    pub fn publish<'a>(
        port: &str,
        body: impl Into<BodyRef<'a>>,
        attachments: &[(&str, &blobs::Blob)],
        parameters: &[(&str, &str)],
        options: PublishOptions,
    ) -> Result<uuid::Uuid, PublishError> {
        contract::mqtt_port_publish(
            port,
            body.into(),
            &blobs::raw_attachments(attachments),
            parameters,
            options,
        )
    }

    /// Why [`publish_json`] refused a message.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum PublishJsonError {
        /// The value did not serialize, with the serializer's diagnostic;
        /// nothing reached the host.
        Serialize(String),
        /// What [`publish`] refused, with its meaning.
        Publish(PublishError),
    }

    impl From<PublishJsonError> for Error {
        fn from(e: PublishJsonError) -> Error {
            match e {
                PublishJsonError::Serialize(why) => Error::failed(format!("serialize: {why}")),
                PublishJsonError::Publish(publish) => publish.into(),
            }
        }
    }

    /// Serialize `value` to JSON and publish it on the typed port `port` with
    /// `parameters` and `options`, as [`publish`] does with no attachments;
    /// returns the id the message is committed under.
    ///
    /// **Requires grants:** as [`publish`].
    ///
    /// The body is untyped text, as [`crate::publish_json`] publishes, so it
    /// is sent with no MQTT content type. The error stays typed so that a
    /// component filling a parameter from an inbound message can match
    /// [`PublishError::InvalidParameter`] and drop that message.
    ///
    /// # Panics
    ///
    /// As [`publish`].
    pub fn publish_json<T: serde::Serialize>(
        port: &str,
        value: &T,
        parameters: &[(&str, &str)],
        options: PublishOptions,
    ) -> Result<uuid::Uuid, PublishJsonError> {
        let payload = crate::serde_json::to_string(value)
            .map_err(|e| PublishJsonError::Serialize(e.to_string()))?;
        publish(port, &payload, &[], parameters, options).map_err(PublishJsonError::Publish)
    }

    /// The name of this component's own input port on which the reports
    /// about the typed port `port`'s messages arrive, or `None`.
    ///
    /// `Some(name)` exactly when `port` is bound, its binding names an
    /// outcome destination, and an input port of this component is bound to
    /// that same channel. `None` when `port` is unwired, when its binding
    /// names no outcome destination, and when no input port of this
    /// component reads the one it names: each means no report will reach
    /// this component, so a component that would wait on one does not.
    ///
    /// **Requires grant:** `"mqtt-port"`. Charges no budget. The answer does
    /// not change while the instance runs. A report can still be lost — one
    /// due while a reconfiguration restarts this component — so a component
    /// never waits without bound for one. Read a report with
    /// [`crate::delivery::read`] and match its `message_id` against the ids
    /// [`publish`] returned.
    pub fn outcome_port(port: &str) -> Option<String> {
        contract::mqtt_port_outcome_port(port)
    }
}

// ── delivery ──────────────────────────────────────────────────────────────────

pub mod delivery {
    //! Reading a delivery status off a received message.
    //!
    //! The host reports what became of a message on the status port its
    //! publish named ([`crate::mqtt::publish_tracked`]). A status channel is
    //! one this component may write itself, so it may carry the component's
    //! own messages and those of any other publisher that may write it:
    //! [`read`] believes only the host's status sender, and the component
    //! matches a [`StatusBody::Message`]'s `message_id` against the ids its
    //! own publishes returned. A [`StatusBody::Restarted`] concerns a
    //! transport, not a message, and carries no id.
    //!
    //! A failure reported on a status port is logged and not alerted to the
    //! operator, a broker's rejection excepted: the component has taken the
    //! report.

    use crate::{Error, Message};

    pub use brenn_envelope::delivery::{
        DeliveryDropCause, DeliveryKind, DeliveryStatus, DeliveryUnknownCause, MqttDelivery,
        MqttRestarted, StatusBody, TransportRestarted,
    };

    /// A status as received: the body, and when the host published it.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct Received {
        pub status: StatusBody,
        /// The envelope's publish time, Unix milliseconds: what
        /// [`crate::mqtt::connection::outcome_will_never_come`] compares.
        pub published_ms: i64,
    }

    /// The status `message` carries, or `None` when it is not from the host's
    /// status sender — on a channel this component may write, the
    /// component's own traffic or another publisher's.
    ///
    /// `Err(MalformedEnvelope)` when the envelope does not read, or when a
    /// message from the status sender does not decode — a body version this
    /// SDK does not know. Whether that fails the activation is the
    /// component's choice.
    pub fn read(message: &Message) -> Result<Option<Received>, Error> {
        let origin = message.origin()?;
        if origin.sender != brenn_envelope::delivery::DELIVERY_STATUS_SENDER {
            return Ok(None);
        }
        let published_ms = origin.publish_ts.timestamp_millis();
        let text = message.body().as_text()?;
        let status = brenn_envelope::delivery::decode(text)
            .map_err(|e| Error::malformed(format!("delivery status: {e}")))?;
        Ok(Some(Received {
            status,
            published_ms,
        }))
    }
}

// ── tools ─────────────────────────────────────────────────────────────────────

pub mod tools {
    //! Granted-tool invocation.
    //!
    //! **Requires grant:** a `[[wasm_consumer.tool_grant]]` (the `tools`
    //! capability and the tool-result inbox are derived from the grant, never
    //! authored). If no grant is present the host does not link the
    //! `brenn:processor/tools` interface and any import causes a load-time panic.
    //!
    //! Only the async class is wrapped here: an async call is a message. The
    //! request is grant/ACL/arg-size checked synchronously; on success it rides
    //! the activation's transactional flush (reaches the bus iff `receive`
    //! returns `Ok`), and the result arrives later as a separate activation on
    //! the component's tool-result inbox, correlated by `call_id`.

    use super::Error;
    use crate::contract::tools::{self as raw, ToolError};

    /// Human-readable rendering of a `ToolError` for a diagnostic message.
    pub(crate) fn tool_err(tool: &str, e: ToolError) -> Error {
        let variant = match e {
            ToolError::NotGranted => String::from("not-granted"),
            ToolError::Denied(r) => format!("denied: {r}"),
            ToolError::InvalidArgs(m) => format!("invalid-args: {m}"),
            ToolError::RateLimited => String::from("rate-limited"),
            ToolError::WrongClass => String::from("wrong-class"),
            ToolError::Internal(t) => format!("internal: {t}"),
        };
        Error::failed(format!("call-async {tool}: {variant}"))
    }

    /// Enqueue an async-class tool call. `args_json` is the tool's argument
    /// object serialized as JSON; `call_id` is a caller-chosen opaque
    /// correlation string echoed verbatim in the result.
    ///
    /// Returns once the request is validated and buffered. A grant/ACL/arg
    /// failure maps to `Err(ProcessingFailed(...))`; returning it from `receive`
    /// discards the buffered request along with every other buffered publish.
    pub fn call_async(tool: &str, args_json: &str, call_id: &str) -> Result<(), Error> {
        raw::call_async(tool, args_json, call_id).map_err(|e| tool_err(tool, e))
    }

    /// Serialize `args` to JSON and enqueue an async-class tool call.
    pub fn call_async_json<T: serde::Serialize>(
        tool: &str,
        args: &T,
        call_id: &str,
    ) -> Result<(), Error> {
        let args_json = serde_json::to_string(args)
            .map_err(|e| Error::failed(format!("serialize args: {e}")))?;
        call_async(tool, &args_json, call_id)
    }

    /// Why a tool call that carries attachments was refused. The first six
    /// mean what [`call_async`]'s refusals of the same names mean.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum CallAttachmentsError {
        /// The tool is not granted to this component, or the component lacks
        /// the grant the form needs (`tools` for [`call_async_with_attachments`],
        /// `provides` for
        /// [`crate::provides::call_async_for_with_attachments`]).
        NotGranted,
        /// The tool's ACL refused the arguments, with the reason.
        Denied(String),
        /// The arguments are malformed or over the cap, with the diagnostic.
        InvalidArgs(String),
        /// The grant's rate bucket is empty.
        RateLimited,
        /// The tool is not of the asynchronous class.
        WrongClass,
        /// The host failed, with the diagnostic.
        Internal(String),
        /// An attachment name outside the grammar of
        /// [`crate::AttachmentName::new`], with the name.
        InvalidAttachmentName(String),
        /// The same attachment name given twice, with the name.
        DuplicateAttachmentName(String),
        /// More than [`brenn_envelope::MAX_ATTACHMENTS_PER_MESSAGE`] attachments.
        TooManyAttachments,
        /// The tool takes no attachments. Told only to a caller granted the
        /// tool.
        AttachmentsNotAccepted,
    }

    impl From<CallAttachmentsError> for Error {
        fn from(e: CallAttachmentsError) -> Error {
            let variant = match e {
                CallAttachmentsError::NotGranted => String::from("not-granted"),
                CallAttachmentsError::Denied(r) => format!("denied: {r}"),
                CallAttachmentsError::InvalidArgs(m) => format!("invalid-args: {m}"),
                CallAttachmentsError::RateLimited => String::from("rate-limited"),
                CallAttachmentsError::WrongClass => String::from("wrong-class"),
                CallAttachmentsError::Internal(t) => format!("internal: {t}"),
                CallAttachmentsError::InvalidAttachmentName(n) => {
                    format!("invalid-attachment-name: {n:?}")
                }
                CallAttachmentsError::DuplicateAttachmentName(n) => {
                    format!("duplicate-attachment-name: {n:?}")
                }
                CallAttachmentsError::TooManyAttachments => String::from("too-many-attachments"),
                CallAttachmentsError::AttachmentsNotAccepted => {
                    String::from("attachments-not-accepted")
                }
            };
            Error::failed(format!("call-async with attachments: {variant}"))
        }
    }

    /// [`call_async`], carrying each named blob to the tool.
    ///
    /// **Requires grants:** a tool grant (the `tools` capability) to call, and
    /// `"blobs"` for the interface this calls and for any [`blobs::Blob`] to
    /// pass. Without `tools` every call is
    /// [`CallAttachmentsError::NotGranted`]. A component that calls this
    /// imports the `tools` interface for its error type, whether or not it
    /// calls [`call_async`], so its class requires `tools`.
    ///
    /// Buffered with the activation's publishes and flushed iff `receive`
    /// returns `Ok`, as [`call_async`]. The request holds its blobs from this
    /// call: the handles may be dropped after it. The same blob may appear
    /// under two names. An empty list calls as [`call_async`] does. A tool
    /// that does not accept attachments refuses a non-empty list
    /// ([`CallAttachmentsError::AttachmentsNotAccepted`]).
    ///
    /// [`blobs::Blob`]: crate::blobs::Blob
    pub fn call_async_with_attachments(
        tool: &str,
        args_json: &str,
        call_id: &str,
        attachments: &[(&str, &crate::blobs::Blob)],
    ) -> Result<(), CallAttachmentsError> {
        crate::contract::call_async_with_attachments(
            tool,
            args_json,
            call_id,
            &crate::blobs::raw_attachments(attachments),
        )
    }

    /// Serialize `args` to JSON and call [`call_async_with_attachments`]. An
    /// `args` that does not serialize is
    /// [`CallAttachmentsError::InvalidArgs`], and nothing is called.
    pub fn call_async_with_attachments_json<T: serde::Serialize>(
        tool: &str,
        args: &T,
        call_id: &str,
        attachments: &[(&str, &crate::blobs::Blob)],
    ) -> Result<(), CallAttachmentsError> {
        let args_json = serialize_args(args)?;
        call_async_with_attachments(tool, &args_json, call_id, attachments)
    }

    /// `args` as JSON text, or the refusal a call with attachments makes of
    /// arguments that are not JSON.
    pub(crate) fn serialize_args<T: serde::Serialize>(
        args: &T,
    ) -> Result<String, CallAttachmentsError> {
        serde_json::to_string(args)
            .map_err(|e| CallAttachmentsError::InvalidArgs(format!("serialize args: {e}")))
    }

    /// One result delivered on the `tool-results` port.
    #[derive(Debug, Clone, PartialEq)]
    pub struct ToolResult {
        /// Envelope schema version; always `1`, the only version this SDK
        /// parses.
        pub v: u32,
        /// The tool that ran.
        pub tool: String,
        /// The caller-chosen correlation string, echoed verbatim.
        pub call_id: String,
        /// The tool's value, or the typed error it ended in.
        pub outcome: Result<serde_json::Value, ToolOutcomeError>,
        /// The pending request this call was issued for, when it was issued
        /// through [`crate::provides::call_async_for`]; `None` for a plain
        /// [`call_async`].
        pub serving: Option<crate::provides::PendingId>,
        /// The attachments the result carries: the blobs the tool answered
        /// with, present only on an `Ok` outcome. Read one with
        /// [`ToolResult::open`].
        pub attachments: Vec<crate::Attachment>,
        /// Where the result's message sits in this activation's windows.
        place: crate::WindowPlace,
    }

    impl ToolResult {
        /// A handle to the result's attachment `name`, as [`crate::blobs::open`]
        /// on the message the result was read from. Valid only in the
        /// activation that delivered it.
        ///
        /// **Requires grant:** `"blobs"`.
        pub fn open(&self, name: &str) -> Result<crate::blobs::Blob, crate::blobs::OpenError> {
            self.place.open(name)
        }
    }

    /// A tool's typed error, as the executor writes it:
    /// `{"err": {"kind", "detail"}}`.
    #[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
    pub struct ToolOutcomeError {
        /// The error's stable token (`denied`, `invalid_args`, `internal`, …).
        pub kind: String,
        /// Diagnostic text.
        pub detail: String,
    }

    #[derive(serde::Deserialize)]
    #[serde(rename_all = "lowercase", deny_unknown_fields)]
    enum WireOutcome {
        Ok(serde_json::Value),
        Err(ToolOutcomeError),
    }

    #[derive(serde::Deserialize)]
    struct WireResult {
        v: u32,
        tool: String,
        call_id: String,
        outcome: WireOutcome,
        #[serde(default)]
        serving: Option<String>,
    }

    /// Parse one result body. A body the host built that does not parse, or
    /// carries a version other than `1`, is a host bug, surfaced as
    /// `MalformedEnvelope`.
    pub(crate) fn parse_result(message: &crate::Message) -> Result<ToolResult, Error> {
        let envelope = message.envelope()?;
        let body = crate::MessageEnvelopeExt::text_body(&envelope)?;
        let wire: WireResult = serde_json::from_str(body)
            .map_err(|e| Error::malformed(format!("tool result body: {e}")))?;
        if wire.v != 1 {
            return Err(Error::malformed(format!(
                "tool result body: version {} is not 1",
                wire.v
            )));
        }
        Ok(ToolResult {
            v: wire.v,
            tool: wire.tool,
            call_id: wire.call_id,
            outcome: match wire.outcome {
                WireOutcome::Ok(value) => Ok(value),
                WireOutcome::Err(err) => Err(err),
            },
            serving: wire.serving.map(crate::provides::PendingId::from),
            attachments: message.attachments()?,
            place: crate::WindowPlace::of(message),
        })
    }

    impl crate::Activation {
        /// Every NEW result on the `tool-results` port, in delivery order.
        ///
        /// `Err(MalformedEnvelope)` when this component has no `tool-results`
        /// port or a body does not parse: both are host-built, so either is a
        /// fault for the activation to surface rather than skip.
        pub fn tool_results(&self) -> Result<Vec<ToolResult>, Error> {
            self.reserved_window(brenn_envelope::addressing::TOOL_RESULT_INPUT_PORT)?
                .new_messages()
                .iter()
                .map(parse_result)
                .collect()
        }
    }
}

// ── provides ──────────────────────────────────────────────────────────────────

pub mod provides {
    //! Serving the registry tools this component's class declares.
    //!
    //! **Requires grant:** `provides`. The host admits every call before the
    //! component sees it and delivers it on the reserved `tool-requests` port
    //! as a [`ToolRequest`]: a host-minted [`PendingId`], the tool name and its
    //! arguments — never the caller or the user. Several requests may arrive
    //! new in one activation; serve every one.
    //!
    //! A request is answered with [`complete`] / [`complete_err`], which reach
    //! the waiting caller immediately and are not retracted if the activation
    //! later fails. Work that needs another tool is issued with
    //! [`call_async_for`], which acts for the request's user; its result
    //! arrives on `tool-results` with [`crate::tools::ToolResult::serving`]
    //! naming the request, to be completed from there.

    use super::Error;
    use crate::contract::provides::{self as raw, CompleteError};
    use crate::tools::CallAttachmentsError;

    /// A host-minted pending-request id, opaque to the component.
    ///
    /// Serializable so a provider can carry it in its own published state
    /// between activations. Constructible from a string for the same reason;
    /// an id the host did not mint for this component is refused like any
    /// other id that is not pending, so nothing is gained by forging one.
    #[derive(
        Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
    )]
    #[serde(transparent)]
    pub struct PendingId(String);

    impl From<String> for PendingId {
        fn from(id: String) -> PendingId {
            PendingId(id)
        }
    }

    impl PendingId {
        /// The id as the host spells it — for logs and for correlating state.
        pub fn as_str(&self) -> &str {
            &self.0
        }
    }

    impl core::fmt::Display for PendingId {
        fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
            f.write_str(&self.0)
        }
    }

    /// One request delivered on the `tool-requests` port.
    #[derive(Debug, Clone, PartialEq)]
    pub struct ToolRequest {
        /// The id to complete, and to name in [`call_async_for`].
        pub id: PendingId,
        /// The provided tool called — one the class declares.
        pub tool: String,
        /// The caller's arguments, as admitted by the host.
        pub args: serde_json::Value,
        /// The attachments the caller handed the tool. Read one with
        /// [`ToolRequest::open`].
        pub attachments: Vec<crate::Attachment>,
        /// Where the request's message sits in this activation's windows.
        place: crate::WindowPlace,
    }

    impl ToolRequest {
        /// A handle to the request's attachment `name`, as
        /// [`crate::blobs::open`] on the message the request was read from: by
        /// the message's place in this activation's window. Valid only in the
        /// activation that delivered it, and imports nothing beyond `open`.
        /// [`open_request_attachment`] opens by pending id instead, in any
        /// activation while the request is pending.
        ///
        /// **Requires grant:** `"blobs"`.
        pub fn open(&self, name: &str) -> Result<crate::blobs::Blob, crate::blobs::OpenError> {
            self.place.open(name)
        }
    }

    /// The error kinds a provider may complete with. The admission kinds
    /// (`not_granted`, `rate_limited`, `wrong_class`) are the host's alone.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum OutcomeErrorKind {
        /// The request named something its arguments may not reach.
        Denied,
        /// The arguments are malformed for this tool.
        InvalidArgs,
        /// The provider failed.
        Internal,
    }

    impl OutcomeErrorKind {
        /// The kind's wire token.
        pub fn token(self) -> &'static str {
            match self {
                OutcomeErrorKind::Denied => "denied",
                OutcomeErrorKind::InvalidArgs => "invalid_args",
                OutcomeErrorKind::Internal => "internal",
            }
        }
    }

    /// Fields the host adds to a version-1 body are ignored: the body grows
    /// additively, and `v` moves only for a change an older guest would
    /// misread.
    #[derive(serde::Deserialize)]
    struct WireRequest {
        v: u32,
        id: String,
        tool: String,
        args: serde_json::Value,
    }

    // TODO(dense-request-arguments-outgrow-guest): every new request's
    // arguments are parsed into a tree before any is handled; nothing bounds
    // their element count or nesting before this parse.
    /// Parse one request body. A body the host built that does not parse is a
    /// host bug, surfaced as `MalformedEnvelope`.
    pub(crate) fn parse_request(message: &crate::Message) -> Result<ToolRequest, Error> {
        let envelope = message.envelope()?;
        let body = crate::MessageEnvelopeExt::text_body(&envelope)?;
        let wire: WireRequest = serde_json::from_str(body)
            .map_err(|e| Error::malformed(format!("tool request body: {e}")))?;
        if wire.v != 1 {
            return Err(Error::malformed(format!(
                "tool request body: version {} is not 1",
                wire.v
            )));
        }
        Ok(ToolRequest {
            id: PendingId(wire.id),
            tool: wire.tool,
            args: wire.args,
            attachments: message.attachments()?,
            place: crate::WindowPlace::of(message),
        })
    }

    impl crate::Activation {
        /// Every NEW request on the `tool-requests` port, in delivery order.
        ///
        /// `Err(MalformedEnvelope)` when this component has no `tool-requests`
        /// port or a body does not parse: both are host-built, so either is a
        /// fault for the activation to surface rather than skip.
        pub fn tool_requests(&self) -> Result<Vec<ToolRequest>, Error> {
            self.reserved_window(brenn_envelope::addressing::TOOL_REQUEST_INPUT_PORT)?
                .new_messages()
                .iter()
                .map(parse_request)
                .collect()
        }
    }

    /// Why [`open_request_attachment`] gave no handle: the cases of the
    /// interface's `open-request-error`.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum RequestAttachmentError {
        /// The component lacks the `provides` grant.
        NotPermitted,
        /// `id` is not pending for this component: answered, failed,
        /// expired, abandoned by its caller, from before a restart, or
        /// another component's, told apart from nothing.
        NotPending,
        /// The request is pending and carries no attachment `name`.
        NotAttached,
        /// The activation's blob calls or live handles are at their bound.
        QuotaExceeded,
    }

    /// A handle to attachment `name` of the request `id`, pending for this
    /// component, in any activation and wherever the request's message sits
    /// or no longer sits in the `tool-requests` window.
    ///
    /// The host holds a pending request's attachments until the request ends
    /// — completed, failed, past its deadline, or its caller gone — so the
    /// answer does not depend on the window. The handle is a hold and reads
    /// no byte; given to [`call_async_for_with_attachments`], the nested
    /// call holds the blob from that call, so the request may end afterwards.
    /// [`ToolRequest::open`] opens by the message's place instead, only in
    /// the activation that delivers it.
    ///
    /// Counts as one blob call and its handle as one live handle. Not served
    /// on a surface.
    ///
    /// **Requires grants:** `provides`, checked at the call: without it every
    /// call is [`RequestAttachmentError::NotPermitted`]; and `"blobs"` for the
    /// interface this calls.
    pub fn open_request_attachment(
        id: &PendingId,
        name: &str,
    ) -> Result<crate::blobs::Blob, RequestAttachmentError> {
        crate::blobs::open_request(&id.0, name)
    }

    fn complete_raw(id: &PendingId, outcome_json: &str) -> Result<(), Error> {
        raw::complete(&id.0, outcome_json).map_err(|e| match e {
            CompleteError::NotPending => Error::NotPending(format!("complete {id}: not-pending")),
            CompleteError::InvalidOutcome(m) => {
                Error::failed(format!("complete {id}: invalid-outcome: {m}"))
            }
        })
    }

    /// Answer request `id` with `value`. Immediate: the caller has its answer
    /// when this returns. `Err(NotPending)` when the host holds no such
    /// request for this component; a value that does not serialize, or an
    /// over-cap one, is `ProcessingFailed` and leaves the request pending.
    pub fn complete(id: &PendingId, value: &impl serde::Serialize) -> Result<(), Error> {
        let value = serde_json::to_value(value)
            .map_err(|e| Error::failed(format!("serialize outcome: {e}")))?;
        complete_raw(id, &serde_json::json!({ "ok": value }).to_string())
    }

    /// Answer request `id` with a typed error. Same immediacy and refusals as
    /// [`complete`].
    pub fn complete_err(id: &PendingId, kind: OutcomeErrorKind, detail: &str) -> Result<(), Error> {
        let outcome = serde_json::json!({ "err": { "kind": kind.token(), "detail": detail } });
        complete_raw(id, &outcome.to_string())
    }

    /// A [`complete`] or [`complete_err`] the host refused `NotPending`, made
    /// `Ok`: nobody is waiting on a request that expired at the host's
    /// ceiling or was delivered before a restart, so a provider drops it
    /// rather than failing the activation. Every other `Err` passes through.
    pub fn drop_not_pending(completed: Result<(), Error>) -> Result<(), Error> {
        match completed {
            Err(Error::NotPending(_)) => Ok(()),
            other => other,
        }
    }

    /// Whether the host holds request `id` pending for this component: true
    /// exactly where [`complete`] would not draw `Err(NotPending)`. Reads
    /// nothing else and changes nothing; a request may still end between
    /// this answer and a later call.
    pub fn pending(id: &PendingId) -> bool {
        raw::pending(&id.0)
    }

    /// `tools::call_async_json` on behalf of the user whose request `id` is.
    /// Buffered with the activation's publishes, under the same budgets; the
    /// result arrives on `tool-results` with `serving == Some(id)`.
    ///
    /// An `id` not pending for this component is refused `denied`, the same
    /// error as a refusal of the nested call itself, so the `Err` alone does
    /// not say whether the request is stale. Answer a refusal with
    /// [`complete_err`] rather than returning it: a live request's caller gets
    /// the refusal at once, and a stale request draws `Err(NotPending)`, which
    /// the provider drops with [`drop_not_pending`]. Returning the `Err` fails
    /// the activation, and with it every other request served in the same
    /// window.
    pub fn call_async_for(
        id: &PendingId,
        tool: &str,
        args: &impl serde::Serialize,
        call_id: &str,
    ) -> Result<(), Error> {
        let args_json = serde_json::to_string(args)
            .map_err(|e| Error::failed(format!("serialize args: {e}")))?;
        raw::call_async_for(&id.0, tool, &args_json, call_id)
            .map_err(|e| crate::tools::tool_err(tool, e))
    }

    /// [`call_async_for`], carrying each named blob to the tool.
    ///
    /// **Requires grants:** `provides`, as [`call_async_for`] does;
    /// `"blobs"` for the interface this calls and for any
    /// [`crate::blobs::Blob`] to pass. Without `provides` every call is
    /// [`CallAttachmentsError::NotGranted`]. The nested call is admitted by
    /// the component's own tool grants and its result arrives on
    /// `tool-results`, so the class requires `tools` as well; a component
    /// that calls this imports the `tools` interface for its error type.
    ///
    /// Buffered, bounded and refused as
    /// [`crate::tools::call_async_with_attachments`]. An `id` not pending for
    /// this component is [`CallAttachmentsError::Denied`]; answer a refusal
    /// as [`call_async_for`] says.
    pub fn call_async_for_with_attachments(
        id: &PendingId,
        tool: &str,
        args: &impl serde::Serialize,
        call_id: &str,
        attachments: &[(&str, &crate::blobs::Blob)],
    ) -> Result<(), CallAttachmentsError> {
        let args_json = crate::tools::serialize_args(args)?;
        crate::contract::call_async_for_with_attachments(
            &id.0,
            tool,
            &args_json,
            call_id,
            &crate::blobs::raw_attachments(attachments),
        )
    }

    /// Why [`complete_with_attachments`] refused a completion. The request
    /// stays pending after every refusal but `NotPending`.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum CompleteAttachmentsError {
        /// The component lacks the `provides` grant.
        NotPermitted,
        /// The host holds no such request for this component.
        NotPending,
        /// The outcome is over the cap, or the value does not serialize, with
        /// the diagnostic.
        InvalidOutcome(String),
        /// An attachment name outside the grammar of
        /// [`crate::AttachmentName::new`], with the name.
        InvalidAttachmentName(String),
        /// The same attachment name given twice, with the name.
        DuplicateAttachmentName(String),
        /// More than [`brenn_envelope::MAX_ATTACHMENTS_PER_MESSAGE`] attachments.
        TooManyAttachments,
    }

    /// `NotPending` stays [`Error::NotPending`], so [`drop_not_pending`]
    /// drops it; every other refusal fails the activation.
    impl From<CompleteAttachmentsError> for Error {
        fn from(e: CompleteAttachmentsError) -> Error {
            const CALL: &str = "complete with attachments";
            match e {
                CompleteAttachmentsError::NotPending => {
                    Error::NotPending(format!("{CALL}: not-pending"))
                }
                CompleteAttachmentsError::NotPermitted => {
                    Error::failed(format!("{CALL}: not-permitted"))
                }
                CompleteAttachmentsError::InvalidOutcome(m) => {
                    Error::failed(format!("{CALL}: invalid-outcome: {m}"))
                }
                CompleteAttachmentsError::InvalidAttachmentName(n) => {
                    Error::failed(format!("{CALL}: invalid-attachment-name: {n:?}"))
                }
                CompleteAttachmentsError::DuplicateAttachmentName(n) => {
                    Error::failed(format!("{CALL}: duplicate-attachment-name: {n:?}"))
                }
                CompleteAttachmentsError::TooManyAttachments => {
                    Error::failed(format!("{CALL}: too-many-attachments"))
                }
            }
        }
    }

    /// Answer request `id` with `value` and each named blob. Immediate, as
    /// [`complete`]: the caller has its answer, attachments included, when
    /// this returns, and a later `Err` or trap of the activation retracts
    /// neither. The completion holds its blobs from this call, so a blob made
    /// in this activation outlives it.
    ///
    /// **Requires grants:** `provides`, and `"blobs"` for the interface this
    /// calls and for any [`crate::blobs::Blob`] to pass. A component that
    /// calls this imports the `provides` interface for its error type,
    /// whether or not it calls [`complete`].
    ///
    /// Only a value answers with attachments: a typed error carries none. An
    /// empty list completes as [`complete`] does.
    pub fn complete_with_attachments(
        id: &PendingId,
        value: &impl serde::Serialize,
        attachments: &[(&str, &crate::blobs::Blob)],
    ) -> Result<(), CompleteAttachmentsError> {
        let value = serde_json::to_value(value).map_err(|e| {
            CompleteAttachmentsError::InvalidOutcome(format!("serialize outcome: {e}"))
        })?;
        crate::contract::complete_with_attachments(
            &id.0,
            &serde_json::json!({ "ok": value }).to_string(),
            &crate::blobs::raw_attachments(attachments),
        )
    }
}

// ── dom ───────────────────────────────────────────────────────────────────────

pub mod dom {
    //! Element handles and mutators, for a component the page hosts.
    //!
    //! **Requires grant:** `"dom"`. The page-wide reads and the wrappers of
    //! other instances are [`crate::page_dom`], a capability of its own that
    //! only a surface's designated chrome instance holds.
    //!
    //! A [`Node`] is a handle the host mints, canonical per element within one
    //! instance: the same element is always the same handle, so comparing
    //! handles compares elements. Handle tables are per instance, so a handle is
    //! meaningless anywhere but where it was minted.
    //!
    //! **A handle lives until its element is destroyed.** [`remove`] destroys
    //! the node and its subtree; [`set_text`] destroys the children of the node
    //! it clears. Every handle naming a destroyed element is invalidated, in
    //! every instance's table — a chrome removing page furniture invalidates
    //! whatever another instance named inside it. Moves do not invalidate:
    //! [`append`] and [`insert_before`] reparent, and the handle stays good.
    //!
    //! **Misuse traps.** An unknown handle, a handle another instance minted, a
    //! handle whose element was destroyed, a tag the host will not create — none
    //! of these is a runtime condition a component could recover from, so none
    //! of them is an error variant. The instance dies with an error card,
    //! exactly as it would on any other trap.
    //!
    //! **What the host will create.** Reach is confined to the subtree by the
    //! handle table; authority is confined by an allow-list, because markup can
    //! name script and script in this page runs with the page's authority.
    //! [`create_element`] takes only a listed tag and [`set_attribute`] only a
    //! listed attribute name; anything else traps. The lists themselves live on
    //! the `brenn:processor/dom` interface doc, which is the one place they are
    //! written for a component author to read. A kind reaching for something off
    //! them is reaching for the page, which is not what this capability is.
    //!
    //! **Handles outlive the memory that names them.** A handle is owned by the
    //! mount, not by the instance: linear memory is activation-scoped, so a
    //! component carries its handles across activations in its retained state
    //! ([`crate::RetainedState`]), and the element a handle named when it was
    //! stored is the element it names when it is read back.

    use crate::contract::dom as raw;

    /// A page element this instance may act on.
    ///
    /// `Copy`, and compared by identity: the host mints one handle per element,
    /// so equality here is element equality.
    ///
    /// Serializes as the bare handle: the host synthesizes and reads handles as
    /// integers, and the newtype is the guest's own typing of them.
    #[derive(
        Clone,
        Copy,
        Debug,
        PartialEq,
        Eq,
        Hash,
        PartialOrd,
        Ord,
        serde::Serialize,
        serde::Deserialize,
    )]
    #[serde(transparent)]
    pub struct Node(pub(crate) u64);

    impl Node {
        /// Wrap a handle the host minted. For the page-wide capability and for a
        /// component bridging to hand-written bindings.
        pub fn from_raw(handle: u64) -> Node {
            Node(handle)
        }

        /// The raw host handle. For a component bridging to hand-written
        /// bindings; ordinary code never needs it.
        pub fn raw(self) -> u64 {
            self.0
        }
    }

    /// This instance's own host element — the root of the subtree it owns.
    pub fn root() -> Node {
        Node(raw::root())
    }

    /// Create a detached element with the given tag. A tag the host refuses
    /// traps.
    pub fn create_element(tag: &str) -> Node {
        Node(raw::create_element(tag))
    }

    /// Create an element carrying a bare marker attribute — the house pattern for
    /// a stylesheet or test anchor, since `id` and `style` are off the
    /// allow-list and a `data-` marker is what a rule selects on.
    pub fn marked(tag: &str, marker: &str) -> Node {
        let node = create_element(tag);
        set_attribute(node, marker, "");
        node
    }

    /// Set an attribute. An empty value is the idiom for a boolean attribute
    /// (`hidden`, `disabled`). A name or value the host refuses traps.
    pub fn set_attribute(node: Node, name: &str, value: &str) {
        raw::set_attribute(node.0, name, value);
    }

    /// Remove an attribute. Removing one that is not present is a no-op.
    pub fn remove_attribute(node: Node, name: &str) {
        raw::remove_attribute(node.0, name);
    }

    /// Set a boolean attribute's presence in one call.
    pub fn set_attribute_present(node: Node, name: &str, present: bool) {
        if present {
            set_attribute(node, name, "");
        } else {
            remove_attribute(node, name);
        }
    }

    /// Replace the node's children with one inert text node. Text only — this
    /// never parses markup, so there is no markup-injection surface here.
    ///
    /// The replaced children are destroyed: every handle naming an element
    /// strictly inside `node` is invalidated. `node` itself stays valid.
    pub fn set_text(node: Node, text: &str) {
        raw::set_text(node.0, text);
    }

    /// Set one inline style property.
    pub fn set_style_property(node: Node, name: &str, value: &str) {
        raw::set_style_property(node.0, name, value);
    }

    /// Remove one inline style property.
    pub fn remove_style_property(node: Node, name: &str) {
        raw::remove_style_property(node.0, name);
    }

    /// Append `child` as `parent`'s last child, detaching it from wherever it
    /// was.
    pub fn append(parent: Node, child: Node) {
        raw::append(parent.0, child.0);
    }

    /// Insert `child` before `reference` under `parent`, or append when
    /// `reference` is `None`.
    pub fn insert_before(parent: Node, child: Node, reference: Option<Node>) {
        raw::insert_before(parent.0, child.0, reference.map(|n| n.0));
    }

    /// Destroy the node: detach it from its parent, and invalidate its handle
    /// along with every handle naming an element inside the removed subtree.
    /// There is no re-appending it — to hide a node and keep it, use the
    /// `hidden` attribute.
    pub fn remove(node: Node) {
        raw::remove(node.0);
    }

    /// A form control's current value; the empty string for a node that has
    /// none.
    pub fn value(node: Node) -> String {
        raw::value(node.0)
    }

    /// Set a form control's value.
    pub fn set_value(node: Node, value: &str) {
        raw::set_value(node.0, value);
    }

    /// Wire a gesture: the host listens for `event` on the node and answers it
    /// with a sync-call activation on `port`.
    ///
    /// A listener dies with its element: a detached element receives no UI
    /// events, and detaching is what destroys it. The activation runs on the
    /// event's own stack, so what the handler reads through [`value`] is the
    /// state at event time.
    ///
    /// `port` is a [`crate::ListenPort`]: the generated `spec::SyncPort`
    /// variant for a port the specification declares `sync`, and nothing else a
    /// guest can construct. A listen on a port the specification does not
    /// declare is refused by the host, so it is refused here at compile instead
    /// — the reserved [`crate::MOUNT`] cause included, which is a
    /// [`crate::SyncPortName`] but not a `ListenPort`.
    pub fn listen<P: crate::ListenPort>(node: Node, event: &str, port: P) {
        raw::listen(node.0, event, port.name());
    }

    /// The page environment's UTC offset in minutes at `epoch_ms` — the one
    /// page fact a component cannot compute from the activation clock.
    pub fn utc_offset_minutes(epoch_ms: u64) -> i32 {
        raw::utc_offset_minutes(epoch_ms)
    }

    /// Why the browser refused an [`animate`] call: `Refused` carries the
    /// browser's own message.
    pub use crate::contract::dom::AnimateError;

    /// Start a Web Animations API animation on the node. `keyframes` is the
    /// JSON text of the keyframe array `Element.animate` takes and `options`
    /// the JSON text of its options object.
    ///
    /// Text that is not a JSON array / JSON object is a malformed call and
    /// traps. A call the browser's `KeyframeEffect` constructor refuses — an
    /// easing it cannot parse, offsets out of order, an unknown `fill` — is
    /// `Err(AnimateError::Refused(message))` and leaves the node as it was,
    /// because such data may have come from a message and engines differ on
    /// what they refuse. A property value the browser cannot parse is neither:
    /// it is dropped from the keyframe and the animation runs without it.
    ///
    /// Nothing tracks the animation afterwards: it belongs to the element and
    /// ends with it, so a component that needs to know when it is over parks
    /// its own wake.
    pub fn animate(node: Node, keyframes: &str, options: &str) -> Result<(), AnimateError> {
        raw::animate(node.0, keyframes, options)
    }

    /// Whether the page environment asks for reduced motion
    /// (`prefers-reduced-motion: reduce`), read at the call.
    pub fn prefers_reduced_motion() -> bool {
        raw::prefers_reduced_motion()
    }

    /// This instance's name: the one its stamp gave it, the one the takeover
    /// plane's router writes into a request's `instance`, and the one chrome
    /// reports as the `holder` on `local:brenn/overlay-state`. An instance that
    /// holds the overlay, or wants it, compares this with `holder`: that is how
    /// it tells a grant from a denial and a preemption from its own release.
    pub fn instance() -> String {
        raw::instance()
    }

    /// The synthesized body of a gesture's sync-call request.
    ///
    /// The host names the event, the node whose listener fired, the nearest
    /// handle-mapped ancestor of the event target, and the listener's child
    /// that ancestor lies under — which is how a delegated listener on a
    /// container tells apart which child was hit.
    ///
    /// `child` and the detail objects are each present only when they apply,
    /// and absent from a body an older host synthesized.
    ///
    /// The field names are a wire contract with the host that synthesizes
    /// them, spelled once on each side: `GestureBody` in
    /// `brenn-surface-contract` is the host's half, and a test there holds
    /// these structs' field names to it.
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    pub struct Gesture {
        /// The DOM event type, as passed to [`listen`].
        pub event: String,
        /// The node the listener is attached to.
        pub listener: Node,
        /// The nearest handle-mapped ancestor of the event target.
        pub target: Node,
        /// The listener's child on the path to the target: the outermost node
        /// this instance holds a handle for strictly inside the listener, on
        /// the target's ancestor chain. For a subtree the instance built
        /// itself, the listener's direct child the hit came through; equal to
        /// `target` when nothing mapped lies beneath that child. `None` when
        /// `target` is the listener itself.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub child: Option<Node>,
        /// Where the pointer was, for a `MouseEvent` (every pointer, mouse,
        /// click and wheel event). A `click` from keyboard or assistive
        /// activation has no pointer and reads as client position 0,0; see
        /// [`Pointer::pointer_type`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub pointer: Option<Pointer>,
        /// Which key, for a `KeyboardEvent`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub key: Option<Key>,
        /// The modifier keys held, for a `MouseEvent` or a `KeyboardEvent`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub modifiers: Option<Modifiers>,
    }

    /// A gesture's pointer detail. Positions and sizes are CSS pixels, relative
    /// to the listening node's bounding rect, not the target's: a delegating
    /// listener on a container gets container coordinates.
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    pub struct Pointer {
        /// The event's client x less the listening node's left edge.
        pub x: f64,
        /// The event's client y less the listening node's top edge.
        pub y: f64,
        /// The listening node's width.
        pub width: f64,
        /// The listening node's height.
        pub height: f64,
        /// The event's `button`: which button changed state.
        pub button: i16,
        /// The event's `buttons`: the bitmask of buttons held.
        pub buttons: u16,
        /// The event's `pointerType` (`mouse`, `pen`, `touch`), for a
        /// `PointerEvent` only; empty on a `click` with no pointer behind it,
        /// such as one from keyboard activation.
        #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
        pub pointer_type: Option<String>,
    }

    /// A gesture's key detail.
    #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    pub struct Key {
        /// The key's value under the current layout (`ArrowLeft`, `a`, `A`).
        pub key: String,
        /// The physical key (`ArrowLeft`, `KeyA`).
        pub code: String,
        /// Whether the key is held and auto-repeating.
        pub repeat: bool,
    }

    /// The modifier keys held when a gesture's event fired.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    pub struct Modifiers {
        pub alt: bool,
        pub ctrl: bool,
        pub meta: bool,
        pub shift: bool,
    }

    /// The one key the gesture reply dialect has: whether the host should call
    /// `preventDefault()` on the event that caused the activation.
    const CANCEL_KEY: &str = "cancel";

    /// The reply that asks the host to `preventDefault` the gesture's event.
    ///
    /// A gesture's reply dialect is exactly this one field: present and true
    /// cancels, present and false does not. Returned as the `Ok` payload of
    /// [`crate::Processor::receive`] on a sync-call activation.
    pub fn cancel_reply() -> crate::Body {
        crate::Body::text(format!("{{\"{CANCEL_KEY}\":true}}"))
    }

    /// The reply that lets the gesture's event proceed.
    ///
    /// A handler that has no opinion answers `Ok(None)` instead — no reply at
    /// all, which the host also reads as "do not cancel". This is the one that
    /// has decided, so it is spelled in the dialect rather than as an empty
    /// object the reader would refuse.
    pub fn proceed_reply() -> crate::Body {
        crate::Body::text(format!("{{\"{CANCEL_KEY}\":false}}"))
    }
}

// ── page-dom ──────────────────────────────────────────────────────────────────

pub mod page_dom {
    //! Page-wide reads and mutations, for the one instance that arranges the
    //! page.
    //!
    //! **Requires grant:** `"page-dom"`, and `"dom"` with it — every function
    //! here reaches outside the calling instance's own subtree, which is the
    //! whole reason it is a separate capability rather than more of the same
    //! one, and an instance that arranges the page also mutates what it finds.
    //!
    //! Its own module, not a submodule of [`crate::dom`], because the generated
    //! `pub use brenn_guest::<module>;` re-export is what holds a class's
    //! declared capabilities and the code it can write equal at compile time. A
    //! class granted only `"dom"` cannot name anything here.

    use crate::contract::page_dom as raw;
    use crate::dom::Node;

    /// The surface root, which holds every instance wrapper.
    pub fn root() -> Node {
        Node::from_raw(raw::page_root())
    }

    /// The document body, where page-level state is stamped.
    pub fn body() -> Node {
        Node::from_raw(raw::page_body())
    }

    /// The wrapper element the host created for another instance, or `None`
    /// when that instance has not registered yet.
    ///
    /// A `None` is the ordinary transient of a page still coming up, not an
    /// error: registration emits a state message, so the next delivery is the
    /// cue to look again.
    pub fn instance_wrapper(instance: &str) -> Option<Node> {
        raw::instance_wrapper(instance).map(Node::from_raw)
    }

    /// The node's parent, or `None` when it is detached or is the document
    /// root.
    pub fn parent(node: Node) -> Option<Node> {
        raw::parent(node.raw()).map(Node::from_raw)
    }
}
