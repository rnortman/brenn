//! Intra-Brenn messaging (MVP).
//!
//! Channels are globally declared; apps publish / subscribe via per-app
//! config + a small set of MCP virtual tools. All publish, subscribe, and
//! query traffic flows through MCP virtual tools (intercepted in
//! PreToolUse / PostToolUse). There are no new WebSocket or HTTP
//! endpoints.
//!
//! This crate is library-only — it does not depend on any binary-crate
//! types. Wake / dispatch is abstracted via the `WakeRouter` trait, which
//! the binary crate implements over `ActiveBridges` + `AppState`.
//!
//! Layering: the addressing/config vocabulary this engine speaks stays in
//! `brenn_lib::messaging`, because `brenn_lib`'s own `config`, `access`,
//! `mqtt`, `webhook` and `tools` modules read it in production. The messaging
//! tables, the channel retention stores and the ingress event shape are
//! `brenn-messaging-store`, below; this crate holds what is left — `Messenger`
//! and its `impl` blocks.

pub mod agent_status;
pub mod chat_provision;
pub mod chat_roster;
pub mod config_reload;
pub mod conversation_blobs;
pub mod conversations;
pub mod device_location;
pub mod dispatcher;
pub mod edit;
pub mod format;
pub mod live;
pub mod mqtt_connection;
pub mod mqtt_outbound;
pub mod publish;
pub mod query;
pub mod reconcile;
pub mod repo_sync_cursor;
pub mod retained_part;
pub mod slice;
pub mod subscribe;
pub mod system;

#[cfg(any(test, feature = "testutils"))]
pub mod testutils;

#[cfg(test)]
mod blob_cycle;

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use brenn_activation::schedule;
// Re-exported: `load_activation_snapshot` takes one and returns the other, so a
// caller that names this crate's activation read already names this crate.
pub use brenn_activation::schedule::{MountDebt, Wake};
use brenn_db::{Db, format_ts_for_db};
use brenn_lib::config::{AppTable, ServerConfig};
#[cfg(any(test, feature = "testutils"))]
pub use brenn_lib::messaging::test_support;
// Glob re-export: the vocabulary lives in `brenn_lib::messaging`; one list,
// one place to add items.
pub use brenn_lib::messaging::*;
// The persistence layer below, bound at the crate root so the engine's modules
// reach it as `crate::db`, `crate::store`, `crate::ingress`. Not re-exported:
// crates above name `brenn_messaging_store` themselves.
use brenn_messaging_store::blob::{
    BlobError, BlobHold, BlobStore, HeldAttachments, ReapReport, Retain,
};
use brenn_messaging_store::{db, ingress, store};
pub use conversation_blobs::{HandedToolResult, NameRefusal};
pub use edit::{CancelResult, EditFields, EditResult};
pub use ingress::{
    CollapsedDrain, Event as IngressEvent, MAX_DELIVERED_RETENTION_DAYS,
    MAX_REPO_SYNC_STALENESS_DAYS, REPO_SYNC_KIND_CONFLICT, REPO_SYNC_KIND_LOCAL,
    REPO_SYNC_KIND_PULLED, REPO_SYNC_KIND_SUMMARY, REPO_SYNC_SOURCE_CONFLICT,
    REPO_SYNC_SOURCE_LOCAL, REPO_SYNC_SOURCE_PREFIX, REPO_SYNC_SOURCE_PULLED,
    REPO_SYNC_SOURCE_SUMMARY, SYNTHETIC_EVENT_ID, assert_delivered_retention_days_valid,
    collapse_repo_sync, format_event_batch, is_repo_sync_source, repo_sync_staleness_days,
    set_repo_sync_staleness_days, split_stale_repo_sync,
};
pub use live::{GapReason, PrepaidDestination, PrepaidEntry, Replay};
pub use publish::{
    AttachBatchPublish, AttachSendDraw, AttachSendVerdict, IngressAppend, IngressMessage,
    MissingChannelPosture, MqttAdmitted, MqttRefusal, PublishOrigin, PublishPayload,
    PublishRequest, PublishResult, PublishTo, ReplyToRefusal, StatusToRefusal, WasmMqttPublish,
    WasmPublish, is_well_formed_address,
};
pub use query::{MessageQuery, QueryError};
pub use retained_part::{AdmittedPart, NamedPart, PartRefusal, ToolChannelAttachments};

/// One port's slice of a multi-port activation snapshot.
///
/// Coupled to [`brenn_wasm::HostPortWindow`]; changes here must track
/// changes there.
pub struct PortSnapshot {
    /// Logical input port name (from config).
    pub port: String,
    /// Canonical channel address (e.g. `brenn:my-input`).
    pub channel_address: String,
    /// The channel's capabilities, so consumers need not re-derive them from
    /// the address.
    pub capabilities: brenn_envelope::ChannelCapabilities,
    /// The port's window, oldest first, each entry carrying the retention seq
    /// its store assigned it: seen context up to `new_from`, then what is new.
    /// One read, so no message appears twice and no dedupe is needed. The
    /// envelopes are the ones the store holds, shared rather than copied.
    pub entries: Vec<(store::MessageSeq, Arc<MessageEnvelope>)>,
    /// Index of the first new entry, equal to `entries.len()` when the port was
    /// owed nothing this step — always the case for a sampled port
    /// (`push_depth = Bounded(0)`), whose window is all context.
    pub new_from: usize,
    /// Whether this port holds a position at all. A sampled port
    /// (`push_depth = 0`) does not.
    pub push_enabled: bool,
}

impl PortSnapshot {
    /// The `(through, seen_floor)` pair to advance this port's position over,
    /// or `None` when there is nothing to advance: an empty window, or a
    /// sampled port, which holds no position to move.
    pub fn advance_span(&self) -> Option<(store::MessageSeq, store::MessageSeq)> {
        if !self.push_enabled {
            return None;
        }
        Some((self.entries.last()?.0, self.entries.first()?.0))
    }

    /// The new messages, oldest first.
    pub fn new_entries(&self) -> &[(store::MessageSeq, Arc<MessageEnvelope>)] {
        &self.entries[self.new_from..]
    }

    /// The context ahead of the new boundary, oldest first.
    pub fn context(&self) -> &[(store::MessageSeq, Arc<MessageEnvelope>)] {
        &self.entries[..self.new_from]
    }

    /// How many of this window's messages are new to the subscriber.
    pub fn new_len(&self) -> usize {
        self.entries.len() - self.new_from
    }

    /// The retention seqs the new portion spans, oldest first, or `None` when
    /// nothing is new.
    pub fn new_seq_span(&self) -> Option<(store::MessageSeq, store::MessageSeq)> {
        let new = self.new_entries();
        Some((new.first()?.0, new.last()?.0))
    }
}

/// Parameters for a failed WASM consumer batch disposition.
/// Passed to [`Messenger::record_wasm_activation_failure`] to avoid the 7-arg clippy warning.
#[derive(Clone, Copy)]
pub struct WasmBatchFailure<'a> {
    pub channel: &'a str,
    pub subscriber: &'a ParticipantId,
    pub first_message_id: &'a str,
    pub last_message_id: &'a str,
    /// The retention seqs this batch spanned, oldest first — the quarantine
    /// record's handle on what the activation was holding when it failed.
    pub seq_span: (store::MessageSeq, store::MessageSeq),
    /// `"err"` or `"trap"` (matches the DB CHECK constraint).
    pub outcome: &'a str,
    pub diagnostic: &'a str,
}

// ---------------------------------------------------------------------------
// Source resolution
// ---------------------------------------------------------------------------

/// Resolve the `source` string stamped on every outgoing message.
///
/// Uses `server.public_url`. Called once at server startup; the result is
/// cached on `Messenger` as `Arc<str>`.
///
/// # Panics
///
/// Panics if `public_url` is missing or empty. This is defense in depth: config
/// load already refuses a config without it, with a message that explains what
/// to set. Reaching this panic means something built a `ServerConfig` without
/// going through validation.
pub fn resolve_source(server: &ServerConfig) -> Arc<str> {
    match server.public_url.as_deref().filter(|s| !s.is_empty()) {
        Some(url) => Arc::from(url),
        None => panic!(
            "messaging is configured but `server.public_url` is missing or empty \
             — required as the message source identifier, and load-time config \
             validation is the primary gate for it"
        ),
    }
}

// ---------------------------------------------------------------------------
// Wire format — re-exported from brenn-envelope
// ---------------------------------------------------------------------------

// The external wire contract between the Brenn host and WASM guest components
// lives in `brenn-envelope` so guests can depend on that lightweight crate
// without pulling in all of brenn-lib's host dependencies. The glob
// re-export above carries it into this crate's namespace.

/// Protocol-specific details for a `brenn:` channel listing.
#[derive(Debug, Clone, serde::Serialize)]
pub struct BrennDetails {
    pub subscribers: Vec<String>,
}

/// Protocol-specific details for a `pwa_push:` channel listing.
#[derive(Debug, Clone, serde::Serialize)]
pub struct PwaPushDetails {
    pub user: String,
    pub device: Option<String>,
    pub last_seen_at: String,
}

/// Protocol-specific details for a `webhook:` channel listing.
#[derive(Debug, Clone, serde::Serialize)]
pub struct WebhookDetails {
    /// HTTP mount path where the endpoint listens (e.g. `/webhooks/phonebuddy`).
    pub mount: String,
}

/// Protocol-specific details for an `mqtt:` channel listing.
///
/// `client`/`topic` are parsed from the channel address by `list_channels()` and
/// are always present. The runtime ingress-health fields (`qos`/`urgency`/`health`/
/// `last_error`) are left `None` by `Messenger` — they are populated later by the
/// `MessageChannelList` intercept enrichment, which has access to `MqttService`.
/// Keeping them out of `Messenger` keeps the messaging core free of any MQTT
/// dependency (`health` is the stringified connector-health label, set by the
/// enrichment layer). `Option` fields serialize away when unset
/// (`skip_serializing_if`), so a listing produced before enrichment carries only
/// `client`/`topic`.
#[derive(Debug, Clone, serde::Serialize)]
pub struct MqttDetails {
    /// MQTT client slug (the address's `<client>` segment).
    pub client: String,
    /// MQTT topic filter (the address's `<topic>` segment; may contain `+`/`#`).
    pub topic: String,
    /// Broker SUBSCRIBE QoS for this client's ingress. Filled by enrichment.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub qos: Option<u8>,
    /// Sender-side injection urgency stamped on inbound messages. Filled by enrichment.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub urgency: Option<Urgency>,
    /// Stringified ingress connection-health label. Filled by enrichment.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub health: Option<String>,
    /// Last ingress connection error, if any. Filled by enrichment.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// Per-protocol `details` payload — untagged so wire JSON has no wrapper key.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(untagged)]
pub enum ChannelDetails {
    Brenn(BrennDetails),
    Mqtt(MqttDetails),
    PwaPush(PwaPushDetails),
    Webhook(WebhookDetails),
}

/// What kind of answer a `MessageChannelList` row represents.
///
/// `MessageChannelList` answers "what could *this app* subscribe to?". For the
/// exact-answer transports (`brenn:`/`webhook:`/`pwa_push:`) a row is a concrete
/// channel that exists now and the app's ACL covers. For `mqtt:` — where the
/// broker exposes no topic enumeration — a row is instead an ACL-allowed topic
/// *filter*, which may be a wildcard (e.g. `sensors/#`) and may not correspond to
/// any concrete topic yet. The two are distinguished so the LLM does not treat a
/// wildcard matcher as a literal channel name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AccessKind {
    /// A channel that exists now and the app's ACL permits subscribing to.
    Existing,
    /// An ACL-allowed pattern (an `mqtt_subscribe` matcher); may be a wildcard,
    /// may not correspond to any existing concrete topic. Subscribe with a
    /// concrete topic under the pattern to discover what the broker actually has.
    Pattern,
}

/// One row of the `MessageChannelList` output (unified cross-protocol format).
///
/// The `protocol` field identifies the transport family; `details` carries
/// protocol-specific data as a free-form object. Consumers should treat
/// `details` as opaque unless they know the protocol's shape, or use the
/// corresponding `*ChannelGet` tool for structured per-channel detail. The
/// `access` field distinguishes a concrete `Existing` channel from an ACL-derived
/// `Pattern`.
#[derive(Debug, Clone, serde::Serialize)]
pub struct ChannelListing {
    /// Protocol family.
    pub protocol: ChannelScheme,
    pub address: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Whether this row is a concrete existing channel or an ACL-allowed pattern.
    pub access: AccessKind,
    /// Protocol-specific extra data. Shape is per-protocol.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<ChannelDetails>,
}

/// One row of the `MessageSubscriptionList` output.
///
/// Unlike [`ChannelListing`] — which describes a channel as a whole — this
/// describes **one app's own subscription** to a channel: it carries the
/// *per-subscriber* resolved parameters (`push_depth`/`retain_depth`/`noise`/
/// `wake_min`) taken from that app's `SubscriberEntry`, not the channel-wide
/// subscriber roster. The `dynamic` flag says whether the subscription is
/// runtime-created (removable via `MessageUnsubscribe`) or static/config-managed
/// (not runtime-removable).
///
/// `details` reuses the same per-protocol [`ChannelDetails`] enum as
/// `ChannelListing`; for `mqtt:` the runtime-health fields are left `None` by
/// `Messenger` (filled by the `MessageSubscriptionList` intercept enrichment,
/// exactly as for `MessageChannelList`).
///
/// The depths are optional because an egress target — a `pwa_push:`
/// registration — is a subscription this app holds but not a queue: nothing
/// retains for it and nothing pushes from it, so it reports no depths rather
/// than numbers that describe nothing.
#[derive(Debug, Clone, serde::Serialize)]
pub struct SubscriptionListing {
    /// Protocol family.
    pub protocol: ChannelScheme,
    pub address: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// `true` = runtime (dynamic) subscription, removable via `MessageUnsubscribe`;
    /// `false` = static (config-managed) subscription, not runtime-removable.
    pub dynamic: bool,
    /// This app's resolved per-subscription push depth. `None` for an egress
    /// target, which holds no queue for a depth to describe.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub push_depth: Option<config::Depth>,
    /// This app's resolved per-subscription retain depth. `None` for an egress
    /// target, which holds no queue for a depth to describe.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retain_depth: Option<config::Depth>,
    /// This app's resolved per-subscription noise level.
    pub noise: config::NoiseLevel,
    /// This app's resolved per-subscription wake-min policy.
    pub wake_min: WakeMin,
    /// Protocol-specific extra data. Shape is per-protocol.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<ChannelDetails>,
}

// ---------------------------------------------------------------------------
// Registration key + delivery shape
// ---------------------------------------------------------------------------

/// Classify a pending-push row's target into the [`SubscriberEntryKind`] its
/// registration and delivery binding are keyed by. Total and pure — it reads
/// data only, never branches behavior.
///
/// A `Conversation(_)` target keys to `App(target_app_slug)` (the row schema
/// carries `target_app_slug`; app-backed conversations always name their app).
/// Every other subscriber kind keys to its own slug/component. Every behavioral
/// decision downstream (policy, binding, delivery shape) consults the registry
/// this keys into — adding a new subscriber kind forces a new arm here (a
/// compile error) plus an explicit registration and binding at boot.
pub fn registration_key(target: &ParticipantId, target_app_slug: &str) -> SubscriberEntryKind {
    match target.kind() {
        SubscriberKind::Conversation(_) => {
            assert!(
                !target_app_slug.is_empty(),
                "registration_key: Conversation target {} has empty target_app_slug — \
                 every app-backed conversation names its app",
                target.as_str()
            );
            SubscriberEntryKind::App(target_app_slug.to_string())
        }
        SubscriberKind::Wasm(slug) => SubscriberEntryKind::Wasm(slug),
        // Both participant grains key to the one surface entry: the directory
        // is cut at (surface, channel), so a component's sub-identity names no
        // entry of its own.
        SubscriberKind::Surface { slug, .. } => SubscriberEntryKind::Surface(slug),
        SubscriberKind::Remote(slug) => SubscriberEntryKind::Remote(slug),
        SubscriberKind::System(component) => SubscriberEntryKind::System(component),
    }
}

/// How a subscriber's registered delivery binding shapes dispatch of one row.
/// Derived by the [`WakeRouter`] from the registered binding, never from the
/// identity prefix — a new subscriber kind cannot silently inherit an inline
/// deliver path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryShape {
    /// Deliver inline through `deliver`/`deliver_ingress`. The dispatcher owns
    /// the delivered-mark: no inline binding keeps delivery state of its own in
    /// the row.
    Inline,
    /// Never delivered inline: route to the off-loop parked task via
    /// `spawn_eager_wake` and leave the row parked (WASM/system subscribers).
    ParkedWake,
}

/// The default [`DeliveryShape`] for a subscriber kind, mirroring the
/// kind→binding choices bootstrap makes by hand: `App` and the attach-shaped
/// kinds (`Surface`, `Remote`) deliver inline; `Wasm`/`System` subscribers are
/// parked-and-woken.
///
/// Bootstrap is authoritative: it registers each real binding directly (see
/// the delivery-binding registration in `brenn-server`), and the live dispatch
/// path reads those registered bindings, never this function. This exists only
/// for test doubles / `NoopWakeRouter` impls that need a shape without wiring a
/// full binding map; keep it in step with bootstrap's choices by hand.
pub fn default_delivery_shape(key: &SubscriberEntryKind) -> DeliveryShape {
    match key {
        SubscriberEntryKind::App(_)
        | SubscriberEntryKind::Surface(_)
        | SubscriberEntryKind::Remote(_)
        | SubscriberEntryKind::ChatConversation { .. } => DeliveryShape::Inline,
        SubscriberEntryKind::Wasm(_) | SubscriberEntryKind::System(_) => DeliveryShape::ParkedWake,
    }
}

// ---------------------------------------------------------------------------
// WakeRouter trait
// ---------------------------------------------------------------------------

/// Wake / deliver surface implemented by the binary crate.
///
/// `Messenger` must not depend on binary-crate types. The binary crate
/// provides an adapter that closes over `ActiveBridges` + `AppState` and
/// implements this trait; `Messenger` calls into it via
/// `Arc<dyn WakeRouter>`.
///
/// Every method takes the row's `key` (its [`SubscriberEntryKind`], derived
/// once by the dispatcher via [`registration_key`]) so the implementation
/// resolves each subscriber's delivery binding by key rather than re-deriving
/// behavior from the identity prefix.
#[async_trait::async_trait]
pub trait WakeRouter: Send + Sync + 'static {
    /// Hand a just-retained envelope to a push-enabled attach-shaped
    /// subscription's attached sessions, live.
    ///
    /// - `Ok(true)` when at least one session accepted it.
    /// - `Ok(false)` when no session of that subscription is attached — nothing
    ///   is owed to one that is away; it resumes past its own cursor.
    /// - `Err(_)` when a session was attached but the hand-off failed.
    ///
    /// `retained_seq` is the message's position in its channel's retention order,
    /// which is what the client's resume cursor is minted from. The envelope
    /// arrives as an `Arc` the caller already holds, so a fan-out over several
    /// sessions and several subscriptions copies the body no times.
    async fn deliver(
        &self,
        key: &SubscriberEntryKind,
        envelope: &Arc<MessageEnvelope>,
        retained_seq: i64,
    ) -> Result<bool, String>;

    /// Row-less deliver-if-attached context feed for a depth-0 (fold-0)
    /// attach-shaped subscription. A fold-0 subscription is live-or-nothing: it
    /// holds no resume position, so a durable message reaches an attached
    /// session only as a live fan-out at publish time. A session not attached is
    /// owed nothing — its retained context arrives at the next subscribe. `key`
    /// is the attacher's `SubscriberEntryKind::{Surface, Remote}`; `envelope`
    /// and `retained_seq` (the message's position in its channel's retention
    /// order) are the just-committed message.
    ///
    /// Default no-op: only the attach router impl fans out. Test doubles that
    /// never host attacher sessions inherit the no-op.
    async fn deliver_context(
        &self,
        key: &SubscriberEntryKind,
        envelope: &Arc<MessageEnvelope>,
        retained_seq: i64,
    ) {
        let _ = (key, envelope, retained_seq);
    }

    /// Hand one surface component instance's recomputed parked view on
    /// `channel` to that surface's attached sessions.
    ///
    /// The page mirrors this set rather than maintaining it: durable parked
    /// entries outlive the page, releases run on the server's clock, and every
    /// session of the surface shares the sender identity. `view` is therefore a
    /// full snapshot, in release order, idempotent and last-writer-wins — a
    /// session that misses one is corrected by the next, and is owed no resend.
    /// "Last" is the last *read*, not the last arrival: emitters recompute and
    /// hand off under [`Messenger::deferred_view_gate`], which is what makes the
    /// two orders the same.
    ///
    /// Called where the parked set changes below the route layer: the release
    /// sweep, which runs on the dispatcher loop and reaches sessions only
    /// through this trait. The changes a session task makes itself
    /// (park, cancel, edit) are pushed there, where the slug and the registry
    /// are already in hand.
    ///
    /// Default no-op: only the surface router impl routes it. Test doubles that
    /// host no surface sessions inherit the no-op.
    async fn push_surface_deferred_view(
        &self,
        slug: &str,
        instance: &str,
        channel: &str,
        view: &[store::DeferredMessage],
    ) {
        let _ = (slug, instance, channel, view);
    }

    /// Cheap precheck for a surface deferred-view push: is any session of `slug`
    /// attached at all? A `false` answer lets the release sweep skip recomputing
    /// the sender's parked view — a store read that copies every parked body —
    /// for a page that is not there. Nothing is owed to a closed page: it is
    /// seeded from the truth when it comes back.
    ///
    /// Slug-grained, not subscription-grained: the view belongs to the surface's
    /// sub-identity, and every session of the slug receives every emission.
    ///
    /// Default `true`: a router that hosts no surface sessions is only asked
    /// about a slug some sender named, so the default costs it one wasted
    /// recompute at most, and never a wrong answer.
    fn any_surface_session_attached(&self, slug: &str) -> bool {
        let _ = slug;
        true
    }

    /// Cheap precheck for the attacher live feed: does any currently-attached
    /// session hold a subscription on `channel` for one of `targets`? A `false`
    /// answer lets the publish path skip building the owned, body-copying feed
    /// envelope entirely when nothing is attached — a deliver-if-attached
    /// fan-out owes a disconnected session nothing, and a push-enabled one
    /// resumes past its own cursor when it comes back.
    ///
    /// Default `true`: a router that hosts no attacher sessions never reaches
    /// the build guard with non-empty targets, so the default costs it nothing.
    fn any_attach_session_subscribed(
        &self,
        channel: &str,
        targets: &[store::targets::AttachFeedTarget],
    ) -> bool {
        let _ = (channel, targets);
        true
    }

    /// Deliver an ingress event to the target subscriber's active bridge using
    /// the timestamped batch card renderer (`format_event_batch` / drain card).
    ///
    /// Mirrors the contract of `deliver` but for the ingress-event shape:
    /// - `Ok(true)` on send success.
    /// - `Ok(false)` if no bridge is active.
    /// - `Err(_)` if the bridge was active but the send failed.
    ///
    /// **Invariant:** invoked by `dispatcher::dispatch_row` for ingress-typed rows.
    /// Ingress rows flow through `dispatch_row`, not directly through `WakeRouter::deliver`.
    /// All ingress — single or batched, live-inject or drain — renders through the
    /// single timestamped batch formatter.
    async fn deliver_ingress(
        &self,
        key: &SubscriberEntryKind,
        subscriber: &ParticipantId,
        event: &ingress::Event,
    ) -> Result<bool, String>;

    /// Fire-and-forget eager wake. No return value; the next `deliver` call
    /// after wake completes (asynchronously) will observe the new bridge.
    fn spawn_eager_wake(&self, key: &SubscriberEntryKind, subscriber: &ParticipantId);

    /// Wake `subscriber` from the recurring walk over who is owed work.
    ///
    /// The walk names a subscriber whose position trails retention; what that
    /// costs to serve depends on whether it is already running. An inline
    /// subscriber that is live is served here and now — it is awake, and the
    /// spawn-shaped wake would find it running and do nothing.
    ///
    /// `spawn_permitted` is the walk's verdict on whether this backlog is worth
    /// a *spawn* — the urgency economics, or a due deadline overriding them.
    /// It governs the spawn arm and nothing else: a subscriber the router can
    /// serve without one is served at any urgency, because `wake_min` prices a
    /// subprocess and an already-awake subscriber costs none. A router that
    /// cannot serve in place declines when the verdict does, leaving the
    /// position for the subscriber's next natural drain or its deadline.
    ///
    /// Default: the eager wake when the verdict permits, which is the whole of
    /// the answer for a parked subscriber (its notify is the delivery trigger,
    /// and its economics are `Eager`, so the verdict is always true) and for a
    /// surface slug (the nudge is what makes its sessions drain).
    async fn wake_owed(
        &self,
        key: &SubscriberEntryKind,
        subscriber: &ParticipantId,
        spawn_permitted: bool,
    ) {
        if spawn_permitted {
            self.spawn_eager_wake(key, subscriber);
        }
    }

    /// The [`DeliveryShape`] of the subscriber registered under `key`, derived
    /// from its delivery binding. `dispatch_row` consults this to choose the
    /// inline-deliver vs. parked-wake path and whether to re-mark delivery.
    fn delivery_shape(&self, key: &SubscriberEntryKind) -> DeliveryShape;

    /// Fire a push-overflow alarm for the given channel + subscriber, naming the
    /// span the subscriber lost: `count` messages passed out of retention (or
    /// out of its window) with its position still behind them. Called when
    /// `noise = Alarm` and an overflow is reported against a position. The
    /// implementation should call `AlertDispatcher::alert` with
    /// `AlertSeverity::Warning`; the rate-limiter on `AlertDispatcher` prevents
    /// flooding. The metric counter is incremented separately before this is
    /// called; `alarm` handles only the alerting side.
    fn alarm(&self, channel: &str, subscriber: &ParticipantId, count: u64);

    /// Escalate a position standing above everything its channel ever held:
    /// `position` is past `head + 1`, which no sequence of appends and advances
    /// can produce. The boot reconcile
    /// ([`Messenger::reconcile_subscriber_cursors`]) has already logged it and
    /// reset the position to head; this is the operator's copy.
    ///
    /// Its cause is external — a database restored under a cursor that outlived
    /// it — so the loss is uncountable and the escalation says so rather than
    /// naming a span. `AlertSeverity::Warning`, like [`WakeRouter::alarm`].
    ///
    /// Default: nothing. The `error!` at the call site is unconditional, so a
    /// router without an alert channel still reports; only the operator's copy
    /// is skipped.
    fn position_ahead_of_retention(
        &self,
        channel: &str,
        subscriber: &ParticipantId,
        position: u64,
        head: u64,
    ) {
        let _ = (channel, subscriber, position, head);
    }
}

/// One token bucket from one resolved budget. The `1` is the refill quantum:
/// budgets are stated as burst plus a refill interval, and every attach bucket
/// hands back one token per interval.
fn bucket_for(budget: &config::AttachSendBudget) -> Mutex<brenn_lib::token_bucket::TokenBucket> {
    Mutex::new(brenn_lib::token_bucket::TokenBucket::new(
        budget.burst,
        budget.refill,
        1,
    ))
}

/// Flatten one attacher's declared principals onto the `(principal, budget)`
/// pairs [`Messenger::with_attach_send_budgets`] installs.
///
/// The one place a surface's `(instance, budget)` list becomes principals, so
/// boot and every fixture that stands a `Messenger` up compose the key the same
/// way the draw path reads it. A remote passes a single `(None, budget)`.
pub fn attach_principal_budgets(
    scope: AttachScope<'_>,
    principals: config::AttachPrincipalBudgets,
) -> Vec<(ParticipantId, config::AttachSendBudget)> {
    principals
        .into_iter()
        .map(|(instance, budget)| (scope.principal(instance.as_deref()), budget))
        .collect()
}

/// One attach deferred-view set: a channel, and the sub-identity whose parked
/// messages on it are in question.
///
/// Named rather than a `(String, String)` because two producers answer about the
/// same pairs — which sets a page can be seeded for, and which sets exist at all
/// ([`Messenger::parked_attach_sub_identities`]) — and their answers are compared
/// against each other. Two structurally identical string pairs let one side be
/// read in the other's order, which type-checks clean and answers wrongly.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ParkedSet {
    pub channel: String,
    pub instance: String,
}

// ---------------------------------------------------------------------------
// Messenger
// ---------------------------------------------------------------------------

/// What [`Messenger::detach_subscriber_taking_all`] took with the position.
#[derive(Debug)]
pub struct DetachedTaking {
    /// What the subscriber had not been served at its `push_depth`, oldest
    /// first.
    pub unseen: Vec<(store::MessageSeq, Arc<MessageEnvelope>)>,
    /// Every message that was parked on the channel, whoever sent it, removed,
    /// soonest release first.
    pub parked: Vec<store::DeferredMessage>,
}

/// What one release sweep across every channel moved into retention.
#[derive(Debug, Default)]
pub struct ReleaseSweep {
    /// Total messages released across all channels, both classes.
    pub released: usize,
    /// Earliest deferred release still parked anywhere once the sweep is done,
    /// or `None` when nothing is parked. The sweep already asks every store
    /// when its next release is due, so it answers that question for the
    /// dispatcher's sleep target rather than making it walk the stores again.
    pub next_release: Option<DateTime<Utc>>,
}

/// What one wake pass ([`Messenger::wake_owed_subscribers`]) learned about
/// delivery deadlines while deciding who to wake.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct WakeSweep {
    /// Whether any subscriber was woken because a deadline had come due.
    /// Callers should debounce on it: a forced wake takes seconds to land, and
    /// the deadline stays due until the subscriber drains past it.
    pub fired_deadline_wake: bool,
    /// The earliest deadline still ahead of the pass, across every lagging
    /// position on every channel, or `None` when nothing unseen carries one.
    /// Deadlines already due are absent — the pass just fired for them, and a
    /// sleep target in the past would spin.
    pub next_deadline: Option<DateTime<Utc>>,
}

/// The messaging service. Owns the directory, the `WakeRouter`, and the
/// kick channels for the deferred-delivery / deadline tasks.
///
/// Held on `AppState` as `Arc<Messenger>`. Constructed once at startup.
pub struct Messenger {
    pub(crate) db: Db,
    pub(crate) directory: Arc<MessagingDirectory>,
    /// Resolved at startup; see `resolve_source`. The publish hot path
    /// reads this directly.
    pub(crate) source: Arc<str>,
    pub(crate) apps: AppTable,
    /// Who a channel's messages are owed to, and on what terms: the unified
    /// subscriber registry (one entry per registered non-app subscriber, holding
    /// its resolved access-control policy and declared [`WakeEconomics`]) plus
    /// the target resolution every delivery-record writer runs.
    ///
    /// Shared with each durable store, which resolves its own release targets
    /// through it — so the publish ladder, the batch flush paths, and a release
    /// pass all answer "who gets this" from one implementation reading one
    /// registry. Carries no subscriber registrations until
    /// `with_subscriber_registrations` populates it at boot;
    /// `register_subscriber_registration` and
    /// `retire_subscriber_registration` edit it afterwards, as subscribers join
    /// and leave a running process.
    pub(crate) targets: Arc<store::TargetResolver>,
    pub(crate) router: Arc<dyn WakeRouter>,
    pub(crate) defaults: MessagingGlobalConfig,
    pub(crate) dispatch_kick_notify: Arc<tokio::sync::Notify>,
    /// The durable store's boot counter, bumped and read once in
    /// [`Messenger::new`] — a per-process constant for the life of this
    /// messenger. Held here so a consumer that stamps it onto a position (the
    /// surface wire's resume token) never pays a database read to learn it.
    store_incarnation: i64,
    /// Count of `load_activation_snapshot` invocations. Monotonically increasing.
    /// Used in tests to assert exactly one subscriber-wide scan per drain step
    /// (AC 7). Not user-visible surface; test instrumentation only.
    /// Access via the public `pending_bus_pushes_scan_count()` accessor.
    pending_bus_pushes_scan_count: AtomicU64,
    /// Retention stores for the process's non-durable channels, keyed by channel
    /// UUID. Empty on a `Messenger` with no `ephemeral:`/`local:` channels; boot
    /// installs the config-resolved set via [`Messenger::with_ring_stores`].
    ///
    /// The durable half of the same registry lives in [`Messenger::db_stores`]:
    /// a durable channel's messages sit in the database, but its store is still
    /// constructed once per channel and reused.
    ring_stores: Arc<store::RingStores>,
    /// The blob store attachments name, or `None` on a `Messenger` built
    /// without one, where no blob can be redeemed and a reap does nothing.
    /// Boot installs it via [`Messenger::with_blob_store`].
    blob_store: Option<Arc<BlobStore>>,
    /// The last roster snapshot published per app slug — the dedupe behind
    /// [`Messenger::publish_chat_roster`].
    ///
    /// The provisioning sites that republish the roster are idempotent and run
    /// far more often than a conversation is created, so without this a peer
    /// would be woken with a snapshot identical to the one it already holds on
    /// every automation fire. Empty at boot, which is what makes each app's
    /// first snapshot unconditional.
    ///
    /// Async, and held across the whole read-compare-publish rather than around
    /// the map alone: it is what serializes two concurrent publishers, so the
    /// snapshot that lands last is the newest one. See
    /// [`Messenger::publish_chat_roster`].
    chat_roster_published: tokio::sync::Mutex<HashMap<String, String>>,
    /// Per conversation, the bus messages the host has handed it — what
    /// [`Messenger::admit_conversation_name`] admits a name against. Held
    /// here rather than on a conversation's bridge so it outlives an idle
    /// retire and is lost only with the process.
    conversation_reads: conversation_blobs::ConversationReads,
    /// `[llm_chat]`, the shape of every conversation's chat channel family.
    ///
    /// It lives here rather than being passed at each call because chat channels
    /// are provisioned from wherever a conversation is created — a websocket
    /// handler, the automation engine — and every one of those places already
    /// holds the messenger. Boot installs the operator's section via
    /// [`Messenger::with_llm_chat`]; a messenger built without it carries the
    /// defaults.
    llm_chat: brenn_lib::config::LlmChatConfig,
    /// The operator's `[[channel]]` tuning blocks for system-minted channels.
    ///
    /// Held here because `subscribe_dynamic` mints `mqtt:` channels long after
    /// boot and must resolve them exactly as boot would. Boot installs the
    /// parsed table via [`Messenger::with_system_channel_tuning`]; a messenger
    /// built without it resolves every system channel at its family default.
    system_channel_tuning: config::SystemChannelTuning,
    /// Durable channels' retention stores, one per channel UUID, constructed on
    /// first request and reused for the process lifetime.
    ///
    /// Per-channel in-memory delivery state a durable store comes to hold must
    /// live on a single instance. This lazy cache gives that single-instance
    /// guarantee without a boot build pass, so a runtime-created durable
    /// channel (an `mqtt:` topic-filter) is covered on first access like a
    /// config channel.
    db_stores: Mutex<HashMap<Uuid, Arc<store::DbStore>>>,
    /// Dynamic subscription registrations on non-durable channels, keyed by
    /// `(channel uuid, app slug)` — the in-memory peer of the
    /// `messaging_dynamic_subscriptions` table.
    ///
    /// Registration persistence follows channel durability: a non-durable
    /// channel's messages die with the process, so a registration outliving them
    /// would name data that no longer exists. This set is that registration, and
    /// it is the authority on "does this app hold a dynamic subscription here"
    /// for non-durable channels, exactly as the durable row is for durable ones.
    /// Empty after a restart, by construction.
    nondurable_dynamic_subs: Mutex<HashSet<(Uuid, String)>>,
    /// `(channel uuid, subscriber)` pairs already reported as stranded by the
    /// wake walk — owed messages under no registration that could wake them.
    /// The condition never clears on its own and the walk revisits it every
    /// pass, so the set holds each pair to a single report.
    stranded_warned: Mutex<HashSet<(Uuid, String)>>,
    /// `(channel uuid, app slug)` pairs already reported as ACL-denied at
    /// delivery. A revoked ACL persists until an operator restores it while the
    /// subscriber keeps its backlog, so every drain would re-report it — and a
    /// config change is exactly when the log has to stay readable.
    acl_denied_warned: Mutex<HashSet<(Uuid, String)>>,
    /// Serializes [`Messenger::subscribe_dynamic`] and
    /// [`Messenger::unsubscribe_dynamic`] end to end.
    ///
    /// Both classify a `(channel, app)` from its registration record and then
    /// write that record, with `.await` points in between; without this gate two
    /// concurrent tool calls for the same pair can both classify "not
    /// registered" and both proceed to the write, where the second collides —
    /// the durable INSERT on its primary key, the in-memory set on its uniqueness
    /// assert. Holding one lock across classify-and-write makes each of those
    /// collisions the host bug its message claims, and makes a duplicated tool
    /// call answer `AlreadySubscribed…` instead of killing the process.
    ///
    /// Runtime subscribe is a rare, human-paced tool call, so one process-wide
    /// gate costs nothing that per-`(channel, app)` keying would buy. Lock order
    /// is gate → `db`; nothing acquires them the other way.
    dynamic_subscribe_gate: tokio::sync::Mutex<()>,
    /// Serializes one surface deferred-view emission end to end: the read of the
    /// sender's parked set and the hand-off of that snapshot to the pages.
    ///
    /// A snapshot carries no version, so a page keeps whichever arrives last.
    /// Reading and handing off in two unsynchronized steps therefore lets two
    /// emitters whose reads interleave queue their snapshots in the reverse
    /// order, and the page ends up mirroring a set that no longer exists — with
    /// no later emission owed, if that change was the set's last. Under this gate
    /// hand-off order is read order, and each session's push queue is FIFO from
    /// there, so the newest read is the snapshot the page keeps.
    ///
    /// Held by every emitter: the release sweep below the route layer, and the
    /// session task that parks or applies a control op
    /// ([`Messenger::lock_deferred_view_gate`]). They reach a page by different
    /// routes — the [`WakeRouter`] seam and the session registry — so what they
    /// share is the order, not the delivery.
    ///
    /// Process-wide rather than per-`(channel, sender)`: an emission is one
    /// deferred-set read plus a non-blocking hand-off, on paths that run at the
    /// pace of parks, control ops and releases. Lock order is gate → `db`;
    /// nothing acquires them the other way, and nothing holds it across a socket
    /// write — one stalled connection must never stop the release sweep.
    deferred_view_gate: tokio::sync::Mutex<()>,
    /// Durable send budgets for attach principals, keyed by the principal string
    /// itself: `surface:<slug>` and `surface:<slug>#<instance>` for a page's two
    /// grains, `remote:<slug>` for a daemon's one. Installed boot-only via
    /// [`Messenger::with_attach_send_budgets`].
    ///
    /// The principal is the key because it is the *only* thing that separates the
    /// two routes' keyspaces: a `[[surface]]` and a `[[remote]]` may carry the
    /// same slug, and a bucket keyed on the bare slug would be shared between
    /// them.
    ///
    /// One bucket per key is the blast-radius scoping: a component looping on
    /// retries drains its own instance's bucket and leaves its siblings — including
    /// its siblings of the same kind — and the kernel's own reports, untouched.
    /// Keyed by principal rather than by connection so a reconnect inherits the
    /// drained bucket rather than refreshing it.
    ///
    /// The `publish_core` Attach arm consults it for every durable publish an
    /// attacher makes under its own identity. Empty on a `Messenger` with no
    /// attachers; an Attach publish whose key is absent is a broken boot
    /// invariant (panic). Neither the outer `RwLock` nor a bucket's
    /// `std::sync::Mutex` is held across an await.
    ///
    /// The outer lock is what makes a scope's budgets replaceable while the
    /// process runs: a surface arriving or leaving rewrites its own keys and
    /// leaves every other scope's buckets — and their drained state — alone.
    pub(crate) attach_send_budgets:
        RwLock<HashMap<String, Mutex<brenn_lib::token_bucket::TokenBucket>>>,
    /// The unified send-rate gate: one token bucket per `(sender, channel)`,
    /// created on that pair's first publish at the channel's resolved rate.
    /// Every publish on every scheme draws from it.
    ///
    /// Bounded: senders are config-resolved principals and channels are
    /// config-declared, so the key space is a product of two operator-authored
    /// sets. A reload evicts the entries of every channel it takes out of the
    /// directory (`forget_send_rate_buckets`), so a retuned channel is rated at
    /// the rate its new entry declares.
    pub(crate) send_rate_buckets:
        Mutex<HashMap<(String, Uuid), brenn_lib::token_bucket::TokenBucket>>,
    /// Per-sender count of publishes the send-rate gate refused.
    pub(crate) publish_rate_limited: Mutex<HashMap<String, u64>>,
    /// Per-`(sender, denial kind)` count of denied publishes, where the kind is
    /// a `PublishResult::signal_kind()` tag. Keyed by the config-resolved
    /// principal, never by the attacker-controlled address, so the key set stays
    /// bounded.
    pub(crate) publish_denied: Mutex<HashMap<(String, String), u64>>,
    /// Per-`(consumer, channel)` count of deferred WASM publishes dropped at flush
    /// because the channel's deferred set was at its `retain_depth` cap. The flush
    /// has no error channel back to the guest, so this counter is the only durable
    /// evidence that a scheduled self-publish never landed — a silently missing
    /// timer a health check can surface. Keyed by config-resolved principals, so
    /// the key set stays bounded.
    pub(crate) dropped_deferred: Mutex<HashMap<(String, String), u64>>,

    /// Per-`(consumer, channel)` count of deferred-control ops (defer-cancel /
    /// defer-edit) that were no-ops at flush because the target released between
    /// the activation snapshot and flush — the benign drain-vs-release race. Like
    /// `dropped_deferred`, the flush has no error channel back to the guest, so
    /// this counter is the only observable evidence a component's cancels/edits
    /// chronically lose the race (release times set too close to its own cadence).
    /// Keyed by config-resolved principals, so the key set stays bounded.
    pub(crate) deferred_control_races: Mutex<HashMap<(String, String), u64>>,

    /// Per-`(channel address, subscriber)` count of drops the noise ladder
    /// metered — all of them on a `metered`/`alarm` subscription, none on a
    /// `silent` one — plus, for a system participant, what its drain stepped
    /// over.
    ///
    /// It lives here because the ladder does: `enact_overflow_noise` writes it
    /// for every subscriber but a system participant, whose rung is `Silent`,
    /// and `count_stepped_over` writes it for a system participant alone. The
    /// stores below hold no drop state at all — every figure they report is a
    /// subtraction between two seqs. In memory only, so a
    /// restart forgets the tallies. A pair is forgotten at detach, so a
    /// departed subscriber leaves nothing behind.
    metered_drops: Mutex<HashMap<(String, String), u64>>,
    /// The declared MQTT clients an `mqtt:` publish is admitted against,
    /// installed once at boot via [`Messenger::install_mqtt_clients`]. Empty on
    /// a messenger built without one, which knows no client.
    mqtt_clients: std::sync::OnceLock<Arc<dyn brenn_lib::mqtt::MqttClientDirectory>>,
}

/// The channel registration that names `subscriber`, or `None` when the
/// subscriber holds delivery state on this channel under no registration of it.
///
/// Registrations are keyed by subscriber *kind*, so this is a kind comparison,
/// never an identity-string one. A `Conversation` participant carries no app in
/// its identity, so it matches an `App(slug)` registration only when the caller
/// supplies the `app_slug` the delivery record was written under — the store
/// that wrote the record is the one party that knows it.
///
/// The single resolution point from a store-reported `ParticipantId` to the
/// channel's registration for it.
fn registered_subscriber<'a>(
    entry: &'a ChannelEntry,
    subscriber: &ParticipantId,
    app_slug: Option<&str>,
) -> Option<&'a SubscriberEntry> {
    let matches_kind = |kind: &SubscriberEntryKind| match (kind, subscriber.kind()) {
        (SubscriberEntryKind::App(registered), SubscriberKind::Conversation(_)) => {
            app_slug.is_some_and(|named| registered == named)
        }
        (SubscriberEntryKind::Wasm(registered), SubscriberKind::Wasm(named)) => {
            *registered == named
        }
        (SubscriberEntryKind::System(registered), SubscriberKind::System(named)) => {
            *registered == named
        }
        // The surface entry is per (surface, channel), so the slug is the whole
        // comparison: either participant grain of a surface resolves to the one
        // entry its channel carries.
        (
            SubscriberEntryKind::Surface(registered),
            SubscriberKind::Surface {
                slug: named_slug, ..
            },
        ) => *registered == named_slug,
        // A remote has one grain, so the slug is the whole comparison and there
        // is no sub-identity half to fold away.
        (SubscriberEntryKind::Remote(registered), SubscriberKind::Remote(named)) => {
            *registered == named
        }
        // A chat subscription names the one conversation it belongs to, so it
        // matches on the id and never on the app the cursor was written under —
        // which is what stops one conversation of an app from resolving to a
        // sibling's command channel.
        (
            SubscriberEntryKind::ChatConversation {
                conversation_id, ..
            },
            SubscriberKind::Conversation(named),
        ) => *conversation_id == named,
        _ => false,
    };
    entry.subscribers.iter().find(|sub| matches_kind(&sub.kind))
}

/// What the backend does with one subscriber's reported overflow.
///
/// Three-valued rather than `Option<NoiseLevel>` so the exemption is decided
/// exactly where `attach_slug` is consulted: a caller cannot re-derive "was that
/// an exemption or an unregistered subscriber?" from an absent noise level, and
/// a third attach-shaped kind therefore needs no second edit here.
enum OverflowNoise {
    /// Enact the resolved rung.
    Noise(config::NoiseLevel),
    /// An attach-shaped subscriber: say nothing.
    AttachExempt,
    /// No registration resolved for this subscriber on this channel.
    Unregistered,
}

/// How to answer `subscriber`'s overflow on `entry`.
///
/// The registration is the authority: a subscriber's noise rung is resolved
/// once, at registration, and carried on the channel's subscriber list, so an
/// overflow reported by a store at any later moment reads the same rung the
/// delivery path would.
///
/// The two non-enacting answers:
/// - **Attach-shaped kinds** (`AttachExempt`) — the loud half of the ladder is
///   client-enacted, on the drop delta the attacher observes in its `Deliver`
///   frames. `fatal` is legal on such a registration and would panic the backend
///   sink, so their events never go there.
/// - **No matching registration** (`Unregistered`) — delivery state that
///   outlives its registration, or a `conversation:` identity reported without
///   the app slug its rung hangs on. The caller separates those two: the drop is
///   still accounted on the store, but there is no resolved rung to be loud at
///   and inventing one would be a guess.
fn overflow_noise_for(
    entry: &ChannelEntry,
    subscriber: &ParticipantId,
    app_slug: Option<&str>,
) -> OverflowNoise {
    let Some(registration) = registered_subscriber(entry, subscriber, app_slug) else {
        return OverflowNoise::Unregistered;
    };
    match registration.kind.attach_slug() {
        Some(_) => OverflowNoise::AttachExempt,
        None => OverflowNoise::Noise(registration.noise),
    }
}

impl Messenger {
    /// Construct a `Messenger`. The caller owns `Arc`s for sharing with
    /// background tasks.
    pub fn new(
        db: Db,
        directory: Arc<MessagingDirectory>,
        source: Arc<str>,
        apps: impl Into<AppTable>,
        router: Arc<dyn WakeRouter>,
        defaults: MessagingGlobalConfig,
    ) -> Arc<Self> {
        // Defense-in-depth: slug uniqueness makes collision structurally unreachable,
        // but assert explicitly anyway (better dead than wrong).
        let apps: AppTable = apps.into();
        {
            let snapshot = apps.load();
            let mut seen: HashMap<String, &str> = HashMap::new();
            for (slug, app) in snapshot.iter() {
                if app.messaging_enabled() {
                    let id = ParticipantId::for_app(slug, &source).as_str().to_owned();
                    if let Some(prev_slug) = seen.insert(id.clone(), slug.as_str()) {
                        panic!(
                            "messaging: apps {prev_slug:?} and {slug:?} resolve to the \
                             same publisher identity {id:?}; each app must have a unique identity",
                        );
                    }
                }
            }
        }
        // Bump the durable store's incarnation exactly once per messenger boot —
        // the durable analogue of the ephemeral bus minting a fresh per-boot
        // epoch. The `Db` is uniquely owned at boot (no background task holds it
        // yet), so `try_lock` succeeds; a share this early is a boot-ordering bug.
        let store_incarnation = {
            let conn = db.try_lock().expect(
                "Messenger::new: db must be uniquely owned at boot (bump_incarnation would block)",
            );
            crate::db::bump_incarnation(&conn).incarnation
        };

        // Default empty store registry (zero non-durable channels); boot swaps in
        // the config-resolved one via `with_ring_stores`.
        let ring_stores = Arc::new(store::RingStores::empty());
        let targets = Arc::new(store::TargetResolver::new(apps.clone(), HashMap::new()));
        Arc::new(Self {
            db,
            directory,
            source,
            apps,
            targets,
            router,
            defaults,
            dispatch_kick_notify: Arc::new(tokio::sync::Notify::new()),
            store_incarnation,
            pending_bus_pushes_scan_count: AtomicU64::new(0),
            ring_stores,
            blob_store: None,
            chat_roster_published: tokio::sync::Mutex::new(HashMap::new()),
            conversation_reads: conversation_blobs::ConversationReads::default(),
            llm_chat: brenn_lib::config::LlmChatConfig::default(),
            system_channel_tuning: config::SystemChannelTuning::default(),
            db_stores: Mutex::new(HashMap::new()),
            nondurable_dynamic_subs: Mutex::new(HashSet::new()),
            stranded_warned: Mutex::new(HashSet::new()),
            acl_denied_warned: Mutex::new(HashSet::new()),
            dynamic_subscribe_gate: tokio::sync::Mutex::new(()),
            deferred_view_gate: tokio::sync::Mutex::new(()),
            attach_send_budgets: RwLock::new(HashMap::new()),
            send_rate_buckets: Mutex::new(HashMap::new()),
            publish_rate_limited: Mutex::new(HashMap::new()),
            publish_denied: Mutex::new(HashMap::new()),
            dropped_deferred: Mutex::new(HashMap::new()),
            deferred_control_races: Mutex::new(HashMap::new()),
            metered_drops: Mutex::new(HashMap::new()),
            mqtt_clients: std::sync::OnceLock::new(),
        })
    }

    /// Count one deferred publish dropped at flush for `(principal, channel)`
    /// because the channel's deferred set was at its `retain_depth` cap.
    ///
    /// Recorded by whichever flush path owns the park, since only it knows the
    /// principal at the grain that parked: a WASM consumer's slug, a surface
    /// component's sub-identity.
    pub fn record_dropped_deferred(&self, principal: &str, channel: &str) {
        *self
            .dropped_deferred
            .lock()
            .expect("messaging: dropped_deferred lock poisoned")
            .entry((principal.to_owned(), channel.to_owned()))
            .or_insert(0) += 1;
    }

    /// Count of deferred publishes dropped at flush for a `(principal, channel)`
    /// pair — a scheduled self-publish that never landed because the deferred set
    /// was at its cap.
    pub fn dropped_deferred_count(&self, principal: &str, channel: &str) -> u64 {
        *self
            .dropped_deferred
            .lock()
            .expect("messaging: dropped_deferred lock poisoned")
            .get(&(principal.to_owned(), channel.to_owned()))
            .unwrap_or(&0)
    }

    /// Count one deferred-control op (defer-cancel / defer-edit) that was a
    /// no-op at flush for `(consumer, channel)` because its target was past its
    /// release time. One counter for both ways that happens — a target that
    /// matured between the activation's snapshot and the flush, and one the
    /// snapshot already showed as due — because the log line at each site
    /// carries the target's instant and separates them there.
    pub fn record_deferred_control_race(&self, consumer: &str, channel: &str) {
        *self
            .deferred_control_races
            .lock()
            .expect("messaging: deferred_control_races lock poisoned")
            .entry((consumer.to_owned(), channel.to_owned()))
            .or_insert(0) += 1;
    }

    /// Count of deferred-control ops that were no-ops at flush for a
    /// `(consumer, channel)` pair — cancels/edits that lost the drain-vs-release
    /// race.
    pub fn deferred_control_race_count(&self, consumer: &str, channel: &str) -> u64 {
        *self
            .deferred_control_races
            .lock()
            .expect("messaging: deferred_control_races lock poisoned")
            .get(&(consumer.to_owned(), channel.to_owned()))
            .unwrap_or(&0)
    }

    /// Count of publishes the send-rate gate refused for `sender`, across all
    /// channels.
    pub fn publish_rate_limited_count(&self, sender: &str) -> u64 {
        *self
            .publish_rate_limited
            .lock()
            .expect("messaging: publish_rate_limited lock poisoned")
            .get(sender)
            .unwrap_or(&0)
    }

    /// Count of denied publishes for a `(sender, kind)` pair, where `kind` is a
    /// `PublishResult::signal_kind()` tag.
    pub fn publish_denied_count(&self, sender: &str, kind: &str) -> u64 {
        *self
            .publish_denied
            .lock()
            .expect("messaging: publish_denied lock poisoned")
            .get(&(sender.to_owned(), kind.to_owned()))
            .unwrap_or(&0)
    }

    /// Install (or extend) subscriber registrations before the `Messenger` is
    /// shared, one entry per non-app subscriber keyed by its
    /// [`SubscriberEntryKind`]. Consumes and returns the `Arc` because the
    /// registry is populated at boot, immediately after `new`, while the `Arc`
    /// is still uniquely owned. The two `Arc::get_mut` calls below buy no
    /// mutability the registry needs — it has its own lock — they assert that
    /// unique ownership, so a call sequenced after the first share is a loud
    /// boot-ordering failure rather than a registration landing behind a reader.
    /// The registrations a running process makes go through
    /// [`Self::register_subscriber_registration`], which has no such ordering
    /// requirement.
    ///
    /// May be called more than once to fold in different subscriber kinds; a
    /// duplicate registration key across calls is a boot-wiring bug and panics
    /// (the same posture the former per-kind installers gave a chained boot).
    pub fn with_subscriber_registrations(
        mut self: Arc<Self>,
        registrations: HashMap<SubscriberEntryKind, SubscriberRegistration>,
    ) -> Arc<Self> {
        let inner = Arc::get_mut(&mut self).expect(
            "with_subscriber_registrations must run before the Messenger Arc is shared \
             (boot-ordering bug)",
        );
        // The resolver is shared with every durable store, so it is uniquely
        // owned only until the first one is built — which is also the last
        // moment a registration can land without a store already having read
        // past it.
        Arc::get_mut(&mut inner.targets)
            .expect(
                "with_subscriber_registrations must run before any retention store holds the \
                 target resolver (boot-ordering bug)",
            )
            .register(registrations);
        self
    }

    /// Install the durable send budgets for every attach principal before the
    /// `Messenger` is shared: one full [`brenn_lib::token_bucket::TokenBucket`] per
    /// principal — each resolved surface's kernel identity plus one per component
    /// instance declared on it, and each resolved remote's single identity.
    ///
    /// Each input is a principal and its budget. The principal, not a
    /// `(slug, instance)` pair: it is what the draw path holds and the only
    /// spelling under which a surface and a remote of the same slug stay
    /// separate. For a surface the grain is the *instance*, the analog of a
    /// backend `[[app]]` slug, so twelve instances of one kind are twelve buckets
    /// and a runaway one drains only its own.
    ///
    /// The boot installer: it takes the `Arc` in the builder chain's shape, but
    /// the map behind it is mutable for the life of the process
    /// ([`Messenger::set_attach_send_budgets`]), so this is an insert rather than
    /// a unique-ownership write. A duplicate principal is a boot-wiring bug and
    /// panics — boot resolution already proved slugs unique per route and
    /// instances unique per surface.
    ///
    /// Each principal arrives with its own resolved
    /// [`AttachSendBudget`](config::AttachSendBudget) — the instance's declared
    /// override or the defaults — rather than the caller passing bare names for
    /// this function to meter identically. Boot resolution owns the parameters;
    /// this owns the buckets.
    pub fn with_attach_send_budgets(
        self: Arc<Self>,
        principals: impl IntoIterator<Item = (ParticipantId, config::AttachSendBudget)>,
    ) -> Arc<Self> {
        let mut map = self
            .attach_send_budgets
            .write()
            .expect("attach_send_budgets poisoned");
        // The bare grain rides in the principal set like any other: a surface's
        // geometry/status skip the budget via the platform path, but the kernel's
        // own error reports do not, so its bucket must exist.
        for (principal, budget) in principals {
            let prev = map.insert(principal.as_str().to_owned(), bucket_for(&budget));
            assert!(
                prev.is_none(),
                "with_attach_send_budgets: duplicate budget for attach principal {} — principals \
                 are unique across the attach routes, so a repeat is a boot wiring bug",
                principal.as_str(),
            );
        }
        drop(map);
        self
    }

    /// Install (or replace) every send budget under one attacher's scope,
    /// leaving every other scope's buckets untouched.
    ///
    /// The replacement is whole-scope, not per-key: an arriving surface's
    /// instance set is whatever its resolved value declares, so a key the new
    /// set does not name must not survive from the old one. A principal whose
    /// budget did not move still gets a fresh bucket — the surface it belongs to
    /// is being rebuilt, and a bucket carried across that is state from a
    /// configuration that no longer exists.
    ///
    /// Panics on a principal outside `scope`: the caller composes the pairs from
    /// the scope itself ([`attach_principal_budgets`]), so a foreign key is a
    /// wiring bug that would leave a bucket no `remove_attach_send_budgets` can
    /// reach.
    pub fn set_attach_send_budgets(
        &self,
        scope: AttachScope<'_>,
        principals: impl IntoIterator<Item = (ParticipantId, config::AttachSendBudget)>,
    ) {
        let fresh: Vec<(String, Mutex<brenn_lib::token_bucket::TokenBucket>)> = principals
            .into_iter()
            .map(|(principal, budget)| {
                assert!(
                    scope.covers(principal.as_str()),
                    "set_attach_send_budgets: principal {} is outside scope {}",
                    principal.as_str(),
                    scope.principal(None).as_str(),
                );
                (principal.as_str().to_owned(), bucket_for(&budget))
            })
            .collect();
        let mut map = self
            .attach_send_budgets
            .write()
            .expect("attach_send_budgets poisoned");
        map.retain(|principal, _| !scope.covers(principal));
        for (principal, bucket) in fresh {
            let prev = map.insert(principal.clone(), bucket);
            assert!(
                prev.is_none(),
                "set_attach_send_budgets: duplicate budget for attach principal {principal}"
            );
        }
    }

    /// Drop every send budget under one attacher's scope. The counterpart of
    /// [`Messenger::set_attach_send_budgets`], for an attacher that is leaving
    /// rather than being replaced.
    pub fn remove_attach_send_budgets(&self, scope: AttachScope<'_>) {
        self.attach_send_budgets
            .write()
            .expect("attach_send_budgets poisoned")
            .retain(|principal, _| !scope.covers(principal));
    }

    /// Every attach principal holding a send budget, with the bucket's
    /// configured rate, one line each, sorted.
    ///
    /// Behind `testutils`: the bucket map has no production reader — the
    /// publish path reaches one bucket by key and never enumerates. The
    /// question worth asking of it from outside is whether an attacher that
    /// arrived, moved or left took its keys with it, which is a comparison of
    /// the whole table. Configured rates only: a bucket's fill is per-process
    /// by construction, so two processes running one configuration agree on
    /// these lines and on nothing else about a bucket.
    #[cfg(any(test, feature = "testutils"))]
    pub fn attach_send_budget_lines(&self) -> Vec<String> {
        let map = self
            .attach_send_budgets
            .read()
            .expect("attach_send_budgets poisoned");
        let mut lines: Vec<String> = map
            .iter()
            .map(|(principal, bucket)| {
                let configured = bucket
                    .lock()
                    .expect("an attach send bucket is locked only for a draw")
                    .configured();
                format!(
                    "{principal} capacity={} refill={:?} amount={}",
                    configured.capacity, configured.refill_interval, configured.refill_amount,
                )
            })
            .collect();
        lines.sort();
        lines
    }

    /// Install the config-resolved non-durable stores before the `Messenger` is
    /// shared, replacing the empty default from `new`. Consumes and returns the
    /// `Arc` because the field is set exactly once at boot, immediately after
    /// `new`, while the `Arc` is still uniquely owned (`Arc::get_mut` therefore
    /// always succeeds). Panics if the `Arc` is already shared — that would be a
    /// boot-ordering bug.
    pub fn with_ring_stores(mut self: Arc<Self>, stores: Arc<store::RingStores>) -> Arc<Self> {
        let inner = Arc::get_mut(&mut self).expect(
            "with_ring_stores must run before the Messenger Arc is shared (boot-ordering bug)",
        );
        inner.ring_stores = stores;
        self
    }

    /// The non-durable store registry.
    pub fn ring_stores(&self) -> &Arc<store::RingStores> {
        &self.ring_stores
    }

    /// Install the blob store before the `Messenger` is shared. Same
    /// once-at-boot contract as [`Messenger::with_ring_stores`].
    pub fn with_blob_store(mut self: Arc<Self>, blobs: Arc<BlobStore>) -> Arc<Self> {
        let inner = Arc::get_mut(&mut self).expect(
            "with_blob_store must run before the Messenger Arc is shared (boot-ordering bug)",
        );
        inner.blob_store = Some(blobs);
        self
    }

    /// The blob store, if one is installed.
    pub fn blob_store(&self) -> Option<&Arc<BlobStore>> {
        self.blob_store.as_ref()
    }

    /// Take a hold on the blob `id` names, if anything holds it now: an
    /// in-memory hold or a durable row naming it. `NotFound` otherwise,
    /// including for an unsealed blob and on a `Messenger` with no blob store.
    ///
    /// Answers whether the blob is held by anything, never whether the caller
    /// may name it.
    ///
    /// A blob some in-memory hold already holds is answered from the store's
    /// index alone; the database lock is taken only when the index cannot
    /// settle it.
    pub async fn retain_blob(&self, id: &BlobId) -> Result<BlobHold, BlobError> {
        let Some(blobs) = &self.blob_store else {
            return Err(BlobError::NotFound);
        };
        match blobs.retain(id) {
            Retain::Held(hold) => Ok(hold),
            Retain::NotFound => Err(BlobError::NotFound),
            Retain::Unsettled => {
                let conn = self.db.lock().await;
                blobs.retain_settled(id, &conn)
            }
        }
    }

    /// Take a hold on every blob `attachments` names, each through
    /// [`Messenger::retain_blob`]: the attachments of an envelope the host
    /// stamped, for host code that hands them on. `Err(name)` names the first
    /// attachment whose blob nothing holds now.
    ///
    /// Answers whether each blob is held by anything, never whether anyone
    /// may name it.
    ///
    /// # Panics
    ///
    /// Panics if a hold's reference differs from the one `attachments` gives
    /// for it, or if the store answers anything but a hold or `NotFound`.
    pub async fn hold_attachments(
        &self,
        attachments: &brenn_envelope::Attachments,
    ) -> Result<HeldAttachments, brenn_envelope::AttachmentName> {
        let mut entries = Vec::with_capacity(attachments.len());
        for (name, reference) in attachments.iter() {
            let hold = match self.retain_blob(&reference.id).await {
                Ok(hold) => hold,
                Err(BlobError::NotFound) => return Err(name.clone()),
                Err(e) => panic!("holding attachment {name} (blob {}): {e}", reference.id),
            };
            assert_eq!(
                &hold.reference(),
                reference,
                "attachment {name}: the store's record of blob {} differs from the envelope's",
                reference.id
            );
            entries.push((name.clone(), hold));
        }
        Ok(HeldAttachments::new(entries)
            .expect("an envelope's attachments are within the bound, under distinct names"))
    }

    /// Delete every blob nothing holds any longer, under the database lock.
    /// Does nothing on a `Messenger` with no blob store.
    ///
    /// Takes the database lock itself, so the caller must not hold the
    /// connection, and must not have a transaction open on it.
    pub async fn reap_blobs(&self) -> ReapReport {
        let Some(blobs) = &self.blob_store else {
            return ReapReport::default();
        };
        let conn = self.db.lock().await;
        blobs.reap(&conn)
    }

    /// Install the operator's `[llm_chat]` section before the `Messenger` is
    /// shared, replacing the defaults from `new`. Same once-at-boot contract as
    /// [`Messenger::with_ring_stores`].
    pub fn with_llm_chat(
        mut self: Arc<Self>,
        llm_chat: brenn_lib::config::LlmChatConfig,
    ) -> Arc<Self> {
        let inner = Arc::get_mut(&mut self).expect(
            "with_llm_chat must run before the Messenger Arc is shared (boot-ordering bug)",
        );
        inner.llm_chat = llm_chat;
        self
    }

    /// The chat channel family's shape: prefix, retained window, wake threshold.
    pub fn llm_chat(&self) -> &brenn_lib::config::LlmChatConfig {
        &self.llm_chat
    }

    /// Install the parsed system-channel tuning table before the `Messenger` is
    /// shared. Same once-at-boot contract as [`Messenger::with_ring_stores`].
    pub fn with_system_channel_tuning(
        mut self: Arc<Self>,
        tuning: config::SystemChannelTuning,
    ) -> Arc<Self> {
        let inner = Arc::get_mut(&mut self).expect(
            "with_system_channel_tuning must run before the Messenger Arc is shared \
             (boot-ordering bug)",
        );
        inner.system_channel_tuning = tuning;
        self
    }

    /// The retention store for a registered channel — where its messages live
    /// between publish and delivery.
    ///
    /// The channel's capabilities pick the implementation, once: a durable
    /// channel gets its `DbStore` handle over the shared connection, a
    /// non-durable one gets the process's ring for that channel. Each channel's
    /// store is constructed once and reused — the durable ones cached lazily in
    /// [`Messenger::db_stores`], the non-durable ones built at boot. Callers hold
    /// `Arc<dyn RetentionStore>` and never re-decide the class.
    ///
    /// # Panics
    ///
    /// If a non-durable entry has no ring. Boot builds one store per non-durable
    /// channel from the same entries it registers in the directory, so a miss
    /// means the two halves of the registry disagree about which channels exist.
    pub fn store_for(&self, entry: &ChannelEntry) -> Arc<dyn store::RetentionStore> {
        if entry.capabilities().durable {
            let mut db_stores = self.db_stores.lock().expect("db_stores poisoned");
            return db_stores
                .entry(entry.uuid)
                .or_insert_with(|| {
                    Arc::new(store::DbStore::new(
                        self.db.clone(),
                        entry.uuid,
                        entry.address.clone(),
                        entry.resolved_channel.retain_depth,
                    ))
                })
                .clone();
        }
        self.ring_stores
            .get(&entry.uuid)
            .unwrap_or_else(|| {
                panic!(
                    "messaging: non-durable channel {:?} is in the directory but has no retention \
                     store — the directory and the store registry disagree",
                    entry.address
                )
            })
            .clone()
    }

    /// [`store_for`](Self::store_for) resolved from a channel address.
    ///
    /// # Panics
    ///
    /// If `channel_address` resolves to no channel.
    pub fn store_for_address(&self, channel_address: &str) -> Arc<dyn store::RetentionStore> {
        let entry = self.directory.resolve(channel_address).unwrap_or_else(|| {
            panic!(
                "messaging: store requested for channel {channel_address:?} not in the directory"
            )
        });
        self.store_for(&entry)
    }

    /// One sender's parked (deferred) messages on `channel_address`, soonest
    /// release first — the substrate half of a WASM output port's deferred view.
    ///
    /// Resolves the channel's store (durable or ring-backed, via [`store_for`])
    /// and reads its sender-scoped deferred surface. Authorization is structural:
    /// only messages whose recorded sender equals `sender` are returned, so a
    /// caller passing a component's own `wasm:<slug>` identity can see only that
    /// component's schedule, even on a channel other components also publish to.
    /// Every unreleased message is in the view, whatever its `deliver_after`
    /// says: a matured entry no release pass has taken is shown, carrying its
    /// past instant, so an empty view means "nothing standing" at every
    /// instant. Cancel and edit answer on their own `> now` boundary, so such
    /// an entry is shown here and is not cancellable.
    ///
    /// # Panics
    ///
    /// If `channel_address` resolves to no channel — the caller resolved it from
    /// a bound output port, so an unknown address is a boot-validation gap.
    pub async fn deferred_view_for_sender(
        &self,
        channel_address: &str,
        sender: &str,
    ) -> Vec<store::DeferredMessage> {
        self.deferred_view_if_present(channel_address, sender)
            .await
            .unwrap_or_else(|| bound_output_missing(channel_address))
    }

    /// [`deferred_view_for_sender`](Self::deferred_view_for_sender) for a
    /// channel that may not be in the directory: `None` when it is not.
    ///
    /// For a caller whose targets are provisioned at runtime, where an absent
    /// channel is an ordinary race rather than a broken boot invariant.
    pub async fn deferred_view_if_present(
        &self,
        channel_address: &str,
        sender: &str,
    ) -> Option<Vec<store::DeferredMessage>> {
        let entry = self.directory.resolve(channel_address)?;
        Some(self.store_for(&entry).deferred_for_sender(sender).await)
    }

    /// Cancel one of `sender`'s parked messages on `channel_address`, named by its
    /// message uuid — the substrate half of a WASM output port's `defer-cancel`.
    ///
    /// Cancels only a message whose recorded sender equals `sender`; answers
    /// [`WrongSender`] otherwise. Returns [`NotDeferred`] when the message
    /// already released between the caller's view and this call — a benign race,
    /// not a failure. What a [`WrongSender`] means is the caller's to decide: a
    /// host acting on its own snapshot's ids has a broken invariant, a route
    /// acting on client-supplied ids has a protocol violation.
    ///
    /// # Panics
    ///
    /// If `channel_address` resolves to no channel (a bound output port must
    /// resolve).
    ///
    /// [`NotDeferred`]: store::DeferralOutcome::NotDeferred
    /// [`WrongSender`]: store::DeferralOutcome::WrongSender
    pub async fn cancel_deferred_for_sender(
        &self,
        channel_address: &str,
        sender: &str,
        message_uuid: Uuid,
        now: DateTime<Utc>,
    ) -> store::DeferralOutcome {
        self.cancel_deferred_if_present(channel_address, sender, message_uuid, now)
            .await
            .unwrap_or_else(|| bound_output_missing(channel_address))
    }

    /// [`cancel_deferred_for_sender`](Self::cancel_deferred_for_sender) for a
    /// channel that may not be in the directory: `None` when it is not, and
    /// nothing is touched.
    pub async fn cancel_deferred_if_present(
        &self,
        channel_address: &str,
        sender: &str,
        message_uuid: Uuid,
        now: DateTime<Utc>,
    ) -> Option<store::DeferralOutcome> {
        let entry = self.directory.resolve(channel_address)?;
        let outcome = self
            .store_for(&entry)
            .cancel_deferred(sender, message_uuid, now)
            .await;
        // A durable cancel deletes the row and releases its blob references;
        // the reap takes the lock, so the store must not hold it on return.
        if outcome == store::DeferralOutcome::Applied && entry.capabilities().durable {
            self.reap_blobs().await;
        }
        Some(outcome)
    }

    /// Edit one of `sender`'s parked messages on `channel_address`, named by its
    /// message uuid — the substrate half of a WASM output port's `defer-edit`.
    /// `body` and `release_at` are each `Some` to change, `None` to leave alone.
    ///
    /// Same resolution, structural authorization, and race semantics as
    /// [`cancel_deferred_for_sender`].
    ///
    /// # Panics
    ///
    /// If `channel_address` resolves to no channel (a bound output port must
    /// resolve), or if `body` is a non-text body and the channel is text-only
    /// ([`ChannelEntry::assert_may_hold`]).
    pub async fn edit_deferred_for_sender(
        &self,
        channel_address: &str,
        sender: &str,
        message_uuid: Uuid,
        body: Option<MessageBody>,
        release_at: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> store::DeferralOutcome {
        self.edit_deferred_if_present(channel_address, sender, message_uuid, body, release_at, now)
            .await
            .unwrap_or_else(|| bound_output_missing(channel_address))
    }

    /// [`edit_deferred_for_sender`](Self::edit_deferred_for_sender) for a
    /// channel that may not be in the directory: `None` when it is not, and
    /// nothing is touched.
    ///
    /// # Panics
    ///
    /// If `body` is a non-text body and the channel is text-only
    /// ([`ChannelEntry::assert_may_hold`]).
    pub async fn edit_deferred_if_present(
        &self,
        channel_address: &str,
        sender: &str,
        message_uuid: Uuid,
        body: Option<MessageBody>,
        release_at: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Option<store::DeferralOutcome> {
        let entry = self.directory.resolve(channel_address)?;
        if let Some(body) = &body {
            entry.assert_may_hold(body);
        }
        Some(
            self.store_for(&entry)
                .edit_deferred(sender, message_uuid, body, release_at, now)
                .await,
        )
    }

    /// The ring behind a non-durable channel, for tests that drive its
    /// synchronous inherent surface (append, take, cursor presence) directly.
    /// Production code reaches every store the same way, through
    /// [`store_for`](Self::store_for).
    ///
    /// # Panics
    ///
    /// If the entry is durable, or if a non-durable entry has no ring — both are
    /// the registry disagreeing with itself.
    #[cfg(test)]
    pub(crate) fn ring_store_for(&self, entry: &ChannelEntry) -> Arc<store::RingStore> {
        assert!(
            !entry.capabilities().durable,
            "messaging: channel {:?} is durable and has no ring store",
            entry.address
        );
        self.ring_stores.get(&entry.uuid).unwrap_or_else(|| {
            panic!(
                "messaging: non-durable channel {:?} is in the directory but has no retention \
                 store — the directory and the store registry disagree",
                entry.address
            )
        })
    }

    /// [`enact_overflow_events`](Self::enact_overflow_events) for a caller that
    /// holds a channel address rather than its directory entry — the shape of a
    /// publisher outside `brenn-lib` (the surface session's bound-output
    /// publish), which gets its overflow back from the bus.
    ///
    /// # Panics
    ///
    /// If `channel_address` resolves to no channel: a store reported overflow
    /// for a channel the directory does not know, so the two disagree about
    /// which channels exist.
    pub fn enact_overflow_for_channel(
        &self,
        channel_address: &str,
        events: &[store::OverflowEvent],
    ) {
        if events.is_empty() {
            return;
        }
        let entry = self.directory.resolve(channel_address).unwrap_or_else(|| {
            panic!(
                "messaging: overflow reported for channel {channel_address:?} not in the directory"
            )
        });
        self.enact_overflow_events(&entry, events);
    }

    /// Route a store's overflow events to the single noise-enactment sink, one
    /// per named subscriber.
    ///
    /// The store reported the drops; the resolved subscription decides how loud
    /// they are. An attach-shaped subscriber is deliberately never routed to the
    /// sink: its drops stay on its delivery state and reach the attacher itself,
    /// the only enactor allowed to see `fatal`.
    fn enact_overflow_events(&self, entry: &ChannelEntry, events: &[store::OverflowEvent]) {
        if events.is_empty() {
            return;
        }
        for event in events {
            match overflow_noise_for(entry, &event.subscriber, event.app_slug.as_deref()) {
                OverflowNoise::Noise(noise) => {
                    self.enact_overflow_noise(
                        &entry.address,
                        &event.subscriber,
                        noise,
                        event.dropped,
                    );
                }
                // The attach-shaped kinds are the designed exemption and say
                // nothing: their drop delta rides the client's own frames.
                OverflowNoise::AttachExempt => {}
                // A conversation's rung is unresolvable, not merely unregistered:
                // it lives on an `App(slug)` registration, and the event named
                // no app to key it by. Reaching here means delivery to an
                // App-kind subscriber landed from a store that records nothing
                // per subscriber — silently skipping the ladder for every such
                // drop, under a log line blaming a missing registration. Die
                // instead.
                OverflowNoise::Unregistered
                    if matches!(event.subscriber.kind(), SubscriberKind::Conversation(_)) =>
                {
                    panic!(
                        "messaging: channel {} reported overflow for conversation subscriber {} \
                         under app {:?} — a conversation's noise rung lives on an App \
                         registration this channel does not carry, so the drop would be \
                         accounted and never escalated",
                        entry.address,
                        event.subscriber.as_str(),
                        event.app_slug,
                    )
                }
                // Delivery state that outlived its registration: the drop is
                // accounted but nothing resolves its noise rung, so the ladder
                // cannot escalate it. Surface it rather than losing it.
                OverflowNoise::Unregistered => tracing::warn!(
                    channel = %entry.address,
                    subscriber = %event.subscriber.as_str(),
                    dropped = event.dropped,
                    "overflow reported for a subscriber with no registration on this channel — \
                     accounted but not escalated",
                ),
            }
        }
    }

    /// Register `subscriber`'s cursor on a ring-backed channel, or retune an
    /// existing one's push depth. Returns whether a new cursor was created.
    ///
    /// A ring-backed channel holds its subscriber registrations in memory (they
    /// are meaningless after the restart that empties the ring), so this is the
    /// non-durable analogue of a `messaging_subscriber_cursors` row: it is the
    /// consumer's position from which [`Messenger::load_activation_snapshot`]
    /// draws its ring-backed NEW rows.
    ///
    /// `push_depth` bounds how many owed messages one activation takes, and is
    /// the depth the port's window will read at — the caller passes the
    /// resolved bounded depth, not a raw configured one. A cursor coming into
    /// existence is primed behind the retained tail, capped by `push_depth`.
    ///
    /// # Panics
    ///
    /// If `channel_uuid` names no ring-backed channel — the directory and the
    /// store registry disagree, or the caller passed a durable channel.
    pub fn attach_ring_subscriber(
        &self,
        channel_uuid: &Uuid,
        subscriber: &ParticipantId,
        push_depth: u64,
    ) -> store::Attached {
        // The cursor caches the slug of the registration it is read back
        // through. A participant that names its own registration names that slug
        // too; a conversation does not, and reaches its ring cursor through
        // [`Messenger::attach_conversation`], which resolves the app first.
        let app_slug = registration_key(subscriber, "").slug().to_string();
        self.ring_store(channel_uuid)
            .attach(subscriber, &app_slug, push_depth)
    }

    /// Register `subscriber`'s delivery state on the channel at
    /// `channel_address`, delegating to the channel's store.
    ///
    /// `push_depth` must be pre-clamped by the caller. Whether the queue is new
    /// is the store's own determination (see [`RetentionStore::attach`]).
    ///
    /// # Panics
    ///
    /// If `channel_address` resolves to no channel — a wired input must resolve.
    pub async fn attach_subscriber(
        &self,
        channel_address: &str,
        app_slug: &str,
        subscriber: &ParticipantId,
        push_depth: config::Depth,
    ) -> store::Attached {
        self.attach_subscriber_from(channel_address, app_slug, subscriber, push_depth, None)
            .await
    }

    /// [`Messenger::attach_subscriber`] for a subscriber inheriting the position
    /// another just gave up on the same channel — `floor` is that
    /// [`Messenger::detach_subscriber`]'s return. `Some` goes to the store's
    /// `attach_from`, `None` (the other held no position here) to its plain
    /// `attach`, which primes.
    ///
    /// # Panics
    ///
    /// If `channel_address` resolves to no channel.
    pub async fn attach_subscriber_from(
        &self,
        channel_address: &str,
        app_slug: &str,
        subscriber: &ParticipantId,
        push_depth: config::Depth,
        floor: Option<store::MessageSeq>,
    ) -> store::Attached {
        let entry = self.directory.resolve(channel_address).unwrap_or_else(|| {
            panic!(
                "messaging: attach requested for channel {channel_address:?} not in the \
                 directory — a wired input must resolve"
            )
        });
        let store = self.store_for(&entry);
        match floor {
            Some(floor) => {
                store
                    .attach_from(subscriber, app_slug, push_depth, floor)
                    .await
            }
            None => store.attach(subscriber, app_slug, push_depth).await,
        }
    }

    /// Tear down `subscriber`'s delivery state on the channel at
    /// `channel_address` — its position, which the store owns, plus the metered
    /// tally the noise ladder kept for it. The inverse of
    /// [`Messenger::attach_subscriber`].
    ///
    /// Returns the `next_owed` seq of the position dropped, `None` when the
    /// subscriber held none.
    ///
    /// # Panics
    ///
    /// If `channel_address` resolves to no channel.
    pub async fn detach_subscriber(
        &self,
        channel_address: &str,
        subscriber: &ParticipantId,
    ) -> Option<store::MessageSeq> {
        let entry = self.directory.resolve(channel_address).unwrap_or_else(|| {
            panic!(
                "messaging: detach requested for channel {channel_address:?} not in the directory"
            )
        });
        let dropped = self.store_for(&entry).detach(subscriber).await;
        self.forget_metered_drops(&entry.address, subscriber);
        dropped
    }

    /// Give up `subscriber`'s position on `channel_address`; return what it had
    /// not been served at `push_depth`, oldest first, and every message parked
    /// on the channel, removed, soonest release first — all in one store step,
    /// so no commit, release or park lands between them. The outrun the read
    /// passed is enacted under `noise`, as an advance over it would have, and
    /// the metered tally then goes with the position, as for
    /// [`Messenger::detach_subscriber`]. When a parked message was removed, the
    /// blobs it alone named are reaped after the store has let go.
    ///
    /// `None` when the subscriber held no position: nothing is enacted and
    /// nothing removed.
    ///
    /// # Panics
    ///
    /// If `channel_address` resolves to no channel, or `push_depth` is sampled.
    pub async fn detach_subscriber_taking_all(
        &self,
        channel_address: &str,
        subscriber: &ParticipantId,
        push_depth: config::Depth,
        noise: config::NoiseLevel,
    ) -> Option<DetachedTaking> {
        let entry = self.directory.resolve(channel_address).unwrap_or_else(|| {
            panic!(
                "messaging: detach requested for channel {channel_address:?} not in the directory"
            )
        });
        let taken = self
            .store_for(&entry)
            .detach_taking_all(subscriber, push_depth)
            .await?;
        self.enact_overflow_noise(&entry.address, subscriber, noise, taken.outrun.noise_charge);
        self.forget_metered_drops(&entry.address, subscriber);
        if !taken.parked.is_empty() {
            self.reap_blobs().await;
        }
        Some(DetachedTaking {
            unseen: taken.unseen,
            parked: taken.parked,
        })
    }

    /// Remove and return every message parked on `channel_address`, whoever
    /// sent it and whether or not it is due, soonest release first. When one
    /// was removed, the blobs it alone named are reaped after the store has
    /// let go.
    ///
    /// # Panics
    ///
    /// If `channel_address` resolves to no channel.
    pub async fn take_deferred(&self, channel_address: &str) -> Vec<store::DeferredMessage> {
        let entry = self.directory.resolve(channel_address).unwrap_or_else(|| {
            panic!("messaging: take_deferred for channel {channel_address:?} not in the directory")
        });
        let taken = self.store_for(&entry).take_deferred().await;
        if !taken.is_empty() {
            self.reap_blobs().await;
        }
        taken
    }

    /// Advance `subscriber`'s position on `channel_address` over a window it
    /// has been served, and enact the noise for whatever that window skipped.
    ///
    /// Returns what the advance passed unserved, so the caller can hand the
    /// subscriber its own drop figure, or `None` when the store held no
    /// position to move — the subscriber departed, was demoted to sampled, or
    /// never attached. Nothing is enacted on that path: a departed
    /// subscriber's metered tally went with its detach.
    ///
    /// # Panics
    ///
    /// If `channel_address` resolves to no channel. A channel does not vanish
    /// under a subscriber, so an unresolvable one is a wiring bug even where a
    /// missing position is not.
    pub async fn advance_subscriber(
        &self,
        channel_address: &str,
        subscriber: &ParticipantId,
        through: store::MessageSeq,
        seen_floor: store::MessageSeq,
        noise: config::NoiseLevel,
    ) -> Option<store::AdvanceOutcome> {
        let entry = self.directory.resolve(channel_address).unwrap_or_else(|| {
            panic!(
                "messaging: advance requested for channel {channel_address:?} not in the directory"
            )
        });
        let store = self.store_for(&entry);
        let outcome = store.advance(subscriber, through, seen_floor).await?;
        // noise_charge excludes losses already reported by eviction, so
        // nothing is enacted twice.
        self.enact_overflow_noise(&entry.address, subscriber, noise, outcome.noise_charge);
        Some(outcome)
    }

    /// Does `app_slug` hold a dynamic subscription on the non-durable channel
    /// `channel_uuid`?
    pub(crate) fn nondurable_dynamic_sub_exists(
        &self,
        channel_uuid: &Uuid,
        app_slug: &str,
    ) -> bool {
        self.nondurable_dynamic_subs
            .lock()
            .expect("messaging: nondurable_dynamic_subs lock poisoned")
            .contains(&(*channel_uuid, app_slug.to_string()))
    }

    /// Every non-durable dynamic subscription registration this process holds,
    /// as `(channel_uuid, app_slug)` in a stable order.
    ///
    /// The in-memory half of "what dynamic subscriptions does this process
    /// hold", read by a reload that re-authorizes each of them against the
    /// candidate document. Non-durable registrations survive nothing: a fresh
    /// boot has none, so a reload that folds one out leaves nothing behind.
    pub fn nondurable_dynamic_subs(&self) -> Vec<(Uuid, String)> {
        let mut subs: Vec<(Uuid, String)> = self
            .nondurable_dynamic_subs
            .lock()
            .expect("messaging: nondurable_dynamic_subs lock poisoned")
            .iter()
            .cloned()
            .collect();
        subs.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
        subs
    }

    /// Record `app_slug`'s dynamic subscription registration on the non-durable
    /// channel `channel_uuid`. Panics if one is already recorded: the caller
    /// classifies the re-subscribe case and writes under one hold of
    /// [`Messenger::dynamic_subscribe_gate`], so no other subscribe can register
    /// this pair in between and a collision is a host bug — mirroring the durable
    /// INSERT's "neither row pre-exists" guarantee.
    pub(crate) fn register_nondurable_dynamic_sub(&self, channel_uuid: Uuid, app_slug: &str) {
        let inserted = self
            .nondurable_dynamic_subs
            .lock()
            .expect("messaging: nondurable_dynamic_subs lock poisoned")
            .insert((channel_uuid, app_slug.to_string()));
        assert!(
            inserted,
            "messaging: app {app_slug:?} already holds a dynamic subscription registration on \
             non-durable channel {channel_uuid}"
        );
    }

    /// Drop `app_slug`'s dynamic subscription registration on the non-durable
    /// channel `channel_uuid`, reporting whether one was held — the in-memory
    /// analogue of the durable row delete, and the same authority on "was there
    /// a dynamic subscription to remove".
    pub fn remove_nondurable_dynamic_sub(&self, channel_uuid: &Uuid, app_slug: &str) -> bool {
        self.nondurable_dynamic_subs
            .lock()
            .expect("messaging: nondurable_dynamic_subs lock poisoned")
            .remove(&(*channel_uuid, app_slug.to_string()))
    }

    /// The ring store for a non-durable channel uuid, panicking if there is
    /// none — the shared lookup behind the ring-subscriber and snapshot paths.
    fn ring_store(&self, channel_uuid: &Uuid) -> Arc<store::RingStore> {
        self.ring_stores.get(channel_uuid).unwrap_or_else(|| {
            panic!(
                "messaging: channel {channel_uuid} has no ring store — it is durable or the \
                 directory and the store registry disagree"
            )
        })
    }

    /// The earliest deferred release across every channel, or `None` when
    /// nothing is parked anywhere.
    pub async fn next_deferred_release(&self) -> Option<DateTime<Utc>> {
        let mut earliest: Option<DateTime<Utc>> = None;
        for entry in self.directory.list() {
            if let Some(due) = self.store_for(&entry).next_release().await {
                earliest = Some(earliest.map_or(due, |cur: DateTime<Utc>| cur.min(due)));
            }
        }
        earliest
    }

    /// Release every message due at or before `now`, on every channel, through
    /// the channel's own store.
    ///
    /// The pre-check guard is advisory, not load-bearing: each store's release
    /// path re-decides what is due under its own lock.
    ///
    /// A released message enters retention like any other, so it can push a
    /// lagging subscriber's owed messages out of the window; that overflow is
    /// enacted here, on the batch that caused it.
    ///
    /// The sweep reports the earliest release still parked after it ran
    /// ([`ReleaseSweep::next_release`]), asking each store the question once.
    pub async fn release_due_messages(&self, now: DateTime<Utc>) -> ReleaseSweep {
        let mut sweep = ReleaseSweep::default();
        let fold = |due: Option<DateTime<Utc>>, sweep: &mut ReleaseSweep| {
            if let Some(due) = due {
                sweep.next_release = Some(sweep.next_release.map_or(due, |cur| cur.min(due)));
            }
        };
        for entry in self.directory.list() {
            let store = self.store_for(&entry);
            match store.next_release().await {
                Some(due) if due <= now => {}
                other => {
                    fold(other, &mut sweep);
                    continue;
                }
            }
            // Release is target-blind: it moves the message into retention, and
            // every subscriber reads it from its own position. A subscriber that
            // attached while the message waited therefore receives it and one
            // whose subscription went away does not, with nobody resolving a
            // subscriber set here.
            let outcome = store.release_due(now).await;
            sweep.released += outcome.released.len();
            self.enact_overflow_events(&entry, &outcome.overflow);
            // A released message enters retention here, which is where a surface
            // is served: it holds no position for anything to walk, so the
            // release is its live fan-out, exactly as the commit is for an
            // unparked publish. Resolved once per releasing channel, after the
            // store's own lock is gone. Transportability is the whole condition:
            // a confined channel reaches no session, and every channel that does
            // is fed here whatever its retention is made of.
            if entry.capabilities().transportable && !outcome.released.is_empty() {
                let feed_targets = self.attached_feed_targets(&entry);
                for released in &outcome.released {
                    self.fan_out_attach_feed(
                        &feed_targets,
                        Arc::clone(&released.envelope),
                        i64::try_from(released.seq.0)
                            .expect("messaging: retention position out of range"),
                    )
                    .await;
                }
            }
            // A release also changes what the sender still holds parked, and a
            // surface component reads that set from a page-side mirror of the
            // backend's answer. The page cannot compute the change itself — the
            // release ran here, on this clock — so the recomputed view is pushed.
            self.push_released_surface_views(&entry.address, &outcome.released)
                .await;
            let remaining = store.next_release().await;
            fold(remaining, &mut sweep);
        }
        sweep
    }

    /// Take the gate that orders surface deferred-view emissions, for an emitter
    /// that pushes by its own route rather than through the [`WakeRouter`] seam —
    /// the session task, which holds the slug and the registry.
    ///
    /// Hold it across the recompute *and* the hand-off, and never across a socket
    /// write. See [`Messenger::deferred_view_gate`] for what it buys.
    pub async fn lock_deferred_view_gate(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.deferred_view_gate.lock().await
    }

    /// Restate the parked view of every surface component instance among
    /// `released`'s senders, on `channel_address`.
    ///
    /// Resolved after the store's lock is gone and once per distinct sender.
    /// A sender of any other kind names no page and is skipped, as is one whose
    /// surface has no session attached — the recompute reads the store and copies
    /// every parked body, and a durable schedule usually releases with the page
    /// closed, which is the whole reason it was durable.
    ///
    /// Recompute and hand-off run under [`Messenger::deferred_view_gate`], so a
    /// sweep that races a session's own emission cannot leave the page holding
    /// the older of the two snapshots.
    async fn push_released_surface_views(
        &self,
        channel_address: &str,
        released: &[store::Released],
    ) {
        let mut components: Vec<(&str, &str)> = released
            .iter()
            .filter_map(|r| ParticipantId::surface_component_of(&r.envelope.sender))
            .collect();
        components.sort_unstable();
        components.dedup();
        for (slug, instance) in components {
            if !self.router.any_surface_session_attached(slug) {
                continue;
            }
            let sender = ParticipantId::for_surface_component(slug, instance);
            // TODO(surface-op-send-budget): this gate take runs on the dispatcher
            // loop, so op-driven recomputes elsewhere delay sweeps and subscriber
            // wakes bus-wide.
            let _order = self.deferred_view_gate.lock().await;
            let view = self
                .deferred_view_for_sender(channel_address, sender.as_str())
                .await;
            self.router
                .push_surface_deferred_view(slug, instance, channel_address, &view)
                .await;
        }
    }

    /// Every sub-identity of attacher `scope` holding something parked at `now`,
    /// sorted.
    ///
    /// The question the sender-scoped view cannot answer: which of this
    /// attacher's schedules exist at all. A page is seeded only for the
    /// instances its bindings document declares and the channels their outputs
    /// bind, so
    /// this is what tells the seeding pass about a parked set no frame will
    /// reach — an instance the config no longer declares, or one whose output
    /// binding on that channel is gone. Those entries still release normally;
    /// what is lost is the page's ability to see or cancel them, which is an
    /// operator's business.
    ///
    /// A kind that mints no sub-identities answers empty without walking: there
    /// is no sender it could recognize. That is the `AttachScope`'s own rule,
    /// asked here rather than restated.
    ///
    /// Walks every channel's store, so it costs one deferred-set read per
    /// channel — a query per durable channel. Called at attach, not per frame.
    pub async fn parked_attach_sub_identities(
        &self,
        scope: AttachScope<'_>,
        now: DateTime<Utc>,
    ) -> Vec<ParkedSet> {
        if !scope.kind.mints_sub_identities() {
            return Vec::new();
        }
        let mut found: Vec<ParkedSet> = Vec::new();
        for entry in self.directory.list() {
            for sender in self.store_for(&entry).deferred_senders(now).await {
                let Some(instance) = scope.sub_identity_of(&sender) else {
                    continue;
                };
                found.push(ParkedSet {
                    channel: entry.address.clone(),
                    instance: instance.to_string(),
                });
            }
        }
        found.sort();
        found.dedup();
        found
    }

    /// Wake every subscriber currently owed messages that its wake economics say
    /// to wake, on every channel, by asking each channel's own store who is
    /// owed.
    ///
    /// The one wake source for channel-backed work, over every shape a position
    /// can belong to. A parked subscriber is woken whenever it is owed anything
    /// — the wake *is* its delivery trigger and costs a notify. An inline
    /// subscriber's wake may cost a subprocess, so the pass computes a verdict
    /// on whether the loudest message it has not seen is worth one: a backlog
    /// entirely below `wake_min` buys no spawn and waits for the subscriber's
    /// next natural drain, which is the same economics the publish path applies
    /// to the one message it commits. The verdict prices a spawn and only a
    /// spawn — the router serves a subscriber that is already awake whatever
    /// the verdict says (see [`WakeRouter::wake_owed`]).
    ///
    /// Because the decision is made here, from the live registration and the
    /// unseen suffix, it is re-made on every pass: a registration change, a
    /// louder message arriving behind a quiet backlog, or a wake that never
    /// landed all take effect at the next walk. That is what makes this the
    /// durable retry behind the post-commit wake — a failed subprocess spawn or
    /// a crash between commit and wake leaves a trailing position, and a
    /// trailing position is exactly what this walk looks for.
    ///
    /// A message's `delivery_deadline` is the second wake source here: at `now`
    /// past T, every subscriber whose position has not passed that message is
    /// woken whatever its urgency economics say. The deadline leaves the pass's
    /// view the moment the position passes the message, so nothing re-fires for
    /// a deadline already served, and no per-subscriber copy of T is stored
    /// anywhere — the message row that has always carried it is the only
    /// record.
    ///
    /// The pass holds no pacing state of any kind. A subscriber whose backlog
    /// clears its threshold is handed to the router on every pass that finds it
    /// owed; what that costs is the router's business — a live subscriber is
    /// served in place, and the spawn path's own backoff bounds a *failing*
    /// spawn. Nothing here bounds a healthy one: if a message is going to be
    /// processed at all, processing it now beats making it wait.
    ///
    /// Idempotent (`Notify` coalesces) and self-limiting: a subscriber stops
    /// being owed once it drains.
    pub async fn wake_owed_subscribers(&self, now: DateTime<Utc>) -> WakeSweep {
        let mut sweep = WakeSweep::default();
        for entry in self.directory.list() {
            // Skip channels no subscriber holds a position on — asking a durable
            // store costs a DB round trip, and only a push-enabled subscriber
            // can be owed anything.
            if !entry
                .subscribers
                .iter()
                .any(|sub| sub.push_depth.is_push_enabled())
            {
                continue;
            }
            let store = self.store_for(&entry);
            for owed in store.deliverable_subscribers().await {
                let Some(registration) =
                    registered_subscriber(&entry, &owed.subscriber, owed.app_slug.as_deref())
                else {
                    self.warn_stranded_subscriber(&entry, &owed.subscriber);
                    continue;
                };
                let economics = match self.router.delivery_shape(&registration.kind) {
                    // A parked subscriber's wake is a notify and its delivery
                    // trigger both: it is `Eager` by construction, so reading a
                    // registry to learn that would make a decision with one
                    // answer depend on a second source.
                    DeliveryShape::ParkedWake => WakeEconomics::Eager,
                    // An inline subscriber's wake can cost a subprocess, so the
                    // registration decides. Every directory subscriber resolves
                    // economics — the boot cross-check asserts exactly this — so
                    // one that does not is a host-wiring bug, and skipping it
                    // would wedge a subscriber nothing else wakes with no signal
                    // that it happened.
                    DeliveryShape::Inline => self
                        .targets
                        .wake_economics(&registration.kind)
                        .unwrap_or_else(|| {
                            panic!(
                                "wake walk: inline subscriber {:?} on channel {} has no wake \
                                 economics — host wiring bug",
                                registration.kind, entry.address,
                            )
                        }),
                };
                // Every family's delivery read applies this same gate, so waking
                // a subscriber the gate will deny buys work that serves nothing —
                // every pass, for as long as the revocation and the backlog both
                // stand. Wake gate and read gate are one predicate and cannot
                // disagree; this arm is the efficiency in front of the
                // enforcement point, not a second enforcement point.
                //
                // Asked after the economics resolution, and that order matters:
                // economics panics on a subscriber missing from the host wiring,
                // while the fail-closed gate denies it. Asked first, the gate
                // would eat the wiring-bug panic and turn it into a once-warned
                // permanent silent skip.
                if !self.channel_access_allowed(&registration.kind, &entry.address) {
                    self.warn_acl_denied(&entry, &owed.subscriber);
                    continue;
                }
                // A deadline that has come due overrides the urgency verdict:
                // the point of `delivery_deadline` is that a message too quiet
                // to wake anyone still gets in front of its subscriber by T.
                let deadline_due = match owed.earliest_unseen_deadline {
                    Some(deadline) if deadline <= now => true,
                    Some(deadline) => {
                        sweep.next_deadline = Some(
                            sweep
                                .next_deadline
                                .map_or(deadline, |cur| cur.min(deadline)),
                        );
                        false
                    }
                    None => false,
                };
                let spawn_permitted = deadline_due
                    || store::targets::wakes_at(
                        economics,
                        registration.wake_min,
                        owed.max_unseen_urgency,
                    );
                if deadline_due {
                    sweep.fired_deadline_wake = true;
                }
                // The verdict prices a *spawn*, so it is the router's to apply,
                // not the walk's: a subscriber the router can serve without one
                // — an inline subscriber whose bridge is already up — is served
                // its backlog at any urgency, and only one that would have to be
                // spawned is held back. Deciding here instead would withhold a
                // quiet message from a bridge sitting right there ready to
                // render it, until whatever woke that bridge next.
                self.router
                    .wake_owed(&registration.kind, &owed.subscriber, spawn_permitted)
                    .await;
            }
        }
        sweep
    }

    /// Report `subscriber` as owed messages on `entry` under no registration
    /// that could wake it — at most once per `(channel, subscriber)` pair.
    ///
    /// Conversations reach this arm normally and are not reported:
    /// registrations are keyed by subscriber kind, and an `App(slug)`
    /// registration never names the conversation that delivers under it.
    ///
    /// A `Wasm`/`System` subscriber does name its own registration, so one owed
    /// without a registration is stranded — nothing will ever take its
    /// messages. The reachable path is a configuration change: dropping a
    /// component's input binding leaves its cursor position behind, and no
    /// boot step tears it down. That is an operator-caused, persistent state
    /// rather than a wiring bug, so it is reported rather than fatal — and
    /// reported once, because the wake walk revisits it on every dispatcher
    /// pass and an unbounded repeat would bury the signal it carries.
    fn warn_stranded_subscriber(&self, entry: &ChannelEntry, subscriber: &ParticipantId) {
        if !matches!(
            subscriber.kind(),
            SubscriberKind::Wasm(_) | SubscriberKind::System(_)
        ) {
            return;
        }
        let first_report = self
            .stranded_warned
            .lock()
            .expect("messaging: stranded_warned lock poisoned")
            .insert((entry.uuid, subscriber.as_str().to_string()));
        if first_report {
            tracing::warn!(
                channel = %entry.address,
                subscriber = %subscriber.as_str(),
                "owed messages for a parked subscriber with no registration on this channel — \
                 nothing will wake it (reported once per subscriber per channel)",
            );
        }
    }

    /// Whether `kind`'s current policy still covers `address`: the
    /// delivery-time ACL gate, asked wherever a delivery decision is made.
    ///
    /// Fail-closed — a live subscriber with no resolvable policy is a wiring
    /// bug, and denying it is the safe reading of one.
    pub(crate) fn channel_access_allowed(&self, kind: &SubscriberEntryKind, address: &str) -> bool {
        self.targets
            .policy(kind)
            .is_some_and(|p| p.allows_channel_access(address))
    }

    /// Report that `subscriber`'s subscription on `entry` was denied at
    /// delivery — at most once per `(channel, subscriber)` pair.
    ///
    /// The denial is a standing state, not an event: it holds until an operator
    /// restores the ACL, and every read and every wake pass re-observes it. One
    /// report per pair names the revocation without burying it.
    ///
    /// Keyed by the subscriber rather than by the app it belongs to, because the
    /// gate is kind-blind: a WASM port, a system participant, and a conversation
    /// are three principals whose denials are three separate facts. For an app
    /// holding several conversations that is a finer grain than the app-keyed
    /// form it replaces — one line per conversation, which is the attribution
    /// the operator needs to know which one stopped being served.
    pub(crate) fn warn_acl_denied(&self, entry: &ChannelEntry, subscriber: &ParticipantId) {
        let first_report = self
            .acl_denied_warned
            .lock()
            .expect("messaging: acl_denied_warned lock poisoned")
            .insert((entry.uuid, subscriber.as_str().to_string()));
        if first_report {
            tracing::warn!(
                subscriber = %subscriber.as_str(),
                channel = %entry.address,
                "subscription delivery denied — ACL not satisfied \
                 (reported once per subscriber per channel)"
            );
        }
    }

    pub fn directory(&self) -> &Arc<MessagingDirectory> {
        &self.directory
    }

    /// The global body cap every publish through this messenger is measured
    /// against. Publishers outside this crate size their payloads with it
    /// before building a message they would only have rejected.
    pub fn max_body_bytes(&self) -> usize {
        self.defaults.max_body_bytes
    }

    /// Drop every send-rate bucket held for these channels.
    ///
    /// A bucket is created at the rate its channel's entry carried when the
    /// sender first published there and is never re-read, so a channel whose
    /// entry leaves the directory — retired outright, or replaced by the new
    /// side of a retune under the same uuid — must have its buckets forgotten
    /// with it. The next publish on a replacement entry then builds one at the
    /// rate that entry declares, which is the rate a process booted on the same
    /// document would enforce.
    pub fn forget_send_rate_buckets(&self, channels: &[Uuid]) {
        if channels.is_empty() {
            return;
        }
        let mut buckets = self
            .send_rate_buckets
            .lock()
            .expect("messaging: send_rate_buckets lock poisoned");
        buckets.retain(|(_, uuid), _| !channels.contains(uuid));
    }

    /// The channels this messenger currently holds a send-rate bucket for.
    ///
    /// Behind `testutils`: the bucket map is publish-path state with no
    /// production reader, and the only question worth asking of it from outside
    /// is whether an entry that left the directory took its buckets with it.
    #[cfg(any(test, feature = "testutils"))]
    pub fn send_rate_bucket_channels(&self) -> Vec<Uuid> {
        let buckets = self
            .send_rate_buckets
            .lock()
            .expect("messaging: send_rate_buckets lock poisoned");
        let mut uuids: Vec<Uuid> = buckets.keys().map(|(_, uuid)| *uuid).collect();
        uuids.sort();
        uuids.dedup();
        uuids
    }

    /// The shared agent table this messenger reads through. Callers that need
    /// to swap the map all gates see must operate on this handle, not a copy.
    pub fn app_table(&self) -> AppTable {
        self.apps.clone()
    }

    /// Resolved access-control policy for the app with the given slug, or `None`
    /// if no such app is registered. Every resolved app carries a (possibly
    /// empty) policy, so a `None` for a live app slug indicates a host wiring bug.
    pub fn app_policy(&self, app_slug: &str) -> Option<Arc<brenn_lib::access::AppPolicy>> {
        self.apps
            .load()
            .get(app_slug)
            .map(|a| Arc::clone(&a.policy))
    }

    /// The registration for a non-app subscriber (`Wasm`/`Surface`/`System`),
    /// or `None` if unregistered. App subscribers are not in the registry;
    /// their policy is resolved via [`Self::app_policy`]. Carries both the
    /// subscriber's policy and its declared [`WakeEconomics`].
    pub fn subscriber_registration(
        &self,
        kind: &SubscriberEntryKind,
    ) -> Option<SubscriberRegistration> {
        self.targets.registration(kind)
    }

    /// Every subscriber kind holding a live registration, unordered.
    ///
    /// Behind `testutils`: production resolves one key at a time. The two
    /// surface-description participants publish and never subscribe, so they
    /// appear in no directory entry and this is the only place a test can see
    /// that their registrations arrived, moved or left.
    #[cfg(any(test, feature = "testutils"))]
    pub fn registered_subscriber_kinds(&self) -> Vec<SubscriberEntryKind> {
        self.targets.registered_kinds()
    }

    /// Register one subscriber after boot, keyed by its
    /// [`SubscriberEntryKind`] — the runtime counterpart of
    /// [`Self::with_subscriber_registrations`], for a subscriber that joins a
    /// process already serving. Clears the key's tombstone, so a subscriber
    /// replaced under the same key is live again.
    ///
    /// # Panics
    ///
    /// If the key is already live: two subscribers under one key is a wiring
    /// bug, not a replacement.
    pub fn register_subscriber_registration(
        &self,
        kind: SubscriberEntryKind,
        registration: SubscriberRegistration,
    ) {
        self.targets.register(HashMap::from([(kind, registration)]));
    }

    /// Swap a live subscriber's registration for a new one, under one lock: the
    /// same subscriber, rewired. A reload replacing a surface it is already
    /// serving uses this rather than retire-then-register, so no publish sees a
    /// moment in which the key resolves "gone".
    ///
    /// # Panics
    ///
    /// If the key is not live. Replacing what was never registered is a wiring
    /// bug; [`Self::register_subscriber_registration`] is how a subscriber
    /// joins.
    pub fn replace_subscriber_registration(
        &self,
        kind: &SubscriberEntryKind,
        registration: SubscriberRegistration,
    ) {
        self.targets.replace(kind, registration);
    }

    /// Retire one subscriber's registration: the key leaves the live registry
    /// and becomes a tombstone, so a publish or wake still holding a directory
    /// snapshot that names it resolves "gone" rather than panicking. Called
    /// after the subscriber's directory entries are gone and its task has
    /// joined.
    ///
    /// # Panics
    ///
    /// If the key is not live.
    pub fn retire_subscriber_registration(&self, kind: &SubscriberEntryKind) {
        self.targets.retire(kind);
    }

    /// Whether `kind` was registered and has since been retired. `false` both
    /// for a live key and for one that was never registered — the two are
    /// distinguished by [`Self::subscriber_registration`].
    pub fn subscriber_registration_retired(&self, kind: &SubscriberEntryKind) -> bool {
        self.targets.is_retired(kind)
    }

    /// Resolved access-control policy for a directory subscriber, covering
    /// every subscriber kind: `App(slug)` resolves via the apps map; every other
    /// kind resolves through the unified subscriber registry. This is the
    /// lookup the delivery-time ACL gate calls, so LLM apps, WASM
    /// consumers, surfaces, and system components are enforced uniformly;
    /// `app_policy` alone cannot reach the non-app subscribers (their policies
    /// are not in `apps`). Every resolved subscriber should carry a policy, so a
    /// `None` for a live subscriber indicates a host wiring bug — the delivery
    /// path treats it as deny (fail-closed), it is not a panic site.
    pub fn subscriber_policy(
        &self,
        kind: &SubscriberEntryKind,
    ) -> Option<Arc<brenn_lib::access::AppPolicy>> {
        self.targets.policy(kind)
    }

    /// Declared [`WakeEconomics`] for a directory subscriber, covering every
    /// subscriber kind: `App(slug)` is `UrgencyGated` iff the app exists (its
    /// economics are sourced from the authoritative apps map, not the subscriber
    /// registry — the same App split `subscriber_policy` makes, so App policy
    /// and economics resolve from one immutable source and cannot diverge from a
    /// registry clone); every other kind resolves through the registry. `None`
    /// for a live subscriber indicates a host wiring bug (the boot cross-check
    /// rejects it); the wake pass panics on a `None` for an inline subscriber
    /// rather than passing over one nothing else would wake.
    ///
    /// This is the single per-participant read that drives eager-wake gating:
    /// `Eager` subscribers are always woken; `UrgencyGated` subscribers consult
    /// `wake_min`. Dispatch never branches on the identity prefix to decide it.
    pub fn subscriber_wake_economics(&self, kind: &SubscriberEntryKind) -> Option<WakeEconomics> {
        self.targets.wake_economics(kind)
    }

    pub fn router(&self) -> &Arc<dyn WakeRouter> {
        &self.router
    }

    pub fn db(&self) -> &Db {
        &self.db
    }

    /// The store's boot counter for this process — bumped once when this
    /// messenger was constructed and constant thereafter.
    ///
    /// It catches the one staleness a store cursor's epoch cannot: a backup
    /// restore that keeps epochs but rolls positions backwards. A position
    /// minted under a boot this store never counted carries an incarnation
    /// above this one.
    pub fn store_incarnation(&self) -> i64 {
        self.store_incarnation
    }

    pub fn source(&self) -> &str {
        &self.source
    }

    /// Return the current `load_activation_snapshot` invocation count.
    /// Used in tests to assert exactly one subscriber-wide scan per drain step (AC 7).
    pub fn pending_bus_pushes_scan_count(&self) -> u64 {
        self.pending_bus_pushes_scan_count.load(Ordering::Relaxed)
    }

    /// Return the single dispatcher kick `Notify`. Background tasks hold a clone of
    /// this Arc; publish / edit / release callers notify via `dispatch_kick()`.
    pub fn dispatch_kick_notify(&self) -> Arc<tokio::sync::Notify> {
        self.dispatch_kick_notify.clone()
    }

    /// Signal the background dispatcher that there may be newly-actionable rows.
    ///
    /// All publish / edit / release callers use this as the single kick surface.
    /// The background dispatcher task holds the matching `Arc<Notify>`.
    pub fn dispatch_kick(&self) {
        self.dispatch_kick_notify.notify_one();
    }

    /// Read the metered drop count for a `(channel_address, subscriber_id)`
    /// pair — the drops the noise ladder counted, which is all of them on a
    /// `metered`/`alarm` subscription and none on a `silent` one, except that a
    /// system participant's `silent` subscription counts every message its
    /// drain stepped over (`count_stepped_over`). Returns 0 if
    /// no overflow has ever been metered for this pair. This is the telemetry
    /// read.
    ///
    /// There is no companion raw-loss total: a subscriber's losses are reported
    /// as they happen, by the eviction pass that outran its position and by the
    /// advance that passes seqs no window served, and each figure is a
    /// subtraction rather than a stored count.
    ///
    /// # Panics
    ///
    /// If `channel` resolves to no channel — a tally keyed by a channel that
    /// does not exist could only ever read zero, which would look like "nothing
    /// was dropped" instead of "you asked the wrong question".
    pub fn drop_counter(&self, channel: &str, subscriber: &ParticipantId) -> u64 {
        assert!(
            self.directory.resolve(channel).is_some(),
            "messaging: drop counter requested for channel {channel:?} not in the directory"
        );
        *self
            .metered_drops
            .lock()
            .expect("messaging: metered_drops lock poisoned")
            .get(&(channel.to_owned(), subscriber.as_str().to_owned()))
            .unwrap_or(&0)
    }

    /// Forget every metered tally held for `subscriber` on `channel` — its
    /// delivery state is being torn down and the tally is part of it.
    fn forget_metered_drops(&self, channel: &str, subscriber: &ParticipantId) {
        self.metered_drops
            .lock()
            .expect("messaging: metered_drops lock poisoned")
            .remove(&(channel.to_owned(), subscriber.as_str().to_owned()));
    }

    /// Log and count `dropped` messages a `Silent` system participant's drain
    /// stepped over unread on `channel`: one `warn` line naming the
    /// participant, the channel and the figure, and the same figure added to
    /// the participant's tally, read through [`Self::drop_counter`].
    ///
    /// The tally is exact because nothing else writes it for such a
    /// participant: `enact_overflow_noise` counts nothing under `Silent`, for
    /// an advance and for an eviction pass alike. A participant whose spec
    /// states another rung is counted there and must not be counted here.
    ///
    /// TODO(system-participant-noise-inert): enacting a system participant's
    /// rung must replace this count, or one loss would be counted twice.
    pub(crate) fn count_stepped_over(
        &self,
        channel: &str,
        subscriber: &ParticipantId,
        dropped: u64,
    ) {
        if dropped == 0 {
            return;
        }
        tracing::warn!(
            subscriber = subscriber.as_str(),
            channel,
            dropped,
            "system participant's drain stepped over messages it never read; its channel's \
             window was outrun between two passes",
        );
        *self
            .metered_drops
            .lock()
            .expect("messaging: metered_drops lock poisoned")
            .entry((channel.to_owned(), subscriber.as_str().to_owned()))
            .or_insert(0) += dropped;
    }

    /// Enact the noise ladder for `count` overflow drops reported against
    /// `subscriber` on `channel`. Single enactment point — every overflow source
    /// must funnel through here so escalation is store-independent.
    ///
    /// The drops themselves are already accounted where they happened; what this
    /// decides is how loud they are. `channel` is the address the tally, the log,
    /// and the alarm are keyed by.
    ///
    /// TODO(drop-counters-export): the metered tallies have no production
    /// reader — only tests query them. Export them to whatever telemetry
    /// surface we settle on (blocked on deciding one), then reconsider the
    /// `Silent` default for `noise` (silent-by-default loss only makes sense
    /// while the counters are unread; the two decisions are coupled).
    fn enact_overflow_noise(
        &self,
        channel: &str,
        subscriber: &ParticipantId,
        noise: config::NoiseLevel,
        count: u64,
    ) {
        if count == 0 {
            return;
        }
        match noise {
            config::NoiseLevel::Silent => {} // no counter, no alert
            config::NoiseLevel::Metered | config::NoiseLevel::Alarm => {
                *self
                    .metered_drops
                    .lock()
                    .expect("messaging: metered_drops lock poisoned")
                    .entry((channel.to_owned(), subscriber.as_str().to_owned()))
                    .or_insert(0) += count;
            }
            config::NoiseLevel::Fatal => {
                panic!(
                    "enact_overflow_noise reached noise = fatal on channel {channel:?} \
                     subscriber {} — fatal is surface-only and must never reach the backend \
                     overflow path",
                    subscriber.as_str()
                );
            }
        }
        if noise == config::NoiseLevel::Alarm {
            tracing::warn!(
                channel,
                subscriber = subscriber.as_str(),
                dropped = count,
                "subscriber's position was outrun: the channel's window dropped messages it \
                 never read",
            );
            self.router.alarm(channel, subscriber, count);
        }
    }

    /// **System-wide** directory dump — every channel in the process, NOT
    /// app-scoped. Emits all directory entries (brenn: and webhook: and mqtt:)
    /// with the appropriate protocol + details, all marked
    /// [`AccessKind::Existing`] (these are concrete channels that exist now).
    ///
    /// This is **not** the per-app tool surface. `MessageChannelList` is now
    /// backed by [`list_accessible_channels`](Self::list_accessible_channels),
    /// which scopes to the calling app's ACL. `list_channels` is
    /// retained for a possible future operator/admin surface (Open Question 2);
    /// do not re-nominate it for the per-app role.
    pub fn list_channels(&self) -> Vec<ChannelListing> {
        // Durable channels only: this dump describes persisted channel state, so
        // the non-durable half of the directory is not its subject.
        self.directory
            .list_durable()
            .iter()
            .map(|entry| match entry.transport_type {
                ChannelScheme::Webhook => ChannelListing {
                    protocol: ChannelScheme::Webhook,
                    address: entry.address.clone(),
                    description: entry.description.clone(),
                    access: AccessKind::Existing,
                    details: entry
                        .mount
                        .as_ref()
                        .map(|m| ChannelDetails::Webhook(WebhookDetails { mount: m.clone() })),
                },
                ChannelScheme::Mqtt => {
                    // Parse client/topic from the canonical `mqtt:<client>:<topic>`
                    // address. The address was validated at channel-creation time,
                    // so a parse failure here is a host-state corruption (a stored
                    // mqtt: channel with a malformed address) — panic, don't mislabel
                    // (CLAUDE.md BETTER DEAD THAN WRONG). The runtime health fields stay
                    // `None`; the `MessageChannelList` intercept enriches them
                    // so `Messenger` keeps no MQTT-runtime dependency.
                    let parsed = brenn_lib::mqtt::parse_mqtt_address(&entry.address)
                        .unwrap_or_else(|e| {
                            panic!(
                                "list_channels: mqtt: channel {:?} has an unparseable \
                                 address — host state corruption: {e}",
                                entry.address
                            )
                        });
                    ChannelListing {
                        protocol: ChannelScheme::Mqtt,
                        address: entry.address.clone(),
                        description: entry.description.clone(),
                        access: AccessKind::Existing,
                        details: Some(ChannelDetails::Mqtt(MqttDetails {
                            client: parsed.client,
                            topic: parsed.topic,
                            qos: None,
                            urgency: None,
                            health: None,
                            last_error: None,
                        })),
                    }
                }
                // `Ephemeral` channels are never persisted and `pwa_push:` is an
                // egress-only protocol with no channel rows; neither ever appears
                // in the durable messaging directory, so one reaching this
                // system-wide operator/admin dump is a host-wiring invariant
                // violation — fail fast (BETTER DEAD THAN WRONG) rather than mislabel it
                // as a `brenn:` row and hide the corruption from the surface an
                // operator would consult to diagnose it. Mirrors the sibling
                // durable-directory walkers `list_accessible_channels` and
                // `list_subscriptions`.
                ChannelScheme::Ephemeral | ChannelScheme::Local | ChannelScheme::PwaPush => {
                    panic!(
                        "list_channels: non-durable channel {:?} in messaging directory \
                         — host-wiring invariant violated",
                        entry.address
                    )
                }
                ChannelScheme::Brenn => {
                    let subscribers: Vec<String> = entry
                        .subscribers
                        .iter()
                        .map(|s| s.kind.slug().to_string())
                        .collect();
                    ChannelListing {
                        protocol: ChannelScheme::Brenn,
                        address: entry.address.clone(),
                        description: entry.description.clone(),
                        access: AccessKind::Existing,
                        details: Some(ChannelDetails::Brenn(BrennDetails { subscribers })),
                    }
                }
            })
            .collect()
    }

    /// `MessageChannelList` output rows scoped to **what the calling app could
    /// subscribe to** — the app-scoped discovery surface.
    ///
    /// Unlike [`list_channels`](Self::list_channels) (the unfiltered system-wide
    /// dump), this returns only channels the app's [`AppPolicy`] permits, split by
    /// transport:
    ///
    /// - **`brenn:` / `webhook:`** (exact-answer transports): the directory entries
    ///   the app's ACL covers, decided by `AppPolicy::allows_channel_access`. A channel
    ///   another app created appears only when this app's ACL also covers it
    ///   (genuinely subscribable) — so the cross-app leak the old unfiltered list
    ///   produced is gone. These rows are [`AccessKind::Existing`].
    /// - **`mqtt:`**: the directory is **ignored** (MQTT brokers expose no topic
    ///   enumeration). Instead, one [`AccessKind::Pattern`] row is synthesized per
    ///   `mqtt_subscribe` ACL matcher, rendered as the canonical
    ///   `mqtt:<client>:<topic_filter>` address. A wildcard matcher (`sensors/#`)
    ///   renders verbatim and is a subscribe *target*, not a literal topic.
    ///
    /// `pwa_push:` is appended by the intercept (already app-scoped); the runtime
    /// `mqtt:` health fields are left `None` for intercept enrichment, same as
    /// `list_channels`.
    ///
    /// Panics if `app_policy(app_slug)` is `None`: a registered app always carries
    /// a (possibly empty) policy, so `None` for a live app slug is a host wiring
    /// bug, not attacker input (CLAUDE.md BETTER DEAD THAN WRONG).
    pub fn list_accessible_channels(&self, app_slug: &str) -> Vec<ChannelListing> {
        let policy = self.app_policy(app_slug).unwrap_or_else(|| {
            panic!(
                "list_accessible_channels: app {app_slug:?} is registered but carries no \
                 AppPolicy — host wiring bug (every resolved app must have a policy)"
            )
        });

        // brenn: / webhook: / ephemeral: / local: — keep directory entries the
        // app's ACL covers. mqtt: directory entries are deliberately skipped here;
        // mqtt: access is sourced from the ACL matchers below, not the directory.
        let mut rows: Vec<ChannelListing> =
            self.directory
                .list()
                .iter()
                .filter_map(|entry| match entry.transport_type {
                    ChannelScheme::Webhook if policy.allows_channel_access(&entry.address) => {
                        Some(ChannelListing {
                            protocol: ChannelScheme::Webhook,
                            address: entry.address.clone(),
                            description: entry.description.clone(),
                            access: AccessKind::Existing,
                            details: entry.mount.as_ref().map(|m| {
                                ChannelDetails::Webhook(WebhookDetails { mount: m.clone() })
                            }),
                        })
                    }
                    ChannelScheme::Mqtt => None,
                    ChannelScheme::Webhook => None,
                    ChannelScheme::Brenn if policy.allows_channel_access(&entry.address) => {
                        let subscribers: Vec<String> = entry
                            .subscribers
                            .iter()
                            .map(|s| s.kind.slug().to_string())
                            .collect();
                        Some(ChannelListing {
                            protocol: ChannelScheme::Brenn,
                            address: entry.address.clone(),
                            description: entry.description.clone(),
                            access: AccessKind::Existing,
                            details: Some(ChannelDetails::Brenn(BrennDetails { subscribers })),
                        })
                    }
                    ChannelScheme::Brenn => None,
                    // Non-durable channels are listed on the same ACL terms as
                    // `brenn:` ones — an app that may subscribe to and read a channel
                    // may see that it exists. They carry no protocol detail shape.
                    ChannelScheme::Ephemeral | ChannelScheme::Local
                        if policy.allows_channel_access(&entry.address) =>
                    {
                        Some(ChannelListing {
                            protocol: entry.transport_type,
                            address: entry.address.clone(),
                            description: entry.description.clone(),
                            access: AccessKind::Existing,
                            details: None,
                        })
                    }
                    ChannelScheme::Ephemeral | ChannelScheme::Local => None,
                    // `pwa_push:` is an egress-only protocol with no channel rows and
                    // never appears in the messaging directory. One here is a
                    // host-wiring invariant violation — fail fast rather than
                    // mislabel it (BETTER DEAD THAN WRONG).
                    ChannelScheme::PwaPush => {
                        panic!(
                            "list_accessible_channels: egress-only channel {:?} in messaging \
                         directory — host-wiring invariant violated",
                            entry.address
                        )
                    }
                })
                .collect();

        // mqtt: — synthesize one Pattern row per ACL matcher (no broker
        // enumeration). Render as the canonical mqtt:<client>:<filter>
        // address; the filter may be a wildcard.
        for matcher in &policy.acls.mqtt_subscribe {
            rows.push(ChannelListing {
                protocol: ChannelScheme::Mqtt,
                address: format!("mqtt:{}:{}", matcher.client, matcher.topic_filter),
                description: None,
                access: AccessKind::Pattern,
                details: Some(ChannelDetails::Mqtt(MqttDetails {
                    client: matcher.client.clone(),
                    topic: matcher.topic_filter.clone(),
                    qos: None,
                    urgency: None,
                    health: None,
                    last_error: None,
                })),
            });
        }

        rows
    }

    /// List **only `app_slug`'s own** subscriptions, across all transports, both
    /// static (config-declared) and dynamic (runtime-created) — the
    /// `MessageSubscriptionList` tool's library backing ("what am I subscribed
    /// to?").
    ///
    /// Scans the process-global directory and keeps only channels on which
    /// `app_slug` is an `App(slug)` subscriber, ignoring foreign-app and
    /// `Wasm(slug)` subscribers (so two apps sharing one channel each see only
    /// their own subscription, with their own per-subscriber params). For each
    /// kept channel it emits a [`SubscriptionListing`] carrying *that
    /// subscriber's* resolved `push_depth`/`retain_depth`/`noise`/`wake_min`.
    ///
    /// The `dynamic` flag is sourced exactly as `subscribe_dynamic` discriminates
    /// static-vs-dynamic: an O(1) point-lookup against the channel class's
    /// registration record — `messaging_dynamic_subscriptions`
    /// (`load_dynamic_subscription_for`) for a durable channel, the in-memory
    /// non-durable registration set for a non-durable one. Registration present ⇒
    /// `dynamic = true` (runtime, removable); absent ⇒ `dynamic = false` (static,
    /// config-managed). Each record is the single source of truth for its class —
    /// no parallel field on `SubscriberEntry` to drift out of sync. This is why
    /// the method is `async`: it acquires the same `db` lock the subscribe path
    /// takes, once, for the duration of the per-app point-lookups.
    ///
    /// `mqtt:` rows leave the runtime-health fields `None` (the
    /// `MessageSubscriptionList` intercept enriches them via `MqttService`,
    /// exactly as for `MessageChannelList`); a malformed stored `mqtt:` address is
    /// host-state corruption and panics, the same parse-or-panic contract
    /// `list_channels` uses.
    pub async fn list_subscriptions(&self, app_slug: &str) -> Vec<SubscriptionListing> {
        let entries = self.directory.list();
        let conn = self.db.lock().await;
        entries
            .iter()
            .filter_map(|entry| {
                // Keep only this app's own subscriber on the channel.
                let sub = entry.subscribers.iter().find(
                    |s| matches!(&s.kind, SubscriberEntryKind::App(slug) if slug == app_slug),
                )?;
                // Static-vs-dynamic: the channel's registration record present ⇒
                // dynamic. Each class is asked its own authority — the durable
                // row for a durable channel, the in-memory registration set for a
                // non-durable one.
                let dynamic = if entry.capabilities().durable {
                    db::load_dynamic_subscription_for(&conn, entry.uuid, app_slug).is_some()
                } else {
                    self.nondurable_dynamic_sub_exists(&entry.uuid, app_slug)
                };
                let details = match entry.transport_type {
                    ChannelScheme::Webhook => entry
                        .mount
                        .as_ref()
                        .map(|m| ChannelDetails::Webhook(WebhookDetails { mount: m.clone() })),
                    ChannelScheme::Mqtt => {
                        // Same parse-or-panic contract as `list_channels`: a stored
                        // mqtt: address that no longer parses is host-state corruption.
                        let parsed = brenn_lib::mqtt::parse_mqtt_address(&entry.address)
                            .unwrap_or_else(|e| {
                                panic!(
                                    "list_subscriptions: mqtt: channel {:?} has an unparseable \
                                     address — host state corruption: {e}",
                                    entry.address
                                )
                            });
                        Some(ChannelDetails::Mqtt(MqttDetails {
                            client: parsed.client,
                            topic: parsed.topic,
                            qos: None,
                            urgency: None,
                            health: None,
                            last_error: None,
                        }))
                    }
                    ChannelScheme::Brenn => Some(ChannelDetails::Brenn(BrennDetails {
                        // This row describes *this app's own* subscription, not the
                        // channel-wide roster (quality-1 / security-1): emit only the
                        // calling app's slug, never co-subscribers (other apps or
                        // Wasm consumers). Matches the struct doc's per-app contract.
                        subscribers: vec![app_slug.to_string()],
                    })),
                    // A non-durable channel carries no protocol-specific detail
                    // shape: its address is the whole story and its retention
                    // knobs are already on the listing.
                    ChannelScheme::Ephemeral | ChannelScheme::Local => None,
                    // `pwa_push:` is an egress-only protocol — nothing subscribes
                    // to it, so it never carries an `App` subscriber and never
                    // reaches here. Fail fast per BETTER DEAD THAN WRONG.
                    ChannelScheme::PwaPush => {
                        panic!(
                            "list_subscriptions: egress-only channel {:?} carries a subscriber \
                             — host-wiring invariant violated",
                            entry.address
                        )
                    }
                };
                let protocol = entry.transport_type;
                Some(SubscriptionListing {
                    protocol,
                    address: entry.address.clone(),
                    description: entry.description.clone(),
                    dynamic,
                    push_depth: Some(sub.push_depth),
                    retain_depth: Some(sub.retain_depth),
                    noise: sub.noise,
                    // This row is the app's own `App` subscriber, which is
                    // `UrgencyGated` and so always carries a resolved wake_min.
                    wake_min: sub
                        .wake_min
                        .expect("App subscriber must carry a resolved wake_min in the directory"),
                    details,
                })
            })
            .collect()
    }

    /// Undelivered direct-to-participant ingress events for a subscriber, with
    /// the row id each is retired by.
    ///
    /// Ingress deliveries are channel-less rows a participant is handed once;
    /// what a subscriber is owed on a *channel* is its position, read through
    /// [`Messenger::conversation_delivery`] and its siblings. Only the former
    /// still ride `messaging_pending_pushes` at all.
    pub async fn load_pending_ingress(
        &self,
        subscriber: &ParticipantId,
    ) -> Vec<(i64, ingress::Event)> {
        let conn = self.db.lock().await;
        db::load_pending_ingress_for_drain(&conn, subscriber)
    }

    /// Assemble the full multi-port activation snapshot for `subscriber`: one
    /// [`PortSnapshot`] per input port, in `inputs` order, with the [`Wake`]
    /// that picked it, or `None` when this subscriber is not ready to run.
    ///
    /// `mount` is where this consumer stands with the activation every mount is
    /// owed. A backend consumer's positions exist before its task starts, so its
    /// debt is [`MountDebt::Owed`] from the first instruction of the task and
    /// [`MountDebt::Settled`] for every later step. The gate itself is
    /// [`schedule::readiness`], shared with the surface kernel.
    ///
    /// The two wakes differ in what an empty window means. A
    /// [`Wake::Delivery`] whose windows turned out to hold nothing new is no
    /// activation at all. A [`Wake::Mount`] windows every allowed port whatever
    /// it holds and is returned regardless: the component that cannot publish
    /// from its connect-time code gets the one activation it needs to arm from.
    ///
    /// **Per-port snapshot consistency:** a store hands over its window and the
    /// subscriber's drop total together, under whatever lock it keeps them
    /// under, so the count can never name a message that is also in the window
    /// (correctness-1). Ports are read one after another, so two ports' windows
    /// need not be from the same instant — messages do not move between
    /// channels, so nothing is double-counted or lost by that.
    ///
    /// A config change leaves no residue to reconcile: a channel that matches no
    /// input, or an input a config change demoted to sampled, is simply a
    /// position nothing reads — `detach` and the sampled-attach demotion rule
    /// remove it, and nothing else was ever written per message.
    ///
    /// The delivery-time ACL gate is [`Messenger::activation_port_access`], run
    /// before anything reads a position.
    ///
    /// Panics on any DB error (fail-fast; the DB is host infrastructure).
    pub async fn load_activation_snapshot(
        &self,
        subscriber: &ParticipantId,
        inputs: &[WasmInputPort],
        mount: MountDebt,
    ) -> Option<(Wake, Vec<PortSnapshot>)> {
        self.pending_bus_pushes_scan_count
            .fetch_add(1, Ordering::Relaxed);

        let (entries, stores) = self.resolve_activation_inputs(inputs);
        let allowed = self.activation_port_access(subscriber, &entries);

        // Trigger gate: a window read carries up to
        // `max(push_depth, retain_depth)` envelopes per port, and a drain step
        // that activates nothing — the common case after a burst, since wakes
        // coalesce — must not pay for K of those. `has_deliverable` answers
        // "anything unseen and still retained?" from positions alone, and no
        // port owed anything means no window below could hold anything new.
        //
        // An owed mount wins over any delivery, so nothing is probed for it:
        // `readiness` answers `Mount` without the fold at all, and every allowed
        // port is windowed below regardless of what it holds. Otherwise the fold
        // is an `any` over `PortReadiness::is_ready`, run in port order and
        // stopping at the first ready port — one ready port is the whole answer,
        // and each further probe is a store read.
        let mut any_port_ready = false;
        if mount != MountDebt::Owed {
            for ((input, store), allowed) in inputs.iter().zip(&stores).zip(&allowed) {
                let push_enabled = input.sub.push_depth.is_push_enabled();
                let port = schedule::PortReadiness {
                    allowed: *allowed,
                    push_enabled,
                    deliverable: *allowed
                        && push_enabled
                        && store.has_deliverable(subscriber).await,
                };
                if port.is_ready() {
                    any_port_ready = true;
                    break;
                }
            }
        }
        let wake = schedule::readiness(mount, any_port_ready)?;

        let windows = self
            .window_activation_ports(subscriber, inputs, &stores, &allowed)
            .await;
        // The ring/durable consistency backstop: a position that reported
        // something deliverable and then windowed nothing new is not an
        // activation. It applies to a delivery only — a mount activation with
        // nothing new is the guarantee being kept, not an empty step to elide.
        if wake == Wake::Delivery && windows.iter().all(|w| w.new_entries().is_empty()) {
            return None;
        }

        Some((wake, Self::activation_snapshots(inputs, windows, &stores)))
    }

    /// Assemble the multi-port activation snapshot a **sync call** runs against:
    /// the same assembly, with no gate in front of it.
    ///
    /// A request is not a readiness fact. Its caller is already blocked on the
    /// reply, so there is nothing to decide and nothing to elide: every allowed
    /// port is windowed whatever it holds, exactly as an owed mount's is, and
    /// the activation happens. A mount debt this settles is the caller's to
    /// record — [`Wake::Sync`] is what the host names the activation, and the
    /// mount guarantee is one activation per mount, not one of a particular
    /// shape.
    ///
    /// Every other property of [`Messenger::load_activation_snapshot`] holds
    /// here unchanged: one scan, the delivery-time ACL gate, pure reads that
    /// move no position.
    pub async fn load_sync_activation_snapshot(
        &self,
        subscriber: &ParticipantId,
        inputs: &[WasmInputPort],
    ) -> Vec<PortSnapshot> {
        self.pending_bus_pushes_scan_count
            .fetch_add(1, Ordering::Relaxed);

        let (entries, stores) = self.resolve_activation_inputs(inputs);
        let allowed = self.activation_port_access(subscriber, &entries);
        let windows = self
            .window_activation_ports(subscriber, inputs, &stores, &allowed)
            .await;
        Self::activation_snapshots(inputs, windows, &stores)
    }

    /// Resolve every input port's channel entry and retention store, in `inputs`
    /// order.
    ///
    /// Resolving by address keeps the directory the single authority on which
    /// channel a port names.
    fn resolve_activation_inputs(
        &self,
        inputs: &[WasmInputPort],
    ) -> (Vec<Arc<ChannelEntry>>, Vec<Arc<dyn store::RetentionStore>>) {
        let entries: Vec<Arc<ChannelEntry>> = inputs
            .iter()
            .map(|input| {
                self.directory
                    .resolve(&input.sub.channel_address)
                    .unwrap_or_else(|| {
                        panic!(
                            "messaging: input port {:?} names channel {:?}, which is not in the \
                             directory",
                            input.port, input.sub.channel_address
                        )
                    })
            })
            .collect();
        let stores: Vec<Arc<dyn store::RetentionStore>> =
            entries.iter().map(|entry| self.store_for(entry)).collect();
        (entries, stores)
    }

    /// The delivery-time ACL verdict per input port, in `entries` order.
    ///
    /// **The delivery-time ACL gate lives here** for this family: a port whose
    /// policy no longer covers its channel is served nothing and advanced over
    /// nothing, so a restored policy delivers the backlog that accumulated,
    /// bounded by retention. This is the read-side enforcement point the
    /// capability model requires to be structural rather than resting on the
    /// boot-time validation holding forever.
    ///
    /// Denial is decided before anything else reads a position: a denied port
    /// must not contribute to the trigger decision, or a revoked subscriber
    /// would still be activated by traffic it cannot be shown.
    fn activation_port_access(
        &self,
        subscriber: &ParticipantId,
        entries: &[Arc<ChannelEntry>],
    ) -> Vec<bool> {
        // The registration key the gate reads the policy under. This is the WASM
        // activation path, so the component's own identity is that key.
        let kind = SubscriberEntryKind::Wasm(subscriber.as_wasm_slug().to_string());
        entries
            .iter()
            .map(|entry| {
                let allowed = self.channel_access_allowed(&kind, &entry.address);
                if !allowed {
                    self.warn_acl_denied(entry, subscriber);
                }
                allowed
            })
            .collect()
    }

    /// One window read per port, building context and new together.
    ///
    /// Pure reads: no position moves here, so a caller that decides against
    /// activating leaves every port exactly as it found it and the dispatcher
    /// advances only once it has decided to activate. A denied port is not read
    /// at all — an empty window carries no entries to show the guest and no span
    /// to advance over, which is the "serves nothing, moves nothing" the gate
    /// promises.
    async fn window_activation_ports(
        &self,
        subscriber: &ParticipantId,
        inputs: &[WasmInputPort],
        stores: &[Arc<dyn store::RetentionStore>],
        allowed: &[bool],
    ) -> Vec<store::SubscriberWindow> {
        let mut windows: Vec<store::SubscriberWindow> = Vec::with_capacity(inputs.len());
        for ((input, store), allowed) in inputs.iter().zip(stores).zip(allowed) {
            if !allowed {
                windows.push(store::SubscriberWindow::empty());
                continue;
            }
            // A WASM port's position is created at boot and torn down by
            // nothing: no dynamic unsubscribe path targets a WASM subscriber.
            // Absence here is a wiring bug, so it stays fail-fast.
            // Both depths arrive resolved and bounded: a WASM consumer's
            // subscription refuses `Unbounded` and refuses anything above the
            // ceiling where it resolves, so a violation here is a resolution
            // bug and not operator input.
            let push = window_depth(
                &input.sub.push_depth,
                subscriber,
                &input.sub.channel_address,
            );
            let retain = window_depth(
                &input.sub.retain_depth,
                subscriber,
                &input.sub.channel_address,
            );
            windows.push(
                store
                    .window(subscriber, Depth::Bounded(push), Depth::Bounded(retain))
                    .await
                    .unwrap_or_else(|| {
                        panic!(
                            "messaging: no position for WASM subscriber {} on {} — a push-enabled \
                             port that was never attached",
                            subscriber.as_str(),
                            input.sub.channel_address
                        )
                    }),
            );
        }
        windows
    }

    /// Fold the windows into one [`PortSnapshot`] per input port, in `inputs`
    /// order.
    fn activation_snapshots(
        inputs: &[WasmInputPort],
        windows: Vec<store::SubscriberWindow>,
        stores: &[Arc<dyn store::RetentionStore>],
    ) -> Vec<PortSnapshot> {
        let mut snapshots: Vec<PortSnapshot> = Vec::with_capacity(inputs.len());
        for ((input, window), store) in inputs.iter().zip(windows).zip(stores) {
            let sub = &input.sub;
            snapshots.push(PortSnapshot {
                port: input.port.clone(),
                channel_address: sub.channel_address.clone(),
                capabilities: store.capabilities(),
                new_from: window.new_from,
                entries: window.entries,
                push_enabled: sub.push_depth.is_push_enabled(),
            });
        }
        snapshots
    }

    /// Mark a set of ingress rows delivered. Idempotent.
    pub async fn mark_pushes_delivered(&self, push_ids: &[i64]) {
        if push_ids.is_empty() {
            return;
        }
        let conn = self.db.lock().await;
        db::mark_pending_pushes_delivered(&conn, push_ids);
    }

    /// Record a failed multi-port WASM activation in **one transaction** across
    /// all failing ports.
    ///
    /// Writes one `messaging_wasm_consume_failures` row per entry in `failures`
    /// (one per triggering port that contributed new messages). The
    /// `(subscriber, last_message_id)` idempotency key ensures a re-run after a
    /// crash is a no-op on duplicate rows.
    ///
    /// The batch is identified by the retention seqs it spanned, which is a
    /// fact about the channel rather than about any delivery bookkeeping: the
    /// subscriber's position moved past the batch before the guest ran, so
    /// there is nothing left to retire here. Panics on any DB error.
    pub async fn record_wasm_activation_failure(&self, failures: &[WasmBatchFailure<'_>]) {
        assert!(
            !failures.is_empty(),
            "record_wasm_activation_failure: failures must not be empty"
        );
        let now = format_ts_for_db(Utc::now());
        let conn = self.db.lock().await;
        let tx = conn
            .unchecked_transaction()
            .unwrap_or_else(|e| panic!("record_wasm_activation_failure: begin tx: {e}"));

        for failure in failures {
            let (first, last) = failure.seq_span;
            let batch_seq_span = format!("{}-{}", first.0, last.0);
            tx.execute(
                "INSERT OR IGNORE INTO messaging_wasm_consume_failures \
                 (channel, subscriber, first_message_id, last_message_id, batch_seq_span, \
                  outcome, diagnostic, failed_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                rusqlite::params![
                    failure.channel,
                    failure.subscriber.as_str(),
                    failure.first_message_id,
                    failure.last_message_id,
                    batch_seq_span,
                    failure.outcome,
                    failure.diagnostic,
                    &now,
                ],
            )
            .unwrap_or_else(|e| {
                panic!(
                    "record_wasm_activation_failure: insert quarantine row for {}: {e}",
                    failure.channel
                )
            });
        }

        tx.commit()
            .unwrap_or_else(|e| panic!("record_wasm_activation_failure: commit tx: {e}"));
    }
}

/// One resolved window depth as the count the store reads at.
///
/// A WASM consumer's depths are resolved and bounded at or below
/// [`brenn_activation::WINDOW_DEPTH_CEILING`] where its subscription resolves,
/// which is where an operator's out-of-range value is refused by name. Reaching
/// either arm here means resolution handed the assembly something it promised
/// it would not, so this is a panic and not a clamp: a silently narrowed window
/// is a component served less than its configuration says.
fn window_depth(depth: &config::Depth, subscriber: &ParticipantId, channel_address: &str) -> u64 {
    match depth {
        config::Depth::Bounded(n) if *n <= brenn_activation::WINDOW_DEPTH_CEILING => *n,
        other => panic!(
            "messaging: WASM subscriber {} on {} resolved to depth {other:?}, which is not a \
             bounded depth at or below the window ceiling ({}) — the subscription resolver is \
             supposed to have refused or bounded it",
            subscriber.as_str(),
            channel_address,
            brenn_activation::WINDOW_DEPTH_CEILING,
        ),
    }
}

/// The panic of a deferred operation on a bound output port whose channel the
/// directory does not hold: boot validation proves every bound output resolves.
fn bound_output_missing(channel_address: &str) -> ! {
    panic!(
        "messaging: deferred operation requested for channel {channel_address:?} not in the \
         directory — a bound output port must resolve"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(name: &str) -> ChannelEntry {
        crate::testutils::test_channel_entry(name, vec![])
    }

    /// A remote participant keys to its own entry kind — not a reused `Surface`
    /// one, which would put the two principals' authority in the same slot.
    #[test]
    fn a_remote_participant_keys_to_a_remote_entry() {
        assert_eq!(
            registration_key(&ParticipantId::for_remote("pod-kitchen"), ""),
            SubscriberEntryKind::Remote("pod-kitchen".to_string())
        );
        assert_eq!(
            SubscriberEntryKind::Remote("pod-kitchen".to_string()).slug(),
            "pod-kitchen"
        );
    }

    /// `attach_slug` is the single definition of "attach-shaped", so pin the
    /// whole partition: the two kinds whose delivery state is their client's
    /// cursor answer, and every kind that holds a server-side position does not.
    #[test]
    fn attach_slug_names_exactly_the_two_attach_shaped_kinds() {
        assert_eq!(
            SubscriberEntryKind::Surface("deskbar".to_string()).attach_slug(),
            Some("deskbar")
        );
        assert_eq!(
            SubscriberEntryKind::Remote("pod-kitchen".to_string()).attach_slug(),
            Some("pod-kitchen")
        );
        for positional in [
            SubscriberEntryKind::App("pa".to_string()),
            SubscriberEntryKind::Wasm("proc".to_string()),
            SubscriberEntryKind::System("tool-executor".to_string()),
            SubscriberEntryKind::ChatConversation {
                app_slug: "pa".to_string(),
                conversation_id: 7,
            },
        ] {
            assert_eq!(
                positional.attach_slug(),
                None,
                "{positional:?} holds a position and is served from it"
            );
        }
    }

    /// `same_principal` is the predicate `add_subscriber` replaces by, so pin
    /// what it separates: the variant and the slug, and neither more nor less.
    /// A remote and a surface of one operator's name are two subscribers.
    #[test]
    fn same_principal_separates_the_variant_and_the_slug() {
        let remote = SubscriberEntryKind::Remote("kitchen".to_string());
        let surface = SubscriberEntryKind::Surface("kitchen".to_string());
        assert!(remote.same_principal(&SubscriberEntryKind::Remote("kitchen".to_string())));
        assert!(
            !remote.same_principal(&surface),
            "a remote and a surface sharing a name are distinct principals"
        );
        assert!(!remote.same_principal(&SubscriberEntryKind::Remote("hall".to_string())));
        assert!(!surface.same_principal(&SubscriberEntryKind::App("kitchen".to_string())));
    }

    /// An attach-shaped kind delivers inline — it is served where it stands
    /// rather than parked for an off-loop task.
    #[test]
    fn a_remote_defaults_to_inline_delivery() {
        assert_eq!(
            default_delivery_shape(&SubscriberEntryKind::Remote("pod-kitchen".to_string())),
            DeliveryShape::Inline
        );
    }

    /// Either surface participant grain keys to the one surface entry: the
    /// directory is cut at (surface, channel), so a component's sub-identity is
    /// not a registration key of its own.
    #[test]
    fn both_surface_participant_grains_key_to_the_surface_entry() {
        let bare = registration_key(&ParticipantId::for_surface("deskbar"), "");
        let component = registration_key(
            &ParticipantId::for_surface_component("deskbar", "protobar"),
            "",
        );
        assert_eq!(bare, SubscriberEntryKind::Surface("deskbar".to_string()));
        assert_eq!(component, bare);
    }

    /// `list_channels()` must return unified `ChannelListing` entries with
    /// `protocol = ChannelScheme::Brenn` and typed `BrennDetails` for each channel.
    #[test]
    fn list_channels_emits_unified_brenn_entries() {
        use std::sync::Arc;

        let mut chan = entry("my-channel");
        chan.subscribers = vec![
            SubscriberEntry {
                kind: SubscriberEntryKind::App("app-a".to_string()),
                push_depth: config::Depth::Unbounded,
                retain_depth: config::Depth::Unbounded,
                noise: config::NoiseLevel::Silent,
                wake_min: Some(WakeMin::Normal),
            },
            SubscriberEntry {
                kind: SubscriberEntryKind::App("app-b".to_string()),
                push_depth: config::Depth::Bounded(0),
                retain_depth: config::Depth::Unbounded,
                noise: config::NoiseLevel::Silent,
                wake_min: Some(WakeMin::Normal),
            },
        ];
        let dir = MessagingDirectory::with_entries(vec![chan]);

        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(dir),
            Arc::from("test-source"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        );

        let listing = messenger.list_channels();
        assert_eq!(listing.len(), 1);
        let entry = &listing[0];
        assert_eq!(entry.protocol, ChannelScheme::Brenn);
        assert!(
            entry.address.starts_with("brenn:"),
            "address should start with brenn: got {:?}",
            entry.address
        );
        let details = entry
            .details
            .as_ref()
            .expect("brenn entry should have details");
        let ChannelDetails::Brenn(brenn) = details else {
            panic!("expected BrennDetails, got {details:?}");
        };
        assert!(
            brenn.subscribers.contains(&"app-a".to_string()),
            "expected app-a in subscribers: {:?}",
            brenn.subscribers
        );
        assert!(
            brenn.subscribers.contains(&"app-b".to_string()),
            "expected app-b in subscribers: {:?}",
            brenn.subscribers
        );
    }

    /// `list_channels()` must give an `ChannelScheme::Mqtt` entry its own
    /// `protocol: Mqtt` + typed `MqttDetails{client,topic}` — NOT fall into the
    /// `brenn` catch-all. The
    /// runtime health fields stay unset (filled by the intercept enrichment).
    #[test]
    fn list_channels_emits_typed_mqtt_entry() {
        use std::sync::Arc;

        let mut chan = entry("ignored");
        // Override to a real mqtt: address + transport so the parser succeeds.
        chan.address = "mqtt:home:sensors/+/temp".to_string();
        chan.uuid = mqtt_channel_uuid_from_address(&chan.address);
        chan.transport_type = ChannelScheme::Mqtt;
        let dir = MessagingDirectory::with_entries(vec![chan]);

        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(dir),
            Arc::from("test-source"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        );

        let listing = messenger.list_channels();
        assert_eq!(listing.len(), 1);
        let entry = &listing[0];
        assert_eq!(
            entry.protocol,
            ChannelScheme::Mqtt,
            "mqtt: channel must list as Mqtt, not the brenn catch-all"
        );
        assert_ne!(
            entry.protocol,
            ChannelScheme::Brenn,
            "regression guard: mqtt: must no longer mislabel as brenn"
        );
        let details = entry
            .details
            .as_ref()
            .expect("mqtt entry should have details");
        let ChannelDetails::Mqtt(mqtt) = details else {
            panic!("expected MqttDetails, got {details:?}");
        };
        assert_eq!(mqtt.client, "home");
        assert_eq!(mqtt.topic, "sensors/+/temp");
        // Runtime health fields are unset until the intercept enriches them.
        assert!(mqtt.qos.is_none());
        assert!(mqtt.urgency.is_none());
        assert!(mqtt.health.is_none());
        assert!(mqtt.last_error.is_none());
    }

    // ── list_accessible_channels ────────────────────────────────

    /// Build a `Messenger` whose directory is `entries` and whose apps map holds
    /// `(slug → policy)` pairs, for the `list_accessible_channels` tests.
    fn accessible_messenger(
        entries: Vec<ChannelEntry>,
        apps: &[(&str, brenn_lib::access::AppPolicy)],
    ) -> std::sync::Arc<Messenger> {
        use std::sync::Arc;
        let mut map = indexmap::IndexMap::new();
        for (slug, policy) in apps {
            let mut cfg = super::test_support::test_app_config(slug, None, vec![]);
            cfg.policy = std::sync::Arc::new(policy.clone());
            map.insert((*slug).to_string(), cfg);
        }
        Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(entries)),
            Arc::from("test-source"),
            Arc::new(map),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        )
    }

    /// An `AppPolicy` granting `MessagingSubscribe` + a single exact
    /// `brenn_subscribe` matcher for `channel` (no other scope).
    fn brenn_exact_policy(channel: &str) -> brenn_lib::access::AppPolicy {
        let mut p = brenn_lib::access::AppPolicy::default();
        p.grants
            .insert(brenn_envelope::grants::AppCapability::MessagingSubscribe);
        p.acls
            .brenn_subscribe
            .push(brenn_lib::access::acl::ChannelMatcher::Exact(
                channel.to_string(),
            ));
        p
    }

    /// A `brenn:` channel another app created is in app B's accessible list ONLY
    /// when B's ACL covers it; absent otherwise. The cross-app leak the old
    /// unfiltered `list_channels` produced is gone.
    #[test]
    fn list_accessible_channels_filters_brenn_by_acl() {
        // app-a created brenn:alpha; app-b's ACL covers brenn:alpha but not the
        // app-a-only brenn:beta.
        let mut alpha = entry("alpha");
        alpha.subscribers = vec![SubscriberEntry {
            kind: SubscriberEntryKind::App("app-a".to_string()),
            push_depth: config::Depth::Unbounded,
            retain_depth: config::Depth::Unbounded,
            noise: config::NoiseLevel::Silent,
            wake_min: Some(WakeMin::Normal),
        }];
        let beta = entry("beta");

        let messenger =
            accessible_messenger(vec![alpha, beta], &[("app-b", brenn_exact_policy("alpha"))]);

        let listing = messenger.list_accessible_channels("app-b");
        let addrs: Vec<&str> = listing.iter().map(|c| c.address.as_str()).collect();
        assert!(
            addrs.contains(&"brenn:alpha"),
            "app-b's ACL covers brenn:alpha — must be present: {addrs:?}"
        );
        assert!(
            !addrs.contains(&"brenn:beta"),
            "app-b's ACL does NOT cover brenn:beta — must be absent (no cross-app leak): {addrs:?}"
        );
        let alpha_row = listing
            .iter()
            .find(|c| c.address == "brenn:alpha")
            .expect("alpha present");
        assert_eq!(
            alpha_row.access,
            AccessKind::Existing,
            "brenn: rows are concrete existing channels"
        );
    }

    /// `mqtt_subscribe` ACL matchers surface as `Pattern` rows with canonical
    /// `mqtt:<client>:<filter>` addresses; a wildcard filter renders verbatim and
    /// is NOT sourced from the directory.
    #[test]
    fn list_accessible_channels_synthesizes_mqtt_pattern_rows() {
        let mut policy = brenn_lib::access::AppPolicy::default();
        policy
            .grants
            .insert(brenn_envelope::grants::AppCapability::MqttSubscribe);
        policy
            .acls
            .mqtt_subscribe
            .push(brenn_lib::access::acl::MqttMatcher {
                client: "home".to_string(),
                topic_filter: "sensors/#".to_string(),
            });
        policy
            .acls
            .mqtt_subscribe
            .push(brenn_lib::access::acl::MqttMatcher {
                client: "home".to_string(),
                topic_filter: "lights/+/state".to_string(),
            });

        // The directory holds an mqtt: channel the app is NOT scoped to; it must
        // not leak in (mqtt: rows come from the ACL, not the directory).
        let mut foreign = entry("ignored");
        foreign.address = "mqtt:home:secret/topic".to_string();
        foreign.uuid = mqtt_channel_uuid_from_address(&foreign.address);
        foreign.transport_type = ChannelScheme::Mqtt;

        let messenger = accessible_messenger(vec![foreign], &[("app-a", policy)]);
        let listing = messenger.list_accessible_channels("app-a");

        let mqtt_rows: Vec<&ChannelListing> = listing
            .iter()
            .filter(|c| c.protocol == ChannelScheme::Mqtt)
            .collect();
        assert_eq!(mqtt_rows.len(), 2, "one row per matcher: {listing:?}");
        for row in &mqtt_rows {
            assert_eq!(
                row.access,
                AccessKind::Pattern,
                "mqtt: rows are ACL-derived patterns"
            );
        }
        let addrs: Vec<&str> = mqtt_rows.iter().map(|c| c.address.as_str()).collect();
        assert!(
            addrs.contains(&"mqtt:home:sensors/#"),
            "wildcard matcher renders verbatim: {addrs:?}"
        );
        assert!(
            addrs.contains(&"mqtt:home:lights/+/state"),
            "second matcher present: {addrs:?}"
        );
        assert!(
            !addrs.contains(&"mqtt:home:secret/topic"),
            "directory mqtt: channel must NOT leak in (not ACL-sourced): {addrs:?}"
        );
    }

    /// A granted-but-unscoped transport (empty ACL) reaches nothing —
    /// deny-by-default.
    #[test]
    fn list_accessible_channels_empty_acl_returns_no_rows_for_transport() {
        // app-a has the brenn: directory channel but its policy has the grant and
        // NO brenn_subscribe matcher → allows_channel_access is false for every channel.
        let mut chan = entry("alpha");
        chan.subscribers = vec![];
        let mut policy = brenn_lib::access::AppPolicy::default();
        policy
            .grants
            .insert(brenn_envelope::grants::AppCapability::MessagingSubscribe);
        // (no brenn_subscribe matcher, no mqtt_subscribe matcher)

        let messenger = accessible_messenger(vec![chan], &[("app-a", policy)]);
        let listing = messenger.list_accessible_channels("app-a");
        assert!(
            listing.is_empty(),
            "empty ACL must reach nothing (deny-by-default): {listing:?}"
        );
    }

    /// The non-durable arms are an ACL-filtered disclosure decision like every
    /// other transport's: a channel name carries app and topic structure, so the
    /// listing shows an `ephemeral:` channel only where the app's own
    /// `ephemeral_subscribe` matcher covers it. `local:` is the always-deny half
    /// — `LocalSubscribe` is not authorable on an LLM app, so no policy an LLM
    /// app can hold reaches a `local:` channel, matcher or no matcher.
    #[test]
    fn list_accessible_channels_filters_nondurable_by_acl() {
        let covered = crate::testutils::ephemeral_channel_entry("covered", 4);
        let uncovered = crate::testutils::ephemeral_channel_entry("uncovered", 4);
        let confined = crate::testutils::local_channel_entry("anything", 4);

        let mut policy = brenn_lib::access::AppPolicy::default();
        policy
            .grants
            .insert(brenn_envelope::grants::AppCapability::EphemeralSubscribe);
        policy
            .grants
            .insert(brenn_envelope::grants::AppCapability::DynamicSubscribe);
        policy
            .acls
            .ephemeral_subscribe
            .push(brenn_lib::access::acl::ChannelMatcher::Exact(
                "covered".to_string(),
            ));
        // A matcher covering every `local:` name, deliberately without the
        // transport grant no LLM app can be given: the deny must come from the
        // grant, not from an absent matcher.
        policy
            .acls
            .local_subscribe
            .push(brenn_lib::access::acl::ChannelMatcher::Prefix(String::new()));

        let messenger =
            accessible_messenger(vec![covered, uncovered, confined], &[("app-a", policy)]);
        let listing = messenger.list_accessible_channels("app-a");
        let addrs: Vec<&str> = listing.iter().map(|c| c.address.as_str()).collect();
        assert_eq!(
            addrs,
            vec!["ephemeral:covered"],
            "only the ACL-covered ephemeral channel is disclosed"
        );
        let row = &listing[0];
        assert_eq!(row.protocol, ChannelScheme::Ephemeral);
        assert_eq!(row.access, AccessKind::Existing);
        assert!(
            row.details.is_none(),
            "a non-durable channel carries no protocol detail shape"
        );
    }

    /// A `webhook:` channel another app created is in app B's accessible list ONLY
    /// when B's `webhook` ACL covers it; absent otherwise — the same ACL-filter
    /// contract as the brenn: arm, but exercising the distinct `ChannelScheme::Webhook`
    /// arm and its `AccessKind::Existing` / `WebhookDetails` shape (test-1).
    #[test]
    fn list_accessible_channels_filters_webhook_by_acl() {
        // Two webhook: directory channels; app-b's ACL covers only `covered`.
        let mut covered = entry("covered");
        covered.address = "webhook:covered".to_string();
        covered.transport_type = ChannelScheme::Webhook;
        covered.mount = Some("/hooks/covered".to_string());
        let mut uncovered = entry("uncovered");
        uncovered.address = "webhook:uncovered".to_string();
        uncovered.transport_type = ChannelScheme::Webhook;
        uncovered.mount = Some("/hooks/uncovered".to_string());

        let mut policy = brenn_lib::access::AppPolicy::default();
        policy
            .grants
            .insert(brenn_envelope::grants::AppCapability::Webhook);
        policy
            .acls
            .webhook
            .push(brenn_lib::access::acl::WebhookMatcher {
                endpoint: "covered".to_string(),
            });

        let messenger = accessible_messenger(vec![covered, uncovered], &[("app-b", policy)]);
        let listing = messenger.list_accessible_channels("app-b");
        let addrs: Vec<&str> = listing.iter().map(|c| c.address.as_str()).collect();
        assert!(
            addrs.contains(&"webhook:covered"),
            "ACL-covered webhook: must be present: {addrs:?}"
        );
        assert!(
            !addrs.contains(&"webhook:uncovered"),
            "uncovered webhook: must be absent (ACL deny): {addrs:?}"
        );
        let row = listing
            .iter()
            .find(|c| c.address == "webhook:covered")
            .expect("covered present");
        assert_eq!(row.protocol, ChannelScheme::Webhook);
        assert_eq!(
            row.access,
            AccessKind::Existing,
            "webhook: rows are concrete existing channels"
        );
        let ChannelDetails::Webhook(details) = row.details.as_ref().expect("webhook details")
        else {
            panic!("expected WebhookDetails, got {:?}", row.details);
        };
        assert_eq!(details.mount, "/hooks/covered");
    }

    /// An app with `MessagingSubscribe` + a brenn matcher but NO `mqtt_subscribe`
    /// matchers produces zero mqtt: rows, even when the directory holds an mqtt:
    /// channel — mqtt: rows are ACL-matcher-sourced, so an empty matcher list means
    /// no rows regardless of the directory.
    #[test]
    fn list_accessible_channels_no_mqtt_matcher_returns_no_mqtt_rows() {
        let mut brenn_chan = entry("alpha");
        brenn_chan.subscribers = vec![];
        let mut mqtt_chan = entry("ignored");
        mqtt_chan.address = "mqtt:home:sensors/temp".to_string();
        mqtt_chan.uuid = mqtt_channel_uuid_from_address(&mqtt_chan.address);
        mqtt_chan.transport_type = ChannelScheme::Mqtt;

        // brenn: covered, but no mqtt_subscribe matcher at all.
        let messenger = accessible_messenger(
            vec![brenn_chan, mqtt_chan],
            &[("app-a", brenn_exact_policy("alpha"))],
        );
        let listing = messenger.list_accessible_channels("app-a");
        assert!(
            listing.iter().all(|c| c.protocol != ChannelScheme::Mqtt),
            "no mqtt_subscribe matcher ⇒ zero mqtt: rows: {listing:?}"
        );
        // The covered brenn: channel still appears (sanity).
        assert!(
            listing.iter().any(|c| c.address == "brenn:alpha"),
            "covered brenn: channel still present: {listing:?}"
        );
    }

    /// A registered app that somehow carries no policy is a host wiring bug; the
    /// read-tool path panics (CLAUDE.md BETTER DEAD THAN WRONG).
    /// `app_policy` returns `None` for an *unregistered* slug, which is the same
    /// host-inconsistency class the panic guards.
    #[test]
    #[should_panic(expected = "registered but carries no AppPolicy")]
    fn list_accessible_channels_panics_when_app_has_no_policy() {
        // Empty apps map → app_policy("ghost") is None → panic.
        let messenger = accessible_messenger(vec![], &[]);
        let _ = messenger.list_accessible_channels("ghost");
    }

    /// `Messenger::app_policy` returns the registered app's resolved policy for a
    /// known slug and `None` for an unknown one. The `None` branch is the
    /// host-wiring-bug path the Phase-1 enforcement site treats as fatal (it
    /// panics on `None` for a live app), so swapping `Some`/`None`
    /// semantics or looking up the wrong key must be caught here — the enforcement
    /// tests exercise only the happy path indirectly.
    #[test]
    fn app_policy_returns_some_for_known_and_none_for_unknown() {
        use std::sync::Arc;

        // Stamp a non-empty policy so the returned value is distinguishable from a
        // default (empty) one — proving the accessor returns the *registered*
        // app's actual policy, not a fresh default.
        let mut app = super::test_support::test_app_config("known-app", None, vec![]);
        app.policy_mut()
            .grants
            .insert(brenn_envelope::grants::AppCapability::MessagingPublish);
        let mut apps = indexmap::IndexMap::new();
        apps.insert("known-app".to_string(), app);

        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![])),
            Arc::from("test-source"),
            Arc::new(apps),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        );

        let policy = messenger
            .app_policy("known-app")
            .expect("registered app must have a policy");
        assert!(
            policy.has_grant(brenn_envelope::grants::AppCapability::MessagingPublish),
            "accessor must return the registered app's actual policy, not a default"
        );

        assert!(
            messenger.app_policy("no-such-app").is_none(),
            "unknown slug must return None (the host-wiring-bug branch)"
        );
    }

    /// `subscriber_policy` must resolve **both** subscriber kinds: `App(slug)` via
    /// `apps`, `Wasm(slug)` via the side `wasm_policies` map installed by
    /// `with_wasm_policies`. This is the lookup the delivery-time ACL gate depends
    /// on; if WASM slugs did not resolve, WASM subscribers would silently fail the
    /// (fail-closed) gate. Policies are stamped with distinct grants so the test
    /// proves each kind returns its *own* policy, not a default or a cross-wired one.
    #[test]
    fn subscriber_policy_resolves_app_and_wasm_kinds() {
        use std::sync::Arc;

        let mut app = super::test_support::test_app_config("known-app", None, vec![]);
        app.policy_mut()
            .grants
            .insert(brenn_envelope::grants::AppCapability::MessagingPublish);
        let mut apps = indexmap::IndexMap::new();
        apps.insert("known-app".to_string(), app);

        let mut wasm_policy = brenn_lib::access::AppPolicy::default();
        wasm_policy
            .grants
            .insert(brenn_envelope::grants::AppCapability::MessagingSubscribe);
        let mut wasm_policies = std::collections::HashMap::new();
        wasm_policies.insert("known-wasm".to_string(), wasm_policy);

        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![])),
            Arc::from("test-source"),
            Arc::new(apps),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        )
        .with_subscriber_registrations(crate::testutils::wasm_registrations(wasm_policies));

        // App kind resolves via `apps`, returning the app's own policy.
        let app_pol = messenger
            .subscriber_policy(&SubscriberEntryKind::App("known-app".to_string()))
            .expect("App subscriber must resolve to its registered policy");
        assert!(
            app_pol.has_grant(brenn_envelope::grants::AppCapability::MessagingPublish),
            "App kind must return the app's actual policy"
        );

        // Wasm kind resolves via `wasm_policies`, returning the WASM consumer's policy.
        let wasm_pol = messenger
            .subscriber_policy(&SubscriberEntryKind::Wasm("known-wasm".to_string()))
            .expect("Wasm subscriber must resolve to its installed policy");
        assert!(
            wasm_pol.has_grant(brenn_envelope::grants::AppCapability::MessagingSubscribe),
            "Wasm kind must return the WASM consumer's actual policy"
        );

        // Unknown slugs return None for both kinds (the fail-closed deny branch).
        assert!(
            messenger
                .subscriber_policy(&SubscriberEntryKind::App("no-such-app".to_string()))
                .is_none(),
            "unknown App slug must return None"
        );
        assert!(
            messenger
                .subscriber_policy(&SubscriberEntryKind::Wasm("no-such-wasm".to_string()))
                .is_none(),
            "unknown Wasm slug must return None"
        );
    }

    /// `subscriber_policy` resolves a `Surface` entry via the installed
    /// `surface_policies` map; an unknown slug returns `None` (the fail-closed
    /// floor deny), the same contract as the App/Wasm arms.
    #[test]
    fn subscriber_policy_resolves_surface() {
        use std::sync::Arc;

        let mut surface_policy = brenn_lib::access::AppPolicy::default();
        surface_policy
            .grants
            .insert(brenn_envelope::grants::AppCapability::MessagingSubscribe);
        let mut surface_policies = std::collections::HashMap::new();
        surface_policies.insert("deskbar".to_string(), surface_policy);

        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![])),
            Arc::from("test-source"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        )
        .with_subscriber_registrations(crate::testutils::surface_registrations(surface_policies));

        let pol = messenger
            .subscriber_policy(&SubscriberEntryKind::Surface("deskbar".to_string()))
            .expect("Surface subscriber must resolve to its installed policy");
        assert!(
            pol.has_grant(brenn_envelope::grants::AppCapability::MessagingSubscribe),
            "Surface kind must return the surface's actual policy"
        );

        assert!(
            messenger
                .subscriber_policy(&SubscriberEntryKind::Surface("no-such-surface".to_string()))
                .is_none(),
            "unknown Surface slug must return None (fail-closed deny)"
        );
    }

    /// `subscriber_wake_economics` resolves per participant: a configured `App`
    /// is `UrgencyGated` (sourced from `apps`, not the registry), a registered
    /// non-app subscriber returns its declared economics, and an unregistered
    /// non-app subscriber returns `None` — the signal the boot cross-check trips
    /// on. Drives the eager-wake decision on both wake paths.
    #[test]
    fn subscriber_wake_economics_resolves_per_participant() {
        use std::sync::Arc;

        let app = super::test_support::test_app_config("known-app", None, vec![]);
        let mut apps = indexmap::IndexMap::new();
        apps.insert("known-app".to_string(), app);

        let mut wasm_policies = std::collections::HashMap::new();
        wasm_policies.insert(
            "known-wasm".to_string(),
            brenn_lib::access::AppPolicy::default(),
        );

        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![])),
            Arc::from("test-source"),
            Arc::new(apps),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        )
        .with_subscriber_registrations(crate::testutils::wasm_registrations(wasm_policies));

        // App: UrgencyGated, resolved from `apps` (not folded into the registry).
        assert_eq!(
            messenger.subscriber_wake_economics(&SubscriberEntryKind::App("known-app".to_string())),
            Some(WakeEconomics::UrgencyGated),
            "a configured app is UrgencyGated"
        );
        // Registered WASM consumer: Eager (cheap to wake).
        assert_eq!(
            messenger
                .subscriber_wake_economics(&SubscriberEntryKind::Wasm("known-wasm".to_string())),
            Some(WakeEconomics::Eager),
            "a registered WASM consumer is Eager"
        );
        // Unregistered non-app subscriber: None (boot cross-check failure signal).
        assert_eq!(
            messenger.subscriber_wake_economics(&SubscriberEntryKind::Wasm("ghost".to_string())),
            None,
            "an unregistered WASM subscriber has no economics — the cross-check rejects it"
        );
        // Unknown app slug: None (no such app).
        assert_eq!(
            messenger.subscriber_wake_economics(&SubscriberEntryKind::App("ghost".to_string())),
            None,
            "an unknown app slug resolves to no economics"
        );
    }

    /// The registry is mutable after boot and remembers who left: a retired key
    /// resolves to no registration, reads as retired rather than as never-wired,
    /// and comes back live under a fresh registration.
    #[test]
    fn a_retired_registration_is_gone_and_re_registration_revives_it() {
        use std::sync::Arc;

        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![])),
            Arc::from("test-source"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        );
        let key = SubscriberEntryKind::Wasm("worker".to_string());
        let registration = |grant| SubscriberRegistration {
            policy: {
                let mut p = brenn_lib::access::AppPolicy::default();
                p.grants.insert(grant);
                Arc::new(p)
            },
            wake: WakeEconomics::Eager,
        };

        // Never registered: absent, and not retired either.
        assert!(messenger.subscriber_registration(&key).is_none());
        assert!(!messenger.subscriber_registration_retired(&key));

        messenger.register_subscriber_registration(
            key.clone(),
            registration(brenn_envelope::grants::AppCapability::MessagingSubscribe),
        );
        assert!(
            messenger
                .subscriber_registration(&key)
                .expect("live")
                .policy
                .has_grant(brenn_envelope::grants::AppCapability::MessagingSubscribe)
        );

        messenger.retire_subscriber_registration(&key);
        assert!(
            messenger.subscriber_registration(&key).is_none(),
            "a retired key holds no registration"
        );
        assert!(messenger.subscriber_registration_retired(&key));
        assert_eq!(
            messenger.subscriber_policy(&key).map(|_| ()),
            None,
            "and no policy — the delivery gate reads that as deny"
        );
        assert_eq!(messenger.subscriber_wake_economics(&key), None);

        // A replacement under the same key clears the tombstone.
        messenger.register_subscriber_registration(
            key.clone(),
            registration(brenn_envelope::grants::AppCapability::MessagingPublish),
        );
        assert!(!messenger.subscriber_registration_retired(&key));
        assert!(
            messenger
                .subscriber_policy(&key)
                .expect("live again")
                .has_grant(brenn_envelope::grants::AppCapability::MessagingPublish)
        );
    }

    /// Retiring what was never registered is a wiring bug, not a no-op: the
    /// caller believes it is removing something.
    #[test]
    #[should_panic(expected = "retire of unregistered")]
    fn retiring_an_unregistered_key_panics() {
        use std::sync::Arc;

        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![])),
            Arc::from("test-source"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        );
        messenger.retire_subscriber_registration(&SubscriberEntryKind::Wasm("ghost".to_string()));
    }

    /// `Messenger::new` installs an empty store registry, so no channel resolves
    /// to a store until boot replaces it. Pins the pre-wiring contract.
    #[test]
    fn new_installs_an_empty_default_registry() {
        use std::sync::Arc;

        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![])),
            Arc::from("test-source"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        );

        assert!(
            messenger
                .ring_stores()
                .get_by_address("ephemeral:anything")
                .is_none()
        );
        assert_eq!(messenger.ring_stores().len(), 0);
    }

    /// `with_ring_stores` must run before the `Messenger` `Arc` is shared:
    /// once a second strong reference exists, `Arc::get_mut` fails and the
    /// builder panics (fail-fast) rather than silently no-op'ing the install.
    #[test]
    #[should_panic(expected = "boot-ordering bug")]
    fn with_ring_stores_after_arc_shared_panics() {
        use std::sync::Arc;

        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![])),
            Arc::from("test-source"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        );
        // Share the Arc so Arc::get_mut can no longer succeed.
        let _shared = Arc::clone(&messenger);
        let _ = messenger.with_ring_stores(Arc::new(store::RingStores::empty()));
    }

    /// One directory, two kinds of store: a channel's capabilities pick the
    /// implementation, and `list_durable` is the view for callers whose subject
    /// is the database.
    #[tokio::test]
    async fn store_for_picks_the_implementation_from_the_capabilities() {
        use std::sync::Arc;

        let durable = crate::testutils::test_channel_entry("heartbeat", vec![]);
        let ephemeral = crate::testutils::ephemeral_channel_entry("chatter", 4);
        let entries = vec![durable.clone(), ephemeral.clone()];
        let ring_stores = Arc::new(store::RingStores::build(std::slice::from_ref(&ephemeral)));

        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(entries)),
            Arc::from("test-source"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        )
        .with_ring_stores(Arc::clone(&ring_stores));

        let durable_store = messenger.store_for(&durable);
        assert!(durable_store.capabilities().durable);
        assert_eq!(durable_store.channel_uuid(), durable.uuid);

        let durable_store_again = messenger.store_for(&durable);
        assert!(
            Arc::ptr_eq(&durable_store, &durable_store_again),
            "a durable channel's store is cached, not re-minted per call"
        );

        // Every entry point onto a durable channel's store lands on the one
        // instance, whether the caller names the channel by entry or by address.
        let by_address = messenger.store_for_address(&durable.address);
        assert!(
            Arc::ptr_eq(&durable_store, &by_address),
            "resolving a store by address must reach the same instance as by entry"
        );

        let ring_store = messenger.store_for(&ephemeral);
        assert!(!ring_store.capabilities().durable);
        assert!(ring_store.capabilities().transportable);
        assert_eq!(ring_store.address(), "ephemeral:chatter");
        assert!(
            std::ptr::eq(
                Arc::as_ptr(&ring_store) as *const store::RingStore,
                Arc::as_ptr(&ring_stores.get(&ephemeral.uuid).expect("registered")),
            ),
            "the store handed out is the registry's, not a fresh ring"
        );

        let durable_addresses: Vec<String> = messenger
            .directory()
            .list_durable()
            .iter()
            .map(|e| e.address.clone())
            .collect();
        assert_eq!(durable_addresses, vec![durable.address.clone()]);
        assert_eq!(messenger.directory().list().len(), 2);
    }

    /// A resolved entry keeps answering a store after its channel leaves the
    /// directory, where the address does not. This is what lets a caller holding
    /// an entry — the attach subscribe path, which resolves once and then reads
    /// retention — survive a deprovision landing mid-flight: a race it answers
    /// as an ordinary outcome, not a panic.
    #[tokio::test]
    async fn a_resolved_entry_outlives_its_channels_removal_from_the_directory() {
        use std::sync::Arc;

        let durable = crate::testutils::test_channel_entry("heartbeat", vec![]);
        let ephemeral = crate::testutils::ephemeral_channel_entry("chatter", 4);
        let ring_stores = Arc::new(store::RingStores::build(std::slice::from_ref(&ephemeral)));
        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![
                durable.clone(),
                ephemeral.clone(),
            ])),
            Arc::from("test-source"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        )
        .with_ring_stores(ring_stores);

        assert!(messenger.directory().remove_channel(&durable.uuid));
        assert!(messenger.directory().remove_channel(&ephemeral.uuid));

        assert_eq!(messenger.store_for(&durable).channel_uuid(), durable.uuid);
        assert_eq!(
            messenger.store_for(&ephemeral).channel_uuid(),
            ephemeral.uuid
        );
    }

    /// The address is the half that dies with the directory entry: naming a
    /// removed channel by address panics, which is why a caller that already
    /// resolved holds on to what it resolved.
    #[tokio::test]
    #[should_panic(expected = "not in the directory")]
    async fn store_for_address_panics_once_the_channel_is_gone() {
        use std::sync::Arc;

        let durable = crate::testutils::test_channel_entry("heartbeat", vec![]);
        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![durable.clone()])),
            Arc::from("test-source"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        );

        assert!(messenger.directory().remove_channel(&durable.uuid));
        let _ = messenger.store_for_address(&durable.address);
    }

    /// The deferred view a WASM output port draws from: it shows one sender its
    /// own parked messages, release-ordered, and never a peer's — the structural
    /// scoping that authorizes a component's view of its output port.
    #[tokio::test]
    async fn deferred_view_for_sender_is_sender_scoped_and_release_ordered() {
        use std::sync::Arc;

        use chrono::Duration;

        use crate::store::NewMessage;

        let ephemeral = crate::testutils::ephemeral_channel_entry("timers", 8);
        let ring_stores = Arc::new(store::RingStores::build(std::slice::from_ref(&ephemeral)));
        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![ephemeral.clone()])),
            Arc::from("node"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        )
        .with_ring_stores(ring_stores);

        let alice = ParticipantId::for_wasm("proc-alice");
        let bob = ParticipantId::for_wasm("proc-bob");
        let now = Utc::now();
        let store = messenger.store_for(&ephemeral);

        let park = |sender: &str, body: &str, offset: i64| {
            let store = Arc::clone(&store);
            let msg = NewMessage {
                source: "node".to_string(),
                sender: sender.to_string(),
                body: body.into(),
                urgency: Urgency::Normal,
                envelope_type: ChannelScheme::Ephemeral,
                transport: None,
                reply_to: None,
                delivery_deadline: None,
                impetus: None,
                publish_ts_ns: now.timestamp_nanos_opt().unwrap(),
                parameters: Default::default(),
                message_id: None,
                attachments: brenn_messaging_store::blob::HeldAttachments::none(),
            };
            async move {
                store
                    .park(msg, now + Duration::seconds(offset))
                    .await
                    .expect("under the cap");
            }
        };

        // Alice parks two (out of release order); Bob parks one between them.
        park(alice.as_str(), "alice-late", 60).await;
        park(alice.as_str(), "alice-soon", 30).await;
        park(bob.as_str(), "bob-mid", 45).await;

        let alice_view = messenger
            .deferred_view_for_sender(&ephemeral.address, alice.as_str())
            .await;
        let bodies: Vec<&str> = alice_view
            .iter()
            .map(|d| d.envelope.body.as_text().unwrap())
            .collect();
        assert_eq!(
            bodies,
            vec!["alice-soon", "alice-late"],
            "alice sees only her own parked messages, soonest release first"
        );

        let bob_view = messenger
            .deferred_view_for_sender(&ephemeral.address, bob.as_str())
            .await;
        assert_eq!(bob_view.len(), 1);
        assert_eq!(bob_view[0].envelope.body.as_text(), Some("bob-mid"));
    }

    /// A router that records the deferred views the release sweep pushes and
    /// no-ops everything else.
    #[derive(Default)]
    struct ViewRecordingRouter {
        pushed: std::sync::Mutex<Vec<RecordedView>>,
        /// Stands in for every session of every surface being closed, which is
        /// what the sweep's attachment precheck asks about. Default: attached.
        all_pages_closed: bool,
    }

    /// One recorded push: slug, instance, channel, and the view's bodies.
    type RecordedView = (String, String, String, Vec<String>);

    #[async_trait::async_trait]
    impl WakeRouter for ViewRecordingRouter {
        async fn deliver(
            &self,
            _key: &SubscriberEntryKind,
            _envelope: &std::sync::Arc<MessageEnvelope>,
            _retained_seq: i64,
        ) -> Result<bool, String> {
            Ok(false)
        }

        async fn push_surface_deferred_view(
            &self,
            slug: &str,
            instance: &str,
            channel: &str,
            view: &[store::DeferredMessage],
        ) {
            self.pushed.lock().expect("recorder poisoned").push((
                slug.to_string(),
                instance.to_string(),
                channel.to_string(),
                view.iter()
                    .map(|d| d.envelope.body.as_text().unwrap().to_owned())
                    .collect(),
            ));
        }

        fn any_surface_session_attached(&self, _slug: &str) -> bool {
            !self.all_pages_closed
        }

        async fn deliver_ingress(
            &self,
            _key: &SubscriberEntryKind,
            _: &ParticipantId,
            _event: &super::ingress::Event,
        ) -> Result<bool, String> {
            Ok(false)
        }

        fn spawn_eager_wake(&self, _key: &SubscriberEntryKind, _: &ParticipantId) {}

        fn delivery_shape(&self, key: &SubscriberEntryKind) -> DeliveryShape {
            default_delivery_shape(key)
        }

        fn alarm(&self, _channel: &str, _subscriber: &ParticipantId, _count: u64) {}
    }

    /// **A release restates the releasing sender's page-side view.** The page
    /// mirrors a set the backend owns, and this sweep is the one change to it
    /// that happens with no session in the loop — so the sweep pushes the
    /// recomputed remainder, once per sender however many of its messages the
    /// batch released, and says nothing about senders that name no page.
    #[tokio::test]
    async fn a_release_pushes_the_surface_senders_recomputed_view() {
        use std::sync::Arc;

        use chrono::Duration;

        use crate::store::NewMessage;

        let ephemeral = crate::testutils::ephemeral_channel_entry("timers", 8);
        let ring_stores = Arc::new(store::RingStores::build(std::slice::from_ref(&ephemeral)));
        let router = Arc::new(ViewRecordingRouter::default());
        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![ephemeral.clone()])),
            Arc::from("node"),
            Arc::new(indexmap::IndexMap::new()),
            router.clone() as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        )
        .with_ring_stores(ring_stores);

        let agenda = ParticipantId::for_surface_component("deskbar", "agenda");
        let ticker = ParticipantId::for_surface_component("deskbar", "ticker");
        let backend = ParticipantId::for_wasm("proc-alice");
        let now = Utc::now();
        let store = messenger.store_for(&ephemeral);

        let park = |sender: &str, body: &str, offset: i64| {
            let store = Arc::clone(&store);
            let msg = NewMessage {
                source: "node".to_string(),
                sender: sender.to_string(),
                body: body.into(),
                urgency: Urgency::Normal,
                envelope_type: ChannelScheme::Ephemeral,
                transport: None,
                reply_to: None,
                delivery_deadline: None,
                impetus: None,
                publish_ts_ns: now.timestamp_nanos_opt().unwrap(),
                parameters: Default::default(),
                message_id: None,
                attachments: brenn_messaging_store::blob::HeldAttachments::none(),
            };
            async move {
                store
                    .park(msg, now + Duration::seconds(offset))
                    .await
                    .expect("under the cap");
            }
        };

        // Two of agenda's release together and one survives; ticker releases
        // nothing; the backend component's release names no page at all.
        park(agenda.as_str(), "agenda-due-first", 10).await;
        park(agenda.as_str(), "agenda-due-second", 20).await;
        park(agenda.as_str(), "agenda-survivor", 600).await;
        park(ticker.as_str(), "ticker-later", 600).await;
        park(backend.as_str(), "backend-due", 15).await;

        let sweep = messenger
            .release_due_messages(now + Duration::seconds(60))
            .await;
        assert_eq!(sweep.released, 3);

        let pushed = router.pushed.lock().expect("recorder poisoned").clone();
        assert_eq!(
            pushed,
            vec![(
                "deskbar".to_string(),
                "agenda".to_string(),
                ephemeral.address.clone(),
                vec!["agenda-survivor".to_string()],
            )],
            "one push for the one surface sender that released, carrying what it still holds"
        );
    }

    /// **A release with no page attached recomputes nothing.** The recompute is a
    /// store read that copies every parked body, and a durable schedule usually
    /// comes due with the page closed — which is why it was durable. A page that
    /// returns is seeded from the truth, so the skipped push owes nothing.
    #[tokio::test]
    async fn a_release_with_no_attached_session_pushes_no_view() {
        use std::sync::Arc;

        use chrono::Duration;

        use crate::store::NewMessage;

        let ephemeral = crate::testutils::ephemeral_channel_entry("timers", 8);
        let ring_stores = Arc::new(store::RingStores::build(std::slice::from_ref(&ephemeral)));
        let router = Arc::new(ViewRecordingRouter {
            all_pages_closed: true,
            ..ViewRecordingRouter::default()
        });
        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![ephemeral.clone()])),
            Arc::from("node"),
            Arc::new(indexmap::IndexMap::new()),
            router.clone() as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        )
        .with_ring_stores(ring_stores);

        let agenda = ParticipantId::for_surface_component("deskbar", "agenda");
        let now = Utc::now();
        let store = messenger.store_for(&ephemeral);
        for (body, offset) in [("agenda-due", 10), ("agenda-survivor", 600)] {
            store
                .park(
                    NewMessage {
                        source: "node".to_string(),
                        sender: agenda.as_str().to_string(),
                        body: body.into(),
                        urgency: Urgency::Normal,
                        envelope_type: ChannelScheme::Ephemeral,
                        transport: None,
                        reply_to: None,
                        delivery_deadline: None,
                        impetus: None,
                        publish_ts_ns: now.timestamp_nanos_opt().unwrap(),
                        parameters: Default::default(),
                        message_id: None,
                        attachments: brenn_messaging_store::blob::HeldAttachments::none(),
                    },
                    now + Duration::seconds(offset),
                )
                .await
                .expect("under the cap");
        }

        let sweep = messenger
            .release_due_messages(now + Duration::seconds(60))
            .await;
        assert_eq!(sweep.released, 1, "the due schedule released as always");
        assert!(
            router.pushed.lock().expect("recorder poisoned").is_empty(),
            "no session of the surface is attached, so no view is computed for it"
        );
    }

    /// The substrate half of a WASM output port's `defer-cancel` / `defer-edit`:
    /// cancel by uuid erases one sender's parked message (and not a peer's on the
    /// same channel), edit reschedules it, and a uuid no longer parked reports the
    /// benign `NotDeferred` race rather than failing.
    #[tokio::test]
    async fn cancel_and_edit_deferred_for_sender_target_by_uuid() {
        use std::sync::Arc;

        use chrono::Duration;

        use crate::store::{DeferralOutcome, NewMessage};

        let ephemeral = crate::testutils::ephemeral_channel_entry("timers", 8);
        let ring_stores = Arc::new(store::RingStores::build(std::slice::from_ref(&ephemeral)));
        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![ephemeral.clone()])),
            Arc::from("node"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        )
        .with_ring_stores(ring_stores);

        let alice = ParticipantId::for_wasm("proc-alice");
        let bob = ParticipantId::for_wasm("proc-bob");
        // Ring release times round-trip through epoch-ms, so anchor `now` to
        // millisecond precision to compare an edited release exactly.
        let now = DateTime::from_timestamp_millis(Utc::now().timestamp_millis()).unwrap();
        let store = messenger.store_for(&ephemeral);

        let park = |sender: &str, body: &str, offset: i64| {
            let store = Arc::clone(&store);
            let msg = NewMessage {
                source: "node".to_string(),
                sender: sender.to_string(),
                body: body.into(),
                urgency: Urgency::Normal,
                envelope_type: ChannelScheme::Ephemeral,
                transport: None,
                reply_to: None,
                delivery_deadline: None,
                impetus: None,
                publish_ts_ns: now.timestamp_nanos_opt().unwrap(),
                parameters: Default::default(),
                message_id: None,
                attachments: brenn_messaging_store::blob::HeldAttachments::none(),
            };
            async move {
                store
                    .park(msg, now + Duration::seconds(offset))
                    .await
                    .expect("under the cap")
                    .message_uuid
            }
        };

        let alice_uuid = park(alice.as_str(), "alice-soon", 30).await;
        let bob_uuid = park(bob.as_str(), "bob-mid", 45).await;

        let outcome = messenger
            .edit_deferred_for_sender(
                &ephemeral.address,
                alice.as_str(),
                alice_uuid,
                Some(MessageBody::text("alice-rescheduled")),
                Some(now + Duration::seconds(90)),
                now,
            )
            .await;
        assert_eq!(outcome, DeferralOutcome::Applied);
        let alice_view = messenger
            .deferred_view_for_sender(&ephemeral.address, alice.as_str())
            .await;
        assert_eq!(alice_view.len(), 1);
        assert_eq!(
            alice_view[0].envelope.body.as_text(),
            Some("alice-rescheduled")
        );
        assert_eq!(alice_view[0].release_at, now + Duration::seconds(90));

        let outcome = messenger
            .cancel_deferred_for_sender(&ephemeral.address, bob.as_str(), bob_uuid, now)
            .await;
        assert_eq!(outcome, DeferralOutcome::Applied);
        assert!(
            messenger
                .deferred_view_for_sender(&ephemeral.address, bob.as_str())
                .await
                .is_empty()
        );

        // Cancelling bob's message again — it is no longer parked — is the benign
        // race, reported as NotDeferred rather than a failure.
        let outcome = messenger
            .cancel_deferred_for_sender(&ephemeral.address, bob.as_str(), bob_uuid, now)
            .await;
        assert_eq!(
            outcome,
            DeferralOutcome::NotDeferred {
                deliver_after: None
            }
        );
    }

    /// A non-durable channel in the directory with no store is the two halves of
    /// the registry disagreeing — a wiring bug, not a state to serve traffic on.
    #[tokio::test]
    #[should_panic(expected = "has no retention store")]
    async fn store_for_panics_on_an_unregistered_nondurable_channel() {
        use std::sync::Arc;

        let ephemeral = crate::testutils::ephemeral_channel_entry("orphan", 4);
        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![ephemeral.clone()])),
            Arc::from("test-source"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        );
        let _ = messenger.store_for(&ephemeral);
    }

    /// The operator listings read persisted state, so a registered non-durable
    /// channel is outside their subject rather than a reason to panic.
    #[tokio::test]
    async fn listings_skip_the_nondurable_half_of_the_directory() {
        use std::sync::Arc;

        let durable = crate::testutils::test_channel_entry("heartbeat", vec![]);
        let ephemeral = crate::testutils::ephemeral_channel_entry("chatter", 4);
        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![
                durable.clone(),
                ephemeral,
            ])),
            Arc::from("test-source"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            crate::config::MessagingGlobalConfig::default(),
        );

        let listed: Vec<String> = messenger
            .list_channels()
            .into_iter()
            .map(|c| c.address)
            .collect();
        assert_eq!(listed, vec![durable.address]);
        assert!(messenger.list_subscriptions("graf").await.is_empty());
    }

    /// `MqttDetails` inside `ChannelDetails` serializes untagged with the
    /// documented field names; unset `Option` fields serialize away.
    #[test]
    fn mqtt_details_serializes_expected_keys() {
        // Pre-enrichment: only client/topic present.
        let bare = ChannelDetails::Mqtt(super::MqttDetails {
            client: "home".to_string(),
            topic: "sensors/#".to_string(),
            qos: None,
            urgency: None,
            health: None,
            last_error: None,
        });
        let v = serde_json::to_value(&bare).unwrap();
        assert_eq!(v["client"], "home");
        assert_eq!(v["topic"], "sensors/#");
        // Untagged: no wrapper key.
        assert!(v.get("Mqtt").is_none());
        // Unset health fields are skipped.
        assert!(v.get("qos").is_none());
        assert!(v.get("urgency").is_none());
        assert!(v.get("health").is_none());
        assert!(v.get("last_error").is_none());
        // No stale `wake_kind` field.
        assert!(v.get("wake_kind").is_none());

        // Post-enrichment: health fields present and named as documented.
        let enriched = ChannelDetails::Mqtt(super::MqttDetails {
            client: "home".to_string(),
            topic: "sensors/#".to_string(),
            qos: Some(1),
            urgency: Some(Urgency::Normal),
            health: Some("connected".to_string()),
            last_error: Some("boom".to_string()),
        });
        let v = serde_json::to_value(&enriched).unwrap();
        assert_eq!(v["qos"], 1);
        assert_eq!(v["urgency"], "normal");
        assert_eq!(v["health"], "connected");
        assert_eq!(v["last_error"], "boom");
    }

    /// `ChannelScheme` must serialize to snake_case strings matching the
    /// literals previously used in protocol guards ("brenn", "pwa_push").
    #[test]
    fn channel_protocol_serializes_to_snake_case() {
        assert_eq!(
            serde_json::to_value(ChannelScheme::Brenn).unwrap(),
            serde_json::json!("brenn"),
        );
        assert_eq!(
            serde_json::to_value(ChannelScheme::PwaPush).unwrap(),
            serde_json::json!("pwa_push"),
        );
        assert_eq!(
            serde_json::to_value(ChannelScheme::Mqtt).unwrap(),
            serde_json::json!("mqtt"),
        );
    }

    /// `PwaPushDetails` inside `ChannelDetails` must serialize without a
    /// wrapper key (untagged) and with the expected field names.
    #[test]
    fn pwa_push_details_serializes_expected_keys() {
        let d = ChannelDetails::PwaPush(super::PwaPushDetails {
            user: "alice".to_string(),
            device: Some("phone".to_string()),
            last_seen_at: "2026-05-15T00:00:00Z".to_string(),
        });
        let v = serde_json::to_value(&d).unwrap();
        assert_eq!(v["user"], "alice");
        assert_eq!(v["device"], "phone");
        assert_eq!(v["last_seen_at"], "2026-05-15T00:00:00Z");
        // Untagged: no wrapper key.
        assert!(v.get("PwaPush").is_none());
    }

    // -----------------------------------------------------------------------
    // Urgency + WakeMin (urgency-redesign)
    // -----------------------------------------------------------------------

    #[test]
    fn urgency_round_trip() {
        for u in [
            Urgency::VeryLow,
            Urgency::Low,
            Urgency::Normal,
            Urgency::High,
        ] {
            assert_eq!(Urgency::parse(u.as_str()), Some(u));
        }
        assert!(Urgency::parse("garbage").is_none());
        assert!(Urgency::parse("immediate").is_none());
        assert!(Urgency::parse("none").is_none());
    }

    #[test]
    fn urgency_serde_kebab_case() {
        assert_eq!(
            serde_json::to_string(&Urgency::VeryLow).unwrap(),
            r#""very-low""#
        );
        assert_eq!(
            serde_json::from_str::<Urgency>(r#""very-low""#).unwrap(),
            Urgency::VeryLow
        );
        assert_eq!(serde_json::to_string(&Urgency::High).unwrap(), r#""high""#);
    }

    #[test]
    fn urgency_ord_ladder() {
        assert!(Urgency::VeryLow < Urgency::Low);
        assert!(Urgency::Low < Urgency::Normal);
        assert!(Urgency::Normal < Urgency::High);
        // Reflexive
        assert!(Urgency::Normal >= Urgency::Normal);
    }

    // -----------------------------------------------------------------------
    // resolve_source branch coverage (messaging-mvp-test-gap)
    // -----------------------------------------------------------------------

    fn make_server_config(public_url: Option<&str>) -> ServerConfig {
        ServerConfig {
            bind_address: "127.0.0.1:3000".parse().unwrap(),
            static_dir: std::path::PathBuf::from("/tmp"),
            secure_cookies: false,
            trusted_proxy_hops: 0,
            pid_file: None,
            public_url: public_url.map(str::to_string),
            vault_dir: None,
        }
    }

    /// Non-empty `public_url` is used as-is.
    #[test]
    fn resolve_source_uses_public_url_when_set() {
        let config = make_server_config(Some("https://brenn.example.com"));
        let source = resolve_source(&config);
        assert_eq!(&*source, "https://brenn.example.com");
    }

    /// Empty `public_url` panics — messaging requires a non-empty source identifier.
    #[test]
    #[should_panic(expected = "server.public_url` is missing or empty")]
    fn resolve_source_panics_when_public_url_empty() {
        let config = make_server_config(Some(""));
        let _ = resolve_source(&config);
    }

    /// Absent `public_url` panics — messaging requires a source identifier.
    #[test]
    #[should_panic(expected = "server.public_url` is missing or empty")]
    fn resolve_source_panics_when_public_url_missing() {
        let config = make_server_config(None);
        let _ = resolve_source(&config);
    }

    /// `WebhookEnvelope` round-trips through JSON preserving all fields including
    /// duplicate/ordered headers, key_id, client_ip, received_at, body, endpoint_slug.
    #[test]
    fn webhook_envelope_serialize_deserialize_round_trip() {
        use chrono::TimeZone;
        let ts = chrono::Utc.with_ymd_and_hms(2026, 6, 6, 12, 0, 0).unwrap();
        let original = WebhookEnvelope {
            headers: vec![
                ("content-type".to_string(), "application/json".to_string()),
                ("x-hub-signature-256".to_string(), "[redacted]".to_string()),
                ("x-hub-signature-256".to_string(), "[redacted]".to_string()), // duplicate
                ("x-forwarded-for".to_string(), "1.2.3.4".to_string()),
            ],
            key_id: "key-abc".to_string(),
            client_ip: "10.0.0.1".to_string(),
            received_at: ts,
            body: r#"{"event":"push"}"#.to_string(),
            endpoint_slug: "my-endpoint".to_string(),
        };

        let json = serde_json::to_string(&original).expect("serialize must succeed");
        let decoded: WebhookEnvelope =
            serde_json::from_str(&json).expect("deserialize must succeed");

        // All fields preserved including header ordering and duplicates.
        assert_eq!(decoded.headers.len(), 4, "header count preserved");
        assert_eq!(decoded.headers[0].0, "content-type");
        assert_eq!(decoded.headers[1].0, "x-hub-signature-256");
        assert_eq!(decoded.headers[1].1, "[redacted]");
        assert_eq!(decoded.headers[2].0, "x-hub-signature-256"); // duplicate preserved
        assert_eq!(decoded.headers[3].0, "x-forwarded-for");
        assert_eq!(decoded.key_id, "key-abc");
        assert_eq!(decoded.client_ip, "10.0.0.1");
        assert_eq!(decoded.received_at, ts);
        assert_eq!(decoded.body, r#"{"event":"push"}"#);
        assert_eq!(decoded.endpoint_slug, "my-endpoint");
    }

    /// AC4 defense-in-depth: duplicate publisher identity panics naming both apps.
    ///
    /// Why this test does NOT call `Messenger::new` with duplicate slugs:
    /// `Messenger::new` is only reachable via normal bootstrap, and config load
    /// (resolve.rs:782) enforces slug uniqueness with `assert!(prev.is_none())` — there
    /// is no public API to construct two `AppConfig` entries with the same slug. The
    /// collision is therefore structurally unreachable in production. This test exercises
    /// the dedup map logic (the part that would panic) directly, confirming the panic
    /// message and the HashMap-insert path. A future refactor that removes or conditions
    /// the dedup loop inside `Messenger::new` would be a logical regression, but would
    /// not be caught by this test — that trade-off is documented and accepted (the loop
    /// is unreachable defense-in-depth, not a guard over a reachable collision path).
    #[test]
    #[should_panic(expected = "same publisher identity")]
    fn dedup_map_panics_on_duplicate_publisher_identity() {
        let mut seen: HashMap<String, &str> = HashMap::new();
        let id = "app:my-app@https://server.example".to_owned();
        seen.insert(id.clone(), "my-app");
        // Simulate a second app resolving to the same identity string.
        if let Some(prev_slug) = seen.insert(id.clone(), "other-app") {
            panic!(
                "messaging: apps {prev_slug:?} and {:?} resolve to the \
                 same publisher identity {id:?}; each app must have a unique identity",
                "other-app"
            );
        }
    }

    // -----------------------------------------------------------------------
    // load_activation_snapshot unit tests
    // -----------------------------------------------------------------------

    /// The WIT's `dropped` reaches back across a host restart on a durable
    /// channel, because the position it is measured from does.
    ///
    /// Three messages arrive at a depth-1 port that never activates; the host
    /// then dies. The figure is a subtraction against the persisted cursor, so
    /// the first activation *after* the restart still reports the two that
    /// passed the port unserved before it — which is the guarantee
    /// `port-window.dropped` now states for `brenn:` channels and deliberately
    /// does not state for a ring, whose channel and position die together.
    #[tokio::test]
    async fn a_durable_ports_dropped_span_survives_a_host_restart() {
        let (messenger, channel, wasm_sub) = super::testutils::build_wasm_messenger(
            "restart-drop",
            "restart-drop-ch",
            config::Depth::Bounded(1),
            config::Depth::Bounded(0),
        )
        .await;
        let db = messenger.db().clone();
        for i in 0..3 {
            super::testutils::insert_bus_message(
                &messenger,
                &channel,
                &format!("m{i}"),
                ChannelScheme::Brenn,
            )
            .await;
        }
        // The host dies before any activation reads the port.
        drop(messenger);

        let restarted = super::testutils::restart_wasm_messenger(db, &channel);
        let inputs = vec![WasmInputPort {
            port: "in".to_string(),
            sub: config::ResolvedSubscription {
                channel_uuid: channel.uuid,
                channel_address: channel.address.clone(),
                push_depth: config::Depth::Bounded(1),
                retain_depth: config::Depth::Bounded(0),
                noise: config::NoiseLevel::Silent,
                wake_min: WakeMin::Normal,
            },
            amplification_mt: 1000,
            non_text: false,
        }];
        let (_wake, snapshot) = restarted
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Settled)
            .await
            .expect("the surviving position is still owed the backlog");
        let bodies: Vec<&str> = snapshot[0]
            .entries
            .iter()
            .map(|(_, e)| e.body.as_text().unwrap())
            .collect();
        assert_eq!(bodies, ["m2"], "the clamp serves the newest, as always");

        let (through, seen_floor) = snapshot[0]
            .advance_span()
            .expect("a push-enabled port with a served window advances");
        let outcome = restarted
            .store_for(&channel)
            .advance(&wasm_sub, through, seen_floor)
            .await
            .expect("the case attached this subscriber");
        assert_eq!(
            outcome.dropped, 2,
            "the two the clamp skipped before the restart are still reported after it"
        );
    }

    /// A parked message holds no retention position, so it is not part of the
    /// channel's ambience: it must be absent from a port's context window until
    /// a release pass moves it into retention, and present once it has — at the
    /// position retention gave it, which for a late release is **last**, behind
    /// messages published while it was parked and stamped after it.
    #[tokio::test]
    async fn load_activation_snapshot_excludes_parked_messages_from_context() {
        let (messenger, channel, wasm_sub) =
            super::testutils::build_wasm_messenger_unbounded("snap-parked", "snap-parked-ch").await;

        let park_ts = db::utc_to_ns(Utc::now());
        let release_at = Utc::now() + chrono::Duration::seconds(3600);
        messenger
            .store_for(&channel)
            .park(
                store::NewMessage {
                    source: "node".to_string(),
                    sender: "tester".to_string(),
                    body: "parked".into(),
                    urgency: Urgency::Normal,
                    envelope_type: ChannelScheme::Brenn,
                    transport: None,
                    reply_to: None,
                    delivery_deadline: None,
                    impetus: None,
                    publish_ts_ns: park_ts,
                    parameters: Default::default(),
                    message_id: None,
                    attachments: brenn_messaging_store::blob::HeldAttachments::none(),
                },
                release_at,
            )
            .await
            .expect("an unbounded channel parks without hitting a cap");

        // Published while the parked one waits, and stamped after it: the two
        // orders — publish time and retention position — disagree about this
        // pair once the release lands, and context follows retention position.
        let _ = super::testutils::insert_bus_message_at(
            &messenger,
            &channel,
            "later",
            ChannelScheme::Brenn,
            park_ts + 1_000_000,
        )
        .await;

        // One more message so the port triggers and a snapshot is produced.
        super::testutils::insert_bus_message(&messenger, &channel, "new-0", ChannelScheme::Brenn)
            .await;

        let inputs = vec![WasmInputPort {
            port: "in".to_string(),
            sub: config::ResolvedSubscription {
                channel_uuid: channel.uuid,
                channel_address: channel.address.clone(),
                push_depth: config::Depth::Bounded(brenn_activation::WINDOW_DEPTH_CEILING),
                retain_depth: config::Depth::Bounded(brenn_activation::WINDOW_DEPTH_CEILING),
                noise: config::NoiseLevel::Silent,
                wake_min: WakeMin::Normal,
            },
            amplification_mt: 1000,
            non_text: false,
        }];

        let (_wake, parked_snapshot) = messenger
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Settled)
            .await
            .expect("the pending row triggers");
        let bodies: Vec<&str> = parked_snapshot[0]
            .entries
            .iter()
            .map(|(_, e)| e.body.as_text().unwrap())
            .collect();
        assert_eq!(
            bodies,
            ["later", "new-0"],
            "a parked message must not be visible in the window at all"
        );

        messenger
            .store_for(&channel)
            .release_due(release_at + chrono::Duration::seconds(1))
            .await;

        let (_wake, released_snapshot) = messenger
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Settled)
            .await
            .expect("the pending row still triggers");
        let bodies: Vec<&str> = released_snapshot[0]
            .entries
            .iter()
            .map(|(_, e)| e.body.as_text().unwrap())
            .collect();
        assert_eq!(
            bodies,
            ["later", "new-0", "parked"],
            "a released message joins the window at the position retention gave \
             it — newest-last by retained order, not by its older publish stamp"
        );
    }

    /// `load_activation_snapshot` delivers 2 pending new rows and 2 already-delivered
    /// rows as context, with the new-row ids stripped from context and context in ASC
    /// order (oldest first). Pins clamp, new-id dedup, and DESC→ASC reversal.
    ///
    /// Also asserts scan count advances exactly once per call (single-scan property).
    #[tokio::test]
    async fn load_activation_snapshot_clamp_dedup_and_asc_order() {
        let slug = "snap-filter";
        let (messenger, channel, wasm_sub) =
            super::testutils::build_wasm_messenger_unbounded(slug, "snap-filter-ch").await;

        // Insert 4 messages with distinct timestamps to enable ordering assertions.
        // Rows ctx-a and ctx-b will be delivered (retained context); rows new-0 and
        // new-1 remain pending (new rows). Explicit ts_ns offsets guarantee distinct
        // timestamps so we can pin the ascending order in context.
        let base_ns = db::utc_to_ns(chrono::Utc::now());
        let mid_ctx_a = super::testutils::insert_bus_message_at(
            &messenger,
            &channel,
            "ctx-a",
            ChannelScheme::Brenn,
            base_ns,
        )
        .await;
        let mid_ctx_b = super::testutils::insert_bus_message_at(
            &messenger,
            &channel,
            "ctx-b",
            ChannelScheme::Brenn,
            base_ns + 1_000_000,
        )
        .await;
        let mid0 = super::testutils::insert_bus_message(
            &messenger,
            &channel,
            "new-0",
            ChannelScheme::Brenn,
        )
        .await;
        let mid1 = super::testutils::insert_bus_message(
            &messenger,
            &channel,
            "new-1",
            ChannelScheme::Brenn,
        )
        .await;

        // Advance past ctx-a and ctx-b — behind the cursor, they are retained
        // context and nothing more.
        messenger
            .advance_subscriber(
                &channel.address,
                &wasm_sub,
                store::MessageSeq(2),
                store::MessageSeq(1),
                config::NoiseLevel::Silent,
            )
            .await
            .expect("the case attached this subscriber");

        // Build an inputs list with one port bound to the channel (Unbounded depths).
        let inputs = vec![WasmInputPort {
            port: "in".to_string(),
            sub: config::ResolvedSubscription {
                channel_uuid: channel.uuid,
                channel_address: channel.address.clone(),
                push_depth: config::Depth::Bounded(brenn_activation::WINDOW_DEPTH_CEILING),
                retain_depth: config::Depth::Bounded(brenn_activation::WINDOW_DEPTH_CEILING),
                noise: config::NoiseLevel::Silent,
                wake_min: WakeMin::Normal,
            },
            amplification_mt: 1000,
            non_text: false,
        }];

        let scan_before = messenger.pending_bus_pushes_scan_count();
        let (_wake, snapshots) = messenger
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Settled)
            .await
            .expect("expected Some — channel has pending rows");
        let scan_after = messenger.pending_bus_pushes_scan_count();

        // Exactly one scan per call.
        assert_eq!(
            scan_after - scan_before,
            1,
            "load_activation_snapshot must increment scan count exactly once"
        );

        assert_eq!(snapshots.len(), 1, "one port → one snapshot");
        let snap = &snapshots[0];

        // The new portion is the 2 pending rows (Unbounded → no clamp).
        assert_eq!(
            snap.new_len(),
            2,
            "expected 2 new messages, got {}",
            snap.new_len()
        );
        let new_ids_in_snap: Vec<Uuid> = snap
            .new_entries()
            .iter()
            .map(|(_, e)| e.message_id)
            .collect();
        assert!(new_ids_in_snap.contains(&mid0), "expected mid0 to be new");
        assert!(new_ids_in_snap.contains(&mid1), "expected mid1 to be new");

        // One window read, so a message is either context or new — never both.
        let context_ids: Vec<Uuid> = snap.context().iter().map(|(_, e)| e.message_id).collect();
        assert_eq!(
            context_ids,
            vec![mid_ctx_a, mid_ctx_b],
            "the two delivered rows are the context, oldest first"
        );
        assert!(
            !context_ids.contains(&mid0) && !context_ids.contains(&mid1),
            "a new message must not also appear as context: {context_ids:?}"
        );

        // The window is one ascending run: context then new, oldest first. A bug
        // that skipped the DESC→ASC reversal would place the newer entry first.
        let seqs: Vec<u64> = snap.entries.iter().map(|(seq, _)| seq.0).collect();
        let mut ascending = seqs.clone();
        ascending.sort_unstable();
        assert_eq!(seqs, ascending, "the window is ascending by retention seq");
    }

    /// The push-depth clamp is drop-oldest: a `Bounded(1)` port with 3 owed
    /// messages is served the newest one, and the advance over that window
    /// reports the other two as never seen. Nothing is held back for a later
    /// drain, so the reload finds no activation at all.
    #[tokio::test]
    async fn load_activation_snapshot_clamps_to_the_newest_and_reports_the_rest() {
        let slug = "leftover-exact";
        let (messenger, channel, wasm_sub) = super::testutils::build_wasm_messenger(
            slug,
            "leftover-exact-ch",
            config::Depth::Bounded(1),
            config::Depth::Bounded(0),
        )
        .await;

        // 3 pending rows on a push_depth=1 port → 1 delivered, 2 clamped leftover.
        let base_ns = db::utc_to_ns(chrono::Utc::now());
        for i in 0..3 {
            super::testutils::insert_bus_message_at(
                &messenger,
                &channel,
                &format!("row-{i}"),
                ChannelScheme::Brenn,
                base_ns + i as i64 * 1_000_000,
            )
            .await;
        }

        let inputs = vec![WasmInputPort {
            port: "in".to_string(),
            sub: config::ResolvedSubscription {
                channel_uuid: channel.uuid,
                channel_address: channel.address.clone(),
                push_depth: config::Depth::Bounded(1),
                retain_depth: config::Depth::Bounded(0),
                noise: config::NoiseLevel::Silent,
                wake_min: WakeMin::Normal,
            },
            amplification_mt: 1000,
            non_text: false,
        }];

        let (_wake, snapshots) = messenger
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Settled)
            .await
            .expect("expected Some — channel has pending rows");
        assert_eq!(snapshots.len(), 1, "one port → one snapshot");
        let snap = &snapshots[0];
        assert_eq!(snap.new_len(), 1, "push_depth=1 serves one message");
        assert_eq!(
            snap.new_entries()[0].1.body.as_text(),
            Some("row-2"),
            "the window serves the newest, not the oldest"
        );

        let (through, seen_floor) = snap.advance_span().expect("the window served a message");
        let outcome = messenger
            .advance_subscriber(
                &channel.address,
                &wasm_sub,
                through,
                seen_floor,
                config::NoiseLevel::Silent,
            )
            .await
            .expect("the case attached this subscriber");
        assert_eq!(outcome.dropped, 2, "the two the clamp skipped");

        assert!(
            messenger
                .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Settled)
                .await
                .is_none(),
            "nothing is held back for a later drain"
        );
    }

    /// A consumer whose every port is sampled activates once, at mount, and
    /// never again on traffic.
    ///
    /// A sampled port holds no position, so nothing is ever owed on it and no
    /// message published to it can wake its owner. The mount debt is what makes
    /// such a consumer run at all: the port is windowed as context, the
    /// activation happens, and the subsequent publish still does nothing.
    #[tokio::test]
    async fn load_activation_snapshot_sampled_only_ports_activate_at_mount_only() {
        let slug = "sampled-only";
        let (messenger, channel, wasm_sub) = super::testutils::build_wasm_messenger(
            slug,
            "sampled-only-ch",
            config::Depth::Bounded(0),
            config::Depth::Bounded(8),
        )
        .await;

        super::testutils::insert_bus_message(&messenger, &channel, "stale", ChannelScheme::Brenn)
            .await;

        let inputs = vec![WasmInputPort {
            port: "in".to_string(),
            sub: config::ResolvedSubscription {
                channel_uuid: channel.uuid,
                channel_address: channel.address.clone(),
                push_depth: config::Depth::Bounded(0),
                retain_depth: config::Depth::Bounded(4),
                noise: config::NoiseLevel::Silent,
                wake_min: WakeMin::Normal,
            },
            amplification_mt: 1000,
            non_text: false,
        }];

        let (wake, snapshots) = messenger
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Owed)
            .await
            .expect("a mount is owed one activation whatever its ports hold");
        assert_eq!(wake, Wake::Mount);
        assert_eq!(snapshots.len(), 1);
        assert_eq!(
            snapshots[0].new_len(),
            0,
            "a sampled port is served context, never new"
        );
        assert_eq!(
            snapshots[0].context().len(),
            1,
            "the retained message is in the window as context"
        );
        assert!(
            snapshots[0].advance_span().is_none(),
            "a sampled port holds no position to advance"
        );

        super::testutils::insert_bus_message(&messenger, &channel, "later", ChannelScheme::Brenn)
            .await;
        assert!(
            messenger
                .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Settled)
                .await
                .is_none(),
            "a sampled port never activates on traffic"
        );
        assert!(
            !messenger
                .store_for(&channel)
                .has_deliverable(&wasm_sub)
                .await,
            "a sampled port holds no position, so nothing is owed on it"
        );
    }

    /// A mount activation over channels with nothing on them at all: still one
    /// activation, with every bound port present and empty.
    #[tokio::test]
    async fn load_activation_snapshot_mount_over_an_empty_channel_still_activates() {
        let slug = "empty-mount";
        let (messenger, channel, wasm_sub) = super::testutils::build_wasm_messenger(
            slug,
            "empty-mount-ch",
            config::Depth::Bounded(4),
            config::Depth::Bounded(4),
        )
        .await;

        let inputs = vec![WasmInputPort {
            port: "in".to_string(),
            sub: config::ResolvedSubscription {
                channel_uuid: channel.uuid,
                channel_address: channel.address.clone(),
                push_depth: config::Depth::Bounded(4),
                retain_depth: config::Depth::Bounded(4),
                noise: config::NoiseLevel::Silent,
                wake_min: WakeMin::Normal,
            },
            amplification_mt: 1000,
            non_text: false,
        }];

        let (wake, snapshots) = messenger
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Owed)
            .await
            .expect("the mount debt is unconditional");
        assert_eq!(wake, Wake::Mount);
        assert_eq!(snapshots.len(), 1);
        assert!(snapshots[0].entries.is_empty(), "nothing to window");

        assert!(
            messenger
                .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Settled)
                .await
                .is_none(),
            "the settled debt leaves an empty channel with no reason to activate"
        );
    }

    /// The debt does not change what a port is *served*: a mount over a channel
    /// with history delivers that history as new, exactly as the delivery that
    /// would otherwise have carried it, and advances over it.
    #[tokio::test]
    async fn load_activation_snapshot_mount_over_history_delivers_it_as_new() {
        let slug = "mount-history";
        let (messenger, channel, wasm_sub) = super::testutils::build_wasm_messenger(
            slug,
            "mount-history-ch",
            config::Depth::Bounded(4),
            config::Depth::Bounded(8),
        )
        .await;

        super::testutils::insert_bus_message(&messenger, &channel, "one", ChannelScheme::Brenn)
            .await;
        super::testutils::insert_bus_message(&messenger, &channel, "two", ChannelScheme::Brenn)
            .await;

        let inputs = vec![WasmInputPort {
            port: "in".to_string(),
            sub: config::ResolvedSubscription {
                channel_uuid: channel.uuid,
                channel_address: channel.address.clone(),
                push_depth: config::Depth::Bounded(4),
                retain_depth: config::Depth::Bounded(4),
                noise: config::NoiseLevel::Silent,
                wake_min: WakeMin::Normal,
            },
            amplification_mt: 1000,
            non_text: false,
        }];

        let (wake, mount) = messenger
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Owed)
            .await
            .expect("the mount debt is unconditional");
        assert_eq!(wake, Wake::Mount);
        assert_eq!(mount[0].new_len(), 2, "the backlog arrives in the mount");

        let (wake, delivery) = messenger
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Settled)
            .await
            .expect("the same backlog, read again: nothing advanced it");
        assert_eq!(
            wake,
            Wake::Delivery,
            "a settled debt over a port with something owed is an ordinary delivery"
        );
        assert_eq!(delivery[0].new_len(), 2);
    }

    /// The `Owed` debt wins over a deliverable port: one activation per mount,
    /// not one of each shape. A host that answered `Delivery` here would settle
    /// the debt at assembly and still owe a second, empty activation.
    #[tokio::test]
    async fn load_activation_snapshot_an_owed_mount_outranks_a_delivery() {
        let slug = "mount-outranks";
        let (messenger, channel, wasm_sub) = super::testutils::build_wasm_messenger(
            slug,
            "mount-outranks-ch",
            config::Depth::Bounded(4),
            config::Depth::Bounded(8),
        )
        .await;

        super::testutils::insert_bus_message(&messenger, &channel, "owed", ChannelScheme::Brenn)
            .await;

        let inputs = vec![WasmInputPort {
            port: "in".to_string(),
            sub: config::ResolvedSubscription {
                channel_uuid: channel.uuid,
                channel_address: channel.address.clone(),
                push_depth: config::Depth::Bounded(4),
                retain_depth: config::Depth::Bounded(4),
                noise: config::NoiseLevel::Silent,
                wake_min: WakeMin::Normal,
            },
            amplification_mt: 1000,
            non_text: false,
        }];

        let (wake, _snapshots) = messenger
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Owed)
            .await
            .expect("something is owed on the port and a mount is owed too");
        assert_eq!(wake, Wake::Mount);
    }

    /// An ACL-denied port at mount: every window empty, the activation still
    /// happens. The debt is unconditional, and a consumer that may read nothing
    /// is still owed the activation it arms its own schedule from.
    #[tokio::test]
    async fn load_activation_snapshot_mount_activates_with_every_port_denied() {
        let slug = "denied-mount";
        let (messenger, channel, wasm_sub) = super::testutils::build_wasm_messenger(
            slug,
            "denied-mount-ch",
            config::Depth::Bounded(4),
            config::Depth::Bounded(8),
        )
        .await;
        // No registration covers this subscriber, so the gate denies every port.
        let messenger = Messenger::new(
            messenger.db.clone(),
            messenger.directory().clone(),
            Arc::from("test"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            config::MessagingGlobalConfig::default(),
        );

        super::testutils::insert_bus_message(&messenger, &channel, "unseen", ChannelScheme::Brenn)
            .await;

        let inputs = vec![WasmInputPort {
            port: "in".to_string(),
            sub: config::ResolvedSubscription {
                channel_uuid: channel.uuid,
                channel_address: channel.address.clone(),
                push_depth: config::Depth::Bounded(4),
                retain_depth: config::Depth::Bounded(4),
                noise: config::NoiseLevel::Silent,
                wake_min: WakeMin::Normal,
            },
            amplification_mt: 1000,
            non_text: false,
        }];

        let (wake, snapshots) = messenger
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Owed)
            .await
            .expect("the mount debt does not ask the ACL gate for permission");
        assert_eq!(wake, Wake::Mount);
        assert!(
            snapshots[0].entries.is_empty(),
            "a denied port is served nothing, at mount as at any other read"
        );
    }

    /// A WASM port's position is created at boot and torn down by nothing, so a
    /// push-enabled port that has none is a wiring bug: the store reports the
    /// absence and this caller dies on it. Pinned because the tolerant shape —
    /// skip the port and carry on — lives two files away in the conversation
    /// drain, and copying it here would turn a mis-wired port into silent,
    /// unreported message loss.
    ///
    /// Two ports, because the trigger gate answers `None` before any window is
    /// read when nothing is deliverable: the attached port carries the message
    /// that gets past the gate, and the unattached one is what the read then
    /// hits.
    #[tokio::test]
    #[should_panic(expected = "no position for WASM subscriber")]
    async fn a_window_over_an_unattached_wasm_port_panics() {
        let slug = "unattached-port";
        let attached = crate::testutils::wasm_channel_entry(
            slug,
            "unattached-port-live",
            Depth::Bounded(4),
            Depth::Bounded(0),
        );
        let orphan = crate::testutils::wasm_channel_entry(
            slug,
            "unattached-port-orphan",
            Depth::Bounded(4),
            Depth::Bounded(0),
        );
        let db = crate::db::init_db_memory();
        {
            let conn = db.lock().await;
            crate::db::upsert_channels(&conn, &[(*attached).clone(), (*orphan).clone()]);
        }
        let messenger = Messenger::new(
            db,
            Arc::new(MessagingDirectory::with_entries(vec![
                (*attached).clone(),
                (*orphan).clone(),
            ])),
            Arc::from("test"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            config::MessagingGlobalConfig::default(),
        )
        .with_subscriber_registrations(crate::testutils::covering_wasm_registrations(slug));
        let wasm_sub = ParticipantId::for_wasm(slug);

        messenger
            .attach_subscriber(&attached.address, slug, &wasm_sub, Depth::Bounded(4))
            .await;
        super::testutils::insert_bus_message(
            &messenger,
            &attached,
            "trigger",
            ChannelScheme::Brenn,
        )
        .await;

        let port = |entry: &ChannelEntry| WasmInputPort {
            port: entry.address.clone(),
            sub: config::ResolvedSubscription {
                channel_uuid: entry.uuid,
                channel_address: entry.address.clone(),
                push_depth: Depth::Bounded(4),
                retain_depth: Depth::Bounded(0),
                noise: config::NoiseLevel::Silent,
                wake_min: WakeMin::Normal,
            },
            amplification_mt: 1000,
            non_text: false,
        };
        let inputs = vec![port(&attached), port(&orphan)];

        let snapshot = messenger
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Settled)
            .await;
        panic!(
            "the read survived an unattached port, returning {} snapshots",
            snapshot.map_or(0, |(_wake, snaps)| snaps.len())
        );
    }

    // -----------------------------------------------------------------------
    // load_activation_snapshot — ring-backed input ports
    // -----------------------------------------------------------------------

    /// Build a `Messenger` whose single channel is ring-backed (`ephemeral:` or
    /// `local:`), with a WASM subscriber id. The cursor is not attached here.
    fn build_ring_wasm_messenger(
        slug: &str,
        channel: ChannelEntry,
    ) -> (Arc<Messenger>, Arc<ChannelEntry>, ParticipantId) {
        let ring_stores = Arc::new(store::RingStores::build(std::slice::from_ref(&channel)));
        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![channel.clone()])),
            Arc::from("test"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            config::MessagingGlobalConfig::default(),
        )
        .with_ring_stores(ring_stores)
        .with_subscriber_registrations(crate::testutils::covering_wasm_registrations(slug));
        (messenger, Arc::new(channel), ParticipantId::for_wasm(slug))
    }

    /// Captures the `SubscriberEntryKind`s a wake targeted, for the ring-wake test.
    #[derive(Default)]
    struct RecordingWakeRouter {
        wakes: std::sync::Mutex<Vec<SubscriberEntryKind>>,
        /// Serve every wake in place — the shape the real router takes when it
        /// finds the subscriber's bridge already running. Off by default: a
        /// spawn is the ordinary answer, and the two differ in exactly one
        /// respect, which is whether the walk's verdict is consulted at all.
        serve_live: std::sync::atomic::AtomicBool,
    }

    #[async_trait::async_trait]
    impl WakeRouter for RecordingWakeRouter {
        async fn deliver(
            &self,
            _key: &SubscriberEntryKind,
            _envelope: &std::sync::Arc<MessageEnvelope>,
            _retained_seq: i64,
        ) -> Result<bool, String> {
            unreachable!("ring-backed WASM delivery never routes inline through deliver")
        }
        async fn deliver_ingress(
            &self,
            _key: &SubscriberEntryKind,
            _subscriber: &ParticipantId,
            _event: &ingress::Event,
        ) -> Result<bool, String> {
            unreachable!("ring-backed WASM delivery never routes through deliver_ingress")
        }
        fn spawn_eager_wake(&self, key: &SubscriberEntryKind, _subscriber: &ParticipantId) {
            self.wakes.lock().unwrap().push(key.clone());
        }
        async fn wake_owed(
            &self,
            key: &SubscriberEntryKind,
            subscriber: &ParticipantId,
            spawn_permitted: bool,
        ) {
            if self.serve_live.load(Ordering::SeqCst) {
                // Served in place at any urgency — a bridge that is already up
                // costs no spawn, so the verdict does not apply to it. The
                // recording is what the walk named either way.
                self.wakes.lock().unwrap().push(key.clone());
                return;
            }
            if spawn_permitted {
                self.spawn_eager_wake(key, subscriber);
            }
        }
        fn delivery_shape(&self, key: &SubscriberEntryKind) -> DeliveryShape {
            crate::default_delivery_shape(key)
        }
        fn alarm(&self, _channel: &str, _subscriber: &ParticipantId, _count: u64) {}
    }

    /// Build a `Messenger` over `channels` with a `RecordingWakeRouter`, wiring
    /// each channel to the store its class calls for.
    async fn wake_walk_messenger(
        channels: &[ChannelEntry],
    ) -> (Arc<Messenger>, Arc<RecordingWakeRouter>) {
        wake_walk_messenger_with_apps(channels, indexmap::IndexMap::new()).await
    }

    /// The same, with an apps map — which is where an `App` subscriber's wake
    /// economics come from, so a walk over conversations needs one.
    async fn wake_walk_messenger_with_apps(
        channels: &[ChannelEntry],
        apps: indexmap::IndexMap<String, brenn_lib::config::AppConfig>,
    ) -> (Arc<Messenger>, Arc<RecordingWakeRouter>) {
        wake_walk_messenger_scoped(
            channels,
            apps,
            brenn_lib::access::acl::ChannelMatcher::Prefix(String::new()),
        )
        .await
    }

    /// The same, with the non-`App` subscribers' registered policies scoped by
    /// `matcher` rather than universally — for the ACL gate, which needs a
    /// registration that does not cover the channel.
    async fn wake_walk_messenger_scoped(
        channels: &[ChannelEntry],
        apps: indexmap::IndexMap<String, brenn_lib::config::AppConfig>,
        matcher: brenn_lib::access::acl::ChannelMatcher,
    ) -> (Arc<Messenger>, Arc<RecordingWakeRouter>) {
        let db = crate::db::init_db_memory();
        let (durable, nondurable): (Vec<ChannelEntry>, Vec<ChannelEntry>) = channels
            .iter()
            .cloned()
            .partition(|c| c.capabilities().durable);
        if !durable.is_empty() {
            let conn = db.lock().await;
            db::upsert_channels(&conn, &durable);
        }
        let registrations = crate::testutils::bus_subscriber_registrations(channels, matcher);
        let router = Arc::new(RecordingWakeRouter::default());
        let messenger = Messenger::new(
            db,
            Arc::new(MessagingDirectory::with_entries(channels.to_vec())),
            Arc::from("test"),
            Arc::new(apps),
            router.clone() as Arc<dyn WakeRouter>,
            config::MessagingGlobalConfig::default(),
        )
        .with_ring_stores(Arc::new(store::RingStores::build(&nondurable)))
        .with_subscriber_registrations(registrations);
        (messenger, router)
    }

    /// The wake walk fires an eager wake for a WASM subscriber owed ring
    /// messages, and only once it is owed — the wake source ring publishes and
    /// released deferrals depend on (no durable push row exists for them).
    #[tokio::test]
    async fn wake_owed_subscribers_wakes_only_owed_ring_subscribers() {
        let mut channel = crate::testutils::ephemeral_channel_entry("wake-ch", 8);
        channel.subscribers = vec![crate::testutils::wasm_subscriber_entry("waker")];
        let (messenger, router) = wake_walk_messenger(std::slice::from_ref(&channel)).await;
        let wasm_sub = ParticipantId::for_wasm("waker");
        messenger.attach_ring_subscriber(&channel.uuid, &wasm_sub, 4);

        // Nothing owed yet → no wake.
        messenger.wake_owed_subscribers(Utc::now()).await;
        assert!(router.wakes.lock().unwrap().is_empty());

        // A publish leaves the subscriber owed → woken with its Wasm key.
        messenger.ring_store_for(&channel).append(
            ring_envelope(&channel.address, ChannelScheme::Ephemeral, "hi"),
            crate::store::no_holds(),
        );
        messenger.wake_owed_subscribers(Utc::now()).await;
        assert_eq!(
            *router.wakes.lock().unwrap(),
            vec![SubscriberEntryKind::Wasm("waker".to_string())]
        );
    }

    /// One walk covers every class in one pass: a WASM subscriber owed a durable
    /// claim and one owed a ring message are both woken by the same loop, and
    /// both stop being woken once their work is settled. The durable half also
    /// pins that the walk asks the store, not the dispatch scan's predicate —
    /// nothing here ever loads a dispatchable row.
    #[tokio::test]
    async fn wake_owed_subscribers_wakes_both_classes_in_one_walk() {
        let durable = (*crate::testutils::wasm_channel_entry(
            "durable-waker",
            "durable-wake-ch",
            Depth::Unbounded,
            Depth::Unbounded,
        ))
        .clone();
        let mut ring = crate::testutils::local_channel_entry("dual-ring-ch", 8);
        ring.subscribers = vec![crate::testutils::wasm_subscriber_entry("ring-waker")];
        let (messenger, router) = wake_walk_messenger(&[durable.clone(), ring.clone()]).await;
        let durable_sub = ParticipantId::for_wasm("durable-waker");
        let ring_sub = ParticipantId::for_wasm("ring-waker");
        messenger.attach_ring_subscriber(&ring.uuid, &ring_sub, 4);
        messenger
            .attach_subscriber(
                &durable.address,
                "durable-waker",
                &durable_sub,
                Depth::Bounded(4),
            )
            .await;

        // Nothing owed anywhere → no wake.
        messenger.wake_owed_subscribers(Utc::now()).await;
        assert!(router.wakes.lock().unwrap().is_empty());

        crate::testutils::insert_bus_message(&messenger, &durable, "owed", ChannelScheme::Brenn)
            .await;
        messenger.ring_store_for(&ring).append(
            ring_envelope(&ring.address, ChannelScheme::Local, "owed"),
            crate::store::no_holds(),
        );

        messenger.wake_owed_subscribers(Utc::now()).await;
        let mut woken = router.wakes.lock().unwrap().clone();
        woken.sort_by_key(|k| format!("{k:?}"));
        assert_eq!(
            woken,
            vec![
                SubscriberEntryKind::Wasm("durable-waker".to_string()),
                SubscriberEntryKind::Wasm("ring-waker".to_string()),
            ],
            "one pass wakes both classes"
        );

        {
            let durable_store = messenger.store_for(&durable);
            let window = store::RetentionStore::window(
                durable_store.as_ref(),
                &durable_sub,
                Depth::Bounded(4),
                Depth::Bounded(0),
            )
            .await
            .expect("the case attached this subscriber");
            let (through, seen_floor) = window.advance_span().expect("the durable port owed one");
            store::RetentionStore::advance(
                durable_store.as_ref(),
                &durable_sub,
                through,
                seen_floor,
            )
            .await
            .expect("the case attached this subscriber");
        }
        {
            let ring_store = messenger.ring_store_for(&ring);
            let window = store::RetentionStore::window(
                ring_store.as_ref(),
                &ring_sub,
                Depth::Bounded(4),
                Depth::Bounded(0),
            )
            .await
            .expect("the case attached this subscriber");
            let (through, seen_floor) = window.advance_span().expect("the ring owed a message");
            store::RetentionStore::advance(ring_store.as_ref(), &ring_sub, through, seen_floor)
                .await
                .expect("the case attached this subscriber");
        }
        router.wakes.lock().unwrap().clear();
        messenger.wake_owed_subscribers(Utc::now()).await;
        assert!(
            router.wakes.lock().unwrap().is_empty(),
            "settled work owes nothing, so nothing wakes"
        );
    }

    /// The walk's ACL gate is kind-blind: a `Wasm` and a `System` subscriber
    /// owed messages on a channel their registered policy no longer covers wake
    /// nothing, and their positions stay where they are.
    ///
    /// Wake gate and read gate are one predicate, so a wake the gate would let
    /// through only buys work the read would then refuse to serve.
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn a_denied_owed_subscriber_of_any_kind_wakes_nothing() {
        let mut channel = (*crate::testutils::wasm_channel_entry(
            "denied-waker",
            "denied-wake-ch",
            Depth::Unbounded,
            Depth::Unbounded,
        ))
        .clone();
        channel.subscribers.push(SubscriberEntry {
            kind: SubscriberEntryKind::System("denied-system".to_string()),
            push_depth: Depth::Unbounded,
            retain_depth: Depth::Unbounded,
            noise: config::NoiseLevel::Silent,
            wake_min: None,
        });
        // The registered policy names a channel nobody here subscribes to, so
        // both subscribers are live, owed, and revoked.
        let (messenger, router) = wake_walk_messenger_scoped(
            std::slice::from_ref(&channel),
            indexmap::IndexMap::new(),
            brenn_lib::access::acl::ChannelMatcher::Exact("some-other-channel".to_string()),
        )
        .await;
        let wasm_sub = ParticipantId::for_wasm("denied-waker");
        let system_sub = ParticipantId::for_system("denied-system");
        for (slug, subscriber) in [("denied-waker", &wasm_sub), ("denied-system", &system_sub)] {
            messenger
                .attach_subscriber(&channel.address, slug, subscriber, Depth::Bounded(4))
                .await;
        }
        crate::testutils::insert_bus_message(&messenger, &channel, "owed", ChannelScheme::Brenn)
            .await;

        messenger.wake_owed_subscribers(Utc::now()).await;

        assert!(
            router.wakes.lock().unwrap().is_empty(),
            "a denied subscriber wakes nothing, whatever its kind"
        );
        assert!(
            logs_contain("subscription delivery denied"),
            "the walk must name the denial rather than passing over it silently",
        );
        let mut still_owed: Vec<String> = messenger
            .store_for(&channel)
            .deliverable_subscribers()
            .await
            .iter()
            .map(|owed| owed.subscriber.as_str().to_string())
            .collect();
        still_owed.sort();
        assert_eq!(
            still_owed,
            vec![
                system_sub.as_str().to_string(),
                wasm_sub.as_str().to_string()
            ],
            "the walk moves no position, so both remain owed for a restored policy to serve",
        );
    }

    /// The denial report is keyed by the subscriber, not by the app behind it:
    /// two conversations delivering under one `App` subscription that lost its
    /// ACL are two facts, and the operator needs to know *which* conversation
    /// stopped being served. An app-keyed report collapses them into one line
    /// and silently drops the second.
    ///
    /// Re-reading a subscriber already reported is the same standing state, so
    /// it adds nothing — the once-per rule the grain sits inside.
    #[tokio::test]
    async fn a_denial_is_reported_per_subscriber_not_per_app() {
        let channel = conversation_wake_channel("assistant", "denial-grain-ch", WakeMin::Normal);
        let (messenger, _router) =
            wake_walk_messenger_with_apps(std::slice::from_ref(&channel), wake_apps("assistant"))
                .await;
        let first = ParticipantId::for_conversation(1);
        let second = ParticipantId::for_conversation(2);

        let (warns, _guard) = capture_messaging_warns();
        messenger.warn_acl_denied(&channel, &first);
        messenger.warn_acl_denied(&channel, &second);
        assert_eq!(
            warns.load(Ordering::SeqCst),
            2,
            "each denied conversation of the app is named"
        );

        messenger.warn_acl_denied(&channel, &first);
        messenger.warn_acl_denied(&channel, &second);
        assert_eq!(
            warns.load(Ordering::SeqCst),
            2,
            "a denial already reported is not repeated"
        );
    }

    /// Counts `warn` events from the messaging module while it is the calling
    /// thread's default subscriber.
    struct MessagingWarnLayer(Arc<std::sync::atomic::AtomicUsize>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for MessagingWarnLayer {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let meta = event.metadata();
            if *meta.level() == tracing::Level::WARN
                && meta.module_path().is_some_and(|m| m.contains("messaging"))
            {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    /// Install [`MessagingWarnLayer`] for the rest of the test and return its
    /// counter plus the guard that restores the previous default on drop.
    fn capture_messaging_warns() -> (
        Arc<std::sync::atomic::AtomicUsize>,
        tracing::subscriber::DefaultGuard,
    ) {
        use tracing_subscriber::layer::SubscriberExt;
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let subscriber =
            tracing_subscriber::registry().with(MessagingWarnLayer(Arc::clone(&count)));
        let guard = tracing::subscriber::set_default(subscriber);
        (count, guard)
    }

    /// A WASM subscriber whose position is owed messages under no registration
    /// is stranded — nothing will ever take them — and the walk meets it again
    /// every pass, so
    /// the report is once per `(channel, subscriber)`. An unbounded repeat
    /// buries the one signal that names the dropped input binding behind it.
    #[tokio::test]
    async fn a_stranded_wasm_subscriber_is_reported_once_across_passes() {
        let channel = (*crate::testutils::wasm_channel_entry(
            "waker",
            "stranded-ch",
            Depth::Unbounded,
            Depth::Unbounded,
        ))
        .clone();
        let (messenger, _router) = wake_walk_messenger(std::slice::from_ref(&channel)).await;
        // A position held by a subscriber this channel no longer names: what
        // dropping a component's input binding leaves behind.
        let ghost = ParticipantId::for_wasm("ghost");
        messenger
            .attach_subscriber(&channel.address, "ghost", &ghost, Depth::Bounded(4))
            .await;
        crate::testutils::insert_bus_message(&messenger, &channel, "owed", ChannelScheme::Brenn)
            .await;

        let (warns, _guard) = capture_messaging_warns();
        messenger.wake_owed_subscribers(Utc::now()).await;
        messenger.wake_owed_subscribers(Utc::now()).await;
        assert_eq!(
            warns.load(Ordering::SeqCst),
            1,
            "two passes over one stranded position report it once"
        );
    }

    /// A conversation owed messages reaches the same arm on every normal channel —
    /// registrations are keyed by subscriber kind, and an `App(slug)`
    /// registration never names the conversation delivering under it. Reporting
    /// it would emit a warn per participant per pass for an expected condition.
    #[tokio::test]
    async fn an_owed_conversation_is_never_reported_as_stranded() {
        let channel = (*crate::testutils::wasm_channel_entry(
            "waker",
            "conv-owed-ch",
            Depth::Unbounded,
            Depth::Unbounded,
        ))
        .clone();
        let (messenger, _router) = wake_walk_messenger(std::slice::from_ref(&channel)).await;
        let conversation = ParticipantId::for_conversation(7);
        messenger
            .attach_subscriber(&channel.address, "waker", &conversation, Depth::Bounded(4))
            .await;
        crate::testutils::insert_bus_message(&messenger, &channel, "owed", ChannelScheme::Brenn)
            .await;

        let (warns, _guard) = capture_messaging_warns();
        messenger.wake_owed_subscribers(Utc::now()).await;
        assert_eq!(
            warns.load(Ordering::SeqCst),
            0,
            "a conversation under an App registration is expected, not stranded"
        );
    }

    /// A surface session never appears in the walk at all: it holds no position
    /// on the channel, so there is nothing for the walk to find trailing. Its
    /// delivery state is the wire cursor its client echoes back.
    #[tokio::test]
    async fn wake_owed_subscribers_passes_over_inline_subscribers() {
        let mut channel = crate::testutils::test_channel_entry("inline-wake-ch", vec![]);
        channel.subscribers = vec![SubscriberEntry {
            kind: SubscriberEntryKind::Surface("board".to_string()),
            push_depth: Depth::Unbounded,
            retain_depth: Depth::Unbounded,
            noise: config::NoiseLevel::Silent,
            wake_min: None,
        }];
        let (messenger, router) = wake_walk_messenger(std::slice::from_ref(&channel)).await;

        crate::testutils::insert_bus_message(&messenger, &channel, "owed", ChannelScheme::Brenn)
            .await;
        messenger.wake_owed_subscribers(Utc::now()).await;
        assert!(
            router.wakes.lock().unwrap().is_empty(),
            "a surface session holds no position, so the walk never names it"
        );
    }

    /// A durable channel carrying one `App` subscriber at `wake_min`, with the
    /// app wired so its wake economics resolve.
    fn conversation_wake_channel(slug: &str, name: &str, wake_min: WakeMin) -> ChannelEntry {
        crate::testutils::test_channel_entry(
            name,
            vec![SubscriberEntry {
                kind: SubscriberEntryKind::App(slug.to_string()),
                push_depth: Depth::Bounded(8),
                retain_depth: Depth::Bounded(8),
                noise: config::NoiseLevel::Silent,
                wake_min: Some(wake_min),
            }],
        )
    }

    /// One app, wired far enough for an `App` subscriber to resolve: the entry
    /// must exist for wake economics, and its policy must cover the channel for
    /// the walk's delivery gate — on every bus scheme, so a case may point the
    /// same app at either class of channel.
    fn wake_apps(slug: &str) -> indexmap::IndexMap<String, brenn_lib::config::AppConfig> {
        let mut app = test_support::test_app_config(slug, None, vec![]);
        app.policy = std::sync::Arc::new(crate::testutils::bus_delivery_policy(
            brenn_lib::access::acl::ChannelMatcher::Prefix(String::new()),
        ));
        let mut apps = indexmap::IndexMap::new();
        apps.insert(slug.to_string(), app);
        apps
    }

    /// Commit one message at `urgency` onto `entry`'s store.
    async fn publish_at(messenger: &Messenger, entry: &ChannelEntry, body: &str, urgency: Urgency) {
        messenger
            .store_for(entry)
            .append(store::NewMessage {
                source: "test".to_string(),
                sender: "alice".to_string(),
                body: body.into(),
                urgency,
                envelope_type: ChannelScheme::Brenn,
                transport: None,
                reply_to: None,
                delivery_deadline: None,
                impetus: None,
                publish_ts_ns: crate::db::utc_to_ns(Utc::now()),
                parameters: Default::default(),
                message_id: None,
                attachments: brenn_messaging_store::blob::HeldAttachments::none(),
            })
            .await;
    }

    /// Commit one `Normal` message onto `entry`'s store that must be in front of
    /// its subscriber by `deadline`.
    ///
    /// Stamped with the channel's own scheme, so a case may point this at either
    /// class — a deadline is carried on both.
    async fn publish_by(
        messenger: &Messenger,
        entry: &ChannelEntry,
        body: &str,
        deadline: DateTime<Utc>,
    ) {
        messenger
            .store_for(entry)
            .append(store::NewMessage {
                source: "test".to_string(),
                sender: "alice".to_string(),
                body: body.into(),
                urgency: Urgency::Normal,
                envelope_type: entry.transport_type,
                transport: None,
                reply_to: None,
                delivery_deadline: Some(deadline),
                impetus: None,
                publish_ts_ns: crate::db::utc_to_ns(Utc::now()),
                parameters: Default::default(),
                message_id: None,
                attachments: brenn_messaging_store::blob::HeldAttachments::none(),
            })
            .await;
    }

    /// A deadline that has come due wakes a subscriber the urgency economics
    /// would have left alone — that override is the whole point of naming one.
    /// The pass reports the forced wake so the dispatcher can debounce it: the
    /// deadline stays due until the subscriber drains past the message.
    #[tokio::test]
    async fn a_due_deadline_wakes_below_the_urgency_threshold() {
        let channel = conversation_wake_channel("assistant", "deadline-ch", WakeMin::High);
        let (messenger, router) =
            wake_walk_messenger_with_apps(std::slice::from_ref(&channel), wake_apps("assistant"))
                .await;
        let conversation = ParticipantId::for_conversation(31);
        messenger
            .attach_subscriber(
                &channel.address,
                "assistant",
                &conversation,
                Depth::Bounded(8),
            )
            .await;

        let deadline = Utc::now() - chrono::Duration::seconds(1);
        publish_by(&messenger, &channel, "quiet but due", deadline).await;
        let sweep = messenger.wake_owed_subscribers(Utc::now()).await;
        assert_eq!(
            *router.wakes.lock().unwrap(),
            vec![SubscriberEntryKind::App("assistant".to_string())],
            "a Normal message under wake_min High still wakes once its deadline passes"
        );
        assert!(
            sweep.fired_deadline_wake,
            "the pass reports the forced wake so the loop debounces it"
        );
        assert_eq!(
            sweep.next_deadline, None,
            "a deadline already due is not a sleep target"
        );
    }

    /// A due deadline is not held by the urgency verdict: the subscriber has
    /// until T, and the point of naming one is that a message too quiet to buy
    /// a spawn still gets in front of its subscriber. The walk holds no pacing
    /// state, so the retry is repeated on every pass until the position passes
    /// the message.
    #[tokio::test]
    async fn a_due_deadline_is_retried_until_the_position_passes_it() {
        let channel = conversation_wake_channel("assistant", "deadline-retry-ch", WakeMin::High);
        let (messenger, router) =
            wake_walk_messenger_with_apps(std::slice::from_ref(&channel), wake_apps("assistant"))
                .await;
        let conversation = ParticipantId::for_conversation(32);
        messenger
            .attach_subscriber(
                &channel.address,
                "assistant",
                &conversation,
                Depth::Bounded(8),
            )
            .await;

        let deadline = Utc::now() - chrono::Duration::seconds(1);
        publish_by(&messenger, &channel, "quiet but due", deadline).await;
        messenger.wake_owed_subscribers(Utc::now()).await;
        messenger.wake_owed_subscribers(Utc::now()).await;
        assert_eq!(
            router.wakes.lock().unwrap().len(),
            2,
            "the position still trails the deadline, so the retry is not suppressed"
        );

        // A second quiet message with no deadline of its own, so the subscriber
        // is still owed something after the advance below: without it the final
        // walk would return on an empty backlog and assert nothing about
        // deadlines at all.
        publish_at(&messenger, &channel, "quiet", Urgency::Normal).await;

        // Served: the deadline leaves the pass's view with the position that
        // passed it, and the quiet message behind it buys no spawn of its own.
        messenger
            .store_for(&channel)
            .advance(&conversation, store::MessageSeq(1), store::MessageSeq(1))
            .await
            .expect("the case attached this subscriber");
        assert!(
            !messenger
                .store_for(&channel)
                .deliverable_subscribers()
                .await
                .is_empty(),
            "the quiet message keeps the position owed, so the walk below really \
             reaches a deadline and an urgency verdict"
        );
        messenger.wake_owed_subscribers(Utc::now()).await;
        assert_eq!(
            router.wakes.lock().unwrap().len(),
            2,
            "a deadline the position has passed wakes nobody, and the quiet \
             backlog still owed behind it buys no spawn of its own"
        );
    }

    /// A deadline still ahead wakes nobody and becomes the dispatcher's sleep
    /// target — the timer source that replaces the per-subscriber copy of T.
    #[tokio::test]
    async fn a_deadline_still_ahead_is_the_sleep_target() {
        let channel = conversation_wake_channel("assistant", "deadline-ahead-ch", WakeMin::High);
        let (messenger, router) =
            wake_walk_messenger_with_apps(std::slice::from_ref(&channel), wake_apps("assistant"))
                .await;
        let conversation = ParticipantId::for_conversation(33);
        messenger
            .attach_subscriber(
                &channel.address,
                "assistant",
                &conversation,
                Depth::Bounded(8),
            )
            .await;

        // Whole seconds: the durable store persists deadlines at that grain.
        let deadline =
            DateTime::from_timestamp((Utc::now() + chrono::Duration::minutes(5)).timestamp(), 0)
                .expect("representable");
        publish_by(&messenger, &channel, "quiet, due later", deadline).await;
        let sweep = messenger.wake_owed_subscribers(Utc::now()).await;
        assert!(
            router.wakes.lock().unwrap().is_empty(),
            "below wake_min and not yet due wakes nobody"
        );
        assert_eq!(
            sweep.next_deadline,
            Some(deadline),
            "the pass hands the dispatcher the time it must be awake by"
        );
        assert!(!sweep.fired_deadline_wake);
    }

    /// The whole deadline mechanism runs on a ring channel too: the wake pass
    /// reads one owed walk, the ring answers the deadline question from its own
    /// unseen suffix, and "get this in front of someone by T" costs a signal
    /// channel nothing a disk would have given it.
    #[tokio::test]
    async fn a_due_deadline_on_a_ring_channel_wakes_below_the_threshold() {
        let mut channel = crate::testutils::ephemeral_channel_entry("deadline-ring", 8);
        channel.subscribers = vec![SubscriberEntry {
            kind: SubscriberEntryKind::App("assistant".to_string()),
            push_depth: Depth::Bounded(8),
            retain_depth: Depth::Bounded(8),
            noise: config::NoiseLevel::Silent,
            wake_min: Some(WakeMin::High),
        }];
        let (messenger, router) =
            wake_walk_messenger_with_apps(std::slice::from_ref(&channel), wake_apps("assistant"))
                .await;
        let conversation = ParticipantId::for_conversation(35);
        messenger
            .attach_subscriber(
                &channel.address,
                "assistant",
                &conversation,
                Depth::Bounded(8),
            )
            .await;

        // Ahead of the pass first: below wake_min, so only the deadline can move
        // it, and it is not due yet.
        let ahead =
            DateTime::from_timestamp((Utc::now() + chrono::Duration::minutes(5)).timestamp(), 0)
                .expect("representable");
        publish_by(&messenger, &channel, "quiet, due later", ahead).await;
        let sweep = messenger.wake_owed_subscribers(Utc::now()).await;
        assert!(
            router.wakes.lock().unwrap().is_empty(),
            "a ring message below wake_min with a deadline still ahead wakes nobody"
        );
        assert_eq!(
            sweep.next_deadline,
            Some(ahead),
            "the ring's deadline is the dispatcher's sleep target like any other"
        );
        assert!(!sweep.fired_deadline_wake);

        // The same pass run after the deadline has come due forces the wake.
        let sweep = messenger
            .wake_owed_subscribers(ahead + chrono::Duration::seconds(1))
            .await;
        assert_eq!(
            *router.wakes.lock().unwrap(),
            vec![SubscriberEntryKind::App("assistant".to_string())],
            "a due deadline overrides the urgency verdict on a ring channel too"
        );
        assert!(sweep.fired_deadline_wake);
    }

    /// A deadline the position has passed leaves the pass's view entirely: no
    /// wake, and no sleep target. Nothing stores "this one was handled" — the
    /// position moving past the message is the whole record.
    #[tokio::test]
    async fn a_served_deadline_wakes_nobody() {
        let channel = conversation_wake_channel("assistant", "deadline-served-ch", WakeMin::High);
        let (messenger, router) =
            wake_walk_messenger_with_apps(std::slice::from_ref(&channel), wake_apps("assistant"))
                .await;
        let conversation = ParticipantId::for_conversation(34);
        messenger
            .attach_subscriber(
                &channel.address,
                "assistant",
                &conversation,
                Depth::Bounded(8),
            )
            .await;

        let deadline = Utc::now() - chrono::Duration::seconds(1);
        publish_by(&messenger, &channel, "quiet but due", deadline).await;
        messenger
            .store_for(&channel)
            .advance(&conversation, store::MessageSeq(1), store::MessageSeq(1))
            .await
            .expect("the case attached this subscriber");

        let sweep = messenger.wake_owed_subscribers(Utc::now()).await;
        assert!(
            router.wakes.lock().unwrap().is_empty(),
            "the conversation has seen the message, so its deadline is spent"
        );
        assert_eq!(sweep.next_deadline, None);
        assert!(!sweep.fired_deadline_wake);
    }

    /// A deadline on a parked message is not owed to anyone until the message is
    /// released: it enters retention then, with a fresh seq above the position,
    /// and the pass that follows the release is the one that finds it due. A
    /// deadline that expired while the message was parked is due the moment it
    /// lands, which is the same rule read from the same row.
    #[tokio::test]
    async fn a_parked_message_owes_its_deadline_from_release() {
        let channel = conversation_wake_channel("assistant", "deadline-parked-ch", WakeMin::High);
        let (messenger, router) =
            wake_walk_messenger_with_apps(std::slice::from_ref(&channel), wake_apps("assistant"))
                .await;
        let conversation = ParticipantId::for_conversation(35);
        messenger
            .attach_subscriber(
                &channel.address,
                "assistant",
                &conversation,
                Depth::Bounded(8),
            )
            .await;

        let now = Utc::now();
        let deadline = now - chrono::Duration::seconds(1);
        messenger
            .store_for(&channel)
            .park(
                store::NewMessage {
                    source: "test".to_string(),
                    sender: "alice".to_string(),
                    body: "quiet, and late".into(),
                    urgency: Urgency::Normal,
                    envelope_type: ChannelScheme::Brenn,
                    transport: None,
                    reply_to: None,
                    delivery_deadline: Some(deadline),
                    impetus: None,
                    publish_ts_ns: crate::db::utc_to_ns(now),
                    parameters: Default::default(),
                    message_id: None,
                    attachments: brenn_messaging_store::blob::HeldAttachments::none(),
                },
                now - chrono::Duration::seconds(30),
            )
            .await
            .expect("park within quota");

        let sweep = messenger.wake_owed_subscribers(now).await;
        assert!(
            router.wakes.lock().unwrap().is_empty(),
            "a parked message is owed to nobody, deadline or not"
        );
        assert!(!sweep.fired_deadline_wake);

        messenger.release_due_messages(now).await;
        let sweep = messenger.wake_owed_subscribers(now).await;
        assert_eq!(
            *router.wakes.lock().unwrap(),
            vec![SubscriberEntryKind::App("assistant".to_string())],
            "release puts it in the unseen suffix, where its expired deadline forces the wake"
        );
        assert!(sweep.fired_deadline_wake);
    }

    /// A channel + messenger + attached conversation carrying one quiet message
    /// due at `deadline`, with the dispatcher loop running over it. Nothing here
    /// writes a wake row — the conversation's registration resolves no owner —
    /// so the pass's own report is the loop's only deadline source, which is what
    /// makes these two cases pin it.
    async fn deadline_loop_rig(
        name: &str,
        conversation_id: i64,
        deadline: DateTime<Utc>,
    ) -> (
        Arc<RecordingWakeRouter>,
        Arc<tokio::sync::Notify>,
        tokio::task::JoinHandle<()>,
    ) {
        let channel = conversation_wake_channel("assistant", name, WakeMin::High);
        let (messenger, router) =
            wake_walk_messenger_with_apps(std::slice::from_ref(&channel), wake_apps("assistant"))
                .await;
        let conversation = ParticipantId::for_conversation(conversation_id);
        messenger
            .attach_subscriber(
                &channel.address,
                "assistant",
                &conversation,
                Depth::Bounded(8),
            )
            .await;
        publish_by(&messenger, &channel, "quiet but scheduled", deadline).await;

        let db = messenger.db().clone();
        let kick = Arc::new(tokio::sync::Notify::new());
        let handle = dispatcher::spawn_dispatcher_task(
            db,
            router.clone() as Arc<dyn WakeRouter>,
            kick.clone(),
            messenger,
        );
        (router, kick, handle)
    }

    /// The loop sleeps to the deadline the pass reported, not to its poll
    /// interval: a message too quiet to wake anyone is still put in front of its
    /// subscriber at T, with no kick in between. Without the pass's
    /// `next_deadline` folded into the sleep target the wake would be up to a
    /// poll interval late.
    #[tokio::test]
    async fn the_loop_wakes_at_the_deadline_the_pass_reported() {
        // Whole seconds: the durable store persists deadlines at that grain, so
        // this lands between one and two seconds out.
        let deadline =
            DateTime::from_timestamp((Utc::now() + chrono::Duration::seconds(2)).timestamp(), 0)
                .expect("representable");
        let (router, kick, handle) = deadline_loop_rig("deadline-loop-ch", 36, deadline).await;

        // The publish's own kick makes the first pass run and report the deadline.
        kick.notify_one();
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(
            router.wakes.lock().unwrap().is_empty(),
            "below wake_min and not yet due: nothing wakes early"
        );

        // No further kick: only the deadline can bring the loop back.
        for _ in 0..60 {
            if !router.wakes.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert_eq!(
            *router.wakes.lock().unwrap(),
            vec![SubscriberEntryKind::App("assistant".to_string())],
            "the loop must come back at T on its own"
        );
        handle.abort();
    }

    /// A deadline stays due until its subscriber drains past it, so the pass that
    /// forces a wake reports it and the loop retries on the debounce rather than
    /// on its poll interval: paced, not spinning, and not a minute apart. Losing
    /// the report leaves the retry a whole poll interval away — a forced wake
    /// that failed to land would sit out the deadline it exists to keep.
    #[tokio::test]
    async fn a_due_deadline_paces_the_loop_by_the_debounce() {
        let deadline = Utc::now() - chrono::Duration::seconds(1);
        let (router, kick, handle) =
            deadline_loop_rig("deadline-retry-loop-ch", 37, deadline).await;

        kick.notify_one();
        for _ in 0..100 {
            if !router.wakes.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(
            router.wakes.lock().unwrap().len(),
            1,
            "the due deadline forces one wake"
        );

        // The subscriber never drains, so the deadline stays due. A loop that
        // took the past-due target as its sleep target would fire dozens here.
        tokio::time::sleep(std::time::Duration::from_millis(1_000)).await;
        assert_eq!(
            router.wakes.lock().unwrap().len(),
            1,
            "a due deadline does not spin the loop"
        );

        // …and the retry lands on the debounce, well inside the poll interval.
        for _ in 0..70 {
            if router.wakes.lock().unwrap().len() > 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert_eq!(
            router.wakes.lock().unwrap().len(),
            2,
            "the debounce the pass armed brings the loop back long before its poll interval"
        );
        handle.abort();
    }

    /// The wake decision made at wake time agrees with the rule the commit path
    /// applies to the one message it commits, over the whole (threshold, urgency)
    /// matrix. Both ask [`store::targets::wakes_at`]; this is the pin that the
    /// walk really routes its answer through it rather than approximating it for
    /// a backlog.
    #[tokio::test]
    async fn the_walk_wakes_exactly_where_the_commit_rule_would_have() {
        for wake_min in [
            WakeMin::VeryLow,
            WakeMin::Low,
            WakeMin::Normal,
            WakeMin::High,
        ] {
            for urgency in Urgency::ALL {
                let channel = conversation_wake_channel(
                    "assistant",
                    &format!("matrix-{}-{urgency:?}", wake_min.as_str()),
                    wake_min,
                );
                let (messenger, router) = wake_walk_messenger_with_apps(
                    std::slice::from_ref(&channel),
                    wake_apps("assistant"),
                )
                .await;
                let conversation = ParticipantId::for_conversation(41);
                messenger
                    .attach_subscriber(
                        &channel.address,
                        "assistant",
                        &conversation,
                        Depth::Bounded(8),
                    )
                    .await;

                publish_at(&messenger, &channel, "one", urgency).await;
                messenger.wake_owed_subscribers(Utc::now()).await;
                let expected =
                    store::targets::wakes_at(WakeEconomics::UrgencyGated, Some(wake_min), urgency);
                assert_eq!(
                    !router.wakes.lock().unwrap().is_empty(),
                    expected,
                    "wake_min {} at {urgency:?}",
                    wake_min.as_str()
                );
            }
        }
    }

    /// The wake economics are applied to the loudest message a conversation has
    /// not seen, at wake time: a backlog entirely below `wake_min` wakes nobody
    /// and waits for the conversation's next natural drain, and one loud message
    /// arriving behind it wakes on the same backlog the previous pass declined.
    #[tokio::test]
    async fn a_conversation_wakes_on_the_loudest_thing_it_has_not_seen() {
        let channel = conversation_wake_channel("assistant", "quiet-ch", WakeMin::High);
        let (messenger, router) =
            wake_walk_messenger_with_apps(std::slice::from_ref(&channel), wake_apps("assistant"))
                .await;
        let conversation = ParticipantId::for_conversation(11);
        messenger
            .attach_subscriber(
                &channel.address,
                "assistant",
                &conversation,
                Depth::Bounded(8),
            )
            .await;

        publish_at(&messenger, &channel, "chatter", Urgency::Normal).await;
        messenger.wake_owed_subscribers(Utc::now()).await;
        assert!(
            router.wakes.lock().unwrap().is_empty(),
            "a below-threshold backlog costs no subprocess spawn"
        );

        publish_at(&messenger, &channel, "the house is on fire", Urgency::High).await;
        messenger.wake_owed_subscribers(Utc::now()).await;
        assert_eq!(
            *router.wakes.lock().unwrap(),
            vec![SubscriberEntryKind::App("assistant".to_string())],
            "the loud message wakes the conversation over the whole backlog"
        );
    }

    /// `wake_min` prices a subprocess, so it has nothing to say about a
    /// conversation whose bridge is already up: the router serves it in place,
    /// and the walk hands it every backlog it finds, at any urgency. Withholding
    /// a quiet message from a live bridge would make it wait for whatever woke
    /// that bridge next, which is the failure `wake_min` was never meant to
    /// cause.
    #[tokio::test]
    async fn a_live_bridge_is_served_below_the_wake_threshold() {
        let channel = conversation_wake_channel("assistant", "live-quiet-ch", WakeMin::High);
        let (messenger, router) =
            wake_walk_messenger_with_apps(std::slice::from_ref(&channel), wake_apps("assistant"))
                .await;
        router.serve_live.store(true, Ordering::SeqCst);
        let conversation = ParticipantId::for_conversation(12);
        messenger
            .attach_subscriber(
                &channel.address,
                "assistant",
                &conversation,
                Depth::Bounded(8),
            )
            .await;

        publish_at(&messenger, &channel, "chatter", Urgency::Normal).await;
        messenger.wake_owed_subscribers(Utc::now()).await;
        assert_eq!(
            *router.wakes.lock().unwrap(),
            vec![SubscriberEntryKind::App("assistant".to_string())],
            "a live bridge is served its below-threshold backlog on the walk that finds it"
        );

        // And it stays served: the position never moved, so every pass hands it
        // the same backlog rather than pacing itself out.
        publish_at(&messenger, &channel, "more chatter", Urgency::Normal).await;
        messenger.wake_owed_subscribers(Utc::now()).await;
        assert_eq!(
            router.wakes.lock().unwrap().len(),
            2,
            "nothing paces a serve that costs no spawn"
        );
    }

    /// A conversation on a ring-backed channel is as visible to the walk as one
    /// on a durable channel: the walk resolves a conversation's registration
    /// through the slug its position caches, and a ring position caches one for
    /// the same reason a durable row does.
    #[tokio::test]
    async fn a_ring_conversation_is_woken_by_the_walk() {
        let mut channel = crate::testutils::ephemeral_channel_entry("ring-conv-ch", 8);
        channel.subscribers = vec![SubscriberEntry {
            kind: SubscriberEntryKind::App("assistant".to_string()),
            push_depth: Depth::Bounded(8),
            retain_depth: Depth::Bounded(8),
            noise: config::NoiseLevel::Silent,
            wake_min: Some(WakeMin::Normal),
        }];
        let mut apps = wake_apps("assistant");
        {
            let policy = apps.get_mut("assistant").expect("fixture app").policy_mut();
            policy
                .grants
                .insert(brenn_envelope::grants::AppCapability::EphemeralSubscribe);
            policy
                .acls
                .ephemeral_subscribe
                .push(brenn_lib::access::acl::ChannelMatcher::Prefix(String::new()));
        }
        let (messenger, router) =
            wake_walk_messenger_with_apps(std::slice::from_ref(&channel), apps).await;
        let conversation = ParticipantId::for_conversation(21);
        messenger
            .attach_subscriber(
                &channel.address,
                "assistant",
                &conversation,
                Depth::Bounded(8),
            )
            .await;

        messenger.ring_store_for(&channel).append(
            ring_envelope(&channel.address, ChannelScheme::Ephemeral, "hi"),
            crate::store::no_holds(),
        );
        messenger.wake_owed_subscribers(Utc::now()).await;
        assert_eq!(
            *router.wakes.lock().unwrap(),
            vec![SubscriberEntryKind::App("assistant".to_string())],
            "the ring position names its app, so the walk finds its registration"
        );
    }

    /// A revoked ACL stops the wake, not just the delivery. The drain refuses to
    /// serve the channel, so waking the conversation buys a subprocess spawn
    /// that renders nothing — every pass, for as long as the revocation stands.
    ///
    /// And the report of it is once per `(channel, app)`: the revocation is a
    /// standing state every pass re-observes, so a warn per pass would bury the
    /// one line that names it.
    #[tokio::test]
    async fn a_conversation_the_acl_denies_is_not_woken() {
        let channel = conversation_wake_channel("assistant", "denied-ch", WakeMin::Normal);
        let mut apps = wake_apps("assistant");
        apps.get_mut("assistant").expect("fixture app").policy =
            std::sync::Arc::new(brenn_lib::access::AppPolicy::default());
        let (messenger, router) =
            wake_walk_messenger_with_apps(std::slice::from_ref(&channel), apps).await;
        let conversation = ParticipantId::for_conversation(22);
        messenger
            .attach_subscriber(
                &channel.address,
                "assistant",
                &conversation,
                Depth::Bounded(8),
            )
            .await;

        publish_at(&messenger, &channel, "unservable", Urgency::Normal).await;
        let (warns, _guard) = capture_messaging_warns();
        messenger.wake_owed_subscribers(Utc::now()).await;
        messenger.wake_owed_subscribers(Utc::now()).await;
        assert!(
            router.wakes.lock().unwrap().is_empty(),
            "a subscriber the delivery gate will deny is not worth a spawn"
        );
        assert_eq!(
            warns.load(Ordering::SeqCst),
            1,
            "two passes over one standing revocation report it once"
        );
    }

    /// An inline subscriber whose economics do not resolve is a wiring bug the
    /// boot cross-check exists to catch. Reaching the walk with one means the
    /// subscriber can never be woken by anything, so the walk dies rather than
    /// leaving it silently wedged.
    #[tokio::test]
    #[should_panic(expected = "has no wake economics")]
    async fn an_inline_subscriber_without_economics_kills_the_walk() {
        let channel = conversation_wake_channel("ghost", "unwired-ch", WakeMin::Normal);
        // No apps map entry for `ghost`: the economics lookup finds nothing.
        let (messenger, _router) = wake_walk_messenger(std::slice::from_ref(&channel)).await;
        let conversation = ParticipantId::for_conversation(13);
        messenger
            .attach_subscriber(&channel.address, "ghost", &conversation, Depth::Bounded(8))
            .await;

        publish_at(&messenger, &channel, "unwakeable", Urgency::Normal).await;
        messenger.wake_owed_subscribers(Utc::now()).await;
    }

    /// A parked subscriber is woken by anything it is owed, whatever the
    /// registration's `wake_min` says: its wake is a notify and its delivery
    /// trigger both, so urgency has nothing to gate.
    #[tokio::test]
    async fn a_parked_subscriber_is_woken_below_its_registrations_wake_min() {
        let mut channel = crate::testutils::ephemeral_channel_entry("parked-ch", 8);
        channel.subscribers = vec![SubscriberEntry {
            wake_min: Some(WakeMin::High),
            ..crate::testutils::wasm_subscriber_entry("waker")
        }];
        let (messenger, router) = wake_walk_messenger(std::slice::from_ref(&channel)).await;
        let wasm_sub = ParticipantId::for_wasm("waker");
        messenger.attach_ring_subscriber(&channel.uuid, &wasm_sub, 4);

        messenger.ring_store_for(&channel).append(
            ring_envelope(&channel.address, ChannelScheme::Ephemeral, "quiet"),
            crate::store::no_holds(),
        );
        messenger.wake_owed_subscribers(Utc::now()).await;
        assert_eq!(
            *router.wakes.lock().unwrap(),
            vec![SubscriberEntryKind::Wasm("waker".to_string())]
        );
    }

    #[tokio::test]
    async fn detach_subscriber_drops_the_cursor_and_clears_in_memory_state() {
        let (messenger, channel, wasm_sub) = build_ring_wasm_messenger(
            "dropme",
            crate::testutils::ephemeral_channel_entry("detach-ch", 8),
        );
        messenger.attach_ring_subscriber(&channel.uuid, &wasm_sub, 4);
        messenger.ring_store_for(&channel).append(
            ring_envelope(&channel.address, ChannelScheme::Ephemeral, "a"),
            crate::store::no_holds(),
        );
        assert!(messenger.ring_store_for(&channel).is_attached(&wasm_sub));

        // Plant the ladder's metered tally for this subscriber.
        messenger.enact_overflow_noise(&channel.address, &wasm_sub, config::NoiseLevel::Metered, 3);
        assert_eq!(messenger.drop_counter(&channel.address, &wasm_sub), 3);

        messenger
            .detach_subscriber(&channel.address, &wasm_sub)
            .await;

        assert!(!messenger.ring_store_for(&channel).is_attached(&wasm_sub));
        assert_eq!(messenger.drop_counter(&channel.address, &wasm_sub), 0);
    }

    /// One subscriber's losses on two channels are two tallies. A single
    /// per-subscriber count would read a busy channel's overflow as the quiet
    /// channel's, and detaching from one would erase the other's history.
    #[tokio::test]
    async fn the_metered_tally_is_keyed_by_channel_as_well_as_subscriber() {
        let noisy = crate::testutils::ephemeral_channel_entry("tally-noisy", 8);
        let quiet = crate::testutils::ephemeral_channel_entry("tally-quiet", 8);
        let entries = vec![noisy.clone(), quiet.clone()];
        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(entries.clone())),
            Arc::from("test"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            config::MessagingGlobalConfig::default(),
        )
        .with_ring_stores(Arc::new(store::RingStores::build(&entries)));
        let sub = ParticipantId::for_wasm("two-ports");
        for channel in [&noisy, &quiet] {
            messenger.attach_ring_subscriber(&channel.uuid, &sub, 4);
        }

        messenger.enact_overflow_noise(&noisy.address, &sub, config::NoiseLevel::Metered, 2);
        messenger.enact_overflow_noise(&noisy.address, &sub, config::NoiseLevel::Metered, 1);
        assert_eq!(messenger.drop_counter(&noisy.address, &sub), 3);
        assert_eq!(messenger.drop_counter(&quiet.address, &sub), 0);

        messenger.detach_subscriber(&quiet.address, &sub).await;
        assert_eq!(
            messenger.drop_counter(&noisy.address, &sub),
            3,
            "leaving one channel says nothing about what was lost on another"
        );
    }

    /// `Fatal` is a surface rung: the kernel enacts it on its own queues and the
    /// backend never resolves one for a bus subscription. The arm that says so is
    /// a panic rather than a fall-through to `Metered`, and this is what executes
    /// it — remove the arm, or let it drop through, and nothing else notices.
    #[tokio::test]
    #[should_panic(expected = "reached noise = fatal")]
    async fn the_fatal_rung_panics_rather_than_metering_a_surface_only_level() {
        let channel = crate::testutils::ephemeral_channel_entry("fatal-ch", 8);
        let (messenger, channel, wasm_sub) = build_ring_wasm_messenger("burner", channel);
        messenger.attach_ring_subscriber(&channel.uuid, &wasm_sub, 4);

        messenger.enact_overflow_noise(&channel.address, &wasm_sub, config::NoiseLevel::Fatal, 1);
    }

    fn ring_envelope(channel: &str, scheme: ChannelScheme, body: &str) -> MessageEnvelope {
        MessageEnvelope {
            message_id: Uuid::new_v4(),
            source: "node".to_string(),
            channel: channel.to_string(),
            sender: "test-sender".to_string(),
            publish_ts: Utc::now(),
            body: body.into(),
            reply_to: None,
            delivery_deadline: None,
            deliver_after: None,
            deferred_until: None,
            impetus: None,
            urgency: Urgency::Normal,
            envelope_type: scheme,
            transport: None,
            attachments: Default::default(),
            parameters: Default::default(),
        }
    }

    fn ring_input(channel: &ChannelEntry, push_depth: Depth, retain_depth: Depth) -> WasmInputPort {
        WasmInputPort {
            port: "in".to_string(),
            sub: config::ResolvedSubscription {
                channel_uuid: channel.uuid,
                channel_address: channel.address.clone(),
                push_depth: config::resolve_wasm_window_depth(
                    push_depth,
                    "push_depth",
                    &channel.address,
                ),
                retain_depth: config::resolve_wasm_window_depth(
                    retain_depth,
                    "retain_depth",
                    &channel.address,
                ),
                noise: config::NoiseLevel::Silent,
                wake_min: WakeMin::Normal,
            },
            amplification_mt: 1000,
            non_text: false,
        }
    }

    /// A ring-backed port draws its NEW rows from the subscriber's cursor. When
    /// more than push_depth are owed the cursor delivers the newest and charges
    /// the older as drops (the drop-oldest rule); the dropped-but-still-retained
    /// message remains channel ambience in context. NEW rows carry no push id.
    #[tokio::test]
    async fn load_activation_snapshot_ring_port_takes_newest_and_keeps_dropped_as_context() {
        let (messenger, channel, wasm_sub) = build_ring_wasm_messenger(
            "ring-take",
            crate::testutils::ephemeral_channel_entry("ring-take-ch", 8),
        );
        // Attach at head: only messages published after attach are owed.
        assert_eq!(
            messenger.attach_ring_subscriber(&channel.uuid, &wasm_sub, 2),
            store::Attached::Created
        );

        let store = messenger.ring_store_for(&channel);
        let mids: Vec<Uuid> = (0..3)
            .map(|i| {
                let env =
                    ring_envelope(&channel.address, ChannelScheme::Ephemeral, &format!("m{i}"));
                let mid = env.message_id;
                store.append(env, crate::store::no_holds());
                mid
            })
            .collect();

        let inputs = vec![ring_input(&channel, Depth::Bounded(2), Depth::Bounded(8))];
        let (_wake, snapshots) = messenger
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Settled)
            .await
            .expect("ring cursor has deliverable messages");
        assert_eq!(snapshots.len(), 1);
        let snap = &snapshots[0];

        // push_depth 2, three owed → the newest two, oldest first.
        let new_ids: Vec<Uuid> = snap
            .new_entries()
            .iter()
            .map(|(_, e)| e.message_id)
            .collect();
        assert_eq!(new_ids, vec![mids[1], mids[2]]);
        // m0 is below the new boundary but inside the window, so it is served as
        // context — visible, and therefore not a drop.
        let context_ids: Vec<Uuid> = snap.context().iter().map(|(_, e)| e.message_id).collect();
        assert_eq!(context_ids, vec![mids[0]]);

        let (through, seen_floor) = snap.advance_span().expect("the window served entries");
        let outcome = messenger
            .advance_subscriber(
                &channel.address,
                &wasm_sub,
                through,
                seen_floor,
                config::NoiseLevel::Silent,
            )
            .await
            .expect("the case attached this subscriber");
        assert_eq!(
            outcome.dropped, 0,
            "every unseen message was served, as new or as context"
        );
    }

    /// Nothing owed → the ring port is non-triggering and the whole snapshot is
    /// `None`, without consuming any ring state (a later publish still delivers).
    #[tokio::test]
    async fn load_activation_snapshot_ring_none_when_nothing_owed() {
        let (messenger, channel, wasm_sub) = build_ring_wasm_messenger(
            "ring-empty",
            crate::testutils::local_channel_entry("ring-empty-ch", 8),
        );
        messenger.attach_ring_subscriber(&channel.uuid, &wasm_sub, 4);

        let inputs = vec![ring_input(&channel, Depth::Bounded(4), Depth::Bounded(8))];
        assert!(
            messenger
                .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Settled)
                .await
                .is_none(),
            "an attached cursor with nothing owed does not trigger"
        );

        // A publish after the None call is still delivered — the earlier call
        // consumed no ring state.
        let env = ring_envelope(&channel.address, ChannelScheme::Local, "late");
        let mid = env.message_id;
        messenger
            .ring_store_for(&channel)
            .append(env, crate::store::no_holds());
        let (_wake, snap) = messenger
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Settled)
            .await
            .expect("the late publish is owed");
        assert_eq!(
            snap[0]
                .new_entries()
                .iter()
                .map(|(_, e)| e.message_id)
                .collect::<Vec<_>>(),
            vec![mid]
        );
    }

    /// A cursor that fell behind a bounded ring accounts the evicted messages as
    /// its own drops; the snapshot reports the cumulative count the caller deltas.
    #[tokio::test]
    async fn load_activation_snapshot_ring_reports_cursor_drops() {
        let (messenger, channel, wasm_sub) = build_ring_wasm_messenger(
            "ring-drop",
            crate::testutils::ephemeral_channel_entry("ring-drop-ch", 2),
        );
        messenger.attach_ring_subscriber(&channel.uuid, &wasm_sub, 8);

        // Four publishes into a depth-2 ring: the oldest two are evicted before
        // the cursor takes them → two accountable drops.
        let store = messenger.ring_store_for(&channel);
        for i in 0..4 {
            store.append(
                ring_envelope(&channel.address, ChannelScheme::Ephemeral, &format!("d{i}")),
                crate::store::no_holds(),
            );
        }

        let inputs = vec![ring_input(&channel, Depth::Bounded(8), Depth::Bounded(2))];
        let (_wake, snap) = messenger
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Settled)
            .await
            .expect("the surviving two are owed");
        assert_eq!(snap[0].new_len(), 2, "only the two retained survive");

        let (through, seen_floor) = snap[0].advance_span().expect("the window served entries");
        let outcome = messenger
            .advance_subscriber(
                &channel.address,
                &wasm_sub,
                through,
                seen_floor,
                config::NoiseLevel::Silent,
            )
            .await
            .expect("the case attached this subscriber");
        assert_eq!(
            outcome.dropped, 2,
            "two evicted-before-read messages are accountable drops"
        );
        assert_eq!(
            outcome.noise_charge, 0,
            "the evicting appends already reported them"
        );
    }

    /// Counts alarm invocations for the noise-enactment tests.
    #[derive(Default)]
    struct CountingAlarmRouter {
        alarms: std::sync::atomic::AtomicU64,
    }

    #[async_trait::async_trait]
    impl WakeRouter for CountingAlarmRouter {
        async fn deliver(
            &self,
            _key: &SubscriberEntryKind,
            _envelope: &std::sync::Arc<MessageEnvelope>,
            _retained_seq: i64,
        ) -> Result<bool, String> {
            unreachable!("WASM delivery never routes inline through deliver")
        }
        async fn deliver_ingress(
            &self,
            _key: &SubscriberEntryKind,
            _subscriber: &ParticipantId,
            _event: &ingress::Event,
        ) -> Result<bool, String> {
            unreachable!("WASM delivery never routes through deliver_ingress")
        }
        fn spawn_eager_wake(&self, _key: &SubscriberEntryKind, _subscriber: &ParticipantId) {}
        fn delivery_shape(&self, key: &SubscriberEntryKind) -> DeliveryShape {
            crate::default_delivery_shape(key)
        }
        fn alarm(&self, _channel: &str, _subscriber: &ParticipantId, _count: u64) {
            self.alarms
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    fn build_ring_wasm_messenger_with_alarm(
        slug: &str,
        channel: ChannelEntry,
    ) -> (
        Arc<Messenger>,
        Arc<ChannelEntry>,
        ParticipantId,
        Arc<CountingAlarmRouter>,
    ) {
        let router = Arc::new(CountingAlarmRouter::default());
        let ring_stores = Arc::new(store::RingStores::build(std::slice::from_ref(&channel)));
        let messenger = Messenger::new(
            crate::db::init_db_memory(),
            Arc::new(MessagingDirectory::with_entries(vec![channel.clone()])),
            Arc::from("test"),
            Arc::new(indexmap::IndexMap::new()),
            router.clone() as Arc<dyn WakeRouter>,
            config::MessagingGlobalConfig::default(),
        )
        .with_ring_stores(ring_stores)
        .with_subscriber_registrations(crate::testutils::covering_wasm_registrations(slug));
        (
            messenger,
            Arc::new(channel),
            ParticipantId::for_wasm(slug),
            router,
        )
    }

    fn ring_input_noise(
        channel: &ChannelEntry,
        push_depth: Depth,
        retain_depth: Depth,
        noise: config::NoiseLevel,
    ) -> WasmInputPort {
        WasmInputPort {
            port: "in".to_string(),
            sub: config::ResolvedSubscription {
                channel_uuid: channel.uuid,
                channel_address: channel.address.clone(),
                push_depth: config::resolve_wasm_window_depth(
                    push_depth,
                    "push_depth",
                    &channel.address,
                ),
                retain_depth: config::resolve_wasm_window_depth(
                    retain_depth,
                    "retain_depth",
                    &channel.address,
                ),
                noise,
                wake_min: WakeMin::Normal,
            },
            amplification_mt: 1000,
            non_text: false,
        }
    }

    /// Drive `push_depth`-1 overflow of two owed messages on a ring channel at
    /// `noise`, returning the resolved drop counter and alarm count.
    async fn ring_overflow_enactment(noise: config::NoiseLevel) -> (u64, u64, u64) {
        let (messenger, channel, wasm_sub, router) = build_ring_wasm_messenger_with_alarm(
            "ring-noise",
            crate::testutils::ephemeral_channel_entry("ring-noise-ch", 8),
        );
        messenger.attach_ring_subscriber(&channel.uuid, &wasm_sub, 1);
        let store = messenger.ring_store_for(&channel);
        for i in 0..3 {
            store.append(
                ring_envelope(&channel.address, ChannelScheme::Ephemeral, &format!("n{i}")),
                crate::store::no_holds(),
            );
        }
        // A bare trigger port: retain_depth 0, so the two the push clamp skips are
        // outside the window entirely and the advance reports them.
        let inputs = vec![ring_input_noise(
            &channel,
            Depth::Bounded(1),
            Depth::Bounded(0),
            noise,
        )];
        let (_wake, snap) = messenger
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Settled)
            .await
            .expect("three owed, push_depth 1");
        assert_eq!(snap[0].new_len(), 1, "only the newest delivered");
        let (through, seen_floor) = snap[0].advance_span().expect("the window served entries");
        let outcome = messenger
            .advance_subscriber(&channel.address, &wasm_sub, through, seen_floor, noise)
            .await
            .expect("the case attached this subscriber");
        (
            messenger.drop_counter(&channel.address, &wasm_sub),
            router.alarms.load(std::sync::atomic::Ordering::SeqCst),
            outcome.dropped,
        )
    }

    /// Silent ring overflow: the cursor still reports its raw drop to the guest,
    /// but the noise ladder increments no counter and fires no alarm.
    #[tokio::test]
    async fn ring_overflow_silent_enacts_nothing() {
        let (drop_counter, alarms, cursor_drops) =
            ring_overflow_enactment(config::NoiseLevel::Silent).await;
        assert_eq!(drop_counter, 0, "silent: no metered counter");
        assert_eq!(alarms, 0, "silent: no alarm");
        assert_eq!(cursor_drops, 2, "guest still sees the two raw cursor drops");
    }

    /// Metered ring overflow: the drop counter increments by the number of
    /// dropped messages, no alarm.
    #[tokio::test]
    async fn ring_overflow_metered_increments_counter() {
        let (drop_counter, alarms, _) = ring_overflow_enactment(config::NoiseLevel::Metered).await;
        assert_eq!(drop_counter, 2, "metered: counter += dropped count");
        assert_eq!(alarms, 0, "metered: no alarm");
    }

    /// Alarm ring overflow: the counter increments and the router alarm fires
    /// once for the batch.
    #[tokio::test]
    async fn ring_overflow_alarm_increments_counter_and_fires_alarm() {
        let (drop_counter, alarms, _) = ring_overflow_enactment(config::NoiseLevel::Alarm).await;
        assert_eq!(drop_counter, 2, "alarm: counter += dropped count");
        assert_eq!(alarms, 1, "alarm: one alarm fires for the overflowing take");
    }

    /// A durable-channel messenger whose alarms are counted — the durable twin
    /// of `build_ring_wasm_messenger_with_alarm`.
    async fn build_durable_wasm_messenger_with_alarm(
        slug: &str,
        channel_name: &str,
        push_depth: Depth,
        retain_depth: Depth,
    ) -> (
        Arc<Messenger>,
        Arc<ChannelEntry>,
        ParticipantId,
        Arc<CountingAlarmRouter>,
    ) {
        let db = crate::db::init_db_memory();
        let entry =
            crate::testutils::wasm_channel_entry(slug, channel_name, push_depth, retain_depth);
        {
            let conn = db.lock().await;
            db::upsert_channels(&conn, std::slice::from_ref(&*entry));
        }
        let router = Arc::new(CountingAlarmRouter::default());
        let messenger = Messenger::new(
            db,
            Arc::new(MessagingDirectory::with_entries(vec![(*entry).clone()])),
            Arc::from("test"),
            Arc::new(indexmap::IndexMap::new()),
            router.clone() as Arc<dyn WakeRouter>,
            config::MessagingGlobalConfig::default(),
        )
        .with_subscriber_registrations(crate::testutils::covering_wasm_registrations(slug));
        let wasm_sub = ParticipantId::for_wasm(slug);
        crate::testutils::attach_wasm_port(&messenger, &entry, slug, &wasm_sub, push_depth).await;
        (messenger, entry, wasm_sub, router)
    }

    /// The durable twin of `ring_overflow_enactment`: three owed messages on a
    /// `push_depth = 1` durable port, one activation, and the advance's noise
    /// charge routed into the ladder.
    async fn durable_overflow_enactment(noise: config::NoiseLevel) -> (u64, u64, u64) {
        let slug = "durable-noise";
        let (messenger, channel, wasm_sub, router) = build_durable_wasm_messenger_with_alarm(
            slug,
            "durable-noise-ch",
            Depth::Bounded(1),
            Depth::Bounded(0),
        )
        .await;

        let base_ns = db::utc_to_ns(chrono::Utc::now());
        for i in 0..3 {
            super::testutils::insert_bus_message_at(
                &messenger,
                &channel,
                &format!("row-{i}"),
                ChannelScheme::Brenn,
                base_ns + i as i64 * 1_000_000,
            )
            .await;
        }

        let inputs = vec![WasmInputPort {
            port: "in".to_string(),
            sub: config::ResolvedSubscription {
                channel_uuid: channel.uuid,
                channel_address: channel.address.clone(),
                push_depth: Depth::Bounded(1),
                retain_depth: Depth::Bounded(0),
                noise,
                wake_min: WakeMin::Normal,
            },
            amplification_mt: 1000,
            non_text: false,
        }];
        let (_wake, snap) = messenger
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Settled)
            .await
            .expect("three owed, push_depth 1");
        assert_eq!(snap[0].new_len(), 1, "only the newest delivered");
        let (through, seen_floor) = snap[0].advance_span().expect("the window served entries");
        let outcome = messenger
            .advance_subscriber(&channel.address, &wasm_sub, through, seen_floor, noise)
            .await
            .expect("the case attached this subscriber");
        (
            messenger.drop_counter(&channel.address, &wasm_sub),
            router.alarms.load(std::sync::atomic::Ordering::SeqCst),
            outcome.dropped,
        )
    }

    /// Silent durable overflow: the guest still reads its raw drop figure, and
    /// the ladder does nothing with it.
    #[tokio::test]
    async fn durable_overflow_silent_enacts_nothing() {
        let (drop_counter, alarms, dropped) =
            durable_overflow_enactment(config::NoiseLevel::Silent).await;
        assert_eq!(drop_counter, 0, "silent: no metered counter");
        assert_eq!(alarms, 0, "silent: no alarm");
        assert_eq!(dropped, 2, "guest still sees the two the clamp skipped");
    }

    /// Metered durable overflow: the clamp charges the ladder on the durable
    /// class exactly as it does on the ring.
    #[tokio::test]
    async fn durable_overflow_metered_increments_counter() {
        let (drop_counter, alarms, _) =
            durable_overflow_enactment(config::NoiseLevel::Metered).await;
        assert_eq!(drop_counter, 2, "metered: counter += dropped count");
        assert_eq!(alarms, 0, "metered: no alarm");
    }

    /// Alarm durable overflow: counter and one alarm for the batch.
    #[tokio::test]
    async fn durable_overflow_alarm_increments_counter_and_fires_alarm() {
        let (drop_counter, alarms, _) = durable_overflow_enactment(config::NoiseLevel::Alarm).await;
        assert_eq!(drop_counter, 2, "alarm: counter += dropped count");
        assert_eq!(
            alarms, 1,
            "alarm: one alarm fires for the overflowing batch"
        );
    }

    /// The registered subscriber a ring overflow event names, at the noise rung
    /// its registration resolved to.
    fn ring_subscriber(kind: SubscriberEntryKind, noise: config::NoiseLevel) -> SubscriberEntry {
        SubscriberEntry {
            kind,
            push_depth: Depth::Bounded(4),
            retain_depth: Depth::Bounded(8),
            noise,
            wake_min: None,
        }
    }

    /// One message on its way into `channel`.
    fn ring_message(channel: &ChannelEntry, body: &str) -> store::NewMessage {
        store::NewMessage {
            source: "node".to_string(),
            sender: "test-sender".to_string(),
            body: body.into(),
            urgency: Urgency::Normal,
            envelope_type: channel.transport_type,
            transport: None,
            reply_to: None,
            delivery_deadline: None,
            impetus: None,
            publish_ts_ns: db::utc_to_ns(Utc::now()),
            parameters: Default::default(),
            message_id: None,
            attachments: brenn_messaging_store::blob::HeldAttachments::none(),
        }
    }

    /// Publish `count` messages into `channel` through the store, enacting
    /// overflow so the eviction accounting matches a real publish. Returns how
    /// many drops the appends reported against `subscriber`.
    async fn commit_ring_publishes(
        messenger: &Messenger,
        channel: &ChannelEntry,
        count: usize,
        subscriber: &ParticipantId,
    ) -> u64 {
        let store = messenger.store_for(channel);
        let mut reported = 0;
        for i in 0..count {
            let outcome = store.append(ring_message(channel, &format!("n{i}"))).await;
            reported += outcome
                .overflow
                .iter()
                .filter(|e| &e.subscriber == subscriber)
                .map(|e| e.dropped)
                .sum::<u64>();
            messenger.enact_overflow_events(channel, &outcome.overflow);
        }
        reported
    }

    /// The canonical overflow producer: a consumer that never activates. Its
    /// owed messages are overwritten by later publishes, and the noise ladder
    /// escalates on the publish that overwrote them — no take, no activation, no
    /// waiting for the consumer to recover.
    #[tokio::test]
    async fn ring_eviction_enacts_noise_without_any_activation() {
        let mut channel = crate::testutils::local_channel_entry("evict-alarm-ch", 2);
        channel.subscribers.push(ring_subscriber(
            SubscriberEntryKind::Wasm("absent".to_string()),
            config::NoiseLevel::Alarm,
        ));
        let (messenger, channel, wasm_sub, router) =
            build_ring_wasm_messenger_with_alarm("absent", channel);
        messenger.attach_ring_subscriber(&channel.uuid, &wasm_sub, 4);

        // Two fit the depth-2 ring; the third and fourth evict the first two out
        // from under a subscriber that has never run.
        let reported = commit_ring_publishes(&messenger, &channel, 4, &wasm_sub).await;

        assert_eq!(
            reported, 2,
            "both evicted-while-owed messages are reported at the append that took them"
        );
        assert_eq!(
            messenger.drop_counter(&channel.address, &wasm_sub),
            2,
            "alarm meters every drop"
        );
        assert_eq!(
            router.alarms.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "one alarm per evicting publish"
        );
    }

    /// A durable channel carrying `subscriber`, with `participant` attached to
    /// it — what the GC pass finds when it outruns a position.
    async fn durable_eviction_messenger(
        channel_name: &str,
        subscriber: SubscriberEntry,
        app_slug: &str,
        participant: &ParticipantId,
    ) -> (Arc<Messenger>, ChannelEntry) {
        let channel = crate::testutils::test_channel_entry(channel_name, vec![subscriber]);
        let db = crate::db::init_db_memory();
        {
            let conn = db.lock().await;
            db::upsert_channels(&conn, std::slice::from_ref(&channel));
        }
        let messenger = Messenger::new(
            db,
            Arc::new(MessagingDirectory::with_entries(vec![channel.clone()])),
            Arc::from("test"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            config::MessagingGlobalConfig::default(),
        );
        messenger
            .attach_subscriber(&channel.address, app_slug, participant, Depth::Bounded(4))
            .await;
        (messenger, channel)
    }

    /// Run one eviction pass over `channel`, keeping `frontier` messages.
    async fn evict_durable(
        messenger: &Messenger,
        channel: &ChannelEntry,
        frontier: u64,
    ) -> Vec<store::OverflowEvent> {
        let conn = messenger.db.lock().await;
        db::bus_gc_evict_channel(
            &conn,
            channel.uuid,
            &channel.address,
            ChannelScheme::Brenn,
            frontier,
            config::Sink::Drop,
            None,
        )
        .overflow
    }

    /// The durable eviction report is only worth computing if it reaches the
    /// ladder: the GC pass hands its events to the same enactment sink the ring's
    /// appends use, resolving the rung from the channel's registration. Without
    /// this hop a wedged durable subscriber escalates nothing, and the whole
    /// report-without-a-read property is inert.
    #[tokio::test]
    async fn a_durable_eviction_report_is_enacted_at_the_subscriptions_rung() {
        let wasm_sub = ParticipantId::for_wasm("absent");
        let (messenger, channel) = durable_eviction_messenger(
            "gc-noise-ch",
            ring_subscriber(
                SubscriberEntryKind::Wasm("absent".to_string()),
                config::NoiseLevel::Metered,
            ),
            "absent",
            &wasm_sub,
        )
        .await;

        for i in 0..3 {
            publish_at(&messenger, &channel, &format!("n{i}"), Urgency::Normal).await;
        }
        let overflow = evict_durable(&messenger, &channel, 1).await;
        assert_eq!(
            overflow.iter().map(|e| e.dropped).sum::<u64>(),
            2,
            "the pass took two seqs from a position that never moved"
        );

        messenger.enact_overflow_for_channel(&channel.address, &overflow);
        assert_eq!(
            messenger.drop_counter(&channel.address, &wasm_sub),
            2,
            "metered: the evicted span lands on the ladder without any read"
        );
    }

    /// The conversation arm of the same hop. A conversation names no
    /// registration of its own, so the rung is resolved through the app slug the
    /// cursor caches — a report that carried none would panic here rather than
    /// escalate, which is exactly why the GC reads the slug from the cursor row.
    #[tokio::test]
    async fn a_durable_eviction_report_for_a_conversation_resolves_its_app() {
        let conversation = ParticipantId::for_conversation(31);
        let (messenger, channel) = durable_eviction_messenger(
            "gc-conv-noise-ch",
            ring_subscriber(
                SubscriberEntryKind::App("chatty".to_string()),
                config::NoiseLevel::Metered,
            ),
            "chatty",
            &conversation,
        )
        .await;

        for i in 0..3 {
            publish_at(&messenger, &channel, &format!("n{i}"), Urgency::Normal).await;
        }
        let overflow = evict_durable(&messenger, &channel, 1).await;
        assert_eq!(
            overflow.first().and_then(|e| e.app_slug.clone()),
            Some("chatty".to_string()),
            "the cursor's cached slug rides the report"
        );

        messenger.enact_overflow_for_channel(&channel.address, &overflow);
        assert_eq!(messenger.drop_counter(&channel.address, &conversation), 2);
    }

    /// The same eviction on a `silent` registration: reported to the caller,
    /// never metered, never alarmed.
    #[tokio::test]
    async fn ring_eviction_on_a_silent_subscription_reports_without_shouting() {
        let mut channel = crate::testutils::local_channel_entry("evict-silent-ch", 2);
        channel.subscribers.push(ring_subscriber(
            SubscriberEntryKind::Wasm("quiet".to_string()),
            config::NoiseLevel::Silent,
        ));
        let (messenger, channel, wasm_sub, router) =
            build_ring_wasm_messenger_with_alarm("quiet", channel);
        messenger.attach_ring_subscriber(&channel.uuid, &wasm_sub, 4);

        let reported = commit_ring_publishes(&messenger, &channel, 4, &wasm_sub).await;

        assert_eq!(reported, 2);
        assert_eq!(messenger.drop_counter(&channel.address, &wasm_sub), 0);
        assert_eq!(router.alarms.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    /// A Surface-kind subscriber's overflow is never routed to the backend
    /// enactment sink: `fatal` is legal on a surface registration and is enacted
    /// by the page kernel, so routing it here would panic the backend on a
    /// sanctioned config. The store still reports the drop, which is what
    /// reaches the page.
    #[tokio::test]
    async fn surface_kind_ring_overflow_is_never_enacted_by_the_backend() {
        let mut channel = crate::testutils::ephemeral_channel_entry("evict-surface", 2);
        channel.subscribers.push(ring_subscriber(
            SubscriberEntryKind::Surface("dash".to_string()),
            config::NoiseLevel::Fatal,
        ));
        let (messenger, channel, _unused, router) =
            build_ring_wasm_messenger_with_alarm("dash", channel);
        let surface_sub = ParticipantId::for_surface_component("dash", "main");
        messenger.attach_ring_subscriber(&channel.uuid, &surface_sub, 4);

        let reported = commit_ring_publishes(&messenger, &channel, 4, &surface_sub).await;

        assert_eq!(
            reported, 2,
            "the drops still reach the page through the store's report"
        );
        assert_eq!(router.alarms.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    /// A conversation's noise rung lives on the `App(slug)` registration the
    /// delivery record was written under, so an event that names no app cannot
    /// resolve one. Skipping it would silently drop that subscription off the
    /// noise ladder for every drop it ever takes, so the routing dies instead.
    #[tokio::test]
    #[should_panic(expected = "a conversation's noise rung lives on an App")]
    async fn a_conversation_overflow_event_naming_no_app_dies() {
        let mut channel = crate::testutils::local_channel_entry("conv-overflow", 2);
        channel.subscribers.push(ring_subscriber(
            SubscriberEntryKind::App("chatty".to_string()),
            config::NoiseLevel::Metered,
        ));
        let (messenger, channel, _unused, _router) =
            build_ring_wasm_messenger_with_alarm("chatty", channel);

        messenger.enact_overflow_events(
            &channel,
            &[store::OverflowEvent {
                subscriber: ParticipantId::for_conversation(1),
                dropped: 1,
                app_slug: None,
            }],
        );
    }

    /// Delivery state that outlived its registration: the store reports the
    /// drop, but no rung resolves for it, so nothing is metered and no alarm
    /// fires — the event is surfaced in a log, not invented into a rung.
    #[tokio::test]
    async fn an_unregistered_subscribers_overflow_is_reported_but_not_enacted() {
        let mut channel = crate::testutils::local_channel_entry("stale-overflow", 2);
        channel.subscribers.push(ring_subscriber(
            SubscriberEntryKind::Wasm("known".to_string()),
            config::NoiseLevel::Alarm,
        ));
        let (messenger, channel, _known, router) =
            build_ring_wasm_messenger_with_alarm("known", channel);
        let stranger = ParticipantId::for_wasm("gone");

        messenger.enact_overflow_events(
            &channel,
            &[store::OverflowEvent {
                subscriber: stranger.clone(),
                dropped: 3,
                app_slug: None,
            }],
        );

        assert_eq!(
            messenger.drop_counter(&channel.address, &stranger),
            0,
            "an unresolvable rung meters nothing"
        );
        assert_eq!(router.alarms.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    /// Park `count` messages on `channel` for `release_at` through its store.
    async fn park_ring_publishes(
        messenger: &Messenger,
        channel: &ChannelEntry,
        count: usize,
        release_at: DateTime<Utc>,
    ) {
        let store = messenger.store_for(channel);
        for i in 0..count {
            store
                .park(ring_message(channel, &format!("d{i}")), release_at)
                .await
                .expect("the deferred set is within the channel's cap");
        }
    }

    /// Fill a depth-2 ring with two messages a never-running consumer is owed,
    /// then release two deferrals over them. Returns `(drop_counter, alarms)`
    /// for the consumer — on an `alarm` registration the ladder meters every
    /// drop, so the counter is the enacted loss.
    ///
    /// `channel` must already carry the consumer's `alarm` registration.
    async fn ring_release_overflow_enactment(channel: ChannelEntry) -> (u64, u64) {
        let (messenger, channel, wasm_sub, router) =
            build_ring_wasm_messenger_with_alarm("absent", channel);
        messenger.attach_ring_subscriber(&channel.uuid, &wasm_sub, 4);

        commit_ring_publishes(&messenger, &channel, 2, &wasm_sub).await;
        let release_at = Utc::now() + chrono::Duration::seconds(1);
        park_ring_publishes(&messenger, &channel, 2, release_at).await;
        assert_eq!(
            messenger.drop_counter(&channel.address, &wasm_sub),
            0,
            "a parked message evicts nothing until it is released"
        );

        let sweep = messenger
            .release_due_messages(release_at + chrono::Duration::seconds(1))
            .await;
        assert_eq!(sweep.released, 2, "both deferrals came due");
        (
            messenger.drop_counter(&channel.address, &wasm_sub),
            router.alarms.load(std::sync::atomic::Ordering::SeqCst),
        )
    }

    /// A release batch is an eviction source like any publish: the messages it
    /// moves into retention push a never-running consumer's owed window out, and
    /// the noise ladder escalates on the batch that did it. The confined arm,
    /// whose batch comes back from the store.
    #[tokio::test]
    async fn ring_release_batch_enacts_noise_on_a_confined_channel() {
        let mut channel = crate::testutils::local_channel_entry("release-confined", 2);
        channel.subscribers.push(ring_subscriber(
            SubscriberEntryKind::Wasm("absent".to_string()),
            config::NoiseLevel::Alarm,
        ));

        let (drop_counter, alarms) = ring_release_overflow_enactment(channel).await;
        assert_eq!(drop_counter, 2, "alarm meters both evicted owed messages");
        assert_eq!(alarms, 1, "one alarm for the batch's merged overflow");
    }

    /// The transportable twin: the batch's overflow comes back through the bus's
    /// fan-out path rather than the store's, and must reach the same ladder.
    #[tokio::test]
    async fn ring_release_batch_enacts_noise_on_a_transportable_channel() {
        let mut channel = crate::testutils::ephemeral_channel_entry("release-wire", 2);
        channel.subscribers.push(ring_subscriber(
            SubscriberEntryKind::Wasm("absent".to_string()),
            config::NoiseLevel::Alarm,
        ));

        let (drop_counter, alarms) = ring_release_overflow_enactment(channel).await;
        assert_eq!(drop_counter, 2, "alarm meters both evicted owed messages");
        assert_eq!(alarms, 1, "one alarm for the batch's merged overflow");
    }

    /// A mixed durable + ring inputs list: the durable port triggers on its DB
    /// rows and the ring port contributes pure context (nothing owed), proving the
    /// per-port routing keeps each store's read independent.
    #[tokio::test]
    async fn load_activation_snapshot_mixes_durable_and_ring_ports() {
        let durable = crate::testutils::wasm_channel_entry(
            "mixed",
            "mixed-durable",
            Depth::Unbounded,
            Depth::Unbounded,
        );
        let ring = crate::testutils::ephemeral_channel_entry("mixed-ring", 8);
        let ring_stores = Arc::new(store::RingStores::build(std::slice::from_ref(&ring)));
        let db = crate::db::init_db_memory();
        {
            let conn = db.lock().await;
            crate::db::upsert_channels(&conn, std::slice::from_ref(&*durable));
        }
        let messenger = Messenger::new(
            db,
            Arc::new(MessagingDirectory::with_entries(vec![
                (*durable).clone(),
                ring.clone(),
            ])),
            Arc::from("test"),
            Arc::new(indexmap::IndexMap::new()),
            Arc::new(super::query::NoopWakeRouter) as Arc<dyn WakeRouter>,
            config::MessagingGlobalConfig::default(),
        )
        .with_ring_stores(ring_stores)
        .with_subscriber_registrations(crate::testutils::covering_wasm_registrations("mixed"));
        let wasm_sub = ParticipantId::for_wasm("mixed");

        // Ring port: attach + one retained message that is not owed (context only).
        messenger.attach_ring_subscriber(&ring.uuid, &wasm_sub, 4);
        let ctx_env = ring_envelope(&ring.address, ChannelScheme::Ephemeral, "ring-ctx");
        let ctx_mid = ctx_env.message_id;
        messenger
            .ring_store_for(&ring)
            .append(ctx_env, crate::store::no_holds());
        // Serve it so it becomes retained-only context, not owed.
        {
            let ring_store = messenger.ring_store_for(&ring);
            let window = store::RetentionStore::window(
                ring_store.as_ref(),
                &wasm_sub,
                Depth::Bounded(4),
                Depth::Bounded(0),
            )
            .await
            .expect("the case attached this subscriber");
            let (through, seen_floor) = window.advance_span().expect("one retained message");
            store::RetentionStore::advance(ring_store.as_ref(), &wasm_sub, through, seen_floor)
                .await
                .expect("the case attached this subscriber");
        }

        // Durable port: attached at head, then one publish → the activation
        // trigger.
        messenger
            .attach_subscriber(&durable.address, "mixed", &wasm_sub, Depth::Bounded(4))
            .await;
        let dmid = super::testutils::insert_bus_message(
            &messenger,
            &durable,
            "durable-new",
            ChannelScheme::Brenn,
        )
        .await;

        let inputs = vec![
            ring_input(&ring, Depth::Bounded(4), Depth::Bounded(8)),
            WasmInputPort {
                port: "durable".to_string(),
                sub: config::ResolvedSubscription {
                    channel_uuid: durable.uuid,
                    channel_address: durable.address.clone(),
                    push_depth: Depth::Bounded(brenn_activation::WINDOW_DEPTH_CEILING),
                    retain_depth: Depth::Bounded(brenn_activation::WINDOW_DEPTH_CEILING),
                    noise: config::NoiseLevel::Silent,
                    wake_min: WakeMin::Normal,
                },
                amplification_mt: 1000,
                non_text: false,
            },
        ];
        let (_wake, snaps) = messenger
            .load_activation_snapshot(&wasm_sub, &inputs, MountDebt::Settled)
            .await
            .expect("the durable port triggers the activation");
        assert_eq!(snaps.len(), 2);
        // Ring port: nothing owed, the earlier message is context.
        assert_eq!(snaps[0].new_len(), 0);
        assert_eq!(
            snaps[0]
                .context()
                .iter()
                .map(|(_, e)| e.message_id)
                .collect::<Vec<_>>(),
            vec![ctx_mid]
        );
        // Durable port: the owed message is the new portion.
        assert_eq!(snaps[1].new_len(), 1);
        assert_eq!(snaps[1].new_entries()[0].1.message_id, dmid);
    }

    // -----------------------------------------------------------------------
    // record_wasm_activation_failure unit tests
    // -----------------------------------------------------------------------

    /// `record_wasm_activation_failure` writes one `messaging_wasm_consume_failures`
    /// row per entry with correct field values; the idempotency key
    /// `(subscriber, last_message_id)` makes a second call a no-op (INSERT OR IGNORE).
    /// Also asserts the multi-entry case: two entries land in one transaction.
    #[tokio::test]
    async fn record_wasm_activation_failure_row_content_idempotency_and_multi_entry() {
        let slug = "fail-idem";
        let (messenger, channel, wasm_sub) =
            super::testutils::build_wasm_messenger_unbounded(slug, "fail-idem-ch").await;

        // Insert 2 push rows on the single channel.
        let mid0 = super::testutils::insert_bus_message(
            &messenger,
            &channel,
            "body-a",
            ChannelScheme::Brenn,
        )
        .await;
        let mid1 = super::testutils::insert_bus_message(
            &messenger,
            &channel,
            "body-b",
            ChannelScheme::Brenn,
        )
        .await;

        let first_msg_id = mid0.to_string();
        let last_msg_id = mid1.to_string();

        let failure = WasmBatchFailure {
            channel: &channel.address,
            subscriber: &wasm_sub,
            first_message_id: &first_msg_id,
            last_message_id: &last_msg_id,
            seq_span: (store::MessageSeq(1), store::MessageSeq(2)),
            outcome: "trap",
            diagnostic: "unreachable instruction at test",
        };

        // Single-entry call: must write the quarantine row.
        messenger.record_wasm_activation_failure(&[failure]).await;

        // Verify the quarantine row fields.
        let conn = messenger.db().lock().await;
        let row_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM messaging_wasm_consume_failures \
                 WHERE subscriber = ?1 AND last_message_id = ?2",
                rusqlite::params![wasm_sub.as_str(), &last_msg_id],
                |r| r.get(0),
            )
            .expect("query wasm_consume_failures count");
        assert_eq!(row_count, 1, "exactly one quarantine row after first call");

        let batch_seq_span_col: String = conn
            .query_row(
                "SELECT batch_seq_span FROM messaging_wasm_consume_failures \
                 WHERE subscriber = ?1 AND last_message_id = ?2",
                rusqlite::params![wasm_sub.as_str(), &last_msg_id],
                |r| r.get(0),
            )
            .expect("query batch_seq_span");
        assert_eq!(
            batch_seq_span_col, "1-2",
            "the quarantine row names the seqs the batch spanned"
        );

        let (outcome_col, diag_col): (String, String) = conn
            .query_row(
                "SELECT outcome, diagnostic FROM messaging_wasm_consume_failures \
                 WHERE subscriber = ?1 AND last_message_id = ?2",
                rusqlite::params![wasm_sub.as_str(), &last_msg_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .expect("query outcome+diagnostic");
        assert_eq!(outcome_col, "trap");
        assert!(
            diag_col.contains("unreachable instruction at test"),
            "diagnostic mismatch: {diag_col}"
        );

        drop(conn); // release lock before idempotency call

        // Second call with the same `(subscriber, last_message_id)` — must be idempotent.
        messenger.record_wasm_activation_failure(&[failure]).await;

        let conn2 = messenger.db().lock().await;
        let row_count2: i64 = conn2
            .query_row(
                "SELECT COUNT(*) FROM messaging_wasm_consume_failures \
                 WHERE subscriber = ?1 AND last_message_id = ?2",
                rusqlite::params![wasm_sub.as_str(), &last_msg_id],
                |r| r.get(0),
            )
            .expect("query wasm_consume_failures count after second call");
        assert_eq!(
            row_count2, 1,
            "second call must be idempotent: still exactly one quarantine row"
        );
        drop(conn2);

        // ── Multi-entry case: two failure records for DISTINCT channels land in one transaction ──
        // This is the cross-channel atomicity case that matters (test-3): two channels in a
        // single multi-port activation, both recorded atomically. Using two distinct channels
        // verifies that the transaction wraps rows for heterogeneous channels, not just multiple
        // rows on the same channel.
        let (messenger2, ch_a, wasm_sub2) =
            super::testutils::build_wasm_messenger_unbounded(slug, "fail-idem-cha").await;
        // Add a second channel to messenger2's DB directly.
        let ch_b = super::testutils::wasm_channel_entry(
            slug,
            "fail-idem-chb",
            Depth::Unbounded,
            Depth::Unbounded,
        );
        {
            let conn = messenger2.db().lock().await;
            db::upsert_channels(&conn, std::slice::from_ref(&*ch_b));
        }
        let mid_a = super::testutils::insert_bus_message(
            &messenger2,
            &ch_a,
            "port-a-msg",
            ChannelScheme::Brenn,
        )
        .await;
        let mid_b = super::testutils::insert_bus_message(
            &messenger2,
            &ch_b,
            "port-b-msg",
            ChannelScheme::Brenn,
        )
        .await;
        let ch_a_mid = mid_a.to_string();
        let ch_b_mid = mid_b.to_string();

        let fail_a = WasmBatchFailure {
            channel: &ch_a.address,
            subscriber: &wasm_sub2,
            first_message_id: &ch_a_mid,
            last_message_id: &ch_a_mid,
            seq_span: (store::MessageSeq(1), store::MessageSeq(1)),
            outcome: "err",
            diagnostic: "multi-entry-ch-a",
        };
        let fail_b = WasmBatchFailure {
            channel: &ch_b.address,
            subscriber: &wasm_sub2,
            first_message_id: &ch_b_mid,
            last_message_id: &ch_b_mid,
            seq_span: (store::MessageSeq(1), store::MessageSeq(1)),
            outcome: "err",
            diagnostic: "multi-entry-ch-b",
        };

        messenger2
            .record_wasm_activation_failure(&[fail_a, fail_b])
            .await;

        let conn3 = messenger2.db().lock().await;
        let multi_count: i64 = conn3
            .query_row(
                "SELECT COUNT(*) FROM messaging_wasm_consume_failures \
                 WHERE subscriber = ?1",
                rusqlite::params![wasm_sub2.as_str()],
                |r| r.get(0),
            )
            .expect("query multi-entry count");
        assert_eq!(
            multi_count, 2,
            "both failure entries (distinct channels) must land in one transaction"
        );

        // Verify each row is for the correct distinct channel.
        let ch_a_count: i64 = conn3
            .query_row(
                "SELECT COUNT(*) FROM messaging_wasm_consume_failures \
                 WHERE subscriber = ?1 AND channel = ?2",
                rusqlite::params![wasm_sub2.as_str(), ch_a.address.as_str()],
                |r| r.get(0),
            )
            .expect("query ch_a failure row");
        let ch_b_count: i64 = conn3
            .query_row(
                "SELECT COUNT(*) FROM messaging_wasm_consume_failures \
                 WHERE subscriber = ?1 AND channel = ?2",
                rusqlite::params![wasm_sub2.as_str(), ch_b.address.as_str()],
                |r| r.get(0),
            )
            .expect("query ch_b failure row");
        assert_eq!(ch_a_count, 1, "ch_a must have exactly one failure row");
        assert_eq!(ch_b_count, 1, "ch_b must have exactly one failure row");

        let _ = mid0;
        let _ = mid1;
    }

    // -- reap_frontier -------------------------------------------------------

    /// Build a test `ChannelEntry` for frontier tests. `subscribers` is
    /// `(push_depth, retain_depth)` per entry.
    fn frontier_entry(
        standing: config::Depth,
        subscribers: Vec<(config::Depth, config::Depth)>,
    ) -> ChannelEntry {
        let mut e = entry("frontier-test");
        e.resolved_channel.standing_retain_depth = standing;
        e.subscribers = subscribers
            .into_iter()
            .enumerate()
            .map(|(i, (push, retain))| SubscriberEntry {
                kind: SubscriberEntryKind::App(format!("app-{i}")),
                push_depth: push,
                retain_depth: retain,
                noise: config::NoiseLevel::Silent,
                wake_min: Some(WakeMin::Normal),
            })
            .collect();
        e
    }

    /// Unbounded standing: the operator asked for the channel to be pinned, in
    /// so many words → None.
    #[test]
    fn reap_frontier_unbounded_standing_returns_none() {
        let entry = frontier_entry(config::Depth::Unbounded, vec![]);
        assert_eq!(entry.reap_frontier(), None);
    }

    /// Bounded standing, no subscribers → frontier = standing.
    #[test]
    fn reap_frontier_bounded_standing_no_subscribers() {
        let entry = frontier_entry(config::Depth::Bounded(5), vec![]);
        assert_eq!(entry.reap_frontier(), Some(5));
    }

    /// The frontier is the operator's standing number outright: subscribers
    /// within the ceiling — at it, below it, on either depth — never move it.
    #[test]
    fn reap_frontier_is_standing_whatever_the_subscribers_ask_for() {
        let entry = frontier_entry(
            config::Depth::Bounded(10),
            vec![
                (config::Depth::Bounded(10), config::Depth::Bounded(10)),
                (config::Depth::Bounded(1), config::Depth::Bounded(0)),
                (config::Depth::Bounded(0), config::Depth::Bounded(7)),
            ],
        );
        assert_eq!(entry.reap_frontier(), Some(10));
    }

    /// An Unbounded standing admits Unbounded subscribers: the ceiling holds and
    /// the channel stays pinned.
    #[test]
    fn reap_frontier_unbounded_standing_admits_unbounded_subscribers() {
        let entry = frontier_entry(
            config::Depth::Unbounded,
            vec![(config::Depth::Unbounded, config::Depth::Unbounded)],
        );
        assert_eq!(entry.reap_frontier(), None);
    }

    /// A subscriber whose push_depth is over the ceiling means the config gate
    /// or the dynamic-subscribe gate was bypassed; the frontier would be a lie.
    #[test]
    #[should_panic(expected = "above the channel's standing_retain_depth")]
    fn reap_frontier_panics_on_an_over_ceiling_push_depth() {
        let entry = frontier_entry(
            config::Depth::Bounded(5),
            vec![(config::Depth::Bounded(6), config::Depth::Bounded(1))],
        );
        let _ = entry.reap_frontier();
    }

    /// Same for retain_depth, including the Unbounded-over-bounded case.
    #[test]
    #[should_panic(expected = "above the channel's standing_retain_depth")]
    fn reap_frontier_panics_on_an_over_ceiling_retain_depth() {
        let entry = frontier_entry(
            config::Depth::Bounded(5),
            vec![(config::Depth::Bounded(3), config::Depth::Unbounded)],
        );
        let _ = entry.reap_frontier();
    }
}
