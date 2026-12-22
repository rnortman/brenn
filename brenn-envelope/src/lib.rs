//! Brenn message envelope wire types and the shared address vocabulary.
//!
//! This crate holds the types that form the external contract between the Brenn
//! host and WASM guest components, and — in [`addressing`] — the channel
//! address vocabulary all three of its consumer classes state in common: the
//! host, the WASM guests, and the `.brenn` configuration front end, which is
//! neither. [`grants`] holds the component capability vocabulary those same
//! three read, plus the surface kernel; [`fuel`] holds the figures a component's
//! fuel is computed from; [`channel_model`] holds the shape of a channel block,
//! which the front end and the boot builders both decide. It is intentionally
//! kept free of host-only dependencies (tokio, sqlite, etc.) so that guest
//! components may depend on it directly when compiled to
//! `wasm32-unknown-unknown`.
//!
//! Everything in [`addressing`] is target-independent: pure `&str`, `Uuid` and
//! `bool` work with no I/O, no clock and no host handle. That is the property
//! the `wasm32-unknown-unknown` build of this crate rests on, so an addition
//! reaching for any of them belongs in `brenn-lib` instead.
//!
//! The canonical definition lives here; `brenn-lib` re-exports everything from
//! this crate at the same paths so existing host callers are unaffected.
//!
//! Feature discipline: `chrono` is included with `default-features = false` and
//! only the `serde` + `alloc` features. Accidental feature creep (e.g. `clock`
//! or `wasmbind`) would fail loudly at compile time on `wasm32-unknown-unknown`.

use chrono::{DateTime, Utc};
use uuid::Uuid;

pub mod addressing;
pub mod agent;
pub mod attachment;
pub mod body;
pub mod channel_model;
pub mod chat;
pub mod delivery;
pub mod fuel;
pub mod grants;
pub mod mqtt_connection;
pub mod port_parameters;
pub mod shape;
#[cfg(feature = "testutils")]
pub mod testutils;
pub mod tool_schema;
pub mod topic_template;
pub mod versioned;
pub mod written_ranges;

pub use attachment::{
    AttachmentListError, AttachmentName, AttachmentNameError, Attachments, BlobId, BlobRef,
    MAX_ATTACHMENTS_PER_MESSAGE, PAYLOAD_ATTACHMENT, check_attachment_list,
};
pub use body::{
    BodyError, GuestBody, MessageBody, OCTET_STREAM, check_content_type, check_parts,
    is_text_content_type,
};
pub use shape::{
    EnvelopeHeader, EnvelopeShape, HeaderShape, ShapedEnvelope, TextShape, serialize_text_shape,
    write_attachment_metadata, write_attachment_refs,
};
pub use written_ranges::WrittenRanges;

// ---------------------------------------------------------------------------
// Address scheme
// ---------------------------------------------------------------------------

// This section holds the bus **address-prefix** vocabulary (`"brenn:"`,
// `"ephemeral:"`, …). The prefixes carry a trailing colon; the bare type tags
// (`ChannelScheme::as_str`) do not. `ChannelScheme::split` (below) is the sole
// classifier of an address by its prefix; `ChannelScheme::capabilities` derives
// the two capability axes from it.

/// Transport prefix for Brenn-internal channel addresses.
///
/// Non-`brenn:` prefixes are rejected at the API boundary as unknown
/// transports; bare names without a prefix are also rejected.
pub const BRENN_ADDRESS_PREFIX: &str = "brenn:";

/// Transport prefix for webhook channel addresses.
pub const WEBHOOK_ADDRESS_PREFIX: &str = "webhook:";

/// Transport prefix for MQTT channel addresses.
pub const MQTT_ADDRESS_PREFIX: &str = "mqtt:";

/// Transport prefix for ephemeral (non-persistent) channel addresses.
pub const EPHEMERAL_ADDRESS_PREFIX: &str = "ephemeral:";

/// Transport prefix for PWA push (egress-only) target addresses.
pub const PWA_PUSH_ADDRESS_PREFIX: &str = "pwa_push:";

/// Transport prefix for page-local channel addresses.
///
/// `local:` traffic never crosses the wire: the surface kernel's router is its
/// sole source of truth. A `local:` address reaching any server ingress path is
/// a broken invariant or a protocol violation, decided per site.
pub const LOCAL_ADDRESS_PREFIX: &str = "local:";

/// Separator between a surface's slug and a component instance in the
/// per-component sub-identity `surface:<slug>#<instance>`. Outside the slug and
/// instance charsets, so the form is unambiguous to split.
pub const SURFACE_SUB_IDENTITY_SEP: char = '#';

/// Compose a surface component's sub-identity from a surface participant id and
/// a component instance: `surface:kitchen` + `agenda-alice` →
/// `surface:kitchen#agenda-alice`.
///
/// The one place the sub-identity wire syntax is minted. Two parties derive it
/// independently — the server from the instance its boot-resolved declaration
/// set admits, the page-local router from its own port wiring — and they must
/// agree: a page-stamped envelope and a server-stamped one carrying different
/// grammars would misattribute on whichever side split them, the exact failure
/// this identity grain exists to prevent. Callers are responsible for validating
/// the halves; this composes, it does not police.
pub fn surface_sub_identity(participant: &str, instance: &str) -> String {
    format!("{participant}{SURFACE_SUB_IDENTITY_SEP}{instance}")
}

// ---------------------------------------------------------------------------
// ChannelScheme — the One True Enum
// ---------------------------------------------------------------------------

/// The single classifier for a bus channel address by its transport prefix.
///
/// `split` is the only function in the codebase that inspects an address prefix
/// to decide "which scheme is this". Every multi-scheme authorization or
/// dispatch decision matches exhaustively on this enum, so a new transport
/// cannot be added without the compiler flagging each site that must handle it.
///
/// The bare type tags (`as_str`) are byte-identical to the strings stored in
/// `messaging_messages.envelope_type` / `messaging_channels.transport_type` and
/// to the serialized listing tags; the string-pinning test guards that.
///
/// # The message-class division
///
/// Pick the class by blast radius and durability need, not by convenience. The
/// address prefix *is* the contract: it tells a reader the blast radius without
/// consulting any subscriber table.
///
/// - **`brenn:` — durable state.** Persisted before delivery, server-assigned
///   seq, recoverable via the retained window. **Never push high-frequency data
///   over durable channels.**
/// - **`ephemeral:` — cross-boundary, high-frequency, loss-tolerant.** Retained
///   in an in-memory ring; server-mediated, so it crosses the wire (the
///   shape for backend producer → surface consumer traffic, e.g. token
///   streaming).
/// - **`local:` — page-local.** Never crosses the wire; the surface kernel's
///   router is the sole source of truth, so there is no echo problem, no dual
///   position assignment, and delivery works with the link down. Permanently
///   unreachable from outside the page: reaching a `local:` channel externally
///   takes an explicit bridge component (subscribe `brenn:`, republish
///   `local:`).
/// - **`mqtt:` / `webhook:` — ingress transports.** Durable-class, but not
///   surface-bindable.
/// - **`pwa_push:` — egress-only.** No capabilities: nothing on the bus ever
///   receives from it (see [`ChannelScheme::capabilities`]).
///
/// Two further classes exist that are deliberately *not* `ChannelScheme`
/// variants, named here so the whole class space is visible from one place:
///
/// - **DOM events** are invisible transport *under* ports, never a vocabulary.
///   Components see messages on named ports and nothing else; a headless
///   instance uses direct import calls for the same vocabulary.
/// - **`sync`** is request/reply — its own port class, not a delivery flavor:
///   no queue, no retention, no position, no gap/replay semantics. It shares
///   almost nothing with the schemes above beyond the vocabulary (named ports,
///   envelopes, the publish error triple), which is why it is a binding-level
///   property rather than an address scheme. The kernel-originated form is
///   built: the surface's sync-call activation names its live port on the
///   activation itself, and the request envelope it carries is an ordinary
///   `Local` one on a never-routed address. The general binding-level form —
///   a sync port a config document can declare between two components — stays
///   reserved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChannelScheme {
    Brenn,
    Ephemeral,
    Local,
    Mqtt,
    Webhook,
    PwaPush,
}

/// The two axes on which channels differ at all, carried on a channel's
/// directory entry and chosen once, at registration, from its address scheme.
///
/// Everything else about a channel — bounded drop-oldest retention, replay,
/// typed gaps, deferral, the noise ladder — is identical across schemes, so it
/// belongs to the substrate rather than to a per-scheme branch. These two
/// capabilities are what remains: where retained data lives, and how far a
/// message may travel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChannelCapabilities {
    /// Retained data survives a process restart or crash.
    pub durable: bool,
    /// Messages may cross the process (backend) or page (surface) boundary.
    /// A non-transportable channel is never handed to a wire serializer or an
    /// egress adapter.
    pub transportable: bool,
}

impl ChannelCapabilities {
    /// Persisted and free to cross the wire — `brenn:`, `mqtt:`, `webhook:`.
    pub const DURABLE_TRANSPORTABLE: Self = Self {
        durable: true,
        transportable: true,
    };
    /// In memory only, but free to cross the wire — `ephemeral:`.
    pub const TRANSPORTABLE: Self = Self {
        durable: false,
        transportable: true,
    };
    /// In memory only and confined to the instance that hosts it — `local:`.
    pub const CONFINED: Self = Self {
        durable: false,
        transportable: false,
    };
}

impl ChannelScheme {
    /// Every variant. The single source enumerating tests use, so a new scheme
    /// cannot be added and silently skipped by a hand-listed test case set.
    pub const ALL: [ChannelScheme; 6] = [
        Self::Brenn,
        Self::Ephemeral,
        Self::Local,
        Self::Mqtt,
        Self::Webhook,
        Self::PwaPush,
    ];

    /// Splits a channel address into its scheme and the scheme-local remainder
    /// (the text after the prefix colon). `None` for any address that carries
    /// no recognized prefix — callers deny or reject. The one place address
    /// prefixes are inspected to classify a scheme.
    pub fn split(address: &str) -> Option<(ChannelScheme, &str)> {
        if let Some(rest) = address.strip_prefix(BRENN_ADDRESS_PREFIX) {
            Some((ChannelScheme::Brenn, rest))
        } else if let Some(rest) = address.strip_prefix(EPHEMERAL_ADDRESS_PREFIX) {
            Some((ChannelScheme::Ephemeral, rest))
        } else if let Some(rest) = address.strip_prefix(LOCAL_ADDRESS_PREFIX) {
            Some((ChannelScheme::Local, rest))
        } else if let Some(rest) = address.strip_prefix(MQTT_ADDRESS_PREFIX) {
            Some((ChannelScheme::Mqtt, rest))
        } else if let Some(rest) = address.strip_prefix(WEBHOOK_ADDRESS_PREFIX) {
            Some((ChannelScheme::Webhook, rest))
        } else {
            address
                .strip_prefix(PWA_PUSH_ADDRESS_PREFIX)
                .map(|rest| (ChannelScheme::PwaPush, rest))
        }
    }

    /// The scheme `address` carries, discarding the remainder. Thin wrapper over
    /// `split`.
    pub fn of(address: &str) -> Option<ChannelScheme> {
        ChannelScheme::split(address).map(|(scheme, _)| scheme)
    }

    /// The address prefix (with trailing colon) this scheme's addresses carry.
    pub fn prefix(self) -> &'static str {
        match self {
            ChannelScheme::Brenn => BRENN_ADDRESS_PREFIX,
            ChannelScheme::Ephemeral => EPHEMERAL_ADDRESS_PREFIX,
            ChannelScheme::Local => LOCAL_ADDRESS_PREFIX,
            ChannelScheme::Mqtt => MQTT_ADDRESS_PREFIX,
            ChannelScheme::Webhook => WEBHOOK_ADDRESS_PREFIX,
            ChannelScheme::PwaPush => PWA_PUSH_ADDRESS_PREFIX,
        }
    }

    /// The bare type tag (no colon) — the DB column value and serialized
    /// listing/envelope tag. Equals the serde snake_case form (pinned by test).
    pub fn as_str(self) -> &'static str {
        match self {
            ChannelScheme::Brenn => "brenn",
            ChannelScheme::Ephemeral => "ephemeral",
            ChannelScheme::Local => "local",
            ChannelScheme::Mqtt => "mqtt",
            ChannelScheme::Webhook => "webhook",
            ChannelScheme::PwaPush => "pwa_push",
        }
    }

    /// Inverse of `as_str`. `None` on unknown tags.
    ///
    /// Named `parse` rather than `from_str` to avoid confusion with
    /// `std::str::FromStr::from_str` (clippy::should_implement_trait).
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "brenn" => Some(ChannelScheme::Brenn),
            "ephemeral" => Some(ChannelScheme::Ephemeral),
            "local" => Some(ChannelScheme::Local),
            "mqtt" => Some(ChannelScheme::Mqtt),
            "webhook" => Some(ChannelScheme::Webhook),
            "pwa_push" => Some(ChannelScheme::PwaPush),
            _ => None,
        }
    }

    /// The capability set channels of this scheme carry, or `None` for a scheme
    /// that names no pub/sub channel.
    ///
    /// `None` means egress-only, not "unclassifiable": `pwa_push:` addresses
    /// name a send target, carry no persisted row, and have no subscriber, so
    /// it holds no retention and answers neither capability question. Callers
    /// that reach this with a `pwa_push:` address are asking a question the
    /// address cannot answer.
    ///
    /// Orthogonal to surface-bindability: `mqtt:`/`webhook:` are durable and
    /// transportable but do not bind to a surface, which is the surface's own
    /// predicate to answer.
    ///
    /// Callers must use the returned capabilities rather than re-deriving them
    /// from the scheme at each site.
    pub fn capabilities(self) -> Option<ChannelCapabilities> {
        match self {
            // Ingress transports persist their rows exactly as brenn: does.
            ChannelScheme::Brenn | ChannelScheme::Mqtt | ChannelScheme::Webhook => {
                Some(ChannelCapabilities::DURABLE_TRANSPORTABLE)
            }
            ChannelScheme::Ephemeral => Some(ChannelCapabilities::TRANSPORTABLE),
            ChannelScheme::Local => Some(ChannelCapabilities::CONFINED),
            ChannelScheme::PwaPush => None,
        }
    }
}

/// The capability set the channel at `address` carries, or `None` when the
/// address carries no recognized prefix or names an egress-only target
/// (`pwa_push:`).
///
/// The address-string spelling of [`ChannelScheme::capabilities`], for the many
/// callers that hold an address rather than a scheme. Every retention, delivery
/// and publish path branches on the capabilities read from here, never on a
/// scheme name — one derivation, so a scheme addition has one call shape to
/// find.
pub fn channel_capabilities(address: &str) -> Option<ChannelCapabilities> {
    ChannelScheme::of(address)?.capabilities()
}

/// Whether `address` names a confined channel — one whose messages never leave
/// the host that holds them (`local:`).
///
/// The single spelling of "does this stay put?", shared by every host of a
/// confined realm: a page's router, a future daemon's, and the server code that
/// excludes confined bindings from every wire map. Derived from the address's
/// capabilities rather than its scheme name, because confinement is the
/// property being asked about.
///
/// A transportable scheme, an unrecognized prefix, and an egress-only target
/// all answer `false`: this is a positive identification, not a
/// classification, so it never panics and never speaks for the other classes.
pub fn is_local_channel(address: &str) -> bool {
    channel_capabilities(address).is_some_and(|caps| !caps.transportable)
}

// ---------------------------------------------------------------------------
// Ingress transport metadata
// ---------------------------------------------------------------------------

/// The MQTT metadata of an inbound message, whose body is the broker payload
/// itself (or whose one `payload` attachment is, when the payload is too large
/// for a body).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MqttTransport {
    /// The declared client this arrived on.
    pub client_slug: String,
    /// The **actual** published topic, not the subscribed filter.
    pub topic: String,
    /// Delivery QoS of the inbound PUBLISH (the QoS at which the broker
    /// delivered it, which may differ from the QoS Brenn subscribed with).
    pub qos: u8,
    /// Host receive timestamp.
    pub received_at: DateTime<Utc>,
    /// The PUBLISH's RETAIN flag as received. Brenn subscribes with Retain As
    /// Published off, so it is set on a retained message the broker sent
    /// because of a SUBSCRIBE and clear on every message it forwarded live.
    pub retained: bool,
    /// MQTT 5 Response Topic, as the publisher sent it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_topic: Option<String>,
    /// MQTT 5 Correlation Data, standard padded base64.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_data_base64: Option<String>,
    /// MQTT 5 User Properties, in packet order; a name may repeat.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub user_properties: Vec<(String, String)>,
}

/// The members of an [`MqttTransport`] the publisher supplied beside the
/// payload, serialized exactly as they are stored on the transport.
#[derive(Debug, PartialEq, Eq, serde::Serialize)]
pub struct MqttPublisherProperties<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    response_topic: &'a Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    correlation_data_base64: &'a Option<String>,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    user_properties: &'a [(String, String)],
}

impl MqttPublisherProperties<'_> {
    /// The bytes these members take in the stored transport and in every
    /// rendering of it: their JSON, framing and escapes included.
    pub fn stored_bytes(&self) -> usize {
        serde_json::to_vec(self)
            .expect("serializing strings and string pairs cannot fail")
            .len()
    }
}

impl MqttTransport {
    /// The Response Topic, Correlation Data and user properties: what the
    /// publisher supplied beside the payload. A retained message the broker
    /// replays carries them as stored with it, so two messages of equal
    /// payload hold the same value only when these are equal too.
    pub fn publisher_properties(&self) -> MqttPublisherProperties<'_> {
        MqttPublisherProperties {
            response_topic: &self.response_topic,
            correlation_data_base64: &self.correlation_data_base64,
            user_properties: &self.user_properties,
        }
    }
}

/// The webhook metadata of an inbound message, whose body is the request body
/// itself (or whose one `payload` attachment is, when the body is too large for
/// a message body). Credential-bearing header values are masked to
/// `"[redacted]"` after signature verification, so no consumer sees a live
/// secret.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WebhookTransport {
    /// HTTP request headers as ordered key-value pairs (names lowercased).
    pub headers: Vec<(String, String)>,
    /// Identifier of the key that authenticated the request.
    pub key_id: String,
    /// Client IP address rendered to string.
    pub client_ip: String,
    /// Timestamp when the request was received at the HTTP handler.
    pub received_at: DateTime<Utc>,
    /// The originating webhook endpoint slug.
    pub endpoint_slug: String,
}

/// The MQTT metadata of an outbound message, one bound for a broker: where it
/// goes, the options it is published with, and how long it is worth
/// delivering. The message's body is the payload, or its one attachment is.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MqttPublishTransport {
    /// The declared client the message is published through.
    pub client_slug: String,
    /// Concrete topic name.
    pub topic: String,
    /// QoS to publish at: 0, 1 or 2.
    pub qos: u8,
    /// The MQTT retain flag to publish with.
    pub retain: bool,
    /// MQTT 5 Content Type to send; absent sends none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    /// End of the message's lifetime. What is left of it at hand-off is sent
    /// as the MQTT 5 Message Expiry Interval. Always serialized: a row
    /// without it does not decode.
    pub expires: MqttExpiry,
    /// The `brenn:` channel the message's delivery statuses are published to,
    /// as its sender named it; absent asks for none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_to: Option<String>,
    /// Bare topic name sent as the MQTT 5 Response Topic, on `client_slug`;
    /// absent sends none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_topic: Option<String>,
}

/// When an outbound MQTT message's lifetime ends: `{"at":"<rfc3339>"}` or
/// `"never"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MqttExpiry {
    /// Not handed to the broker at or after this instant.
    At(DateTime<Utc>),
    /// Never expires; no Message Expiry Interval is sent.
    Never,
}

/// How long an outbound MQTT message is worth delivering, counted from when
/// it became sendable: its commit, or its release time when it was parked.
/// What is left of it at hand-off is sent as the MQTT 5 Message Expiry
/// Interval; `Forever` sends none. There is no default. Serialized
/// `{"seconds":<n>}` or `"forever"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MqttLifetime {
    /// This many seconds; zero does not decode.
    Seconds(std::num::NonZeroU32),
    /// Never expires.
    Forever,
}

/// The MQTT options a publisher stated on one message of a port typed to
/// MQTT. Each absent member is the binding's, read when the message is sent.
/// Holds nothing the binding states: no client, topic or reply topic.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MqttPortOptions {
    /// 0, 1 or 2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub qos: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retain: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifetime: Option<MqttLifetime>,
}

impl MqttPortOptions {
    /// Whether the publisher stated no option at all.
    pub fn is_empty(&self) -> bool {
        self.qos.is_none() && self.retain.is_none() && self.lifetime.is_none()
    }
}

/// A lifetime as a publisher stated it, before it is judged: a count of
/// seconds that may be zero, or forever.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatedMqttLifetime {
    Seconds(u32),
    Forever,
}

/// The MQTT options as a publisher stated them on one message of a port
/// typed to MQTT, before they are judged. Every host that serves the typed
/// publish, and the server for what a browser page sends, judges them by
/// [`StatedMqttPortOptions::checked`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StatedMqttPortOptions {
    pub qos: Option<u8>,
    pub retain: Option<bool>,
    pub lifetime: Option<StatedMqttLifetime>,
}

impl StatedMqttPortOptions {
    /// The options as a row carries them, or the diagnostic of the first out
    /// of range, `qos` then `lifetime`: a QoS other than 0, 1 or 2, and a
    /// lifetime of zero seconds.
    pub fn checked(self) -> Result<MqttPortOptions, String> {
        if let Some(qos) = self.qos
            && qos > 2
        {
            return Err(format!("qos {qos} is not 0, 1 or 2"));
        }
        let lifetime = match self.lifetime {
            None => None,
            Some(StatedMqttLifetime::Forever) => Some(MqttLifetime::Forever),
            Some(StatedMqttLifetime::Seconds(seconds)) => {
                match std::num::NonZeroU32::new(seconds) {
                    Some(seconds) => Some(MqttLifetime::Seconds(seconds)),
                    None => return Err("lifetime of zero seconds".to_string()),
                }
            }
        };
        Ok(MqttPortOptions {
            qos: self.qos,
            retain: self.retain,
            lifetime,
        })
    }
}

impl From<MqttPortOptions> for StatedMqttPortOptions {
    fn from(options: MqttPortOptions) -> Self {
        Self {
            qos: options.qos,
            retain: options.retain,
            lifetime: options.lifetime.map(|lifetime| match lifetime {
                MqttLifetime::Seconds(seconds) => StatedMqttLifetime::Seconds(seconds.get()),
                MqttLifetime::Forever => StatedMqttLifetime::Forever,
            }),
        }
    }
}

/// The metadata of the transport a message came in on, or of the transport
/// it is bound for, carried by a [`MessageEnvelope`] under the header key
/// `transport`: `{"mqtt":{…}}`, `{"webhook":{…}}`, `{"mqtt_publish":{…}}` or
/// `{"mqtt_port_publish":{…}}`.
///
/// `Mqtt` and `Webhook` are ingress metadata and appear only on a channel of
/// their own scheme. `MqttPublish` is outbound metadata and appears only on
/// the host's MQTT egress channels ([`addressing::mqtt_egress_address`]),
/// `brenn:` channels. `MqttPortPublish` is the options a publisher stated on
/// a port typed to MQTT and appears only on that port's port channel, a
/// `brenn:` channel; a port-channel message whose publisher stated nothing
/// carries no transport.
///
/// Closed, like `envelope_type`. An ingress transport added later comes with
/// a new [`ChannelScheme`], which a reader built before it already refuses at
/// `envelope_type`. `MqttPublish` and `MqttPortPublish` ride a `brenn:`
/// envelope, so a reader built before them fails on the header instead; that
/// is tolerable only because the channels carrying them are read by the host
/// alone, by no older reader.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TransportMeta {
    Mqtt(MqttTransport),
    Webhook(WebhookTransport),
    #[serde(rename = "mqtt_publish")]
    MqttPublish(MqttPublishTransport),
    #[serde(rename = "mqtt_port_publish")]
    MqttPortPublish(MqttPortOptions),
}

impl TransportMeta {
    /// The channel scheme of the transport this metadata belongs to. For
    /// outbound metadata that is the destination's scheme, not the scheme of
    /// the channel the message is on.
    pub fn scheme(&self) -> ChannelScheme {
        match self {
            Self::Mqtt(_) | Self::MqttPublish(_) | Self::MqttPortPublish(_) => ChannelScheme::Mqtt,
            Self::Webhook(_) => ChannelScheme::Webhook,
        }
    }
}

// ---------------------------------------------------------------------------
// Urgency
// ---------------------------------------------------------------------------

/// Per-message urgency intent set by the sender.
///
/// Ordered low-to-high: `VeryLow < Low < Normal < High`. The `derive(Ord)`
/// is load-bearing — `WakeMin::wakes` relies on `>=` comparison.
///
/// Wire/DB/LLM strings: `"very-low"`, `"low"`, `"normal"`, `"high"` —
/// identical to RFC 8030 §5.3, so `pwa_push` egress is a pass-through.
///
/// Migration mapping from the legacy binary wake flag:
/// - old `Immediate` → `Normal`
/// - old `None`      → `Low`
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "kebab-case")]
pub enum Urgency {
    VeryLow,
    Low,
    Normal,
    High,
}

impl Urgency {
    /// Every variant in ascending `rank()` order (`VeryLow`..=`High`); each
    /// variant's index equals its `rank()`. The single source downstream code
    /// uses to size per-level arrays and enumerate levels, so a level set is
    /// never re-listed (and never silently drifts) at a call site.
    pub const ALL: [Urgency; 4] = [Self::VeryLow, Self::Low, Self::Normal, Self::High];

    /// Wire/DB string representation (kebab-case; matches RFC 8030 §5.3).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::VeryLow => "very-low",
            Self::Low => "low",
            Self::Normal => "normal",
            Self::High => "high",
        }
    }

    /// Parse from a wire/DB string. Returns `None` on unknown values.
    /// Named `parse` rather than `from_str` to avoid confusion with
    /// `std::str::FromStr::from_str` (clippy::should_implement_trait).
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "very-low" => Some(Self::VeryLow),
            "low" => Some(Self::Low),
            "normal" => Some(Self::Normal),
            "high" => Some(Self::High),
            _ => None,
        }
    }

    /// Integer rank for SQL comparisons. `VeryLow=0, Low=1, Normal=2, High=3`.
    /// SQL CASE expressions that rank urgency must stay in sync with this mapping.
    pub fn rank(self) -> i64 {
        match self {
            Self::VeryLow => 0,
            Self::Low => 1,
            Self::Normal => 2,
            Self::High => 3,
        }
    }
}

// ---------------------------------------------------------------------------
// Noise level
// ---------------------------------------------------------------------------

/// Noise level for `push_depth`-overflow events, per subscriber.
///
/// The rungs are a monotone loudness ladder — each does everything the rung
/// below it does and more: `metered` counts; `alarm` counts and alerts; `fatal`
/// counts, alerts, and kills the instance. Declaration order is the ladder
/// order, so `Silent < Metered < Alarm < Fatal` and "at least this loud" reads
/// as a comparison; the `derive(Ord)` is load-bearing.
///
/// One type for both hosts. The backend resolves a subscription's rung and the
/// surface server resolves a binding's; the page never re-runs the ladder, it
/// receives the resolved rung and enacts it on overflow. Wire spelling is the
/// serde-lowercase name, and [`FromStr`](std::str::FromStr) is its exact
/// inverse.
///
/// `Fatal` is enacted only on the surface (kernel-side), never on the backend
/// overflow path: a backend subscription that resolves to `Fatal` is refused
/// where its noise resolves, because only the kernel has a kill wire. On a
/// chrome binding the kill takes chrome's fatal path (a capped bootstrap
/// reload) — an operator who marks a chrome binding `fatal` has declared
/// "overflow here reloads the page".
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum NoiseLevel {
    /// Overflow drops oldest; no further signal.
    Silent,
    /// Silent, plus a per-channel/per-subscriber lifetime drop counter.
    Metered,
    /// Metered, plus an alert (and, on the page, a toast on every overflowing
    /// activation).
    Alarm,
    /// Everything `alarm` does, plus killing the overflowing instance.
    /// Surface-only (kernel-enacted); never valid on a backend subscription.
    Fatal,
}

/// The error [`NoiseLevel`]'s [`FromStr`](std::str::FromStr) returns: the string
/// is not one of the four lowercase rung names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoiseLevelParseError;

impl std::fmt::Display for NoiseLevelParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("expected one of: silent, metered, alarm, fatal")
    }
}

impl std::error::Error for NoiseLevelParseError {}

impl std::str::FromStr for NoiseLevel {
    type Err = NoiseLevelParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "silent" => Ok(Self::Silent),
            "metered" => Ok(Self::Metered),
            "alarm" => Ok(Self::Alarm),
            "fatal" => Ok(Self::Fatal),
            _ => Err(NoiseLevelParseError),
        }
    }
}

impl NoiseLevel {
    /// Every rung in ascending ladder order.
    pub const ALL: [NoiseLevel; 4] = [Self::Silent, Self::Metered, Self::Alarm, Self::Fatal];

    /// The lowercase wire string — the inverse of the
    /// [`FromStr`](std::str::FromStr) impl and of the serde serialization.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Silent => "silent",
            Self::Metered => "metered",
            Self::Alarm => "alarm",
            Self::Fatal => "fatal",
        }
    }

    /// Whether the backend overflow path can enact this level. It cannot enact
    /// `fatal`: that rung kills the overflowing instance and only the surface
    /// kernel has a kill wire.
    ///
    /// The single statement of the rule. Callers supply their own refusal shape
    /// with [`BACKEND_FATAL_NOISE_REFUSAL`] as the reason.
    pub fn is_backend_enactable(self) -> bool {
        self != Self::Fatal
    }
}

/// The reason half of every refusal of a backend-side `fatal`, so the operator
/// reads the same sentence wherever the rung is refused.
pub const BACKEND_FATAL_NOISE_REFUSAL: &str = "fatal is surface-only (the backend overflow path \
     has no kill) — set a backend-valid noise level (silent/metered/alarm)";

// ---------------------------------------------------------------------------
// Epoch-millisecond times
// ---------------------------------------------------------------------------

/// A caller-supplied epoch-millisecond UTC time as the instant the envelope
/// family carries, or `None` for a value no `DateTime<Utc>` can represent.
///
/// The single definition of that boundary, shared by every gate that admits a
/// guest- or client-supplied time. The representable range is far narrower than
/// `u64`, and a value outside it collapses downstream into an immediate publish —
/// silently turning a schedule into a now — so the refusals on both sides of the
/// wire must agree on exactly one bound. Chrono is that bound's authority; this
/// function is where the whole system asks it.
pub fn utc_from_epoch_ms(ms: u64) -> Option<DateTime<Utc>> {
    i64::try_from(ms)
        .ok()
        .and_then(DateTime::<Utc>::from_timestamp_millis)
}

// ---------------------------------------------------------------------------
// Impetus
// ---------------------------------------------------------------------------

/// Publish-time-checked evidence that live user interaction produced this
/// message. Most messages carry none.
///
/// Carrying it requires the `mint_impetus` capability: the publish gate refuses
/// a claim the publisher's policy does not justify, so impetus on a stored
/// message is proof it was authorized when it was published, and a redeeming
/// consumer needs no second check.
///
/// Scheme-agnostic and inert by default — it means nothing until a consumer
/// defines a redemption for it.
///
/// Externally tagged with one v1 variant, so a future form (a fixed-amount
/// grant, say) is an additive variant that leaves this one untouched.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Impetus {
    /// The redeeming consumer may treat this message as the product of live user
    /// interaction and restore the allowance it governs to full.
    Replenish,
}

impl Impetus {
    /// Wire/DB string representation. The wire form is serde's (`"replenish"`);
    /// this is the same string, for the DB column and for log lines.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Replenish => "replenish",
        }
    }

    /// Parse from a wire/DB string. Returns `None` on unknown values. Named
    /// `parse` rather than `from_str` for the same reason as [`Urgency::parse`].
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "replenish" => Some(Self::Replenish),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// MessageEnvelope
// ---------------------------------------------------------------------------

/// Canonical message envelope: what a channel holds, a query returns and every
/// subscriber is shown.
///
/// It has no `Serialize`: each contract that writes an envelope names its
/// shape ([`MessageEnvelope::shaped`]); [`MessageEnvelope::to_envelope_json`]
/// is the text shape. `Deserialize` reads the text shape only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageEnvelope {
    pub message_id: Uuid,
    pub source: String,
    /// `brenn:<name>` form.
    pub channel: String,
    pub sender: String,
    pub publish_ts: DateTime<Utc>,
    /// Bytes with an optional content type; text or not by
    /// [`is_text_content_type`]. Each shape writes it its own way.
    pub body: MessageBody,
    /// Omitted from every shape when absent.
    pub reply_to: Option<String>,
    /// Omitted from every shape when absent.
    pub delivery_deadline: Option<DateTime<Utc>>,
    /// Omitted from every shape when absent.
    pub deliver_after: Option<DateTime<Utc>>,
    /// On a message that was parked and has been released, the release time
    /// it was parked for. `None` on a message never parked and on one still
    /// parked, whose release time is `deliver_after`. Omitted from every shape
    /// when absent.
    pub deferred_until: Option<DateTime<Utc>>,
    /// Carried user-interaction authority, or `None` — which is what nearly
    /// every message carries. Omitted when absent, so an impetus-free envelope
    /// carries no `impetus` key on the wire.
    pub impetus: Option<Impetus>,
    /// Sender-assigned urgency intent. Stored in `messaging_messages.urgency`.
    /// Controls per-subscriber `eager_wake` (via `WakeMin::wakes`) at insert time.
    /// LLM-visible in kebab-case (`"very-low"` / `"low"` / `"normal"` / `"high"`).
    pub urgency: Urgency,
    /// Stored transport type of the channel this message was published on.
    /// Authoritative for heading selection in `format.rs`.
    /// Additive to the LLM-facing JSON; the LLM is the maximally-adaptable
    /// consumer.
    pub envelope_type: ChannelScheme,
    /// The metadata of the transport the message came in on, or of the
    /// transport it is bound for, on a message whose body is the payload
    /// itself: one a transport adaptor published, or one admitted for an MQTT
    /// broker. `None` on every other message. Serialized under
    /// the header key `transport`, after `envelope_type`, and omitted when
    /// absent.
    pub transport: Option<TransportMeta>,
    /// The blobs this message carries, by name; empty on a message that
    /// carries none. Each shape decides what it writes of them
    /// ([`EnvelopeShape::serialize_attachments`]); every shape omits the key
    /// when the map is empty.
    pub attachments: Attachments,
    /// The per-publish parameters the publisher supplied, name to value;
    /// empty on a message published with none. Written after `transport` and
    /// before the attachments, and omitted from every shape when empty.
    pub parameters: PublishParameters,
}

/// The parameters of one publish, name to value, in name order.
pub type PublishParameters = std::collections::BTreeMap<String, String>;

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use std::num::NonZeroU32;
    use uuid::Uuid;

    fn stated(
        qos: Option<u8>,
        retain: Option<bool>,
        lifetime: Option<StatedMqttLifetime>,
    ) -> StatedMqttPortOptions {
        StatedMqttPortOptions {
            qos,
            retain,
            lifetime,
        }
    }

    #[test]
    fn stated_options_in_range_are_the_rows_options() {
        assert_eq!(
            stated(None, None, None).checked(),
            Ok(MqttPortOptions::default())
        );
        for qos in 0..=2 {
            assert_eq!(
                stated(Some(qos), Some(true), Some(StatedMqttLifetime::Seconds(90))).checked(),
                Ok(MqttPortOptions {
                    qos: Some(qos),
                    retain: Some(true),
                    lifetime: Some(MqttLifetime::Seconds(NonZeroU32::new(90).unwrap())),
                })
            );
        }
        assert_eq!(
            stated(None, Some(false), Some(StatedMqttLifetime::Forever)).checked(),
            Ok(MqttPortOptions {
                qos: None,
                retain: Some(false),
                lifetime: Some(MqttLifetime::Forever),
            })
        );
    }

    /// QoS is judged before the lifetime.
    #[test]
    fn stated_options_out_of_range_are_named_qos_first() {
        assert_eq!(
            stated(Some(3), None, None).checked(),
            Err("qos 3 is not 0, 1 or 2".to_string())
        );
        assert_eq!(
            stated(None, None, Some(StatedMqttLifetime::Seconds(0))).checked(),
            Err("lifetime of zero seconds".to_string())
        );
        assert_eq!(
            stated(Some(7), None, Some(StatedMqttLifetime::Seconds(0))).checked(),
            Err("qos 7 is not 0, 1 or 2".to_string())
        );
    }

    #[test]
    fn a_rows_options_state_themselves_back() {
        let options = MqttPortOptions {
            qos: Some(1),
            retain: None,
            lifetime: Some(MqttLifetime::Seconds(NonZeroU32::new(5).unwrap())),
        };
        assert_eq!(StatedMqttPortOptions::from(options).checked(), Ok(options));
    }

    fn make_envelope(urgency: Urgency, envelope_type: ChannelScheme) -> MessageEnvelope {
        MessageEnvelope {
            message_id: Uuid::nil(),
            source: "test-source".to_string(),
            channel: "brenn:test".to_string(),
            sender: "test-sender".to_string(),
            publish_ts: DateTime::<Utc>::from_timestamp(1_700_000_000, 0).unwrap(),
            body: MessageBody::text("hello"),
            reply_to: None,
            delivery_deadline: None,
            deliver_after: None,
            deferred_until: None,
            impetus: None,
            urgency,
            envelope_type,
            transport: None,
            attachments: Default::default(),
            parameters: Default::default(),
        }
    }

    // ── Epoch-millisecond times ───────────────────────────────────────────

    /// Both variants' wire form, pinned literally: the header key's value is
    /// an external contract read by out-of-tree components.
    #[test]
    fn transport_meta_wire_form_is_pinned_and_round_trips() {
        let at = DateTime::<Utc>::from_timestamp(1_700_000_000, 0).unwrap();
        let mqtt = TransportMeta::Mqtt(MqttTransport {
            client_slug: "broker".to_string(),
            topic: "cam/front".to_string(),
            qos: 1,
            received_at: at,
            retained: false,
            response_topic: None,
            correlation_data_base64: None,
            user_properties: Vec::new(),
        });
        let mqtt_full = TransportMeta::Mqtt(MqttTransport {
            client_slug: "broker".to_string(),
            topic: "cam/front".to_string(),
            qos: 0,
            received_at: at,
            retained: true,
            response_topic: Some("cam/front/reply".to_string()),
            correlation_data_base64: Some("AAE=".to_string()),
            user_properties: vec![
                ("k".to_string(), "a".to_string()),
                ("k".to_string(), "b".to_string()),
            ],
        });
        let webhook = TransportMeta::Webhook(WebhookTransport {
            headers: vec![
                ("x-sig".to_string(), "[redacted]".to_string()),
                ("x-tag".to_string(), "a".to_string()),
                ("x-tag".to_string(), "b".to_string()),
            ],
            key_id: "k1".to_string(),
            client_ip: "192.0.2.7".to_string(),
            received_at: at,
            endpoint_slug: "scanner".to_string(),
        });
        for (meta, wire, scheme) in [
            (
                &mqtt,
                concat!(
                    r#"{"mqtt":{"client_slug":"broker","topic":"cam/front","qos":1,"#,
                    r#""received_at":"2023-11-14T22:13:20Z","retained":false}}"#
                ),
                ChannelScheme::Mqtt,
            ),
            (
                &mqtt_full,
                concat!(
                    r#"{"mqtt":{"client_slug":"broker","topic":"cam/front","qos":0,"#,
                    r#""received_at":"2023-11-14T22:13:20Z","retained":true,"#,
                    r#""response_topic":"cam/front/reply","correlation_data_base64":"AAE=","#,
                    r#""user_properties":[["k","a"],["k","b"]]}}"#
                ),
                ChannelScheme::Mqtt,
            ),
            (
                &webhook,
                concat!(
                    r#"{"webhook":{"headers":[["x-sig","[redacted]"],["x-tag","a"],"#,
                    r#"["x-tag","b"]],"key_id":"k1","client_ip":"192.0.2.7","#,
                    r#""received_at":"2023-11-14T22:13:20Z","endpoint_slug":"scanner"}}"#
                ),
                ChannelScheme::Webhook,
            ),
        ] {
            assert_eq!(serde_json::to_string(meta).unwrap(), wire);
            assert_eq!(&serde_json::from_str::<TransportMeta>(wire).unwrap(), meta);
            assert_eq!(meta.scheme(), scheme);
        }
    }

    /// `retained` is a recorded fact with no default: an `mqtt` transport
    /// without it does not decode.
    #[test]
    fn an_mqtt_transport_without_retained_does_not_decode() {
        let wire = concat!(
            r#"{"mqtt":{"client_slug":"broker","topic":"cam/front","qos":1,"#,
            r#""received_at":"2023-11-14T22:13:20Z"}}"#
        );
        let err = serde_json::from_str::<TransportMeta>(wire).unwrap_err();
        assert!(err.to_string().contains("retained"), "{err}");
    }

    fn mqtt_transport_with(
        response_topic: Option<&str>,
        correlation_data_base64: Option<&str>,
        user_properties: &[(&str, &str)],
    ) -> MqttTransport {
        MqttTransport {
            client_slug: "broker".to_string(),
            topic: "cam/front".to_string(),
            qos: 1,
            received_at: DateTime::<Utc>::from_timestamp(1_700_000_000, 0).unwrap(),
            retained: false,
            response_topic: response_topic.map(str::to_string),
            correlation_data_base64: correlation_data_base64.map(str::to_string),
            user_properties: user_properties
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        }
    }

    /// The publisher's properties are measured as the JSON they are stored
    /// as: an empty user property still costs its framing, and an escaped
    /// character its escape.
    #[test]
    fn publisher_properties_measure_their_stored_json() {
        let none = mqtt_transport_with(None, None, &[]);
        assert_eq!(none.publisher_properties().stored_bytes(), "{}".len());
        let full = mqtt_transport_with(Some("r"), Some("Yw=="), &[("k", "v")]);
        let json = r#"{"response_topic":"r","correlation_data_base64":"Yw==","user_properties":[["k","v"]]}"#;
        assert_eq!(full.publisher_properties().stored_bytes(), json.len());
        let empty_pairs = mqtt_transport_with(None, None, &[("", ""), ("", "")]);
        assert_eq!(
            empty_pairs.publisher_properties().stored_bytes(),
            r#"{"user_properties":[["",""],["",""]]}"#.len()
        );
        let escaped = mqtt_transport_with(Some("\u{1}"), None, &[]);
        assert_eq!(
            escaped.publisher_properties().stored_bytes(),
            r#"{"response_topic":"\u0001"}"#.len()
        );
    }

    /// Two transports hold the same publisher properties only when all three
    /// members are equal, user property order included; the members a
    /// replay legitimately changes are not among them.
    #[test]
    fn publisher_properties_compare_the_three_members() {
        let base = mqtt_transport_with(Some("r"), Some("Yw=="), &[("a", "1"), ("b", "2")]);
        let mut replay = base.clone();
        replay.retained = true;
        replay.qos = 0;
        replay.received_at = DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        assert_eq!(base.publisher_properties(), replay.publisher_properties());
        for other in [
            mqtt_transport_with(Some("s"), Some("Yw=="), &[("a", "1"), ("b", "2")]),
            mqtt_transport_with(Some("r"), None, &[("a", "1"), ("b", "2")]),
            mqtt_transport_with(Some("r"), Some("Yw=="), &[("b", "2"), ("a", "1")]),
            mqtt_transport_with(Some("r"), Some("Yw=="), &[("a", "1")]),
        ] {
            assert_ne!(base.publisher_properties(), other.publisher_properties());
        }
    }

    /// The outbound variant's wire form, pinned literally beside the ingress
    /// ones; the content type, `status_to` and `response_topic` are omitted
    /// when absent, the expiry never is. A row written without `status_to` or
    /// `response_topic` decodes to none.
    #[test]
    fn mqtt_publish_transport_wire_form_is_pinned_and_round_trips() {
        let at = DateTime::<Utc>::from_timestamp(1_700_000_000, 0).unwrap();
        let full = TransportMeta::MqttPublish(MqttPublishTransport {
            client_slug: "broker".to_string(),
            topic: "lights/kitchen/set".to_string(),
            qos: 2,
            retain: true,
            content_type: Some("application/json".to_string()),
            expires: MqttExpiry::At(at),
            status_to: Some("brenn:light-status".to_string()),
            response_topic: Some("lights/kitchen/result".to_string()),
        });
        let bare = TransportMeta::MqttPublish(MqttPublishTransport {
            client_slug: "broker".to_string(),
            topic: "lights/kitchen/set".to_string(),
            qos: 0,
            retain: false,
            content_type: None,
            expires: MqttExpiry::Never,
            status_to: None,
            response_topic: None,
        });
        for (meta, wire) in [
            (
                &full,
                concat!(
                    r#"{"mqtt_publish":{"client_slug":"broker","topic":"lights/kitchen/set","#,
                    r#""qos":2,"retain":true,"content_type":"application/json","#,
                    r#""expires":{"at":"2023-11-14T22:13:20Z"},"status_to":"brenn:light-status","#,
                    r#""response_topic":"lights/kitchen/result"}}"#
                ),
            ),
            (
                &bare,
                concat!(
                    r#"{"mqtt_publish":{"client_slug":"broker","topic":"lights/kitchen/set","#,
                    r#""qos":0,"retain":false,"expires":"never"}}"#
                ),
            ),
        ] {
            assert_eq!(serde_json::to_string(meta).unwrap(), wire);
            assert_eq!(&serde_json::from_str::<TransportMeta>(wire).unwrap(), meta);
            assert_eq!(meta.scheme(), ChannelScheme::Mqtt);
        }
    }

    /// A row without `expires` is a decode error, not a forever lifetime.
    #[test]
    fn mqtt_publish_transport_without_expires_does_not_decode() {
        let wire = concat!(
            r#"{"mqtt_publish":{"client_slug":"broker","topic":"t","#,
            r#""qos":0,"retain":false}}"#
        );
        let err = serde_json::from_str::<TransportMeta>(wire).unwrap_err();
        assert!(err.to_string().contains("expires"), "{err}");
    }

    /// The port variant's wire form: each member omitted when absent, both
    /// lifetime forms, and a zero lifetime that does not decode.
    #[test]
    fn mqtt_port_publish_wire_form_is_pinned_and_round_trips() {
        let seconds = MqttLifetime::Seconds(std::num::NonZeroU32::new(90).unwrap());
        for (options, wire) in [
            (MqttPortOptions::default(), r#"{"mqtt_port_publish":{}}"#),
            (
                MqttPortOptions {
                    qos: Some(2),
                    retain: Some(true),
                    lifetime: Some(seconds),
                },
                r#"{"mqtt_port_publish":{"qos":2,"retain":true,"lifetime":{"seconds":90}}}"#,
            ),
            (
                MqttPortOptions {
                    qos: Some(0),
                    retain: None,
                    lifetime: None,
                },
                r#"{"mqtt_port_publish":{"qos":0}}"#,
            ),
            (
                MqttPortOptions {
                    qos: None,
                    retain: Some(false),
                    lifetime: None,
                },
                r#"{"mqtt_port_publish":{"retain":false}}"#,
            ),
            (
                MqttPortOptions {
                    qos: None,
                    retain: None,
                    lifetime: Some(MqttLifetime::Forever),
                },
                r#"{"mqtt_port_publish":{"lifetime":"forever"}}"#,
            ),
        ] {
            let meta = TransportMeta::MqttPortPublish(options);
            assert_eq!(serde_json::to_string(&meta).unwrap(), wire);
            assert_eq!(serde_json::from_str::<TransportMeta>(wire).unwrap(), meta);
            assert_eq!(meta.scheme(), ChannelScheme::Mqtt);
        }
        assert!(MqttPortOptions::default().is_empty());
        assert!(
            serde_json::from_str::<TransportMeta>(
                r#"{"mqtt_port_publish":{"lifetime":{"seconds":0}}}"#
            )
            .is_err()
        );
    }

    #[test]
    fn epoch_ms_conversion_refuses_what_chrono_cannot_carry() {
        assert_eq!(
            utc_from_epoch_ms(1_700_000_000_123),
            DateTime::<Utc>::from_timestamp_millis(1_700_000_000_123)
        );
        assert_eq!(
            utc_from_epoch_ms(0),
            DateTime::<Utc>::from_timestamp_millis(0)
        );
        assert_eq!(utc_from_epoch_ms(u64::MAX), None);
        // Inside i64 but outside chrono's own range: the reason the check cannot
        // stop at the integer cast.
        assert_eq!(utc_from_epoch_ms(i64::MAX as u64), None);
    }

    // ── Address scheme ────────────────────────────────────────────────────

    /// Golden pin on the four prefix string values. A prefix rename or a
    /// scheme-set change becomes a conscious, test-visible edit at the single
    /// source of truth.
    #[test]
    fn address_prefix_values() {
        assert_eq!(BRENN_ADDRESS_PREFIX, "brenn:");
        assert_eq!(WEBHOOK_ADDRESS_PREFIX, "webhook:");
        assert_eq!(MQTT_ADDRESS_PREFIX, "mqtt:");
        assert_eq!(EPHEMERAL_ADDRESS_PREFIX, "ephemeral:");
    }

    // ── ChannelScheme ─────────────────────────────────────────────────────

    #[test]
    fn channel_scheme_pwa_push_prefix_value() {
        assert_eq!(PWA_PUSH_ADDRESS_PREFIX, "pwa_push:");
    }

    #[test]
    fn channel_scheme_split_all_prefixes() {
        assert_eq!(
            ChannelScheme::split("brenn:foo"),
            Some((ChannelScheme::Brenn, "foo"))
        );
        assert_eq!(
            ChannelScheme::split("ephemeral:foo"),
            Some((ChannelScheme::Ephemeral, "foo"))
        );
        assert_eq!(
            ChannelScheme::split("mqtt:client:topic"),
            Some((ChannelScheme::Mqtt, "client:topic"))
        );
        assert_eq!(
            ChannelScheme::split("webhook:my-hook"),
            Some((ChannelScheme::Webhook, "my-hook"))
        );
        assert_eq!(
            ChannelScheme::split("pwa_push:alice@device"),
            Some((ChannelScheme::PwaPush, "alice@device"))
        );
        assert_eq!(
            ChannelScheme::split("local:brenn/theme"),
            Some((ChannelScheme::Local, "brenn/theme"))
        );
    }

    #[test]
    fn channel_scheme_split_empty_remainder() {
        assert_eq!(
            ChannelScheme::split("brenn:"),
            Some((ChannelScheme::Brenn, ""))
        );
    }

    #[test]
    fn channel_scheme_split_unrecognized() {
        // `ingress:` is not an address scheme — no `ingress:` address exists.
        assert_eq!(ChannelScheme::split("ingress:foo"), None);
        assert_eq!(ChannelScheme::split("bare"), None);
        assert_eq!(ChannelScheme::split(""), None);
        assert_eq!(ChannelScheme::split("brenn"), None);
        assert_eq!(ChannelScheme::split("garbage:x"), None);
    }

    #[test]
    fn channel_scheme_of_discards_remainder() {
        assert_eq!(
            ChannelScheme::of("mqtt:client:topic"),
            Some(ChannelScheme::Mqtt)
        );
        assert_eq!(ChannelScheme::of("bare"), None);
    }

    /// The wire/DB stability guarantee: `as_str` == serde snake_case form ==
    /// documented tag, and `parse` inverts `as_str`. Drift becomes a test
    /// failure rather than silent corruption of stored strings.
    ///
    /// The tag list is pinned literally (not derived from `as_str`) — deriving
    /// it would make the test tautological, since a rename would move both
    /// sides together. `ALL` guards the *set*: adding a scheme without pinning
    /// its tag fails the length assert.
    #[test]
    fn channel_scheme_string_pinning() {
        let cases = [
            (ChannelScheme::Brenn, "brenn"),
            (ChannelScheme::Ephemeral, "ephemeral"),
            (ChannelScheme::Local, "local"),
            (ChannelScheme::Mqtt, "mqtt"),
            (ChannelScheme::Webhook, "webhook"),
            (ChannelScheme::PwaPush, "pwa_push"),
        ];
        assert_eq!(
            cases.len(),
            ChannelScheme::ALL.len(),
            "a scheme was added without pinning its wire/DB tag here"
        );
        for (scheme, tag) in cases {
            assert_eq!(scheme.as_str(), tag);
            assert_eq!(serde_json::to_value(scheme).unwrap(), json!(tag));
            assert_eq!(ChannelScheme::parse(tag), Some(scheme));
        }
        assert_eq!(ChannelScheme::parse("ingress"), None);
        assert_eq!(ChannelScheme::parse("unknown"), None);
    }

    /// Every scheme round-trips address → (scheme, remainder) through its own
    /// prefix, and `prefix` stays `as_str` + colon. Driven off `ALL` so a new
    /// scheme is covered the moment it is declared.
    #[test]
    fn channel_scheme_prefix_round_trips_for_every_scheme() {
        for scheme in ChannelScheme::ALL {
            assert_eq!(scheme.prefix(), format!("{}:", scheme.as_str()));
            let address = format!("{}some/remainder", scheme.prefix());
            assert_eq!(
                ChannelScheme::split(&address),
                Some((scheme, "some/remainder")),
                "{scheme:?} does not round-trip through its own prefix"
            );
        }
    }

    // ── ChannelCapabilities ───────────────────────────────────────────────

    /// The scheme → capability mapping, pinned per scheme rather than derived:
    /// it is the whole of the class-dependent behaviour, so it changes only by
    /// a visible edit here.
    #[test]
    fn capabilities_by_scheme() {
        assert_eq!(
            ChannelScheme::Brenn.capabilities(),
            Some(ChannelCapabilities::DURABLE_TRANSPORTABLE)
        );
        assert_eq!(
            ChannelScheme::Mqtt.capabilities(),
            Some(ChannelCapabilities::DURABLE_TRANSPORTABLE)
        );
        assert_eq!(
            ChannelScheme::Webhook.capabilities(),
            Some(ChannelCapabilities::DURABLE_TRANSPORTABLE)
        );
        assert_eq!(
            ChannelScheme::Ephemeral.capabilities(),
            Some(ChannelCapabilities::TRANSPORTABLE)
        );
        assert_eq!(
            ChannelScheme::Local.capabilities(),
            Some(ChannelCapabilities::CONFINED)
        );
        assert_eq!(ChannelScheme::PwaPush.capabilities(), None);
    }

    /// `local:` is the only scheme a wire serializer or egress adapter may never
    /// see, and it is confined by capability rather than by a check at each
    /// adapter.
    #[test]
    fn local_is_the_only_confined_scheme() {
        for scheme in ChannelScheme::ALL {
            let Some(caps) = scheme.capabilities() else {
                continue;
            };
            assert_eq!(
                !caps.transportable,
                scheme == ChannelScheme::Local,
                "{scheme:?}: local: is the only non-transportable channel scheme"
            );
        }
    }

    /// `pwa_push:` is the only scheme that answers no capability question at
    /// all — driven off `ALL` so a new scheme must decide rather than inherit.
    #[test]
    fn pwa_push_is_the_only_scheme_without_capabilities() {
        for scheme in ChannelScheme::ALL {
            assert_eq!(
                scheme.capabilities().is_none(),
                scheme == ChannelScheme::PwaPush,
                "{scheme:?}: pwa_push: is the only egress-only scheme"
            );
        }
    }

    /// The address-string helper answers exactly what the scheme it classifies
    /// answers, for every scheme, and `None` for an address carrying no
    /// recognized prefix.
    #[test]
    fn channel_capabilities_follows_the_address_scheme() {
        for scheme in ChannelScheme::ALL {
            let address = format!("{}some/name", scheme.prefix());
            assert_eq!(
                channel_capabilities(&address),
                scheme.capabilities(),
                "{scheme:?}: address helper disagrees with its scheme"
            );
        }
        assert_eq!(channel_capabilities("bare"), None);
        assert_eq!(channel_capabilities(""), None);
    }

    /// `is_local_channel` is the confined-capability reading of an address, not
    /// a scheme-name check.
    ///
    /// Pinned to literals rather than re-derived from `channel_capabilities`:
    /// re-deriving the expectation from the same helper the function calls
    /// would assert only that the two agree, which a wrong reading of
    /// capabilities satisfies as well as the right one.
    #[test]
    fn is_local_channel_tracks_confinement() {
        for (address, expected) in [
            ("brenn:orders", false),
            ("ephemeral:protobar", false),
            ("local:brenn/theme", true),
            ("mqtt:topic", false),
            ("webhook:hook", false),
            ("pwa_push:target", false),
            ("bare", false),
        ] {
            assert_eq!(
                is_local_channel(address),
                expected,
                "{address}: unexpected confinement reading"
            );
        }
    }

    // ── Urgency ───────────────────────────────────────────────────────────

    #[test]
    fn urgency_as_str() {
        assert_eq!(Urgency::VeryLow.as_str(), "very-low");
        assert_eq!(Urgency::Low.as_str(), "low");
        assert_eq!(Urgency::Normal.as_str(), "normal");
        assert_eq!(Urgency::High.as_str(), "high");
    }

    #[test]
    fn urgency_parse() {
        assert_eq!(Urgency::parse("very-low"), Some(Urgency::VeryLow));
        assert_eq!(Urgency::parse("low"), Some(Urgency::Low));
        assert_eq!(Urgency::parse("normal"), Some(Urgency::Normal));
        assert_eq!(Urgency::parse("high"), Some(Urgency::High));
        assert_eq!(Urgency::parse("unknown"), None);
    }

    #[test]
    fn urgency_ordering() {
        assert!(Urgency::VeryLow < Urgency::Low);
        assert!(Urgency::Low < Urgency::Normal);
        assert!(Urgency::Normal < Urgency::High);
    }

    #[test]
    fn urgency_rank() {
        assert_eq!(Urgency::VeryLow.rank(), 0);
        assert_eq!(Urgency::Low.rank(), 1);
        assert_eq!(Urgency::Normal.rank(), 2);
        assert_eq!(Urgency::High.rank(), 3);
    }

    #[test]
    fn urgency_serde_roundtrip() {
        for u in [
            Urgency::VeryLow,
            Urgency::Low,
            Urgency::Normal,
            Urgency::High,
        ] {
            let s = serde_json::to_string(&u).unwrap();
            let u2: Urgency = serde_json::from_str(&s).unwrap();
            assert_eq!(u, u2);
        }
    }

    // ── MessageEnvelope serde ─────────────────────────────────────────────

    #[test]
    fn message_envelope_serde_roundtrip_minimal() {
        let env = make_envelope(Urgency::Normal, ChannelScheme::Brenn);
        let s = env.to_envelope_json();
        let env2: MessageEnvelope = serde_json::from_str(&s).unwrap();
        assert_eq!(env.message_id, env2.message_id);
        assert_eq!(env.urgency, env2.urgency);
        assert_eq!(env.envelope_type, env2.envelope_type);
    }

    #[test]
    fn message_envelope_serde_roundtrip_all_optional() {
        let mut env = make_envelope(Urgency::High, ChannelScheme::Webhook);
        env.reply_to = Some("reply-id".to_string());
        env.delivery_deadline = Some(DateTime::<Utc>::from_timestamp(1_700_001_000, 0).unwrap());
        env.deliver_after = Some(DateTime::<Utc>::from_timestamp(1_699_999_000, 0).unwrap());
        let s = env.to_envelope_json();
        let env2: MessageEnvelope = serde_json::from_str(&s).unwrap();
        assert_eq!(env.reply_to, env2.reply_to);
        assert_eq!(env.delivery_deadline, env2.delivery_deadline);
        assert_eq!(env.deliver_after, env2.deliver_after);
    }

    #[test]
    fn message_envelope_optional_fields_absent_when_none() {
        let env = make_envelope(Urgency::Normal, ChannelScheme::Brenn);
        let v: Value = serde_json::from_str(&env.to_envelope_json()).unwrap();
        assert!(v.get("reply_to").is_none(), "reply_to should be absent");
        assert!(
            v.get("delivery_deadline").is_none(),
            "delivery_deadline should be absent"
        );
        assert!(
            v.get("deliver_after").is_none(),
            "deliver_after should be absent"
        );
    }

    // Golden-JSON fixture: pins the exact wire shape including the `urgency` field.
    #[test]
    fn message_envelope_golden_json() {
        let env = MessageEnvelope {
            message_id: Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap(),
            source: "src".to_string(),
            channel: "brenn:chan".to_string(),
            sender: "alice".to_string(),
            publish_ts: DateTime::<Utc>::from_timestamp(1_700_000_000, 0).unwrap(),
            body: MessageBody::text("test body"),
            reply_to: None,
            delivery_deadline: None,
            deliver_after: None,
            deferred_until: None,
            impetus: None,
            urgency: Urgency::Normal,
            envelope_type: ChannelScheme::Brenn,
            transport: None,
            attachments: Default::default(),
            parameters: Default::default(),
        };
        let v: Value = serde_json::from_str(&env.to_envelope_json()).unwrap();
        assert_eq!(
            v["message_id"],
            json!("00000000-0000-0000-0000-000000000001")
        );
        assert_eq!(v["urgency"], json!("normal"));
        assert_eq!(v["envelope_type"], json!("brenn"));
        assert_eq!(v["channel"], json!("brenn:chan"));
        // Confirm optional fields are absent in golden shape
        assert!(v.get("reply_to").is_none());
    }

    // ── Impetus ───────────────────────────────────────────────────────────

    /// The wire form out-of-tree envelope consumers parse. A rename here is a
    /// protocol break, so the literal is pinned rather than derived.
    #[test]
    fn impetus_wire_form_is_replenish() {
        assert_eq!(
            serde_json::to_value(Impetus::Replenish).unwrap(),
            json!("replenish")
        );
        assert_eq!(Impetus::Replenish.as_str(), "replenish");
        assert_eq!(Impetus::parse("replenish"), Some(Impetus::Replenish));
        assert_eq!(Impetus::parse("Replenish"), None);
        assert_eq!(Impetus::parse(""), None);
    }

    #[test]
    fn message_envelope_carries_impetus_through_a_roundtrip() {
        let mut env = make_envelope(Urgency::Normal, ChannelScheme::Brenn);
        env.impetus = Some(Impetus::Replenish);
        let v: Value = serde_json::from_str(&env.to_envelope_json()).unwrap();
        assert_eq!(v["impetus"], json!("replenish"));
        let env2: MessageEnvelope = serde_json::from_value(v).unwrap();
        assert_eq!(env2.impetus, Some(Impetus::Replenish));
    }

    /// An impetus-free envelope carries no `impetus` key — strict deserializers
    /// that do not know the field continue to accept the wire form.
    #[test]
    fn an_impetus_free_envelope_carries_no_impetus_key() {
        let env = make_envelope(Urgency::Normal, ChannelScheme::Brenn);
        let v: Value = serde_json::from_str(&env.to_envelope_json()).unwrap();
        assert!(v.get("impetus").is_none(), "impetus should be absent");
        // And the absent key decodes back to None without a `default` attribute.
        let env2: MessageEnvelope = serde_json::from_value(v).unwrap();
        assert_eq!(env2.impetus, None);
    }

    #[test]
    fn noise_level_ord_is_ascending_loudness() {
        assert!(NoiseLevel::Silent < NoiseLevel::Metered);
        assert!(NoiseLevel::Metered < NoiseLevel::Alarm);
        assert!(NoiseLevel::Alarm < NoiseLevel::Fatal);
        // "at least this loud" as a comparison.
        assert!(NoiseLevel::Fatal >= NoiseLevel::Alarm);
        // `ALL` is that ladder, in order, with every rung present once.
        assert_eq!(
            NoiseLevel::ALL,
            [
                NoiseLevel::Silent,
                NoiseLevel::Metered,
                NoiseLevel::Alarm,
                NoiseLevel::Fatal
            ]
        );
    }

    #[test]
    fn noise_level_wire_codec_covers_every_rung() {
        for (level, s) in [
            (NoiseLevel::Silent, "silent"),
            (NoiseLevel::Metered, "metered"),
            (NoiseLevel::Alarm, "alarm"),
            (NoiseLevel::Fatal, "fatal"),
        ] {
            assert_eq!(serde_json::to_value(level).unwrap(), json!(s));
            assert_eq!(level.as_str(), s);
            assert_eq!(s.parse::<NoiseLevel>(), Ok(level));
        }
        assert_eq!("Fatal".parse::<NoiseLevel>(), Err(NoiseLevelParseError));
        assert_eq!("".parse::<NoiseLevel>(), Err(NoiseLevelParseError));
    }

    #[test]
    fn only_fatal_is_not_backend_enactable() {
        assert!(NoiseLevel::Silent.is_backend_enactable());
        assert!(NoiseLevel::Metered.is_backend_enactable());
        assert!(NoiseLevel::Alarm.is_backend_enactable());
        assert!(!NoiseLevel::Fatal.is_backend_enactable());
    }
}
