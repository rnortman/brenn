//! Channel address protocol: the canonical `<scheme>:<name>` forms, the
//! deterministic channel UUIDs derived from them, and the auto-channel
//! namespace.
//!
//! Every UUID here is a pinned UUIDv5 derivation: the publish side and the
//! subscription side must land on the same value from the same address, and a
//! changed namespace seed would orphan persisted channel rows.
//!
//! Single source of the address vocabulary for every reader of it: the host
//! runtime, the guest components, and the `.brenn` configuration front end.

use uuid::Uuid;

use crate::{BRENN_ADDRESS_PREFIX, ChannelScheme};

// ---------------------------------------------------------------------------
// Address protocol
// ---------------------------------------------------------------------------

/// Derive a deterministic UUIDv5 for a `webhook:` channel from the endpoint slug.
///
/// Both the publish side and the subscription side must call this function with
/// the same slug to arrive at the same UUID. The namespace is fixed and
/// documented; changing it would invalidate persisted channel UUIDs.
///
/// Namespace: UUIDv5(DNS-namespace, `"brenn.webhook-channel"`) =
/// `658063f4-9afb-5209-b411-249fb15498fc` (pre-computed once; constant across
/// all deployments so restarts and multi-process setups agree).
pub fn webhook_channel_uuid_from_slug(slug: &str) -> Uuid {
    let ns = Uuid::new_v5(&Uuid::NAMESPACE_DNS, b"brenn.webhook-channel");
    Uuid::new_v5(&ns, slug.as_bytes())
}

/// Derive a deterministic UUIDv5 for an `mqtt:` channel from its full resolved
/// address `mqtt:<client>:<topic>`.
///
/// The channel identity *is* the resolved address: both the publish side (the
/// router) and the subscription side (app subscription resolution) must call
/// this function with the same canonical `mqtt:<client>:<topic>` string to
/// arrive at the same UUID. Always derive the address via the shared formatter
/// (`MqttAddress::format`) — never re-concatenate ad hoc — so both sides agree.
/// The namespace is fixed and documented; changing it would invalidate
/// persisted channel UUIDs.
///
/// The namespace seed (`"brenn.mqtt-channel"`) is deliberately distinct from the
/// webhook seed (`"brenn.webhook-channel"`) so the MQTT and webhook address
/// spaces cannot collide: the same string yields a different UUID under each
/// transport.
pub fn mqtt_channel_uuid_from_address(address: &str) -> Uuid {
    let ns = Uuid::new_v5(&Uuid::NAMESPACE_DNS, b"brenn.mqtt-channel");
    Uuid::new_v5(&ns, address.as_bytes())
}

/// Derive a deterministic UUIDv5 for an `ephemeral:` channel from its bare name.
///
/// Ephemeral channels have no DB row, but a stable UUID keeps their identity
/// uniform with the durable/webhook/MQTT channel spaces. Deterministic across
/// calls, processes, and restarts so every derivation agrees on the same name.
///
/// The namespace seed (`"brenn.ephemeral-channel"`) is deliberately
/// distinct from the webhook and MQTT seeds so the same string yields a
/// different UUID under each transport — the ephemeral, webhook, and MQTT
/// address spaces cannot collide.
pub fn ephemeral_channel_uuid_from_name(name: &str) -> Uuid {
    let ns = Uuid::new_v5(&Uuid::NAMESPACE_DNS, b"brenn.ephemeral-channel");
    Uuid::new_v5(&ns, name.as_bytes())
}

/// Derive a deterministic UUIDv5 for a `local:` channel from its bare name.
///
/// Own namespace seed, so `local:foo` and `ephemeral:foo` are distinct
/// identities — they are distinct channels (a `local:` channel never leaves the
/// process) and must never collide in the directory.
pub fn local_channel_uuid_from_name(name: &str) -> Uuid {
    let ns = Uuid::new_v5(&Uuid::NAMESPACE_DNS, b"brenn.local-channel");
    Uuid::new_v5(&ns, name.as_bytes())
}

/// Deterministic UUID for a non-durable channel, dispatching on its scheme.
///
/// # Panics
///
/// On a durable or non-pub/sub scheme — those channels carry an operator or
/// transport-derived UUID instead.
pub fn nondurable_channel_uuid(scheme: ChannelScheme, name: &str) -> Uuid {
    match scheme {
        ChannelScheme::Ephemeral => ephemeral_channel_uuid_from_name(name),
        ChannelScheme::Local => local_channel_uuid_from_name(name),
        other => panic!("nondurable_channel_uuid called with durable scheme {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Reserved namespaces
// ---------------------------------------------------------------------------

/// Reserved channel-name segments owned by the tool substrate: the async-tool
/// request channels (`brenn:tools/<tool>`), the per-participant result
/// inboxes (`brenn:tool-results/<slug>`), the per-provider request inboxes
/// (`brenn:tool-requests/<slug>`) and the per-app result inboxes
/// (`brenn:app-tool-results/<app-slug>`). Operator-declared channel addresses
/// may not fall in these namespaces.
pub const RESERVED_CHANNEL_SEGMENTS: [&str; 4] =
    ["tools", "tool-results", "tool-requests", "app-tool-results"];

/// Reserved namespace of the async-tool request channels (`brenn:tools/<tool>`).
pub const TOOLS_NAMESPACE: &str = "tools/";
/// Reserved namespace of the per-consumer result inboxes
/// (`brenn:tool-results/<slug>`).
///
/// Beside the segments rather than in the tool substrate because the config
/// language classifies a tuning block by this namespace and cannot see that
/// crate.
pub const TOOL_RESULTS_NAMESPACE: &str = "tool-results/";
/// Reserved namespace of the per-provider request inboxes
/// (`brenn:tool-requests/<slug>`), beside [`TOOL_RESULTS_NAMESPACE`] for the
/// same reason.
pub const TOOL_REQUESTS_NAMESPACE: &str = "tool-requests/";
/// Reserved namespace of the per-app result inboxes
/// (`brenn:app-tool-results/<app-slug>`), where a tool result that carries
/// attachments to a conversation rests.
///
/// No access policy covers a name in it: a conversation names one of its
/// messages only by having been handed it. Spelled here because the access
/// layer, the config language and the tool substrate must agree on it.
pub const APP_TOOL_RESULTS_NAMESPACE: &str = "app-tool-results/";

/// Is `name` (a scheme-stripped `brenn:` channel name) inside
/// [`APP_TOOL_RESULTS_NAMESPACE`]?
///
/// The exact segment and its `.` form are reserved against declaration by
/// [`is_reserved_channel`] but name no channel; only the `/` form does.
pub fn in_app_tool_results_namespace(name: &str) -> bool {
    name.starts_with(APP_TOOL_RESULTS_NAMESPACE)
}

/// Logical input port a consumer's async tool-result inbox is delivered on.
///
/// Reserved in both directions: the runtime folds a port of this name into
/// every consumer holding an async tool grant, and the config language refuses
/// to let anything else wear the name or bind it. Lives here because the
/// language and the tool substrate must spell it identically and this crate is
/// the one both depend on.
pub const TOOL_RESULT_INPUT_PORT: &str = "tool-results";

/// Logical input port a providing consumer's tool requests are delivered on.
///
/// The provider-side twin of [`TOOL_RESULT_INPUT_PORT`], spelled here for the
/// same reason: the guest SDK, the config language and the tool substrate must
/// agree on it.
pub const TOOL_REQUEST_INPUT_PORT: &str = "tool-requests";

/// The most requests a providing instance may hold in flight: the sum of
/// `max_concurrency` over its class's `provide` statements.
///
/// A providing instance's request inbox is a window Σ deep and takes no
/// window-depth check of its own, so the ceiling equals the WASM input window
/// ceiling (`WINDOW_DEPTH_CEILING`); `brenn-tool-registry` pins the two equal
/// at compile time. Lives here because the config language refuses a class
/// above it and depends on nothing but this crate.
///
/// The ceiling is a count. Sizing a full window's bytes against guest memory
/// is the operator's, as for every WASM input window.
pub const PROVIDER_CONCURRENCY_CEILING: u64 = 1_000;

/// The reason half of every refusal of a provider above
/// [`PROVIDER_CONCURRENCY_CEILING`], so the operator reads the same derivation
/// wherever the sum is refused. Callers state the sum, the ceiling and the
/// constant's name ahead of it.
pub const PROVIDER_CONCURRENCY_REFUSAL: &str = "a providing instance's request inbox is a window \
     Σ deep, and a WASM input window holds at most 1000 messages (`WINDOW_DEPTH_CEILING`); what a \
     full window weighs against the guest's 16 MiB is the operator's to size, as for every input \
     window";

/// Every name the host's core and repo virtual tools can take, conditional
/// ones included.
///
/// An agent's tool list is one bare namespace shared by these, the registry's
/// tools and the integrations' tools, so a provided tool's `mcp_name` may not
/// take one of them; the config language refuses it at compile time against
/// this list. A literal list because the builders that emit these names need
/// an app to run; a `brenn-lib` test holds it equal to what they emit.
pub const CORE_VIRTUAL_TOOL_NAMES: &[&str] = &[
    "DisplayFile",
    "RequestCompaction",
    "ContextFactsQuery",
    "ContextFactsEdit",
    "MessageChannelList",
    "MessageSubscriptionList",
    "MessageChannelGet",
    "MessageSubscribe",
    "MessageUnsubscribe",
    "BrennPendingList",
    "BrennMessageCancel",
    "BrennMessageEdit",
    "BrennSend",
    "PwaPushSend",
    "PwaPushChannelGet",
    "DeviceList",
    "DeviceGet",
    "DeviceAssignSlug",
    "SetUserTimezone",
    "ExportUsage",
    "AutoCreate",
    "AutoList",
    "AutoEdit",
    "AutoDelete",
    "MqttSend",
    "GitRepoStatus",
    "GitRepoCommitAndPush",
    "GitListRepos",
    "GitRepoRun",
];

/// What every refusal of a provided `mcp_name` in [`CORE_VIRTUAL_TOOL_NAMES`]
/// says the name is, so the operator reads the same reason wherever it is
/// refused. Callers name the declaration and the name ahead of it.
pub const CORE_VIRTUAL_TOOL_NAME_REFUSAL: &str =
    "the name of a core virtual tool every agent may be offered";

/// Does `address` (a scheme-stripped `brenn:` channel name) fall in a reserved
/// tool namespace? True for an exact segment match (`"tools"`) or a leading
/// segment followed by a `.`/`/` boundary (`"tools/x"`, `"tools.x"`), so a
/// sibling name like `"toolsmith"` is not falsely reserved.
pub fn is_reserved_channel(address: &str) -> bool {
    RESERVED_CHANNEL_SEGMENTS
        .iter()
        .any(|seg| under_segment(address, seg))
}

/// Is `name` the reserved segment `seg` itself, or `seg` followed by a `.`/`/`
/// boundary? The one boundary rule every reserved channel segment is held to.
fn under_segment(name: &str, seg: &str) -> bool {
    name == seg
        || name
            .strip_prefix(seg)
            .is_some_and(|rest| rest.starts_with('.') || rest.starts_with('/'))
}

/// Is `name` (a scheme-stripped channel name) inside a tool namespace the
/// substrate actually mints into?
///
/// Narrower than [`is_reserved_channel`], which also reserves the `.` boundary
/// form (`tools.mine`) against squatting. Only the `/` form names a channel
/// that exists, so only it can be tuned; the rest stays rejected.
pub fn in_a_tool_namespace(name: &str) -> bool {
    RESERVED_CHANNEL_SEGMENTS.iter().any(|seg| {
        name.strip_prefix(seg)
            .is_some_and(|rest| rest.starts_with('/'))
    })
}

// ---------------------------------------------------------------------------
// Auto channels
// ---------------------------------------------------------------------------

/// Channel-name segment owned by the auto-channel machinery: an anonymous auto
/// channel's bare name is `auto.<cid>`. Operators may not declare, reference, or
/// write ACL matchers reaching into it — an anonymous channel is reachable only
/// through the `link` / `io_port` declarations that created it.
pub const AUTO_CHANNEL_SEGMENT: &str = "auto";

/// Does `name` (a scheme-stripped channel name) fall in a namespace reserved by
/// the host — the tool substrate's (`tools`, `tool-results`, `tool-requests`,
/// `app-tool-results`) or the
/// auto-channel machinery's (`auto`)?
///
/// True for an exact segment match or a leading segment followed by a `.`/`/`
/// boundary, so a sibling name like `autobahn` is not falsely reserved. This is
/// the gate for every operator-authored channel name: `[[channel]]` addresses,
/// named auto channels, and surface-declared `local:` names.
///
/// Deliberately separate from [`is_reserved_channel`], which keys the
/// System-principal publish-time well-formedness exemption and must not widen:
/// an `auto.<cid>` name is charset-clean and needs no exemption, and no
/// principal publishes into the egress namespace by address.
pub fn is_reserved_channel_name(name: &str) -> bool {
    is_reserved_channel(name) || is_auto_channel_name(name) || is_egress_segment_name(name)
}

// ---------------------------------------------------------------------------
// Egress channels
// ---------------------------------------------------------------------------

/// Channel-name segment owned by the host's outbound transports: a message
/// bound for a transport off the bus is committed under
/// `brenn:egress/<transport>/`, where that transport's adapter reads it.
pub const EGRESS_SEGMENT: &str = "egress";

/// The namespace the host mints its outbound channels into; a channel here
/// holds messages bound off the bus. A client's egress channel is written only
/// by the host's admission; a port channel ([`mqtt_port_channel_address`]) only
/// by the owner whose binding created it, through the ordinary port publish. No operator-written access policy, component output or surface
/// output may name either as a publish target.
pub const EGRESS_NAMESPACE: &str = "egress/";

/// Bare-name prefix of the MQTT egress channels: each configured MQTT client
/// `<client>` has one, `egress/mqtt/<client>`, which every admitted publish
/// to an `mqtt:<client>:<topic>` address is committed to.
pub const MQTT_EGRESS_PREFIX: &str = "egress/mqtt/";

/// Canonical address of `client`'s MQTT egress channel,
/// `brenn:egress/mqtt/<client>`.
pub fn mqtt_egress_address(client: &str) -> String {
    canonical_address(&format!("{MQTT_EGRESS_PREFIX}{client}"))
}

/// The client slug of a bare MQTT egress channel name (`egress/mqtt/<client>`),
/// `None` for any other name, including the prefix with nothing after it and
/// a port channel ([`mqtt_port_channel`]).
pub fn mqtt_egress_client(bare: &str) -> Option<&str> {
    bare.strip_prefix(MQTT_EGRESS_PREFIX)
        .filter(|client| !client.is_empty() && !client.contains('/'))
}

/// The segment between a client and a consumer in a consumer's port channel's
/// name.
const MQTT_PORT_SEGMENT: &str = "port";

/// The segment between a client and a surface in a surface instance's port
/// channel's name.
const MQTT_SURFACE_PORT_SEGMENT: &str = "surface";

/// The one publisher a port channel was created for.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PortOwner {
    /// A `[[wasm_consumer]]`, by slug.
    Consumer(String),
    /// One component instance placed on one surface.
    Surface { surface: String, instance: String },
}

impl PortOwner {
    /// The surface slug of a surface-placed owner, `None` for a consumer.
    pub fn surface(&self) -> Option<&str> {
        match self {
            Self::Consumer(_) => None,
            Self::Surface { surface, .. } => Some(surface),
        }
    }
}

impl std::fmt::Display for PortOwner {
    /// The owner as config names it: `[[wasm_consumer]] "etl"` or
    /// `[[surface]] "desk" instance "lamp"`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Consumer(slug) => write!(f, "[[wasm_consumer]] {slug:?}"),
            Self::Surface { surface, instance } => {
                write!(f, "[[surface]] {surface:?} instance {instance:?}")
            }
        }
    }
}

/// Canonical address of the port channel an `out` port bound to MQTT
/// publishes into: `brenn:egress/mqtt/<client>/port/<consumer>/<port>` for a
/// consumer's port, `brenn:egress/mqtt/<client>/surface/<surface>/<instance>/<port>`
/// for a surface instance's.
///
/// The client's reader reads it beside the client's own egress channel; its
/// one publisher is `owner`. The segment word and the part count tell the two
/// forms apart. Panics when a part is empty or contains `/`: each is a slug,
/// an instance id or a port name, none of which can, and the address is
/// injective in them only because of that.
pub fn mqtt_port_channel_address(client: &str, owner: &PortOwner, port: &str) -> String {
    let middle = match owner {
        PortOwner::Consumer(consumer) => {
            assert_port_channel_parts(&[
                ("client", client),
                ("consumer", consumer),
                ("port", port),
            ]);
            format!("{MQTT_PORT_SEGMENT}/{consumer}")
        }
        PortOwner::Surface { surface, instance } => {
            assert_port_channel_parts(&[
                ("client", client),
                ("surface", surface),
                ("instance", instance),
                ("port", port),
            ]);
            format!("{MQTT_SURFACE_PORT_SEGMENT}/{surface}/{instance}")
        }
    };
    canonical_address(&format!("{MQTT_EGRESS_PREFIX}{client}/{middle}/{port}"))
}

fn assert_port_channel_parts(parts: &[(&str, &str)]) {
    for (what, part) in parts {
        assert!(
            !part.is_empty() && !part.contains('/'),
            "MQTT port channel: {what} {part:?} is empty or contains `/`"
        );
    }
}

/// The `(client, owner, port)` of a bare port channel name
/// (`egress/mqtt/<client>/port/<consumer>/<port>` or
/// `egress/mqtt/<client>/surface/<surface>/<instance>/<port>`), `None` for any
/// other name, a client's own egress channel included.
pub fn mqtt_port_channel(bare: &str) -> Option<(&str, PortOwner, &str)> {
    let rest = bare.strip_prefix(MQTT_EGRESS_PREFIX)?;
    let parts: Vec<&str> = rest.split('/').collect();
    if parts.iter().any(|p| p.is_empty()) {
        return None;
    }
    match parts.as_slice() {
        [client, MQTT_PORT_SEGMENT, consumer, port] => {
            Some((client, PortOwner::Consumer((*consumer).to_owned()), port))
        }
        [client, MQTT_SURFACE_PORT_SEGMENT, surface, instance, port] => Some((
            client,
            PortOwner::Surface {
                surface: (*surface).to_owned(),
                instance: (*instance).to_owned(),
            },
            port,
        )),
        _ => None,
    }
}

/// Why no tuning of a system-minted family other than ingress takes
/// `non_text`, so the config language and boot give the operator the same
/// reason. Callers say first which tuning is refused.
pub const NON_TEXT_FAMILY_REFUSAL: &str = "the tool and device-location families are written \
     and read by host code that parses text, and the egress family is always non_text";

/// Why no `mqtt:` or `webhook:` tuning takes `non_text`, so the config language
/// and boot give the operator the same reason. Callers say first which tuning
/// is refused.
pub const INGRESS_NON_TEXT_REFUSAL: &str = "an `mqtt:` or `webhook:` channel always carries \
     its transport's payload as the body, text or not, so the word selects nothing; remove it";

/// Why no tuning outside the `mqtt:` family takes `untyped_content_type`, so
/// the config language and boot give the operator the same reason. Callers say
/// first which tuning is refused.
pub const UNTYPED_CONTENT_TYPE_FAMILY_REFUSAL: &str = "a `webhook:` channel's body is typed by \
     its endpoint, the tool and device-location families are text-only, and an egress \
     channel's bodies are typed by their publishers";

/// Is `name` (a scheme-stripped `brenn:` channel name) inside
/// [`EGRESS_NAMESPACE`]?
///
/// The exact segment and its `.` form are reserved against declaration by
/// [`is_reserved_channel_name`] but name no channel; only the `/` form does.
pub fn in_the_egress_namespace(name: &str) -> bool {
    name.starts_with(EGRESS_NAMESPACE)
}

/// Does `name` (a scheme-stripped channel name) fall under the egress
/// segment: the segment itself, or the segment followed by a `.`/`/`
/// boundary, so `egressive` is not reserved.
pub fn is_egress_segment_name(name: &str) -> bool {
    under_segment(name, EGRESS_SEGMENT)
}

/// Derive a deterministic UUIDv5 for an egress channel from its full
/// canonical address (`brenn:egress/<transport>`).
///
/// Every plan mints the same entry, so every boot lands on the same row. The
/// namespace seed (`"brenn.egress-channel"`) is distinct from every other
/// family's, so the address space cannot collide with any other.
pub fn egress_channel_uuid(address: &str) -> Uuid {
    let ns = Uuid::new_v5(&Uuid::NAMESPACE_DNS, b"brenn.egress-channel");
    Uuid::new_v5(&ns, address.as_bytes())
}

/// Does `name` (a scheme-stripped channel name) fall in the `auto` namespace?
///
/// Same boundary rule as the tool namespaces: an exact segment match, or the
/// segment followed by `.`/`/`. Used to reject every operator-written *reference*
/// to the namespace — a binding address, an ACL matcher — not just declarations.
/// The cid is deterministic, so without that a hand-computed `auto.<cid>` would
/// attach a third party to an "anonymous" channel with no connection to show for
/// it.
pub fn is_auto_channel_name(name: &str) -> bool {
    under_segment(name, AUTO_CHANNEL_SEGMENT)
}

/// Derive an auto channel's connection id from its canonical endpoint refs.
///
/// `endpoint_refs` is the connection's endpoint set; the caller need not sort it
/// — this function sorts a copy internally, so the cid depends on the *set* and
/// not on declaration order. It does not deduplicate. Deterministic across
/// boots, which keeps anonymous addresses stable in logs, tests, and directory
/// listings even though the rings behind them die with the process.
///
/// The namespace seed (`"brenn.auto-channel"`) is distinct from every transport
/// seed, so an auto address space cannot collide with any other.
pub fn auto_channel_cid(endpoint_refs: &[String]) -> Uuid {
    let mut sorted: Vec<&str> = endpoint_refs.iter().map(String::as_str).collect();
    sorted.sort_unstable();
    let key = sorted.join("\n");
    let ns = Uuid::new_v5(&Uuid::NAMESPACE_DNS, b"brenn.auto-channel");
    Uuid::new_v5(&ns, key.as_bytes())
}

/// The bare channel name for an anonymous auto channel with connection id `cid`:
/// `auto.<cid>`. Hyphenated-lowercase hex and `.` are both in the unreserved
/// charset, so the name passes ordinary channel-name validation everywhere.
pub fn auto_channel_name(cid: Uuid) -> String {
    format!("{AUTO_CHANNEL_SEGMENT}.{cid}")
}

/// Derive the DB-row identity of a *durable named* auto channel from its bare
/// name.
///
/// A durable auto channel is a named io_port's, and carries no operator-written
/// `uuid`, so its identity is derived — which means renaming one re-keys its DB
/// row (fresh `resume_epoch`, old row kept orphaned). An operator who needs
/// rename-stability declares the channel instead.
///
/// The namespace seed (`"brenn.auto-channel-durable"`) is distinct from
/// [`auto_channel_cid`]'s, so a name and an endpoint-set key can never derive
/// the same identity.
pub fn durable_auto_channel_uuid(bare_name: &str) -> Uuid {
    let ns = Uuid::new_v5(&Uuid::NAMESPACE_DNS, b"brenn.auto-channel-durable");
    Uuid::new_v5(&ns, bare_name.as_bytes())
}

/// Derive a deterministic UUIDv5 for a tool-substrate channel from its full
/// canonical address (`brenn:tools/<tool>` or `brenn:tool-results/<slug>`).
///
/// The tool request channels and result inboxes are created programmatically at
/// bootstrap (not from `[[channel]]` config), so they need a stable identity that
/// is the same across restarts — durable pending-push rows on a request channel
/// must match the same channel UUID after a restart.
///
/// The namespace seed (`"brenn.tool-channel"`) is deliberately distinct from the
/// webhook, MQTT, and ephemeral seeds so the tool address space cannot collide
/// with any other transport's.
pub fn tool_channel_uuid_from_address(address: &str) -> Uuid {
    let ns = Uuid::new_v5(&Uuid::NAMESPACE_DNS, b"brenn.tool-channel");
    Uuid::new_v5(&ns, address.as_bytes())
}

/// Derive a deterministic UUIDv5 for a durable chat channel from its full
/// canonical address (`brenn:<prefix>.app.<slug>.<leaf>.<id>`).
///
/// A conversation's command and record channels are minted at conversation
/// creation, not authored in config, so they need an identity that survives
/// restart: the retained record and every subscriber cursor key off the channel
/// UUID, and a fresh UUID each boot would orphan both. Deriving it from the
/// address makes provisioning idempotent by construction — the same
/// conversation always resolves to the same channel.
///
/// The namespace seed (`"brenn.chat-channel"`) is deliberately distinct from
/// the webhook, MQTT, ephemeral, and tool seeds, so the chat address space
/// cannot collide with any other.
pub fn chat_channel_uuid_from_address(address: &str) -> Uuid {
    let ns = Uuid::new_v5(&Uuid::NAMESPACE_DNS, b"brenn.chat-channel");
    Uuid::new_v5(&ns, address.as_bytes())
}

// ---------------------------------------------------------------------------
// Device-location channels
// ---------------------------------------------------------------------------

/// Bare-name prefix of the per-user device-location family:
/// `brenn:device-location.<username>` carries every fix a user's devices
/// report. Ends at a `.` so it is a boundary both ACL prefix matchers and
/// tuning prefixes stop at.
pub const DEVICE_LOCATION_PREFIX: &str = "device-location.";

/// Longest username registration accepts, in characters.
pub const MAX_USERNAME_LEN: usize = 64;

/// Is `name` a username registration would accept: 1 to
/// [`MAX_USERNAME_LEN`] characters of `[A-Za-z0-9_-]`?
///
/// Shared by registration and by the per-user channel families, whose bare
/// names embed a username and so are only well-formed when it is.
pub fn is_username(name: &str) -> bool {
    let len = name.chars().count();
    (1..=MAX_USERNAME_LEN).contains(&len)
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

/// The canonical address of `username`'s device-location channel,
/// `brenn:device-location.<username>`.
pub fn device_location_address(username: &str) -> String {
    canonical_address(&format!("{DEVICE_LOCATION_PREFIX}{username}"))
}

/// Is `bare` (a scheme-stripped `brenn:` name) one user's device-location
/// channel? The prefix followed by a non-empty remainder: neither
/// `device-location` nor `device-location.` names a channel.
pub fn in_the_device_location_family(bare: &str) -> bool {
    bare.strip_prefix(DEVICE_LOCATION_PREFIX)
        .is_some_and(|rest| !rest.is_empty())
}

/// Does `bare_prefix` (a scheme-stripped tuning or matcher prefix) reach only
/// into the device-location family? True for the family prefix itself and for
/// anything longer that starts with it.
pub fn is_device_location_prefix(bare_prefix: &str) -> bool {
    bare_prefix.starts_with(DEVICE_LOCATION_PREFIX)
}

/// The username a device-location address names, or `None` when `address`
/// (canonical or bare) is not in the family.
pub fn device_location_user(address: &str) -> Option<&str> {
    let bare = address
        .strip_prefix(BRENN_ADDRESS_PREFIX)
        .unwrap_or(address);
    if !in_the_device_location_family(bare) {
        return None;
    }
    bare.strip_prefix(DEVICE_LOCATION_PREFIX)
}

/// Derive a deterministic UUIDv5 for a device-location channel from its full
/// canonical address (`brenn:device-location.<username>`).
///
/// The channels are minted per registered user, at boot and at registration,
/// by different code paths and different processes over time; deriving the
/// uuid from the address is what makes every mint of one user's channel land
/// on the same row.
///
/// The namespace seed (`"brenn.device-location-channel"`) is distinct from
/// every other family's, so the address space cannot collide with any other.
pub fn device_location_channel_uuid(address: &str) -> Uuid {
    let ns = Uuid::new_v5(&Uuid::NAMESPACE_DNS, b"brenn.device-location-channel");
    Uuid::new_v5(&ns, address.as_bytes())
}

// ---------------------------------------------------------------------------
// MQTT connection-state channels
// ---------------------------------------------------------------------------

/// Bare-name prefix of the per-client MQTT connection-state family:
/// `brenn:mqtt-connection.<client>` holds, as its newest message, the
/// connection state of the declared `mqtt_client` `<client>`. The separator is
/// `.` because a system participant publishing by address is held to a name
/// with no `/`. A client slug may itself contain `.`, so the client is the
/// whole remainder.
pub const MQTT_CONNECTION_PREFIX: &str = "mqtt-connection.";

/// The canonical address of `client`'s connection-state channel,
/// `brenn:mqtt-connection.<client>`.
pub fn mqtt_connection_address(client: &str) -> String {
    canonical_address(&format!("{MQTT_CONNECTION_PREFIX}{client}"))
}

/// The client a bare connection-state channel name (`mqtt-connection.<client>`)
/// names: the whole non-empty remainder. `None` for any other name, including
/// the prefix with nothing after it.
pub fn mqtt_connection_client(bare: &str) -> Option<&str> {
    bare.strip_prefix(MQTT_CONNECTION_PREFIX)
        .filter(|client| !client.is_empty())
}

/// Is `bare` (a scheme-stripped `brenn:` name) one client's connection-state
/// channel? The prefix followed by a non-empty remainder.
pub fn in_the_mqtt_connection_family(bare: &str) -> bool {
    mqtt_connection_client(bare).is_some()
}

/// Does `bare_prefix` (a scheme-stripped tuning or matcher prefix) reach only
/// into the connection-state family? True for the family prefix itself and for
/// anything longer that starts with it.
pub fn is_mqtt_connection_prefix(bare_prefix: &str) -> bool {
    bare_prefix.starts_with(MQTT_CONNECTION_PREFIX)
}

/// Derive a deterministic UUIDv5 for a connection-state channel from its full
/// canonical address (`brenn:mqtt-connection.<client>`).
///
/// Every plan mints the same entry for a declared client, so every boot lands
/// on the row an earlier one wrote, and the newest message read back at boot is
/// the previous process's. The namespace seed
/// (`"brenn.mqtt-connection-channel"`) is distinct from every other family's.
pub fn mqtt_connection_channel_uuid(address: &str) -> Uuid {
    let ns = Uuid::new_v5(&Uuid::NAMESPACE_DNS, b"brenn.mqtt-connection-channel");
    Uuid::new_v5(&ns, address.as_bytes())
}

// ---------------------------------------------------------------------------
// Segment boundaries
// ---------------------------------------------------------------------------

/// Segment boundaries a channel prefix matcher must end at, so a prefix cannot
/// over-match a sibling namespace (`webhook:git` reaching `webhook:github`).
pub const MATCHER_BOUNDARIES: [char; 2] = ['/', '.'];

/// Boundaries a tuning prefix may end at. `:` is the extra one: it closes an
/// mqtt client segment (`mqtt:home:`), which the matcher side has no spelling
/// for.
pub const TUNING_BOUNDARIES: [char; 3] = ['/', '.', ':'];

/// Does `pattern` end at a boundary a channel prefix matcher may end at?
pub fn ends_at_matcher_boundary(pattern: &str) -> bool {
    MATCHER_BOUNDARIES.iter().any(|b| pattern.ends_with(*b))
}

/// Does `pattern` end at a boundary a tuning prefix may end at?
pub fn ends_at_tuning_boundary(pattern: &str) -> bool {
    TUNING_BOUNDARIES.iter().any(|b| pattern.ends_with(*b))
}

/// The matcher boundaries as a refusal lists them: `` `/` or `.` ``.
///
/// For refusals with no list rendering of their own. Every site that names the
/// set renders it from the const, so widening [`MATCHER_BOUNDARIES`] cannot
/// leave a message naming the old set.
pub fn matcher_boundary_list() -> String {
    quoted_list(&MATCHER_BOUNDARIES)
}

/// The tuning boundaries as a refusal lists them, in the order of
/// [`TUNING_BOUNDARIES`] so the last one named is the mqtt client colon.
pub fn tuning_boundary_list() -> String {
    quoted_list(&TUNING_BOUNDARIES)
}

/// The reserved channel-name segments as a refusal lists them:
/// `` `tools`, `tool-results`, `tool-requests` or `app-tool-results` ``, in the order of
/// [`RESERVED_CHANNEL_SEGMENTS`].
pub fn reserved_segment_list() -> String {
    quoted_list(&RESERVED_CHANNEL_SEGMENTS)
}

/// Renders `items` backquoted and joined as "`a`, `b` or `c`".
fn quoted_list<T: core::fmt::Display>(items: &[T]) -> String {
    let quoted: Vec<String> = items.iter().map(|b| format!("`{b}`")).collect();
    match quoted.split_last() {
        Some((last, rest)) if !rest.is_empty() => format!("{} or {last}", rest.join(", ")),
        Some((last, _)) => last.clone(),
        None => String::new(),
    }
}

/// Returns `true` if `c` is in the RFC 3986 unreserved character set
/// (`A-Za-z0-9._~-`). Single source of truth for channel-name and
/// push-address charset validation; used by both `messaging` and
/// `pwa_push::targets`.
pub fn is_unreserved_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '~' | '-')
}

/// Is `name` a well-formed bare name: non-empty and unreserved throughout?
///
/// The composite every site asking "is this a legal name" wants, so that
/// admitting the empty name cannot become a per-site accident. Sites that
/// refuse empty and ill-charactered names with separate diagnostics keep
/// asking the two questions separately.
pub fn is_unreserved_name(name: &str) -> bool {
    !name.is_empty() && name.chars().all(is_unreserved_char)
}

/// Build a canonical channel address from a bare name. The name must already
/// be validated; this only adds the `brenn:` prefix.
pub fn canonical_address(name: &str) -> String {
    format!("{}{}", BRENN_ADDRESS_PREFIX, name)
}

/// Qualify an address that names no scheme with `brenn:`, leaving a
/// scheme-qualified one alone.
///
/// A bare address means `brenn:` everywhere the operator can write one, and
/// minted addresses are always qualified, so this is the one spelling every
/// comparison against them has to reach first.
pub fn canonicalize_channel_address(address: &str) -> String {
    match ChannelScheme::of(address) {
        Some(_) => address.to_string(),
        None => canonical_address(address),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_namespace_holds_at_segment_boundaries() {
        assert!(is_auto_channel_name("auto"));
        assert!(is_auto_channel_name("auto.0f1e"));
        assert!(is_auto_channel_name("auto/nested"));
        // Siblings that merely share a prefix are ordinary names.
        assert!(!is_auto_channel_name("autobahn"));
        assert!(!is_auto_channel_name("auto-pilot"));
        assert!(!is_auto_channel_name("my.auto"));
        assert!(!is_auto_channel_name(""));
    }

    #[test]
    fn reserved_channel_names_span_tool_and_auto_namespaces() {
        assert!(is_reserved_channel_name("tools"));
        assert!(is_reserved_channel_name("tool-results/probe"));
        assert!(is_reserved_channel_name("auto.abc"));
        assert!(!is_reserved_channel_name("alerts.high"));
        // The tool-scoped predicate must not widen: it keys the publish-time
        // well-formedness exemption, which auto channels do not need.
        assert!(!is_reserved_channel("auto.abc"));
    }

    #[test]
    fn egress_names_are_reserved_against_declaration() {
        for name in ["egress", "egress.x", "egress/mqtt", "egress/other"] {
            assert!(is_reserved_channel_name(name), "{name} must be reserved");
            // The publish-time exemption predicate does not widen.
            assert!(!is_reserved_channel(name), "{name} must not be exempt");
        }
        for name in ["egressive", "egress-x", "my.egress", ""] {
            assert!(
                !is_reserved_channel_name(name),
                "{name} must not be reserved"
            );
        }
        assert!(in_the_egress_namespace("egress/mqtt/home"));
        assert!(is_reserved_channel_name("egress/mqtt/home"));
        assert!(!in_the_egress_namespace("egress"));
        assert!(!in_the_egress_namespace("egress.x"));
    }

    #[test]
    fn mqtt_egress_names_round_trip() {
        assert_eq!(mqtt_egress_address("home"), "brenn:egress/mqtt/home");
        for client in ["home", "a.b_c~d-1"] {
            let address = mqtt_egress_address(client);
            let bare = address.strip_prefix(BRENN_ADDRESS_PREFIX).unwrap();
            assert_eq!(mqtt_egress_client(bare), Some(client));
        }
        for bare in [
            "egress/mqtt/",
            "egress/mqtt",
            "egress/other/home",
            "mqtt/home",
            "egress/mqtt/home/port/etl/out",
            "egress/mqtt/home/",
            "",
        ] {
            assert_eq!(mqtt_egress_client(bare), None, "{bare:?}");
        }
    }

    fn consumer(slug: &str) -> PortOwner {
        PortOwner::Consumer(slug.to_owned())
    }

    fn placed(surface: &str, instance: &str) -> PortOwner {
        PortOwner::Surface {
            surface: surface.to_owned(),
            instance: instance.to_owned(),
        }
    }

    #[test]
    fn mqtt_port_channel_names_round_trip() {
        assert_eq!(
            mqtt_port_channel_address("home", &consumer("etl"), "out"),
            "brenn:egress/mqtt/home/port/etl/out"
        );
        assert_eq!(
            mqtt_port_channel_address("home", &placed("desk", "lamp"), "command"),
            "brenn:egress/mqtt/home/surface/desk/lamp/command"
        );
        for (client, owner, port) in [
            ("home", consumer("etl"), "out"),
            ("a.b_c~d-1", consumer("x-y"), "p_q"),
            ("home", placed("desk", "lamp"), "command"),
            ("a.b_c~d-1", placed("x.y~z", "a-1"), "p_q"),
        ] {
            let address = mqtt_port_channel_address(client, &owner, port);
            let bare = address.strip_prefix(BRENN_ADDRESS_PREFIX).unwrap();
            assert_eq!(mqtt_port_channel(bare), Some((client, owner, port)));
            assert!(in_the_egress_namespace(bare));
            assert_eq!(mqtt_egress_client(bare), None);
        }
        for bare in [
            "egress/mqtt/home",
            "egress/mqtt/home/port/etl",
            "egress/mqtt/home/port/etl/out/more",
            "egress/mqtt/home/other/etl/out",
            "egress/mqtt//port/etl/out",
            "egress/mqtt/home/port//out",
            "egress/mqtt/home/port/etl/",
            "egress/other/home/port/etl/out",
            "egress/mqtt/home/surface/desk/out",
            "egress/mqtt/home/surface/desk/lamp/out/more",
            "egress/mqtt/home/surface//lamp/out",
            "egress/mqtt/home/surface/desk/lamp/",
            "egress/mqtt/home/port/desk/lamp/out",
            "",
        ] {
            assert_eq!(mqtt_port_channel(bare), None, "{bare:?}");
        }
    }

    /// A consumer whose slug is the surface segment word and a surface owner
    /// differ in part count, so each parses to its own owner.
    #[test]
    fn a_consumer_named_surface_and_a_surface_owner_do_not_collide() {
        let by_consumer = mqtt_port_channel_address("home", &consumer("surface"), "out");
        let by_surface = mqtt_port_channel_address("home", &placed("desk", "lamp"), "out");
        assert_ne!(by_consumer, by_surface);
        let bare = |a: &str| a.strip_prefix(BRENN_ADDRESS_PREFIX).unwrap().to_owned();
        assert_eq!(
            mqtt_port_channel(&bare(&by_consumer)).map(|(_, owner, _)| owner),
            Some(consumer("surface"))
        );
        assert_eq!(
            mqtt_port_channel(&bare(&by_surface)).map(|(_, owner, _)| owner),
            Some(placed("desk", "lamp"))
        );
    }

    #[test]
    #[should_panic(expected = "contains `/`")]
    fn a_port_channel_part_with_a_slash_panics() {
        mqtt_port_channel_address("home", &consumer("a/b"), "out");
    }

    #[test]
    #[should_panic(expected = "instance \"a/b\" is empty or contains `/`")]
    fn a_surface_port_channel_instance_with_a_slash_panics() {
        mqtt_port_channel_address("home", &placed("desk", "a/b"), "out");
    }

    #[test]
    fn a_port_owner_names_itself_as_config_does() {
        assert_eq!(consumer("etl").to_string(), "[[wasm_consumer]] \"etl\"");
        assert_eq!(
            placed("desk", "lamp").to_string(),
            "[[surface]] \"desk\" instance \"lamp\""
        );
        assert_eq!(placed("desk", "lamp").surface(), Some("desk"));
        assert_eq!(consumer("etl").surface(), None);
    }

    #[test]
    fn auto_cid_depends_on_the_endpoint_set_not_its_order() {
        let a = auto_channel_cid(&[
            "wasm:etl/out".to_string(),
            "wasm:indexer/in".to_string(),
            "surface:bench#monitor/tap".to_string(),
        ]);
        let b = auto_channel_cid(&[
            "surface:bench#monitor/tap".to_string(),
            "wasm:indexer/in".to_string(),
            "wasm:etl/out".to_string(),
        ]);
        assert_eq!(a, b);
    }

    #[test]
    fn auto_cid_changes_when_an_endpoint_joins() {
        let two = auto_channel_cid(&["wasm:etl/out".to_string(), "wasm:indexer/in".to_string()]);
        let three = auto_channel_cid(&[
            "wasm:etl/out".to_string(),
            "wasm:indexer/in".to_string(),
            "wasm:audit/in".to_string(),
        ]);
        assert_ne!(two, three);
    }

    #[test]
    fn auto_channel_name_is_charset_clean() {
        let cid = auto_channel_cid(&["wasm:etl/timer".to_string()]);
        let name = auto_channel_name(cid);
        assert!(name.starts_with("auto."));
        assert!(name.chars().all(is_unreserved_char));
        assert!(is_auto_channel_name(&name));
    }

    #[test]
    fn auto_uuid_seeds_are_distinct_from_each_other_and_from_transports() {
        // The same string under the two auto seeds and the transport seeds must
        // never coincide, or an endpoint-set key and a durable name could claim
        // one identity.
        let s = "etl.batches";
        let cid = auto_channel_cid(&[s.to_string()]);
        let durable = durable_auto_channel_uuid(s);
        assert_ne!(cid, durable);
        assert_ne!(durable, ephemeral_channel_uuid_from_name(s));
        assert_ne!(durable, local_channel_uuid_from_name(s));
        assert_ne!(durable, tool_channel_uuid_from_address(s));
        assert_ne!(durable, chat_channel_uuid_from_address(s));
        // Deterministic across calls.
        assert_eq!(durable, durable_auto_channel_uuid(s));
    }

    #[test]
    fn durable_auto_channel_uuid_is_pinned_to_its_value() {
        // This uuid is the primary key of a persisted channel row. Changing the
        // seed string or the input normalization silently re-keys every deployed
        // durable auto channel on the next boot — the old row is orphaned and
        // every schedule parked on it stops firing. No other test in the suite
        // would catch drift, because every other assertion derives its expected
        // uuid from the same function. If this assertion fails the derivation
        // changed: fix the derivation, not this test.
        assert_eq!(
            durable_auto_channel_uuid("etl.batches"),
            Uuid::parse_str("8cff7546-d545-5114-8d13-732c3ffb110e").unwrap(),
        );
    }

    #[test]
    fn is_unreserved_char_accepts_rfc3986_unreserved_set() {
        // All ASCII alphanumerics must be accepted.
        for c in ('A'..='Z').chain('a'..='z').chain('0'..='9') {
            assert!(is_unreserved_char(c), "expected true for {c:?}");
        }
        // The four non-alphanumeric RFC 3986 unreserved chars.
        for c in ['.', '_', '~', '-'] {
            assert!(is_unreserved_char(c), "expected true for {c:?}");
        }
        // Reserved / special chars must be rejected.
        for c in ['@', '!', ' ', '/', '?', '#', '%', '+', ':'] {
            assert!(!is_unreserved_char(c), "expected false for {c:?}");
        }
    }

    /// The reserved `local:brenn/*` control-channel names are unreachable to
    /// operator config *by construction*: every reserved name contains `/`,
    /// which the unreserved charset rejects, so no declared channel name can
    /// ever collide with one. The same reservation-by-construction the `tools/`
    /// namespace relies on.
    ///
    /// This pins the property the reservation rests on rather than the names
    /// themselves: if `is_unreserved_char` ever admits `/`, the reserved
    /// namespace silently stops being reserved and this fails.
    #[test]
    fn reserved_local_control_channel_names_are_unreachable_to_operator_config() {
        for name in [
            "brenn/theme",
            "brenn/takeover",
            "brenn/link-state",
            "brenn/surface-state",
            "brenn/toast",
        ] {
            assert!(
                !name.chars().all(is_unreserved_char),
                "local:{name} is expressible in the operator charset — it is not reserved"
            );
        }
    }

    /// `webhook_channel_uuid_from_slug` is deterministic (same slug → same UUID
    /// across calls, processes, and restarts) and unique per slug.
    #[test]
    fn webhook_channel_uuid_from_slug_is_deterministic() {
        let u1 = webhook_channel_uuid_from_slug("my-endpoint");
        let u2 = webhook_channel_uuid_from_slug("my-endpoint");
        assert_eq!(u1, u2, "same slug must produce same UUID");

        let other = webhook_channel_uuid_from_slug("other-endpoint");
        assert_ne!(u1, other, "different slugs must produce different UUIDs");

        // The UUID must be v5 (version bits 0101).
        assert_eq!(u1.get_version(), Some(uuid::Version::Sha1));
    }

    /// `mqtt_channel_uuid_from_address` is deterministic (same address → same
    /// UUID across calls, processes, and restarts), unique per address, and
    /// lives in a distinct namespace from `webhook_channel_uuid_from_slug` so
    /// the MQTT and webhook address spaces cannot collide. The full
    /// `mqtt:<client>:<topic>` address is hashed, so distinct clients and
    /// distinct topics (including `:`-vs-`/` differences) yield distinct UUIDs.
    #[test]
    fn mqtt_channel_uuid_from_address_is_deterministic_and_distinct() {
        let u1 = mqtt_channel_uuid_from_address("mqtt:c1:home/+/state");
        let u2 = mqtt_channel_uuid_from_address("mqtt:c1:home/+/state");
        assert_eq!(u1, u2, "same address must produce same UUID");

        // Distinct clients, same topic → distinct UUIDs.
        let c2 = mqtt_channel_uuid_from_address("mqtt:c2:home/+/state");
        assert_ne!(u1, c2, "different clients must produce different UUIDs");

        // Distinct topics on the same client → distinct UUIDs.
        let t2 = mqtt_channel_uuid_from_address("mqtt:c1:home/+/other");
        assert_ne!(u1, t2, "different topics must produce different UUIDs");

        // `:`-vs-`/` topic difference must hash distinctly (the full address is
        // hashed verbatim, not decomposed).
        assert_ne!(
            mqtt_channel_uuid_from_address("mqtt:c:a/b"),
            mqtt_channel_uuid_from_address("mqtt:c:a:b"),
            "topics differing only in `:`-vs-`/` must produce different UUIDs"
        );

        // Same string under the two transports must NOT collide (distinct seed).
        let s = "phonebuddy";
        assert_ne!(
            mqtt_channel_uuid_from_address(s),
            webhook_channel_uuid_from_slug(s),
            "mqtt and webhook namespaces must not collide for the same string"
        );

        // The UUID must be v5 (version bits 0101).
        assert_eq!(u1.get_version(), Some(uuid::Version::Sha1));
    }

    /// `tool_channel_uuid_from_address` is deterministic (same address → same
    /// UUID across restarts, so durable request rows match), unique per address,
    /// and lives in a distinct namespace from the other transports so a tool
    /// channel can never collide with a webhook/mqtt/ephemeral channel of the same
    /// name.
    #[test]
    fn tool_channel_uuid_from_address_is_deterministic_and_distinct() {
        let u1 = tool_channel_uuid_from_address("brenn:tools/git-repo-pull");
        assert_eq!(
            u1,
            tool_channel_uuid_from_address("brenn:tools/git-repo-pull")
        );
        assert_ne!(u1, tool_channel_uuid_from_address("brenn:tools/other"));
        // Request channel vs result inbox for the same handle are distinct.
        assert_ne!(
            tool_channel_uuid_from_address("brenn:tools/sync"),
            tool_channel_uuid_from_address("brenn:tool-results/sync"),
        );
        // Distinct namespace seed: the same string does not collide with webhook.
        assert_ne!(
            tool_channel_uuid_from_address("phonebuddy"),
            webhook_channel_uuid_from_slug("phonebuddy"),
        );
        assert_eq!(u1.get_version(), Some(uuid::Version::Sha1));
    }

    #[test]
    fn tool_channel_uuid_from_address_is_pinned_to_its_value() {
        // This uuid is the primary key of a persisted channel row for every tool
        // channel in production. Changing the seed string or the input
        // normalization silently re-keys all of them on the next boot: a fresh
        // row, the old one orphaned with its history, and every parked
        // `deliver_after` schedule on it stops firing. The determinism test
        // above cannot catch that — both sides of its assertions derive from the
        // function under test. If this assertion fails the derivation changed:
        // fix the derivation, not this test.
        assert_eq!(
            tool_channel_uuid_from_address("brenn:tools/git-repo-pull"),
            uuid::Uuid::parse_str("3f460148-040b-598e-8812-3440728ddb2e").unwrap(),
        );
    }

    /// `webhook_channel_uuid_from_slug` produces a fixed, documented value for a
    /// known slug so we can detect any accidental change to the derivation logic.
    ///
    /// **Do NOT change this test if the UUID changes.** If the UUID changes, it
    /// means the derivation logic changed, which would break persisted rows across
    /// restarts. Fix the derivation logic, not this test.
    #[test]
    fn webhook_channel_uuid_from_slug_stable_known_value() {
        // Pre-computed once; must never change. If this assertion fails the
        // derivation logic changed and persisted channel UUIDs across all
        // deployments would be invalidated. Fix the derivation logic, not this test.
        let u = webhook_channel_uuid_from_slug("phonebuddy");
        assert_eq!(
            u.to_string(),
            "3ea885fd-3cc5-5c04-b3c6-36f23b0e978c",
            "webhook_channel_uuid_from_slug(\"phonebuddy\") must be stable"
        );
        // Also verify it is a v5 UUID.
        assert_eq!(u.get_version(), Some(uuid::Version::Sha1));
    }

    /// `ephemeral_channel_uuid_from_name` is deterministic (same name → same
    /// UUID across calls, processes, and restarts), unique per name, and lives in
    /// a distinct namespace from the webhook and MQTT derivations so the same
    /// string cannot collide across transports.
    #[test]
    fn ephemeral_channel_uuid_from_name_is_deterministic_and_distinct() {
        let u1 = ephemeral_channel_uuid_from_name("protobar-demo");
        let u2 = ephemeral_channel_uuid_from_name("protobar-demo");
        assert_eq!(u1, u2, "same name must produce same UUID");

        let other = ephemeral_channel_uuid_from_name("other-channel");
        assert_ne!(u1, other, "different names must produce different UUIDs");

        // Same string under the three transports must NOT collide (distinct seeds).
        let s = "phonebuddy";
        assert_ne!(
            ephemeral_channel_uuid_from_name(s),
            webhook_channel_uuid_from_slug(s),
            "ephemeral and webhook namespaces must not collide for the same string"
        );
        assert_ne!(
            ephemeral_channel_uuid_from_name(s),
            mqtt_channel_uuid_from_address(s),
            "ephemeral and mqtt namespaces must not collide for the same string"
        );

        // The UUID must be v5 (version bits 0101).
        assert_eq!(u1.get_version(), Some(uuid::Version::Sha1));
    }

    #[test]
    fn reserved_channel_covers_both_separators_and_exact() {
        // Exact segment, and either boundary separator, are reserved.
        assert!(is_reserved_channel("tools"));
        assert!(is_reserved_channel("tools/git-repo-pull"));
        assert!(is_reserved_channel("tools.git-repo-pull"));
        assert!(is_reserved_channel("tool-results"));
        assert!(is_reserved_channel("tool-results/pfin"));
        assert!(is_reserved_channel("tool-results.pfin"));
        assert!(is_reserved_channel("tool-requests"));
        assert!(is_reserved_channel("tool-requests/gmail"));
        assert!(is_reserved_channel("tool-requests.gmail"));
        // Sibling names sharing a byte prefix are NOT reserved.
        assert!(!is_reserved_channel("toolsmith"));
        assert!(!is_reserved_channel("tool"));
        assert!(!is_reserved_channel("tool-results-archive"));
        assert!(!is_reserved_channel("tool-requests-log"));
        assert!(!is_reserved_channel("alerts.high"));
        assert!(is_reserved_channel("app-tool-results"));
        assert!(is_reserved_channel("app-tool-results/pfin"));
        assert!(is_reserved_channel("app-tool-results.pfin"));
        assert!(!is_reserved_channel("app-tool-results-archive"));
    }

    #[test]
    fn namespace_prefixes_are_reserved_channel_segments() {
        // Two independently written spellings of the same namespaces: the
        // prefixes the substrate formats addresses with, and the segments
        // `is_reserved_channel` refuses declarations in. Compared by content so
        // a segment added later does not break the assertion.
        for namespace in [
            TOOLS_NAMESPACE,
            TOOL_RESULTS_NAMESPACE,
            TOOL_REQUESTS_NAMESPACE,
            APP_TOOL_RESULTS_NAMESPACE,
        ] {
            let segment = namespace.trim_end_matches('/');
            assert!(
                RESERVED_CHANNEL_SEGMENTS.contains(&segment),
                "namespace {namespace:?} is not a reserved channel segment",
            );
        }
    }

    #[test]
    fn tool_namespace_predicate_is_narrower_than_the_reservation() {
        // Only the `/` form names a channel the substrate mints.
        assert!(in_a_tool_namespace("tools/git-repo-pull"));
        assert!(in_a_tool_namespace("tool-results/pfin"));
        assert!(in_a_tool_namespace("tool-requests/gmail"));
        assert!(!in_a_tool_namespace("tool-requests"));
        assert!(!in_a_tool_namespace("tools"));
        assert!(!in_a_tool_namespace("tools.git-repo-pull"));
        assert!(!in_a_tool_namespace("toolsmith/x"));
        assert!(in_a_tool_namespace("app-tool-results/pfin"));
        assert!(!in_a_tool_namespace("app-tool-results.pfin"));
    }

    #[test]
    fn app_tool_results_namespace_is_its_own() {
        assert!(in_app_tool_results_namespace("app-tool-results/pfin"));
        assert!(!in_app_tool_results_namespace("tool-results/pfin"));
        assert!(!in_app_tool_results_namespace("app-tool-results"));
        assert!(!in_app_tool_results_namespace("app-tool-results.pfin"));
    }

    #[test]
    fn boundary_predicates_differ_only_in_the_mqtt_colon() {
        for pattern in ["webhook:git/", "alerts."] {
            assert!(ends_at_matcher_boundary(pattern));
            assert!(ends_at_tuning_boundary(pattern));
        }
        // The mqtt client colon closes a tuning prefix but is no matcher
        // boundary.
        assert!(!ends_at_matcher_boundary("mqtt:home:"));
        assert!(ends_at_tuning_boundary("mqtt:home:"));
        // A bare byte prefix ends at no boundary either way.
        assert!(!ends_at_matcher_boundary("webhook:git"));
        assert!(!ends_at_tuning_boundary("webhook:git"));
    }

    #[test]
    fn the_reserved_sets_read_as_a_refusal_names_them() {
        // The rendered text is the point of these: a refusal that names the
        // set is only actionable if it names it the way an author writes it.
        assert_eq!(matcher_boundary_list(), "`/` or `.`");
        assert_eq!(tuning_boundary_list(), "`/`, `.` or `:`");
        assert_eq!(
            reserved_segment_list(),
            "`tools`, `tool-results`, `tool-requests` or `app-tool-results`"
        );
    }

    #[test]
    fn a_well_formed_name_is_non_empty_and_unreserved_throughout() {
        assert!(is_unreserved_name("alerts.high_1~x-2"));
        // The empty name is the clause a caller cannot get from
        // `is_unreserved_char`: `all` over no characters is true.
        assert!(!is_unreserved_name(""));
        assert!(!is_unreserved_name("a/b"));
        assert!(!is_unreserved_name("a b"));
        assert!(!is_unreserved_name("mqtt:home"));
    }

    /// `ephemeral_channel_uuid_from_name` produces a fixed, documented value for a
    /// known name so we can detect any accidental change to the derivation logic.
    ///
    /// **Do NOT change this test if the UUID changes.** A change means the
    /// derivation logic changed; fix the derivation logic, not this test.
    #[test]
    fn ephemeral_channel_uuid_from_name_stable_known_value() {
        let u = ephemeral_channel_uuid_from_name("phonebuddy");
        assert_eq!(
            u.to_string(),
            "bcb7d898-d580-51b8-9eec-c7d93d26911d",
            "ephemeral_channel_uuid_from_name(\"phonebuddy\") must be stable"
        );
        assert_eq!(u.get_version(), Some(uuid::Version::Sha1));
    }
    #[test]
    fn device_location_address_is_well_formed_and_in_the_family() {
        let address = device_location_address("alice");
        assert_eq!(address, "brenn:device-location.alice");
        let bare = address.strip_prefix(BRENN_ADDRESS_PREFIX).unwrap();
        assert!(is_unreserved_name(bare));
        assert!(in_the_device_location_family(bare));
        assert_eq!(device_location_user(&address), Some("alice"));
        assert_eq!(device_location_user(bare), Some("alice"));
    }

    #[test]
    fn the_family_needs_a_non_empty_remainder_after_its_boundary() {
        assert!(!in_the_device_location_family("device-location"));
        assert!(!in_the_device_location_family("device-location."));
        assert!(!in_the_device_location_family("device-locationx"));
        assert!(!in_the_device_location_family(
            "tools/device-location.alice"
        ));
        assert_eq!(device_location_user("brenn:device-location."), None);
        assert_eq!(
            device_location_user("ephemeral:device-location.alice"),
            None
        );
    }

    #[test]
    fn a_family_prefix_starts_at_the_boundary() {
        assert!(is_device_location_prefix("device-location."));
        assert!(is_device_location_prefix("device-location.alice."));
        assert!(!is_device_location_prefix("device-location"));
        assert!(!is_device_location_prefix("device-"));
    }

    #[test]
    fn a_username_is_one_to_sixty_four_of_the_registration_charset() {
        assert!(is_username("alice"));
        assert!(is_username("alice_b-2"));
        assert!(is_username(&"a".repeat(MAX_USERNAME_LEN)));
        assert!(!is_username(""));
        assert!(!is_username(&"a".repeat(MAX_USERNAME_LEN + 1)));
        assert!(!is_username("alice.b"));
        assert!(!is_username("not a user!"));
        assert!(!is_username("al~ice"));
    }

    /// Pinned: every mint of one user's channel, in any process, must land on
    /// the row an earlier one wrote.
    ///
    /// **Do NOT change this test if the UUID changes.** Fix the derivation.
    #[test]
    fn device_location_channel_uuid_is_pinned_and_distinct() {
        let address = "brenn:device-location.alice";
        let u = device_location_channel_uuid(address);
        assert_eq!(u, device_location_channel_uuid(address));
        assert_eq!(u.to_string(), "531c34fe-c46b-5ab7-b8ea-4b9c177b33d4");
        assert_ne!(u, device_location_channel_uuid("brenn:device-location.bob"));
        assert_ne!(u, tool_channel_uuid_from_address(address));
        assert_ne!(u, chat_channel_uuid_from_address(address));
        assert_ne!(u, durable_auto_channel_uuid(address));
    }

    /// Pinned: every boot's plan must land on the row an earlier one wrote.
    ///
    /// **Do NOT change this test if the UUID changes.** Fix the derivation.
    #[test]
    fn egress_channel_uuid_is_pinned_and_distinct() {
        let u = egress_channel_uuid("brenn:egress/mqtt");
        assert_eq!(u.to_string(), "71713547-cec9-5465-89d3-13dc1800d605");
        let address = mqtt_egress_address("home");
        let client = egress_channel_uuid(&address);
        assert_eq!(client.to_string(), "9677ad96-cd13-57dd-b4af-2b569a324169");
        assert_ne!(client, u);
        assert_ne!(client, egress_channel_uuid(&mqtt_egress_address("away")));
        assert_ne!(client, device_location_channel_uuid(&address));
        assert_ne!(client, tool_channel_uuid_from_address(&address));
        assert_ne!(client, chat_channel_uuid_from_address(&address));
        assert_ne!(client, durable_auto_channel_uuid(&address));
    }

    #[test]
    fn mqtt_connection_address_is_well_formed_and_in_the_family() {
        let address = mqtt_connection_address("home.v2");
        assert_eq!(address, "brenn:mqtt-connection.home.v2");
        let bare = address.strip_prefix(BRENN_ADDRESS_PREFIX).unwrap();
        assert!(is_unreserved_name(bare));
        assert!(in_the_mqtt_connection_family(bare));
        assert_eq!(mqtt_connection_client(bare), Some("home.v2"));
        assert!(!in_the_mqtt_connection_family("mqtt-connection"));
        assert!(!in_the_mqtt_connection_family("mqtt-connection."));
        assert!(!in_the_mqtt_connection_family("mqtt-connectionx"));
        assert_eq!(mqtt_connection_client("mqtt-connection."), None);
        assert_eq!(mqtt_connection_client("egress/mqtt/home"), None);
    }

    #[test]
    fn an_mqtt_connection_prefix_starts_at_the_boundary() {
        assert!(is_mqtt_connection_prefix("mqtt-connection."));
        assert!(is_mqtt_connection_prefix("mqtt-connection.home."));
        assert!(is_mqtt_connection_prefix("mqtt-connection.home"));
        assert!(!is_mqtt_connection_prefix("mqtt-connection"));
        assert!(!is_mqtt_connection_prefix("mqtt-"));
    }

    /// Pinned: every boot's plan must land on the row an earlier one wrote.
    ///
    /// **Do NOT change this test if the UUID changes.** Fix the derivation.
    #[test]
    fn mqtt_connection_channel_uuid_is_pinned_and_distinct() {
        let address = mqtt_connection_address("home");
        let u = mqtt_connection_channel_uuid(&address);
        assert_eq!(u, mqtt_connection_channel_uuid(&address));
        assert_eq!(u.to_string(), "1108b174-2242-594b-bec2-415e2fe9f955");
        assert_ne!(
            u,
            mqtt_connection_channel_uuid(&mqtt_connection_address("away"))
        );
        assert_ne!(u, egress_channel_uuid(&address));
        assert_ne!(u, device_location_channel_uuid(&address));
        assert_ne!(u, tool_channel_uuid_from_address(&address));
        assert_ne!(u, chat_channel_uuid_from_address(&address));
        assert_ne!(u, durable_auto_channel_uuid(&address));
    }
}
