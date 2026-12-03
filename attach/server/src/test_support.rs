//! Fixtures shared by the attachment-session suites: one configurable
//! [`AttachProfile`] stub and one [`AttachSessionCtx`] builder.
//!
//! The stub is what makes those suites transport tests — nothing it answers
//! names a component, a port, or an instance, only an attribution string and a
//! channel address. One copy is what keeps a new trait member from being stubbed
//! once per plane: a suite states the authority it means to exercise and takes
//! the defaults for the rest.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;

use brenn_attach_proto::ServerFrame;
use brenn_db::Db;
use brenn_lib::access::AppPolicy;
use brenn_lib::messaging::config::{
    ChannelConfigRaw, Depth, MessagingGlobalConfig, build_channel_entries,
};
use brenn_lib::messaging::{
    AttachKind, AttachScope, MessagingDirectory, ParticipantId, SubscriberEntry,
};
use brenn_messaging::query::NoopWakeRouter;
use brenn_messaging::{Messenger, MissingChannelPosture, WakeRouter};
use brenn_obs::alerting::AlertDispatcher;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TryRecvError;
use uuid::Uuid;

use crate::profile::{
    AttachProfile, BlobGrant, DeferredTarget, PortForm, PublishPosture, PublishRate,
    SubscriptionFacts, TextOnlyPosture,
};
use crate::registry::{AttachRegistry, SessionCaps};
use crate::session::{AttachSessionCtx, Outbound};

/// The attacher every attach fixture stands up.
pub const TEST_ATTACHER: &str = "deskbar";

/// The authenticated account every attach fixture attaches under.
pub const TEST_ACCOUNT: &str = "dev";

/// The body cap every attach fixture uses unless it is aiming at the cap.
pub const TEST_BODY_BYTES: usize = 64 * 1024;

/// Outbound queue depth for a fixture context — deep enough that no test blocks
/// on the writer it does not have.
const OUTBOUND_QUEUE: usize = 64;

/// The stub route seam: every authority question a plane asks is a field, so a
/// test writes the answers it means to exercise and nothing else.
///
/// Start from [`TestProfile::new`] and override with struct-update syntax.
pub struct TestProfile {
    /// The bare principal, minted from `slug`.
    pub attacher: ParticipantId,
    /// The attacher's slug — the scope half of every publish-side key.
    pub slug: String,
    /// The channels this attacher may subscribe, at the fold boot resolved.
    pub subscribable: HashMap<String, SubscriptionFacts>,
    /// Attribution (`None` = the attacher itself) → the channels it may publish.
    pub publishable: HashMap<Option<String>, HashSet<String>>,
    /// The sub-identities this attacher declares. Anything else is undeclared and
    /// mints nothing.
    pub declared: HashSet<String>,
    /// The one channel, if any, carrying the diagnostics posture.
    pub diagnostic: Option<String>,
    pub deferred_targets: Vec<DeferredTarget>,
    pub subscribe_burst: u32,
    pub publish_rate: PublishRate,
    pub alert_granted: bool,
    /// The declared sub-identities that may page on their own name.
    pub alertable: HashSet<String>,
    pub session_caps: SessionCaps,
    /// Concurrent subscriptions one attachment of this attacher may hold.
    pub max_active_subscriptions: usize,
    /// What a batch entry naming an unpublishable channel means. `Invariant` is
    /// the surface answer every fixture starts from; a suite exercising the
    /// runtime-provisioned route sets `Race`.
    pub missing_channel_posture: MissingChannelPosture,
    /// What a non-text body for a text-only channel means. `Outcome` is the
    /// default; a suite exercising a route that tells its attachers every
    /// declaration sets `Violation`.
    pub text_only_posture: TextOnlyPosture,
    /// The directory entry this stub mints on a successful subscribe, if any.
    /// `None` is the boot-declared answer a surface gives; a suite exercising
    /// the runtime-entry hook states the entry it means to see minted, whose
    /// depths the plane then clamps against the channel.
    pub runtime_entry: Option<SubscriberEntry>,
    /// The blob door this stub grants; `None` unless a suite states one.
    pub blob_grant: Option<BlobGrant>,
    /// Attribution (`None` = the attacher itself) → the channels it may name
    /// attachments on. `None` is the remote's answer, attach anywhere; a suite
    /// exercising the attach rule states the sets.
    pub attachable: Option<HashMap<Option<String>, HashSet<String>>>,
    /// The route the attacher came through: a surface unless a suite says
    /// otherwise.
    pub kind: AttachKind,
    /// `(attribution, channel)` → the forms of the ports a publish there can
    /// come from. Absent: no port's publish.
    pub port_forms: HashMap<(Option<String>, String), Vec<PortForm>>,
}

impl Default for TestProfile {
    fn default() -> Self {
        Self::new()
    }
}

impl TestProfile {
    /// An attacher that declares no sub-identity, subscribes and publishes
    /// nothing, holds no alert grant, and is uncapped — every authority answer is
    /// the deny-by-default one, and a suite grants exactly what it exercises.
    pub fn new() -> Self {
        Self {
            attacher: ParticipantId::for_surface(TEST_ATTACHER),
            slug: TEST_ATTACHER.to_string(),
            subscribable: HashMap::new(),
            publishable: HashMap::new(),
            declared: HashSet::new(),
            diagnostic: None,
            deferred_targets: Vec::new(),
            subscribe_burst: 4,
            publish_rate: PublishRate {
                burst: 4,
                per_sec: 1,
            },
            alert_granted: false,
            alertable: HashSet::new(),
            session_caps: SessionCaps::UNCAPPED,
            max_active_subscriptions: usize::MAX,
            missing_channel_posture: MissingChannelPosture::Invariant,
            text_only_posture: TextOnlyPosture::Outcome,
            runtime_entry: None,
            blob_grant: None,
            attachable: None,
            kind: AttachKind::Surface,
            port_forms: HashMap::new(),
        }
    }
}

impl AttachProfile for TestProfile {
    fn attacher(&self) -> &ParticipantId {
        &self.attacher
    }

    fn subscribable(&self, channel: &str) -> Option<SubscriptionFacts> {
        self.subscribable.get(channel).copied()
    }

    fn publishable(&self, attribution: Option<&str>, channel: &str) -> bool {
        self.publishable
            .get(&attribution.map(str::to_string))
            .is_some_and(|channels| channels.contains(channel))
    }

    fn admit_attribution(&self, attribution: Option<&str>) -> Option<ParticipantId> {
        match attribution {
            None => Some(self.attacher.clone()),
            Some(name) if self.declared.contains(name) => {
                Some(ParticipantId::for_surface_component(&self.slug, name))
            }
            Some(_) => None,
        }
    }

    fn publish_posture(&self, channel: &str) -> PublishPosture {
        match &self.diagnostic {
            Some(diagnostic) if diagnostic == channel => PublishPosture::Diagnostic,
            _ => PublishPosture::Invariant,
        }
    }

    fn attach_scope(&self) -> AttachScope<'_> {
        AttachScope {
            kind: self.kind,
            slug: &self.slug,
        }
    }

    fn missing_channel_posture(&self) -> MissingChannelPosture {
        self.missing_channel_posture
    }

    fn text_only_posture(&self) -> TextOnlyPosture {
        self.text_only_posture
    }

    fn deferred_view_targets(&self) -> &[DeferredTarget] {
        &self.deferred_targets
    }

    fn subscribe_burst(&self) -> u32 {
        self.subscribe_burst
    }

    fn publish_rate(&self) -> PublishRate {
        self.publish_rate
    }

    fn alert_granted(&self) -> bool {
        self.alert_granted
    }

    fn attribution_may_alert(&self, attribution: &str) -> bool {
        self.alertable.contains(attribution)
    }

    fn session_caps(&self) -> SessionCaps {
        self.session_caps
    }

    fn max_active_subscriptions(&self) -> usize {
        self.max_active_subscriptions
    }

    fn runtime_entry(&self, _channel: &str) -> Option<SubscriberEntry> {
        self.runtime_entry.clone()
    }

    fn blob_grant(&self) -> Option<BlobGrant> {
        self.blob_grant
    }

    fn attribution_may_attach(&self, attribution: Option<&str>, channel: &str) -> bool {
        match &self.attachable {
            None => true,
            Some(sets) => sets
                .get(&attribution.map(str::to_string))
                .is_some_and(|channels| channels.contains(channel)),
        }
    }

    fn port_forms(&self, attribution: Option<&str>, channel: &str) -> Option<&[PortForm]> {
        self.port_forms
            .get(&(attribution.map(str::to_string), channel.to_string()))
            .map(Vec::as_slice)
    }
}

/// A `Messenger` over one durable in-memory channel, and the uuid rows are
/// seeded against.
///
/// The transport suites need a real store to read positions and retained windows
/// out of; the channel's own sizing is never their subject, so it is as wide as
/// it can be and every clamp under test comes from the profile instead.
pub async fn one_channel_messenger(db: &Db, bare: &str) -> (Arc<Messenger>, Uuid) {
    one_channel_messenger_at_standing(db, bare, Depth::Unbounded).await
}

/// [`one_channel_messenger`] with the channel's standing retention stated.
///
/// The standing depth is the ceiling on every depth any subscriber may hold on
/// the channel, so a suite whose subject is that clamp names a bounded one here
/// and leaves the rest of the fixture alone.
pub async fn one_channel_messenger_at_standing(
    db: &Db,
    bare: &str,
    standing: Depth,
) -> (Arc<Messenger>, Uuid) {
    one_channel_messenger_declared(db, bare, standing, false).await
}

/// [`one_channel_messenger_at_standing`] with the channel's `non_text`
/// declaration stated.
pub async fn one_channel_messenger_declared(
    db: &Db,
    bare: &str,
    standing: Depth,
    non_text: bool,
) -> (Arc<Messenger>, Uuid) {
    let raw = ChannelConfigRaw {
        send_rate: None,
        uuid: Some(Uuid::new_v4().to_string()),
        address: Some(bare.to_string()),
        address_prefix: None,
        description: None,
        push_depth: Some(standing),
        retain_depth: Some(standing),
        standing_retain_depth: Some(standing),
        noise: None,
        sink: None,
        wake_min: None,
        non_text,
        untyped_content_type: None,
    };
    let entry = build_channel_entries(&[raw], &MessagingGlobalConfig::default())
        .pop()
        .expect("one channel entry");
    let channel_uuid = entry.uuid;
    {
        let conn = db.lock().await;
        brenn_messaging_store::db::upsert_channels(&conn, std::slice::from_ref(&entry));
    }
    let messenger = Messenger::new(
        db.clone(),
        Arc::new(MessagingDirectory::with_entries(vec![entry])),
        Arc::from("test-origin"),
        Arc::new(indexmap::IndexMap::new()),
        Arc::new(NoopWakeRouter) as Arc<dyn WakeRouter>,
        MessagingGlobalConfig::default(),
    );
    (messenger, channel_uuid)
}

/// A message on `channel` from `origin` carrying `bytes` as `photo`, and the
/// blob's id. The publisher keeps no hold, so the message is all that keeps
/// the blob.
pub async fn hosted_blob(
    messenger: &Messenger,
    origin: &str,
    channel: &str,
    bytes: &[u8],
) -> (Uuid, brenn_envelope::BlobId) {
    let hold = brenn_messaging::testutils::seal_blob(messenger, bytes);
    let id = hold.id().clone();
    let message_id = brenn_messaging::testutils::publish_attached(
        messenger,
        origin,
        channel,
        "hosted",
        &[("photo", &hold)],
        None,
    )
    .await;
    (message_id, id)
}

/// [`one_channel_messenger`]'s ephemeral twin: one declared `ephemeral:`
/// channel, its retention a ring store rather than the database.
///
/// The retained window is `retain_depth`, so a suite that means to exercise the
/// clamp sizes it here; the durable twin's retention is the database's and is
/// bounded by the subscription's own depths instead.
pub fn one_ephemeral_channel_messenger(
    db: &Db,
    bare: &str,
    retain_depth: u64,
) -> (Arc<Messenger>, Uuid) {
    let entry = brenn_messaging::testutils::ephemeral_channel_entry(bare, retain_depth);
    let channel_uuid = entry.uuid;
    let stores = Arc::new(brenn_messaging_store::store::RingStores::build(
        std::slice::from_ref(&entry),
    ));
    let messenger = Messenger::new(
        db.clone(),
        Arc::new(MessagingDirectory::with_entries(vec![entry])),
        Arc::from("test-origin"),
        Arc::new(indexmap::IndexMap::new()),
        Arc::new(NoopWakeRouter) as Arc<dyn WakeRouter>,
        MessagingGlobalConfig::default(),
    )
    .with_ring_stores(stores);
    (messenger, channel_uuid)
}

/// Builds one attachment's context over a stub profile.
///
/// Defaults are the shape every suite shares — a directory-less messenger, an
/// empty policy, a no-op alert dispatcher, an empty registry, the nil session id
/// — so a suite names only the pieces its subject reads.
pub struct AttachCtxBuilder {
    profile: Arc<dyn AttachProfile>,
    messenger: Option<Arc<Messenger>>,
    policy: AppPolicy,
    alert_dispatcher: Option<AlertDispatcher>,
    max_body_bytes: usize,
    session_id: Uuid,
    version: u32,
}

impl AttachCtxBuilder {
    pub fn new(profile: TestProfile) -> Self {
        Self {
            profile: Arc::new(profile),
            messenger: None,
            policy: AppPolicy::default(),
            alert_dispatcher: None,
            max_body_bytes: TEST_BODY_BYTES,
            session_id: Uuid::nil(),
            version: 4,
        }
    }

    /// The version the built context has negotiated; 4 unless stated.
    pub fn version(mut self, version: u32) -> Self {
        self.version = version;
        self
    }

    /// A real `Messenger`, for the planes that read the store or publish.
    pub fn messenger(mut self, messenger: Arc<Messenger>) -> Self {
        self.messenger = Some(messenger);
        self
    }

    /// The attacher's resolved policy — the delivery floor and the publish ACLs.
    pub fn policy(mut self, policy: AppPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// A dispatcher whose alerts the test reads back.
    pub fn alert_dispatcher(mut self, dispatcher: AlertDispatcher) -> Self {
        self.alert_dispatcher = Some(dispatcher);
        self
    }

    pub fn max_body_bytes(mut self, max: usize) -> Self {
        self.max_body_bytes = max;
        self
    }

    pub fn session_id(mut self, session_id: Uuid) -> Self {
        self.session_id = session_id;
        self
    }

    /// The context and the receiver its outbound frames land in. The blob
    /// door is opened for the stated version, as the opening sequence opens it.
    pub fn build(self) -> (AttachSessionCtx, FrameRx) {
        let (tx, rx) = mpsc::channel::<Outbound>(OUTBOUND_QUEUE);
        let ctx = AttachSessionCtx {
            profile: self.profile,
            messenger: self.messenger.unwrap_or_else(|| {
                brenn_messaging::testutils::empty_directory_messenger("test-origin")
            }),
            policy: Arc::new(self.policy),
            alert_dispatcher: self
                .alert_dispatcher
                .unwrap_or_else(|| AlertDispatcher::noop().0),
            registry: AttachRegistry::default(),
            max_body_bytes: self.max_body_bytes,
            session_id: self.session_id,
            account: TEST_ACCOUNT.to_string(),
            ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
            tx,
            // A built context stands for an attached session, which has agreed
            // a version.
            negotiated_version: Arc::new(std::sync::OnceLock::from(self.version)),
            blob_door: std::sync::OnceLock::new(),
        };
        ctx.open_blob_door(self.version);
        (ctx, FrameRx(rx))
    }
}

/// The writer queue's receiving end, as a suite with no writer reads it: each
/// item's frame, its read guard dropped as the writer would drop it.
pub struct FrameRx(pub mpsc::Receiver<Outbound>);

impl FrameRx {
    pub fn try_recv(&mut self) -> Result<ServerFrame, TryRecvError> {
        self.0.try_recv().map(Outbound::into_frame)
    }
}
