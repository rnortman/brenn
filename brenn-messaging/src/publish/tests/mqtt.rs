//! The MQTT admission and an app's publish to an MQTT destination through
//! `Messenger::publish_request`: each refusal in its order, spending nothing;
//! a committed publish's row on its client's egress channel; the blob carrier
//! for an inline payload over the body cap; the live feed of an egress
//! channel; and the general entries' refusal of an `mqtt:` address.

use super::super::*;
use super::{CountingRouter, test_app_config};
use crate::config::{
    Depth, MessagingGlobalConfig, NoiseLevel, ResolvedMessagingConfig, SystemChannelTuning,
};
use crate::db::{init_db_memory, load_channel_retained_tail, read_send_budget, upsert_channels};
use crate::mqtt_outbound::{mqtt_egress_entry, mqtt_port_channel_entry};
use crate::testutils::{
    StubMqttClients, TempBlobDir, attach_egress_reader_at, attach_mqtt_egress_reader,
    covering_system_publisher, install_blob_store_at, seal_blob, surface_registrations,
    test_channel_entry,
};
use crate::{
    AttachmentName, CancelResult, ChannelEntry, EditFields, EditResult, MessageBody,
    MessageEnvelope, MessagingDirectory, MqttExpiry, MqttPortOptions, MqttPublishTransport,
    SubscriberEntry, SubscriberEntryKind, TransportMeta, WakeRouter,
};
use brenn_envelope::grants::AppCapability;
use brenn_lib::access::acl::{ChannelMatcher, MqttMatcher};
use brenn_lib::mqtt::{MqttLifetime, MqttPublishOptions};
use chrono::{Duration, Utc};
use indexmap::IndexMap;
use std::collections::HashMap;
use std::num::NonZeroU32;
use std::sync::Arc;

const SOURCE: &str = "test-source";
pub(super) const APP: &str = "pa-bob";
const SYSTEM: &str = "egress-prober";
const CONVERSATION: i64 = 1;
pub(super) const CLIENT: &str = "home";
/// A second declared client with its own egress channel.
pub(super) const OTHER: &str = "away";
/// A client the client table knows and the directory holds no channel for.
const UNCHANNELLED: &str = "loft";
pub(super) const CLIENT_CAP: u32 = 128 * 1024;
pub(super) const ADDR: &str = "mqtt:home:lights/kitchen/set";
const OTHER_ADDR: &str = "mqtt:away:lights/kitchen/set";
/// A page subscribed to `home`'s egress channel, fed live.
const PAGE: &str = "egress-watcher";
const EGRESS_HOME: &str = "brenn:egress/mqtt/home";
/// A plain `brenn:` channel in the directory, named as a `status_to`.
pub(super) const STATUS: &str = "brenn:light-status";
pub(super) const ORIGIN: PublishOrigin = PublishOrigin::Conversation { id: CONVERSATION };

/// What a test publishes to an MQTT destination, as `MqttSend` states it.
#[derive(Debug)]
pub(super) enum MqttPayload {
    /// The bytes themselves: a body, or [`PublishPayload::Oversize`] over the
    /// body cap.
    Inline(Vec<u8>),
    /// Held attachments beside an empty body.
    Attached(HeldAttachments),
}

/// A committed publish's answer.
#[derive(Debug)]
pub(super) struct MqttCommitted {
    pub(super) message_id: uuid::Uuid,
    remaining_budget: Option<u32>,
}

pub(super) struct Fixture {
    pub(super) m: Arc<Messenger>,
    router: Arc<CountingRouter>,
    _blobs: Option<TempBlobDir>,
    /// `home`'s egress channel.
    pub(super) outbound: Arc<ChannelEntry>,
    /// `away`'s egress channel.
    other: Arc<ChannelEntry>,
    ingress: ChannelEntry,
    /// The channel at [`STATUS`].
    pub(super) status: ChannelEntry,
    /// [`COMPONENT`]'s `state` port channel on `home`.
    port: Arc<ChannelEntry>,
}

/// What the fixture's app holds: the MQTT grant, a topic ACL admitting
/// `lights/+/set` on `home`, `away` and `loft` and nothing else, and a
/// `brenn:` publish ACL covering every name.
fn publisher() -> brenn_lib::config::AppConfig {
    let mut cfg = test_app_config(
        APP,
        Some(ResolvedMessagingConfig {
            send_budget: 100,
            subscriptions: vec![],
        }),
        vec!["bob".to_string()],
    );
    let policy = cfg.policy_mut();
    policy.grants.insert(AppCapability::MqttPublish);
    for client in [CLIENT, OTHER, UNCHANNELLED] {
        policy.acls.mqtt_publish.push(MqttMatcher {
            client: client.to_string(),
            topic_filter: "lights/+/set".to_string(),
        });
    }
    policy.grants.insert(AppCapability::MessagingPublish);
    policy
        .acls
        .brenn_publish
        .push(ChannelMatcher::Prefix(String::new()));
    cfg
}

/// `home`'s and `away`'s egress channels, an ingress channel at the exact
/// address the tests publish to, the clients `home`, `away` and `loft`
/// registered at [`CLIENT_CAP`] (`loft` with no egress channel), a blob store,
/// a system publisher whose ACL covers every `brenn:` name, and a page fed
/// live from `home`'s egress channel.
pub(super) async fn fixture_with(install_clients: bool, install_blobs: bool) -> Fixture {
    let db = init_db_memory();
    let egress = |client: &str| {
        mqtt_egress_entry(
            client,
            &SystemChannelTuning::default(),
            &MessagingGlobalConfig::default(),
        )
    };
    let mut outbound = egress(CLIENT);
    outbound.subscribers.push(SubscriberEntry {
        kind: SubscriberEntryKind::Surface(PAGE.to_string()),
        push_depth: Depth::Unbounded,
        retain_depth: Depth::Unbounded,
        noise: NoiseLevel::Silent,
        wake_min: None,
    });
    let other = egress(OTHER);
    let mut ingress = test_channel_entry("unused", vec![]);
    ingress.address = ADDR.to_string();
    ingress.transport_type = crate::ChannelScheme::Mqtt;
    ingress.resolved_channel.non_text = true;
    let status = test_channel_entry("light-status", vec![]);
    let port = mqtt_port_channel_entry(
        CLIENT,
        &crate::PortOwner::Consumer(COMPONENT.to_string()),
        "state",
        &SystemChannelTuning::default(),
        &MessagingGlobalConfig::default(),
    );
    {
        let conn = db.lock().await;
        conn.execute(
            "INSERT INTO users (id, username, password_hash, created_at) \
             VALUES (1, 'bob', 'h', '2024-01-01')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO conversations (id, user_id, status, app_slug, created_at, updated_at) \
             VALUES (1, 1, 'active', 'pa-bob', '2024-01-01', '2024-01-01')",
            [],
        )
        .unwrap();
        upsert_channels(
            &conn,
            &[
                outbound.clone(),
                other.clone(),
                ingress.clone(),
                status.clone(),
                port.clone(),
            ],
        );
    }
    let directory = Arc::new(MessagingDirectory::with_entries(vec![
        outbound.clone(),
        other.clone(),
        ingress.clone(),
        status.clone(),
        port.clone(),
    ]));
    let mut apps: IndexMap<String, brenn_lib::config::AppConfig> = IndexMap::new();
    apps.insert(APP.to_string(), publisher());
    let mut registrations = covering_system_publisher(SYSTEM);
    registrations.extend(surface_registrations(
        [(
            PAGE.to_string(),
            brenn_lib::messaging::test_support::brenn_delivery_policy(ChannelMatcher::Prefix(
                String::new(),
            )),
        )]
        .into(),
    ));
    let router = Arc::new(CountingRouter::default());
    let m = Messenger::new(
        db,
        directory,
        Arc::from(SOURCE),
        Arc::new(apps),
        Arc::clone(&router) as Arc<dyn WakeRouter>,
        MessagingGlobalConfig::default(),
    )
    .with_subscriber_registrations(registrations);
    let (m, blobs) = if install_blobs {
        let blobs = TempBlobDir::new();
        (install_blob_store_at(m, blobs.path()).await, Some(blobs))
    } else {
        (m, None)
    };
    if install_clients {
        m.install_mqtt_clients(Arc::new(StubMqttClients(HashMap::from([
            (CLIENT.to_string(), CLIENT_CAP),
            (OTHER.to_string(), CLIENT_CAP),
            (UNCHANNELLED.to_string(), CLIENT_CAP),
        ]))));
    }
    for client in [CLIENT, OTHER] {
        attach_mqtt_egress_reader(&m, client).await;
    }
    attach_egress_reader_at(&m, &port.address).await;
    let resolve = |client: &str| {
        m.directory
            .resolve(&crate::mqtt_egress_address(client))
            .expect("the fixture's directory holds the client's egress channel")
    };
    let (outbound, other) = (resolve(CLIENT), resolve(OTHER));
    let port = m
        .directory
        .resolve(&port.address)
        .expect("the fixture's directory holds the port channel");
    Fixture {
        m,
        router,
        _blobs: blobs,
        outbound,
        other,
        ingress,
        status,
        port,
    }
}

pub(super) async fn fixture() -> Fixture {
    fixture_with(true, true).await
}

pub(super) fn seconds(n: u32) -> MqttLifetime {
    MqttLifetime::Seconds(NonZeroU32::new(n).unwrap())
}

pub(super) fn options() -> MqttPublishOptions {
    MqttPublishOptions {
        qos: 1,
        retain: false,
        lifetime: seconds(60),
        content_type: None,
        status_to: None,
        reply_to: None,
    }
}

pub(super) fn sender() -> String {
    ParticipantId::for_app(APP, SOURCE).as_str().to_owned()
}

impl Fixture {
    pub(super) async fn rows(&self, channel: &ChannelEntry) -> Vec<MessageEnvelope> {
        let conn = self.m.db.lock().await;
        load_channel_retained_tail(&conn, channel.uuid, Depth::Unbounded)
            .into_iter()
            .map(|(_, envelope)| envelope)
            .collect()
    }

    async fn budget(&self) -> Option<u32> {
        read_send_budget(&*self.m.db.lock().await, CONVERSATION)
    }

    fn rate_drawn_on(&self, channel: &ChannelEntry) -> bool {
        self.m
            .send_rate_buckets
            .lock()
            .unwrap()
            .contains_key(&(sender(), channel.uuid))
    }

    fn rate_drawn(&self) -> bool {
        self.rate_drawn_on(&self.outbound)
    }

    /// The blob store's sealed and unsealed counts.
    fn blobs(&self) -> (usize, usize) {
        let usage = self.m.blob_store().expect("a blob store").usage();
        (usage.sealed, usage.unsealed)
    }

    /// A refusal stored nothing on any channel, drew no rate token, spent no
    /// budget and wrote no blob.
    pub(super) async fn assert_spent_nothing(&self) {
        assert!(self.rows(&self.outbound).await.is_empty(), "nothing stored");
        assert!(self.rows(&self.other).await.is_empty(), "nothing stored");
        assert!(!self.rate_drawn_on(&self.other), "no rate token drawn");
        if self.m.blob_store().is_some() {
            assert_eq!(self.blobs(), (0, 0), "no blob written");
        }
        assert!(
            self.rows(&self.ingress).await.is_empty(),
            "nothing on ingress"
        );
        assert!(
            self.rows(&self.status).await.is_empty(),
            "nothing on the status channel"
        );
        assert!(!self.rate_drawn(), "no rate token drawn");
        assert_eq!(self.budget().await, None, "no budget row touched");
    }

    async fn send(
        &self,
        addr: &str,
        payload: MqttPayload,
        options: &MqttPublishOptions,
    ) -> Result<MqttCommitted, PublishResult> {
        self.publish(addr, payload, options, None).await
    }

    /// The app entry with an MQTT destination at `addr`, as `MqttSend` builds
    /// it: an inline payload through [`Messenger::payload_of_bytes`], held
    /// attachments beside an empty body.
    pub(super) async fn publish(
        &self,
        addr: &str,
        payload: MqttPayload,
        options: &MqttPublishOptions,
        deliver_after: Option<chrono::DateTime<Utc>>,
    ) -> Result<MqttCommitted, PublishResult> {
        let (payload, attachments) = match payload {
            MqttPayload::Inline(bytes) => (
                self.m
                    .payload_of_bytes(bytes, options.content_type.as_deref()),
                HeldAttachments::none(),
            ),
            MqttPayload::Attached(held) => (PublishPayload::Body(MessageBody::text("")), held),
        };
        let request = PublishRequest {
            deliver_after,
            attachments,
            ..PublishRequest::new(
                PublishTo::Mqtt {
                    address: addr,
                    options,
                },
                payload,
            )
        };
        match self.m.publish_request(ORIGIN, APP, request).await {
            PublishResult::Ok {
                message_id,
                remaining_budget,
                ..
            } => Ok(MqttCommitted {
                message_id,
                remaining_budget,
            }),
            refused => Err(refused),
        }
    }

    /// An inline publish to [`ADDR`] stating `deliver_after`.
    pub(super) async fn send_at(
        &self,
        bytes: &[u8],
        options: &MqttPublishOptions,
        deliver_after: chrono::DateTime<Utc>,
    ) -> Result<MqttCommitted, PublishResult> {
        self.publish(
            ADDR,
            MqttPayload::Inline(bytes.to_vec()),
            options,
            Some(deliver_after),
        )
        .await
    }

    async fn send_inline(&self, bytes: &[u8]) -> Result<MqttCommitted, PublishResult> {
        self.send(ADDR, MqttPayload::Inline(bytes.to_vec()), &options())
            .await
    }
}

pub(super) fn held(f: &Fixture, entries: &[(&str, &[u8])]) -> HeldAttachments {
    HeldAttachments::new(
        entries
            .iter()
            .map(|(name, bytes)| (AttachmentName::new(*name).unwrap(), seal_blob(&f.m, bytes))),
    )
    .unwrap()
}

fn expect_refused(result: Result<MqttCommitted, PublishResult>) -> PublishResult {
    match result {
        Ok(committed) => panic!("expected a refusal, got {committed:?}"),
        Err(refusal) => refusal,
    }
}

pub(super) fn mqtt_transport(envelope: &MessageEnvelope) -> &MqttPublishTransport {
    match envelope.transport.as_ref() {
        Some(TransportMeta::MqttPublish(t)) => t,
        other => panic!("expected MqttPublish metadata, got {other:?}"),
    }
}

// ── Refusals, in the admission's order ──────────────────────────────────

#[tokio::test]
async fn a_wildcard_or_malformed_address_is_malformed() {
    let f = fixture().await;
    for addr in [
        "mqtt:home:lights/+/set",
        "mqtt:home:lights/#",
        "mqtt:home",
        "mqtt:bad slug:x",
    ] {
        let refusal = expect_refused(
            f.send(addr, MqttPayload::Inline(b"on".to_vec()), &options())
                .await,
        );
        assert!(
            matches!(&refusal, PublishResult::MalformedAddress(a) if a == addr),
            "{addr}: {refusal:?}"
        );
    }
    f.assert_spent_nothing().await;
}

#[tokio::test]
async fn a_non_mqtt_address_on_the_mqtt_entry_is_malformed() {
    let f = fixture().await;
    for addr in ["brenn:records", "brenn:egress/mqtt/home", "ephemeral:ticks"] {
        let refusal = expect_refused(
            f.send(addr, MqttPayload::Inline(b"on".to_vec()), &options())
                .await,
        );
        assert!(
            matches!(refusal, PublishResult::MalformedAddress(_)),
            "{addr}: {refusal:?}"
        );
    }
    f.assert_spent_nothing().await;
}

#[tokio::test]
async fn a_publisher_without_the_grant_is_missing_sender() {
    let f = fixture().await;
    let apps = {
        let mut apps = (*f.m.apps.load()).clone();
        // Every grant but `MqttPublish`; the topic ACL stays.
        let policy = apps.get_mut(APP).unwrap().policy_mut();
        policy.grants = brenn_lib::access::GrantSet::default();
        policy.grants.insert(AppCapability::MessagingPublish);
        Arc::new(apps)
    };
    f.m.apps.store(apps);
    let refusal = expect_refused(f.send_inline(b"on").await);
    assert!(
        matches!(refusal, PublishResult::MissingSender),
        "{refusal:?}"
    );
    f.assert_spent_nothing().await;
}

/// The ACL is `allows_mqtt_publish`'s: the same client, one topic inside the
/// filter and one outside it.
#[tokio::test]
async fn the_topic_acl_decides() {
    let f = fixture().await;
    let refusal = expect_refused(
        f.send(
            "mqtt:home:lights/kitchen/get",
            MqttPayload::Inline(b"on".to_vec()),
            &options(),
        )
        .await,
    );
    assert!(
        matches!(&refusal, PublishResult::AclDenied(a) if a == "mqtt:home:lights/kitchen/get"),
        "{refusal:?}"
    );
    f.assert_spent_nothing().await;
    assert!(f.send_inline(b"on").await.is_ok());
}

#[tokio::test]
async fn an_unregistered_client_is_unknown() {
    let f = fixture().await;
    let apps = {
        let mut apps = (*f.m.apps.load()).clone();
        apps.get_mut(APP)
            .unwrap()
            .policy_mut()
            .acls
            .mqtt_publish
            .push(MqttMatcher {
                client: "attic".to_string(),
                topic_filter: "#".to_string(),
            });
        Arc::new(apps)
    };
    f.m.apps.store(apps);
    let refusal = expect_refused(
        f.send(
            "mqtt:attic:fan/set",
            MqttPayload::Inline(b"on".to_vec()),
            &options(),
        )
        .await,
    );
    assert!(
        matches!(&refusal, PublishResult::UnknownChannel(a) if a == "mqtt:attic:fan/set"),
        "{refusal:?}"
    );
    f.assert_spent_nothing().await;
}

/// A client the table knows whose egress channel is not in the directory, as
/// while a reload adds or removes it, is unknown too, and nothing panics.
#[tokio::test]
async fn a_known_client_with_no_egress_channel_is_unknown() {
    let f = fixture().await;
    let addr = "mqtt:loft:lights/kitchen/set";
    let refusal = expect_refused(
        f.send(addr, MqttPayload::Inline(b"on".to_vec()), &options())
            .await,
    );
    assert!(
        matches!(&refusal, PublishResult::UnknownChannel(a) if a == addr),
        "{refusal:?}"
    );
    f.assert_spent_nothing().await;
}

#[tokio::test]
async fn a_messenger_with_no_client_table_knows_no_client() {
    let f = fixture_with(false, true).await;
    let refusal = expect_refused(f.send_inline(b"on").await);
    assert!(
        matches!(refusal, PublishResult::UnknownChannel(_)),
        "{refusal:?}"
    );
    f.assert_spent_nothing().await;
}

/// An `mqtt:` address given as a channel destination is malformed, as at
/// every general entry.
#[tokio::test]
async fn an_mqtt_address_as_a_channel_destination_is_malformed() {
    let f = fixture().await;
    let result =
        f.m.publish_request(
            ORIGIN,
            APP,
            PublishRequest::channel(ADDR, MessageBody::text("on"), Urgency::Normal),
        )
        .await;
    assert!(
        matches!(&result, PublishResult::MalformedAddress(a) if a == ADDR),
        "{result:?}"
    );
    f.assert_spent_nothing().await;
}

// ── reply_to ─────────────────────────────────────────────────────────────

/// [`options`], stating `reply_to`.
pub(super) fn replying(reply_to: &str) -> MqttPublishOptions {
    MqttPublishOptions {
        reply_to: Some(reply_to.to_string()),
        ..options()
    }
}

/// `addr` with `reply_to` is refused on its reply address for `why`, spending
/// nothing. Only an ACL refusal is a denial, counted as `acl_denied`.
async fn assert_reply_refused(f: &Fixture, reply_to: &str, why: ReplyToRefusal) {
    let denial = matches!(why, ReplyToRefusal::AclDenied)
        .then_some(brenn_obs::security::DenialKind::AclDenied);
    let counted_before = f.m.publish_denied_count(&sender(), "acl_denied");
    let refusal = expect_refused(
        f.send(
            ADDR,
            MqttPayload::Inline(b"on".to_vec()),
            &replying(reply_to),
        )
        .await,
    );
    let expected = PublishResult::MqttRefused(MqttRefusal::ReplyTo {
        address: reply_to.to_string(),
        why,
    });
    assert_eq!(
        format!("{refusal:?}"),
        format!("{expected:?}"),
        "{reply_to}"
    );
    assert_eq!(refusal.signal_kind(), denial, "{reply_to}");
    assert_eq!(
        f.m.publish_denied_count(&sender(), "acl_denied"),
        counted_before + u64::from(denial.is_some()),
        "{reply_to}"
    );
    f.assert_spent_nothing().await;
}

/// An admitted reply address is stored as the bare topic in the transport,
/// and the stored envelope carries no bus `reply_to`.
#[tokio::test]
async fn an_admitted_reply_to_is_stored_as_the_response_topic() {
    let f = fixture().await;
    f.send(
        ADDR,
        MqttPayload::Inline(b"on".to_vec()),
        &replying("mqtt:home:lights/result/set"),
    )
    .await
    .expect("committed");
    let rows = f.rows(&f.outbound).await;
    assert_eq!(rows.len(), 1);
    let t = mqtt_transport(&rows[0]);
    assert_eq!(t.response_topic.as_deref(), Some("lights/result/set"));
    assert_eq!(t.topic, "lights/kitchen/set");
    assert_eq!(
        rows[0].reply_to, None,
        "no bus reply address on an egress row"
    );

    f.send_inline(b"off").await.expect("committed");
    let rows = f.rows(&f.outbound).await;
    assert_eq!(mqtt_transport(&rows[1]).response_topic, None);
}

/// The target topic itself is a reply topic the rule admits.
#[tokio::test]
async fn the_target_topic_is_an_admissible_reply_topic() {
    let f = fixture().await;
    f.send(ADDR, MqttPayload::Inline(b"on".to_vec()), &replying(ADDR))
        .await
        .expect("committed");
    let rows = f.rows(&f.outbound).await;
    assert_eq!(
        mqtt_transport(&rows[0]).response_topic.as_deref(),
        Some("lights/kitchen/set")
    );
}

#[tokio::test]
async fn a_malformed_or_wildcard_reply_to_is_malformed() {
    for reply_to in [
        "mqtt:home:lights/+/set",
        "mqtt:home:lights/#",
        "mqtt:home",
        "brenn:replies",
        "lights/result",
    ] {
        let f = fixture().await;
        let detail = brenn_lib::mqtt::parse_topic_name(reply_to)
            .unwrap_err()
            .to_string();
        assert_reply_refused(&f, reply_to, ReplyToRefusal::Malformed { detail }).await;
    }
}

#[tokio::test]
async fn a_reply_to_on_another_client_is_refused() {
    let f = fixture().await;
    // `away` is a registered client the ACL covers for this topic.
    assert_reply_refused(&f, OTHER_ADDR, ReplyToRefusal::OtherClient).await;
}

#[tokio::test]
async fn a_reply_topic_outside_the_publish_acl_is_refused() {
    let f = fixture().await;
    assert_reply_refused(
        &f,
        "mqtt:home:lights/kitchen/get",
        ReplyToRefusal::AclDenied,
    )
    .await;
}

/// A `$`-first-level reply topic is outside an ACL entry whose first level
/// is a wildcard, and inside one that spells the level.
#[tokio::test]
async fn a_dollar_reply_topic_needs_an_entry_that_spells_its_first_level() {
    let f = fixture().await;
    let with_entry = |filter: &str| {
        let mut apps = (*f.m.apps.load()).clone();
        apps.get_mut(APP)
            .unwrap()
            .policy_mut()
            .acls
            .mqtt_publish
            .push(MqttMatcher {
                client: CLIENT.to_string(),
                topic_filter: filter.to_string(),
            });
        Arc::new(apps)
    };
    f.m.apps.store(with_entry("#"));
    assert_reply_refused(&f, "mqtt:home:$share/result", ReplyToRefusal::AclDenied).await;
    f.m.apps.store(with_entry("+/result"));
    assert_reply_refused(&f, "mqtt:home:$share/result", ReplyToRefusal::AclDenied).await;
    f.m.apps.store(with_entry("$share/#"));
    f.send(
        ADDR,
        MqttPayload::Inline(b"on".to_vec()),
        &replying("mqtt:home:$share/result"),
    )
    .await
    .expect("committed under an entry that spells `$share`");
    let rows = f.rows(&f.outbound).await;
    assert_eq!(
        mqtt_transport(&rows[0]).response_topic.as_deref(),
        Some("$share/result")
    );
}

/// A publish refused on its target's grant, ACL or client answers the same
/// whether or not it states a reply address, even an unacceptable one.
#[tokio::test]
async fn a_refusal_before_the_reply_check_ignores_the_reply_address() {
    let f = fixture().await;
    let targets = [
        // Step 1: malformed target.
        "mqtt:home:lights/#",
        // Step 3: outside the ACL.
        "mqtt:home:locks/front/set",
        // Step 4: an unchannelled client.
        "mqtt:loft:lights/kitchen/set",
    ];
    for target in targets {
        let bare = expect_refused(
            f.send(target, MqttPayload::Inline(b"on".to_vec()), &options())
                .await,
        );
        for reply_to in [
            "mqtt:home:lights/kitchen/get",
            "mqtt:away:x",
            "mqtt:home:x/#",
        ] {
            let with = expect_refused(
                f.send(
                    target,
                    MqttPayload::Inline(b"on".to_vec()),
                    &replying(reply_to),
                )
                .await,
            );
            assert_eq!(
                format!("{with:?}"),
                format!("{bare:?}"),
                "{target} with {reply_to}"
            );
        }
    }
    // Step 2: the grant.
    let apps = {
        let mut apps = (*f.m.apps.load()).clone();
        let policy = apps.get_mut(APP).unwrap().policy_mut();
        policy.grants = brenn_lib::access::GrantSet::default();
        policy.grants.insert(AppCapability::MessagingPublish);
        Arc::new(apps)
    };
    f.m.apps.store(apps);
    for opts in [options(), replying("mqtt:away:x")] {
        let refusal = expect_refused(
            f.send(ADDR, MqttPayload::Inline(b"on".to_vec()), &opts)
                .await,
        );
        assert!(
            matches!(refusal, PublishResult::MissingSender),
            "{refusal:?}"
        );
    }
    f.assert_spent_nothing().await;
}

#[tokio::test]
async fn invalid_options_are_refused() {
    let f = fixture().await;
    let bad_qos = MqttPublishOptions {
        qos: 3,
        ..options()
    };
    let refusal = expect_refused(
        f.send(ADDR, MqttPayload::Inline(b"on".to_vec()), &bad_qos)
            .await,
    );
    assert!(
        matches!(
            &refusal,
            PublishResult::MqttRefused(MqttRefusal::InvalidQos { qos: 3 })
        ),
        "{refusal:?}"
    );
    let bad_type = MqttPublishOptions {
        content_type: Some("not a type".to_string()),
        ..options()
    };
    let refusal = expect_refused(
        f.send(ADDR, MqttPayload::Inline(b"on".to_vec()), &bad_type)
            .await,
    );
    assert!(
        matches!(
            refusal,
            PublishResult::MqttRefused(MqttRefusal::InvalidContentType { .. })
        ),
        "{refusal:?}"
    );
    f.assert_spent_nothing().await;
}

#[tokio::test]
async fn the_payload_is_the_body_or_one_attachment_beside_an_empty_body() {
    let f = fixture().await;
    let two = held(&f, &[("a", b"one"), ("b", b"two")]);
    let refusal = expect_refused(f.send(ADDR, MqttPayload::Attached(two), &options()).await);
    assert!(
        matches!(
            refusal,
            PublishResult::MqttRefused(MqttRefusal::PayloadShape)
        ),
        "{refusal:?}"
    );

    // A body beside an attachment.
    let one = held(&f, &[("a", b"one")]);
    let opts = options();
    let result =
        f.m.publish_request(
            ORIGIN,
            APP,
            PublishRequest {
                attachments: one,
                ..PublishRequest::new(
                    PublishTo::Mqtt {
                        address: ADDR,
                        options: &opts,
                    },
                    MessageBody::from("beside"),
                )
            },
        )
        .await;
    assert!(
        matches!(
            result,
            PublishResult::MqttRefused(MqttRefusal::PayloadShape)
        ),
        "{result:?}"
    );
    f.assert_spent_nothing().await;
}

#[tokio::test]
async fn a_payload_over_the_client_cap_is_refused_inline_and_attached() {
    let f = fixture().await;
    let over = vec![b'x'; CLIENT_CAP as usize + 1];
    let refusal = expect_refused(f.send_inline(&over).await);
    assert!(
        matches!(
            refusal,
            PublishResult::MqttRefused(MqttRefusal::PayloadOverClientCap { len, cap })
                if len == u64::from(CLIENT_CAP) + 1 && cap == CLIENT_CAP
        ),
        "{refusal:?}"
    );
    let attached = held(&f, &[("payload", &over)]);
    let refusal = expect_refused(
        f.send(ADDR, MqttPayload::Attached(attached), &options())
            .await,
    );
    assert!(
        matches!(
            refusal,
            PublishResult::MqttRefused(MqttRefusal::PayloadOverClientCap { .. })
        ),
        "{refusal:?}"
    );
    f.assert_spent_nothing().await;
}

/// An inline payload at the bus's body cap is the body; one byte over it,
/// and under the client cap, rides as one blob attachment named `payload`,
/// typed by the stated content type, beside an empty body.
#[tokio::test]
async fn an_inline_payload_over_the_body_cap_rides_as_a_blob() {
    let f = fixture().await;
    let max = f.m.max_body_bytes();
    assert!(
        max < CLIENT_CAP as usize,
        "the fixture's cap is above the body cap"
    );
    f.send_inline(&vec![b'x'; max]).await.expect("committed");
    let over: Vec<u8> = (0..=max).map(|i| (i % 251) as u8).collect();
    let typed = MqttPublishOptions {
        content_type: Some("application/cbor".to_string()),
        ..options()
    };
    f.send(ADDR, MqttPayload::Inline(over.clone()), &typed)
        .await
        .expect("committed");
    f.send(ADDR, MqttPayload::Inline(over.clone()), &options())
        .await
        .expect("committed");

    let rows = f.rows(&f.outbound).await;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].body.as_bytes().len(), max);
    assert!(rows[0].attachments.is_empty());
    for (row, content_type) in [
        (&rows[1], "application/cbor"),
        (&rows[2], "application/octet-stream"),
    ] {
        assert!(row.body.as_bytes().is_empty());
        let name = AttachmentName::new("payload").unwrap();
        let blob = row
            .attachments
            .get(&name)
            .expect("one `payload` attachment");
        assert_eq!(row.attachments.len(), 1);
        assert_eq!(blob.size, over.len() as u64);
        assert_eq!(blob.content_type, content_type);
        let held =
            f.m.hold_attachments(&row.attachments)
                .await
                .expect("a retained row's blob is held");
        let hold = held.hold(&name).unwrap();
        assert_eq!(hold.read(0, over.len()).unwrap(), over);
    }
    // The MQTT Content Type sent is the publisher's, never the blob's.
    assert_eq!(mqtt_transport(&rows[2]).content_type, None);
    assert_eq!(f.blobs(), (2, 0));
}

/// A publish the admission refuses writes no blob, whatever the refusal.
#[tokio::test]
async fn a_refused_publish_over_the_body_cap_writes_no_blob() {
    let f = fixture().await;
    let over_body = vec![b'x'; f.m.max_body_bytes() + 1];
    let over_client = vec![b'x'; CLIENT_CAP as usize + 1];
    for (addr, bytes) in [
        ("mqtt:home:door/set", &over_body),
        ("mqtt:attic:lights/kitchen/set", &over_body),
        ("mqtt:home:lights/+/set", &over_body),
        (ADDR, &over_client),
    ] {
        let refusal = expect_refused(
            f.send(addr, MqttPayload::Inline(bytes.clone()), &options())
                .await,
        );
        assert!(
            matches!(
                refusal,
                PublishResult::AclDenied(_)
                    | PublishResult::MalformedAddress(_)
                    | PublishResult::MqttRefused(MqttRefusal::PayloadOverClientCap { .. })
            ),
            "{addr}: {refusal:?}"
        );
    }
    f.assert_spent_nothing().await;
}

/// The blob is written after the send rate: a rate-limited publish over the
/// body cap writes no blob and spends no budget.
#[tokio::test]
async fn a_rate_limited_publish_over_the_body_cap_writes_no_blob() {
    let f = fixture().await;
    while f.m.draw_send_rate(&sender(), &f.outbound) {}
    let over = vec![b'x'; f.m.max_body_bytes() + 1];
    let refusal = expect_refused(f.send_inline(&over).await);
    assert!(matches!(refusal, PublishResult::RateLimited), "{refusal:?}");
    assert_eq!(f.blobs(), (0, 0), "no blob written");
    assert_eq!(f.budget().await, None, "no budget row touched");
    assert!(f.rows(&f.outbound).await.is_empty(), "nothing stored");
}

/// The blob is written after the send budget: a publish over the body cap from
/// a conversation with no budget left writes no blob.
#[tokio::test]
async fn a_budget_exhausted_publish_over_the_body_cap_writes_no_blob() {
    let f = fixture().await;
    f.m.db
        .lock()
        .await
        .execute(
            "INSERT INTO messaging_send_budget (conversation_id, remaining, last_reset_at) \
             VALUES (?1, 0, '2024-01-01')",
            [CONVERSATION],
        )
        .unwrap();
    let over = vec![b'x'; f.m.max_body_bytes() + 1];
    let refusal = expect_refused(f.send_inline(&over).await);
    assert!(
        matches!(refusal, PublishResult::BudgetExhausted),
        "{refusal:?}"
    );
    assert_eq!(f.blobs(), (0, 0), "no blob written");
    assert!(f.rows(&f.outbound).await.is_empty(), "nothing stored");
}

/// A blob the store refuses lands no message, and the send budget drawn for
/// the publish is refunded.
#[tokio::test]
async fn a_refused_blob_refunds_the_send_budget() {
    let f = fixture().await;
    // Fill the test store's 4 MiB budget with four 1 MiB blobs.
    let filler: Vec<_> = (0..4)
        .map(|_| seal_blob(&f.m, &vec![0u8; 1 << 20]))
        .collect();
    let over = vec![b'x'; f.m.max_body_bytes() + 1];
    let refusal = expect_refused(f.send_inline(&over).await);
    assert!(
        matches!(
            refusal,
            PublishResult::MqttRefused(MqttRefusal::BlobRefused { .. })
        ),
        "{refusal:?}"
    );
    let full = f.m.apps.load().get(APP).unwrap().messaging_send_budget();
    assert_eq!(f.budget().await, Some(full), "the drawn budget is refunded");
    assert!(f.rows(&f.outbound).await.is_empty(), "nothing stored");
    assert_eq!(f.blobs(), (4, 0), "only the filler is held");
    drop(filler);
}

/// With no blob store, an inline payload over the body cap cannot be carried.
#[tokio::test]
async fn an_inline_payload_over_the_body_cap_needs_a_blob_store() {
    let f = fixture_with(true, false).await;
    let max = f.m.max_body_bytes();
    let refusal = expect_refused(f.send_inline(&vec![b'x'; max + 1]).await);
    assert!(
        matches!(
            refusal,
            PublishResult::MqttRefused(MqttRefusal::NeedsBlobStore { len, max_body })
                if len == max as u64 + 1 && max_body == max
        ),
        "{refusal:?}"
    );
    f.assert_spent_nothing().await;
}

/// An oversize payload rides only to an MQTT destination; a request pairing it
/// with a channel destination is a host bug.
#[tokio::test]
#[should_panic(expected = "names a channel destination; only an MQTT destination carries one")]
async fn an_oversize_payload_to_a_channel_destination_panics() {
    let f = fixture().await;
    let over = vec![b'x'; f.m.max_body_bytes() + 1];
    let payload = f.m.payload_of_bytes(over, None);
    let result =
        f.m.publish_request(
            ORIGIN,
            APP,
            PublishRequest::channel("brenn:anything", payload, Urgency::Normal),
        )
        .await;
    unreachable!("the publish answered {result:?}");
}

/// A denied publisher learns nothing of the payload's size against the client.
#[tokio::test]
async fn an_acl_denial_precedes_the_payload_checks() {
    let f = fixture().await;
    let over = vec![b'x'; CLIENT_CAP as usize + 1];
    let refusal = expect_refused(
        f.send("mqtt:home:door/set", MqttPayload::Inline(over), &options())
            .await,
    );
    assert!(
        matches!(refusal, PublishResult::AclDenied(_)),
        "{refusal:?}"
    );
}

// ── A committed publish ─────────────────────────────────────────────────

#[tokio::test]
async fn a_committed_publish_is_a_brenn_row_on_its_clients_egress_channel() {
    let f = fixture().await;
    let opts = MqttPublishOptions {
        qos: 2,
        retain: true,
        lifetime: seconds(90),
        content_type: Some("application/json".to_string()),
        status_to: None,
        reply_to: None,
    };
    let before = Utc::now();
    let committed = f
        .send(ADDR, MqttPayload::Inline(br#"{"on":true}"#.to_vec()), &opts)
        .await
        .expect("committed");

    let rows = f.rows(&f.outbound).await;
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.message_id, committed.message_id);
    assert_eq!(row.channel, "brenn:egress/mqtt/home");
    assert_eq!(row.envelope_type, crate::ChannelScheme::Brenn);
    assert_eq!(row.sender, sender());
    assert_eq!(row.body.as_text(), Some(r#"{"on":true}"#));
    assert_eq!(row.body.content_type(), Some("application/json"));
    let t = mqtt_transport(row);
    assert_eq!(
        *t,
        MqttPublishTransport {
            client_slug: CLIENT.to_string(),
            topic: "lights/kitchen/set".to_string(),
            qos: 2,
            retain: true,
            content_type: Some("application/json".to_string()),
            expires: MqttExpiry::At(row.publish_ts + Duration::seconds(90)),
            status_to: None,
            response_topic: None,
        }
    );
    let MqttExpiry::At(at) = t.expires else {
        unreachable!()
    };
    assert!(at >= before + Duration::seconds(90));

    // One budget unit, drawn on this client's channel's rate bucket.
    assert_eq!(committed.remaining_budget, Some(99));
    assert_eq!(f.budget().await, Some(99));
    assert!(f.rate_drawn());
    // Nothing lands on another client's channel or on the ingress channel at
    // the same address.
    assert!(f.rows(&f.other).await.is_empty());
    assert!(!f.rate_drawn_on(&f.other));
    assert!(f.rows(&f.ingress).await.is_empty());
}

#[tokio::test]
async fn a_forever_lifetime_never_expires() {
    let f = fixture().await;
    let forever = MqttPublishOptions {
        lifetime: MqttLifetime::Forever,
        ..options()
    };
    f.send(ADDR, MqttPayload::Inline(b"on".to_vec()), &forever)
        .await
        .expect("committed");
    let row = &f.rows(&f.outbound).await[0];
    let t = mqtt_transport(row);
    assert_eq!(t.expires, MqttExpiry::Never);
    assert_eq!(t.content_type, None);
}

/// The send rate is drawn per client: a sender's bucket on one client's
/// channel is not its bucket on another's.
#[tokio::test]
async fn the_send_rate_is_drawn_per_client() {
    let f = fixture().await;
    f.send_inline(b"on").await.expect("committed");
    assert!(f.rate_drawn());
    assert!(!f.rate_drawn_on(&f.other));
    f.send(OTHER_ADDR, MqttPayload::Inline(b"on".to_vec()), &options())
        .await
        .expect("committed");
    assert!(f.rate_drawn_on(&f.other));
    assert_eq!(f.rows(&f.other).await.len(), 1);
    assert_eq!(f.rows(&f.outbound).await.len(), 1);
    assert_eq!(f.m.send_rate_buckets.lock().unwrap().len(), 2);
}

/// A live feed target on an egress channel is handed an envelope whose
/// transport is the retained row's.
#[tokio::test]
async fn the_live_feed_carries_the_retained_rows_transport() {
    let f = fixture().await;
    let committed = f.send_inline(b"on").await.expect("committed");
    let row = &f.rows(&f.outbound).await[0];
    let fed = f.router.fed.lock().await;
    let [envelope] = fed.as_slice() else {
        panic!("one live delivery, got {}", fed.len());
    };
    assert_eq!(envelope.message_id, committed.message_id);
    assert_eq!(envelope.channel, "brenn:egress/mqtt/home");
    assert!(envelope.transport.is_some());
    assert_eq!(envelope.transport, row.transport);
}

/// Text reads as text, typed text keeps its type, and bytes that are not valid
/// for their stated text type are carried exactly as octets.
#[tokio::test]
async fn the_body_is_typed_by_the_content_type_when_the_bytes_fit_it() {
    let f = fixture().await;
    let typed = |ct: Option<&str>| MqttPublishOptions {
        content_type: ct.map(str::to_string),
        ..options()
    };
    let not_utf8 = vec![0xff, 0xfe, 0x00];
    for (bytes, opts) in [
        (b"on".to_vec(), typed(None)),
        (b"on".to_vec(), typed(Some("text/plain"))),
        (not_utf8.clone(), typed(Some("text/plain"))),
    ] {
        f.send(ADDR, MqttPayload::Inline(bytes), &opts)
            .await
            .expect("committed");
    }
    let rows = f.rows(&f.outbound).await;
    assert_eq!(rows[0].body.as_text(), Some("on"));
    assert_eq!(rows[0].body.content_type(), None);
    assert_eq!(rows[1].body.as_text(), Some("on"));
    assert_eq!(rows[1].body.content_type(), Some("text/plain"));
    assert_eq!(rows[2].body.as_bytes(), not_utf8.as_slice());
    assert_eq!(
        rows[2].body.content_type(),
        Some("application/octet-stream")
    );
    // The MQTT Content Type sent is the publisher's, whatever the body says.
    assert_eq!(
        mqtt_transport(&rows[2]).content_type.as_deref(),
        Some("text/plain")
    );
}

#[tokio::test]
async fn an_attached_payload_rides_by_reference_beside_an_empty_body() {
    let f = fixture().await;
    let attached = held(&f, &[("payload", b"\x00\x01binary")]);
    let blob = attached.refs().iter().next().unwrap().1.clone();
    f.send(ADDR, MqttPayload::Attached(attached), &options())
        .await
        .expect("committed");
    let row = &f.rows(&f.outbound).await[0];
    assert!(row.body.as_bytes().is_empty());
    let refs: Vec<_> = row.attachments.iter().map(|(_, r)| r.clone()).collect();
    assert_eq!(refs, vec![blob]);
}

// ── The general entries ─────────────────────────────────────────────────

/// An `mqtt:` address on an entry with no MQTT options is refused at the shape
/// gate, under a policy that would pass every MQTT check.
#[tokio::test]
async fn the_general_entry_refuses_an_mqtt_address() {
    let f = fixture().await;
    let result =
        f.m.publish(
            ORIGIN,
            APP,
            ADDR,
            "on".into(),
            Urgency::Normal,
            None,
            None,
            None,
        )
        .await;
    assert!(
        matches!(&result, PublishResult::MalformedAddress(a) if a == ADDR),
        "{result:?}"
    );
    f.assert_spent_nothing().await;
}

/// Nobody writes an egress channel by address: not an app whose `brenn:`
/// ACL covers every name, and not a system component whose ACL does. Both are
/// refused at the shape gate, on the `/` in the name; a system publish skips
/// that gate only for the tool namespaces, and the egress namespace is not one.
#[tokio::test]
async fn an_egress_channel_is_not_a_publish_target() {
    let f = fixture().await;
    let app =
        f.m.publish(
            ORIGIN,
            APP,
            EGRESS_HOME,
            "on".into(),
            Urgency::Normal,
            None,
            None,
            None,
        )
        .await;
    assert!(
        matches!(&app, PublishResult::MalformedAddress(a) if a == EGRESS_HOME),
        "{app:?}"
    );
    let system =
        f.m.publish_from_system(SYSTEM, EGRESS_HOME, "on".into(), Urgency::Normal, None)
            .await;
    assert!(
        matches!(&system, PublishResult::MalformedAddress(a) if a == EGRESS_HOME),
        "{system:?}"
    );
    f.assert_spent_nothing().await;
}

#[tokio::test]
#[should_panic(expected = "install_mqtt_clients called twice")]
async fn the_client_table_is_installed_once() {
    let f = fixture().await;
    f.m.install_mqtt_clients(Arc::new(StubMqttClients(HashMap::new())));
}

// ── A component's MQTT publish: admitted at the call, committed at the flush ──

const COMPONENT: &str = "usage-proxy";

fn component_sender() -> String {
    ParticipantId::for_wasm(COMPONENT).as_str().to_owned()
}

fn wasm_mqtt<'a>(
    egress: &'a str,
    client: &'a str,
    topic: &'a str,
    body: &[u8],
    options: MqttPublishOptions,
    none: &'a HeldAttachments,
) -> WasmPublish<'a> {
    WasmPublish {
        channel_address: egress,
        body: MessageBody::carrying(options.content_type.as_deref(), body),
        urgency: Urgency::Normal,
        reply_to: None,
        deliver_after: None,
        attachments: none,
        message_id: Some(Uuid::new_v4()),
        parameters: Default::default(),
        mqtt: Some(WasmMqtt::Publish(WasmMqttPublish {
            client,
            topic,
            options,
            response_topic: None,
        })),
    }
}

impl Fixture {
    fn policy(&self) -> Arc<brenn_lib::access::AppPolicy> {
        let apps = self.m.apps.load();
        Arc::clone(&apps.get(APP).unwrap().policy)
    }
}

/// The MQTT admission as the component host's seam asks it: under `policy`,
/// for `mqtt:<client>:<topic>` with a stated length, answering the admitted
/// bare reply topic.
fn admit_component(
    m: &Messenger,
    policy: &brenn_lib::access::AppPolicy,
    client: &str,
    topic: &str,
    options: &MqttPublishOptions,
    len: u64,
) -> Result<Option<String>, PublishResult> {
    m.admit_mqtt(
        policy,
        &format!("mqtt:{client}:{topic}"),
        options,
        Some(len),
    )
    .map(|admitted| admitted.response_topic().map(str::to_owned))
}

/// The component's entry point answers each case it can reach with the
/// admission's variant for it, and spends nothing deciding.
#[tokio::test]
async fn the_components_admission_answers_each_case() {
    type Expect = fn(&Result<Option<String>, PublishResult>) -> bool;
    let f = fixture().await;
    let policy = f.policy();
    let typed = |ct: &str| MqttPublishOptions {
        content_type: Some(ct.to_string()),
        ..options()
    };
    let kitchen = "lights/kitchen/set";
    let cases: Vec<(&str, &str, MqttPublishOptions, u64, Expect)> = vec![
        (CLIENT, kitchen, options(), 2, |r| r.is_ok()),
        (CLIENT, kitchen, typed("text/plain"), 2, |r| r.is_ok()),
        (
            CLIENT,
            "lights/+/set",
            options(),
            2,
            |r| matches!(r, Err(PublishResult::MalformedAddress(a)) if a == "mqtt:home:lights/+/set"),
        ),
        (
            CLIENT,
            "locks/front/set",
            options(),
            2,
            |r| matches!(r, Err(PublishResult::AclDenied(a)) if a == "mqtt:home:locks/front/set"),
        ),
        // The topic ACL is asked before the client table.
        (
            "nowhere",
            kitchen,
            options(),
            2,
            |r| matches!(r, Err(PublishResult::AclDenied(a)) if a == "mqtt:nowhere:lights/kitchen/set"),
        ),
        (
            UNCHANNELLED,
            kitchen,
            options(),
            2,
            |r| matches!(r, Err(PublishResult::UnknownChannel(a)) if a == "mqtt:loft:lights/kitchen/set"),
        ),
        (CLIENT, kitchen, typed("text/"), 2, |r| {
            matches!(
                r,
                Err(PublishResult::MqttRefused(
                    MqttRefusal::InvalidContentType { .. }
                ))
            )
        }),
        (
            CLIENT,
            kitchen,
            MqttPublishOptions {
                qos: 3,
                ..options()
            },
            2,
            |r| {
                matches!(
                    r,
                    Err(PublishResult::MqttRefused(MqttRefusal::InvalidQos {
                        qos: 3
                    }))
                )
            },
        ),
        (CLIENT, kitchen, options(), u64::from(CLIENT_CAP), |r| {
            r.is_ok()
        }),
        (CLIENT, kitchen, options(), u64::from(CLIENT_CAP) + 1, |r| {
            matches!(
                r,
                Err(PublishResult::MqttRefused(MqttRefusal::PayloadOverClientCap { len, cap }))
                    if *len == u64::from(CLIENT_CAP) + 1 && *cap == CLIENT_CAP
            )
        }),
    ];
    for (client, topic, opts, len, expect) in cases {
        let answer = admit_component(&f.m, &policy, client, topic, &opts, len);
        assert!(
            expect(&answer),
            "{client}:{topic} {opts:?} {len}: {answer:?}"
        );
    }
    f.assert_spent_nothing().await;
}

#[tokio::test]
async fn the_components_admission_needs_the_grant() {
    let f = fixture().await;
    let mut policy = (*f.policy()).clone();
    policy.grants = brenn_lib::access::GrantSet::default();
    policy.grants.insert(AppCapability::MessagingPublish);
    assert!(matches!(
        admit_component(&f.m, &policy, CLIENT, "lights/kitchen/set", &options(), 2),
        Err(PublishResult::MissingSender)
    ));
}

/// A component's MQTT entry commits to its client's egress channel as the
/// component's row, with the transport an agent's publish of the same options
/// gets: an expiry counted from the row's own commit time. It draws no send
/// rate and no budget.
#[tokio::test]
async fn a_components_flushed_entry_is_a_row_with_the_agents_transport() {
    let f = fixture().await;
    let opts = MqttPublishOptions {
        qos: 2,
        retain: true,
        lifetime: seconds(90),
        content_type: Some("application/json".to_string()),
        status_to: None,
        reply_to: None,
    };
    let none = HeldAttachments::none();
    f.m.publish_from_wasm(
        COMPONENT,
        &[wasm_mqtt(
            EGRESS_HOME,
            CLIENT,
            "lights/kitchen/set",
            br#"{"on":true}"#,
            opts.clone(),
            &none,
        )],
    )
    .await;
    assert!(!f.rate_drawn_on(&f.outbound), "no send rate drawn");
    assert_eq!(f.budget().await, None, "no budget drawn");
    f.send(ADDR, MqttPayload::Inline(br#"{"on":true}"#.to_vec()), &opts)
        .await
        .expect("the agent's publish commits");

    let rows = f.rows(&f.outbound).await;
    let [component, agent] = rows.as_slice() else {
        panic!("two rows, got {}", rows.len());
    };
    assert_eq!(component.sender, component_sender());
    assert_eq!(component.envelope_type, crate::ChannelScheme::Brenn);
    assert_eq!(component.channel, EGRESS_HOME);
    assert_eq!(component.body, agent.body);
    assert_eq!(component.body.content_type(), Some("application/json"));
    let expect = |row: &MessageEnvelope| MqttPublishTransport {
        client_slug: CLIENT.to_string(),
        topic: "lights/kitchen/set".to_string(),
        qos: 2,
        retain: true,
        content_type: Some("application/json".to_string()),
        expires: MqttExpiry::At(row.publish_ts + Duration::seconds(90)),
        status_to: None,
        response_topic: None,
    };
    assert_eq!(*mqtt_transport(component), expect(component));
    assert_eq!(*mqtt_transport(agent), expect(agent));
}

#[tokio::test]
async fn a_components_forever_publish_never_expires_and_is_fed_its_transport() {
    let f = fixture().await;
    let none = HeldAttachments::none();
    let forever = MqttPublishOptions {
        lifetime: MqttLifetime::Forever,
        ..options()
    };
    f.m.publish_from_wasm(
        COMPONENT,
        &[wasm_mqtt(
            EGRESS_HOME,
            CLIENT,
            "lights/kitchen/set",
            b"",
            forever,
            &none,
        )],
    )
    .await;
    let row = &f.rows(&f.outbound).await[0];
    assert_eq!(mqtt_transport(row).expires, MqttExpiry::Never);
    assert_eq!(
        row.body,
        MessageBody::text(""),
        "an empty payload is an empty body"
    );
    let fed = f.router.fed.lock().await;
    let [envelope] = fed.as_slice() else {
        panic!("one live delivery, got {}", fed.len());
    };
    assert_eq!(envelope.message_id, row.message_id);
    assert!(envelope.transport.is_some());
    assert_eq!(envelope.transport, row.transport);
}

/// One flush commits its MQTT entries to their clients' channels in call
/// order, with strictly increasing timestamps across channels.
#[tokio::test]
async fn a_flush_commits_mqtt_entries_in_call_order() {
    let f = fixture().await;
    let none = HeldAttachments::none();
    let egress_away = crate::mqtt_egress_address(OTHER);
    f.m.publish_from_wasm(
        COMPONENT,
        &[
            wasm_mqtt(EGRESS_HOME, CLIENT, "lights/a/set", b"1", options(), &none),
            wasm_mqtt(&egress_away, OTHER, "lights/b/set", b"2", options(), &none),
            wasm_mqtt(EGRESS_HOME, CLIENT, "lights/c/set", b"3", options(), &none),
        ],
    )
    .await;
    let home = f.rows(&f.outbound).await;
    let away = f.rows(&f.other).await;
    assert_eq!(home.len(), 2);
    assert_eq!(away.len(), 1);
    assert_eq!(mqtt_transport(&home[0]).topic, "lights/a/set");
    assert_eq!(mqtt_transport(&away[0]).topic, "lights/b/set");
    assert_eq!(mqtt_transport(&home[1]).topic, "lights/c/set");
    assert!(home[0].publish_ts < away[0].publish_ts);
    assert!(away[0].publish_ts < home[1].publish_ts);
}

#[tokio::test]
#[should_panic(expected = "MQTT entry for client \"away\" aimed at")]
async fn a_flushed_mqtt_entry_aimed_at_another_clients_channel_panics() {
    let f = fixture().await;
    let none = HeldAttachments::none();
    f.m.publish_from_wasm(
        COMPONENT,
        &[wasm_mqtt(
            EGRESS_HOME,
            OTHER,
            "lights/a/set",
            b"1",
            options(),
            &none,
        )],
    )
    .await;
}

#[tokio::test]
#[should_panic(expected = "carries no message id")]
async fn a_flushed_mqtt_entry_without_a_message_id_panics() {
    let f = fixture().await;
    let none = HeldAttachments::none();
    let mut entry = wasm_mqtt(EGRESS_HOME, CLIENT, "lights/a/set", b"1", options(), &none);
    entry.message_id = None;
    f.m.publish_from_wasm(COMPONENT, &[entry]).await;
}

#[tokio::test]
#[should_panic(expected = "carries a reply_to, a release time or an attachment")]
async fn a_flushed_mqtt_entry_with_a_reply_to_panics() {
    let f = fixture().await;
    let none = HeldAttachments::none();
    let mut entry = wasm_mqtt(EGRESS_HOME, CLIENT, "lights/a/set", b"1", options(), &none);
    entry.reply_to = Some(EGRESS_HOME);
    f.m.publish_from_wasm(COMPONENT, &[entry]).await;
}

#[tokio::test]
#[should_panic(expected = "carries a reply_to, a release time or an attachment")]
async fn a_flushed_mqtt_entry_with_a_release_time_panics() {
    let f = fixture().await;
    let none = HeldAttachments::none();
    let mut entry = wasm_mqtt(EGRESS_HOME, CLIENT, "lights/a/set", b"1", options(), &none);
    entry.deliver_after = Some(Utc::now() + Duration::seconds(60));
    f.m.publish_from_wasm(COMPONENT, &[entry]).await;
}

#[tokio::test]
#[should_panic(expected = "carries a reply_to, a release time or an attachment")]
async fn a_flushed_mqtt_entry_with_an_attachment_panics() {
    let f = fixture().await;
    let attached = held(&f, &[("payload", b"1")]);
    let entry = wasm_mqtt(
        EGRESS_HOME,
        CLIENT,
        "lights/a/set",
        b"",
        options(),
        &attached,
    );
    f.m.publish_from_wasm(COMPONENT, &[entry]).await;
}

#[tokio::test]
#[should_panic(expected = "a non-MQTT entry aimed at the egress channel")]
async fn a_flushed_plain_entry_aimed_at_an_egress_channel_panics() {
    let f = fixture().await;
    let none = HeldAttachments::none();
    let mut entry = wasm_mqtt(EGRESS_HOME, CLIENT, "lights/a/set", b"1", options(), &none);
    entry.mqtt = None;
    f.m.publish_from_wasm(COMPONENT, &[entry]).await;
}

// ── A publish on a port typed to MQTT: the options its publisher stated ──

/// The MQTT publish an entry built by [`wasm_mqtt`] carries.
fn mqtt_member<'e, 'a>(entry: &'e mut WasmPublish<'a>) -> &'e mut WasmMqttPublish<'a> {
    match entry.mqtt.as_mut() {
        Some(WasmMqtt::Publish(mqtt)) => mqtt,
        _ => panic!("an MQTT entry"),
    }
}

/// A plain entry on [`COMPONENT`]'s port channel, stating `stated`: no MQTT
/// member when it states nothing.
fn wasm_port<'a>(
    channel: &'a str,
    body: &str,
    stated: MqttPortOptions,
    none: &'a HeldAttachments,
) -> WasmPublish<'a> {
    WasmPublish {
        channel_address: channel,
        body: MessageBody::text(body),
        urgency: Urgency::Normal,
        reply_to: None,
        deliver_after: None,
        attachments: none,
        message_id: Some(Uuid::new_v4()),
        parameters: Default::default(),
        mqtt: (!stated.is_empty()).then_some(WasmMqtt::Port(stated)),
    }
}

/// Each row carries exactly the options its publisher stated as its
/// `mqtt_port_publish` transport, and a row whose publisher stated none
/// carries no transport.
#[tokio::test]
async fn a_flushed_port_entry_commits_exactly_its_stated_options() {
    let f = fixture().await;
    let none = HeldAttachments::none();
    let all = MqttPortOptions {
        qos: Some(2),
        retain: Some(true),
        lifetime: Some(MqttLifetime::Forever),
    };
    let qos_only = MqttPortOptions {
        qos: Some(0),
        ..Default::default()
    };
    f.m.publish_from_wasm(
        COMPONENT,
        &[
            wasm_port(&f.port.address, "a", all, &none),
            wasm_port(&f.port.address, "b", qos_only, &none),
            wasm_port(&f.port.address, "c", MqttPortOptions::default(), &none),
        ],
    )
    .await;
    let rows = f.rows(&f.port).await;
    let transports: Vec<_> = rows.iter().map(|row| row.transport.clone()).collect();
    assert_eq!(
        transports,
        [
            Some(TransportMeta::MqttPortPublish(all)),
            Some(TransportMeta::MqttPortPublish(qos_only)),
            None,
        ]
    );
}

/// A parked message's stated options are fixed at the call: an edit of its
/// body and release time leaves them as published.
#[tokio::test]
async fn a_parked_port_entry_keeps_its_stated_options_across_an_edit() {
    let f = fixture().await;
    let none = HeldAttachments::none();
    let stated = MqttPortOptions {
        qos: Some(2),
        retain: Some(true),
        lifetime: Some(MqttLifetime::Seconds(NonZeroU32::new(30).unwrap())),
    };
    let mut entry = wasm_port(&f.port.address, "first", stated, &none);
    entry.deliver_after = Some(whole_seconds_from_now(3600));
    let id = entry.message_id.unwrap();
    f.m.publish_from_wasm(COMPONENT, &[entry]).await;
    let release_at = whole_seconds_from_now(1800);
    let outcome =
        f.m.edit_deferred_for_sender(
            &f.port.address,
            &component_sender(),
            id,
            Some(MessageBody::text("second")),
            Some(release_at),
            Utc::now(),
        )
        .await;
    assert!(
        matches!(
            outcome,
            brenn_messaging_store::store::DeferralOutcome::Applied
        ),
        "{outcome:?}"
    );
    f.m.release_due_messages(release_at + Duration::seconds(1))
        .await;
    let rows = f.rows(&f.port).await;
    let [row] = rows.as_slice() else {
        panic!("one row, got {}", rows.len());
    };
    assert_eq!(row.message_id, id);
    assert_eq!(row.body.as_text(), Some("second"));
    assert_eq!(row.deferred_until, Some(release_at));
    assert_eq!(row.transport, Some(TransportMeta::MqttPortPublish(stated)));
}

#[tokio::test]
#[should_panic(expected = "which is no port channel")]
async fn a_flushed_entry_stating_port_options_off_a_port_channel_panics() {
    let f = fixture().await;
    let none = HeldAttachments::none();
    let stated = MqttPortOptions {
        retain: Some(true),
        ..Default::default()
    };
    f.m.publish_from_wasm(
        COMPONENT,
        &[wasm_port(&f.status.address, "a", stated, &none)],
    )
    .await;
}

#[tokio::test]
#[should_panic(expected = "states port options and none is stated")]
async fn a_flushed_entry_stating_empty_port_options_panics() {
    let f = fixture().await;
    let none = HeldAttachments::none();
    let mut entry = wasm_port(&f.port.address, "a", MqttPortOptions::default(), &none);
    entry.mqtt = Some(WasmMqtt::Port(MqttPortOptions::default()));
    f.m.publish_from_wasm(COMPONENT, &[entry]).await;
}

/// The invariants are checked before anything is written: a bad entry late in
/// a flush leaves the good ones before it uncommitted.
#[tokio::test]
async fn a_flush_with_a_bad_entry_commits_nothing() {
    let f = fixture().await;
    let m = Arc::clone(&f.m);
    let joined = tokio::spawn(async move {
        let none = HeldAttachments::none();
        let mut bad = wasm_mqtt(EGRESS_HOME, CLIENT, "lights/b/set", b"2", options(), &none);
        bad.mqtt = None;
        m.publish_from_wasm(
            COMPONENT,
            &[
                wasm_mqtt(EGRESS_HOME, CLIENT, "lights/a/set", b"1", options(), &none),
                bad,
            ],
        )
        .await;
    })
    .await;
    assert!(joined.unwrap_err().is_panic());
    assert!(f.rows(&f.outbound).await.is_empty());
}

/// A component's entry commits under the id minted at the call, and its row's
/// transport carries the `status_to` and the response topic it was admitted
/// with.
#[tokio::test]
async fn a_flushed_mqtt_entry_commits_under_its_id_with_status_to_and_response_topic() {
    let f = fixture().await;
    let none = HeldAttachments::none();
    let opts = MqttPublishOptions {
        status_to: Some(STATUS.to_string()),
        reply_to: Some(format!("mqtt:{CLIENT}:lights/replies/set")),
        ..options()
    };
    let mut entry = wasm_mqtt(EGRESS_HOME, CLIENT, "lights/a/set", b"1", opts, &none);
    let id = Uuid::new_v4();
    entry.message_id = Some(id);
    mqtt_member(&mut entry).response_topic = Some("lights/replies/set");
    f.m.publish_from_wasm(COMPONENT, &[entry]).await;
    let rows = f.rows(&f.outbound).await;
    let [row] = rows.as_slice() else {
        panic!("one row, got {}", rows.len());
    };
    assert_eq!(row.message_id, id);
    let transport = mqtt_transport(row);
    assert_eq!(transport.status_to.as_deref(), Some(STATUS));
    assert_eq!(
        transport.response_topic.as_deref(),
        Some("lights/replies/set")
    );
}

#[tokio::test]
#[should_panic(expected = "not a `brenn:` channel")]
async fn a_flushed_mqtt_entry_naming_a_status_to_outside_brenn_panics() {
    let f = fixture().await;
    let none = HeldAttachments::none();
    let naming = MqttPublishOptions {
        status_to: Some("ephemeral:light-status".to_string()),
        ..options()
    };
    let entry = wasm_mqtt(EGRESS_HOME, CLIENT, "lights/a/set", b"1", naming, &none);
    f.m.publish_from_wasm(COMPONENT, &[entry]).await;
}

#[tokio::test]
#[should_panic(expected = "states reply_to")]
async fn a_flushed_mqtt_entry_with_a_reply_to_and_no_response_topic_panics() {
    let f = fixture().await;
    let none = HeldAttachments::none();
    let opts = MqttPublishOptions {
        reply_to: Some(format!("mqtt:{CLIENT}:lights/replies/set")),
        ..options()
    };
    let entry = wasm_mqtt(EGRESS_HOME, CLIENT, "lights/a/set", b"1", opts, &none);
    f.m.publish_from_wasm(COMPONENT, &[entry]).await;
}

#[tokio::test]
#[should_panic(expected = "states reply_to")]
async fn a_flushed_mqtt_entry_with_a_response_topic_and_no_reply_to_panics() {
    let f = fixture().await;
    let none = HeldAttachments::none();
    let mut entry = wasm_mqtt(EGRESS_HOME, CLIENT, "lights/a/set", b"1", options(), &none);
    mqtt_member(&mut entry).response_topic = Some("lights/replies/set");
    f.m.publish_from_wasm(COMPONENT, &[entry]).await;
}

/// The component's entry point answers the bare reply topic it admitted, and
/// none when no reply address is stated.
#[tokio::test]
async fn the_components_admission_answers_the_reply_topic() {
    let f = fixture().await;
    let policy = f.policy();
    let replying = MqttPublishOptions {
        reply_to: Some(format!("mqtt:{CLIENT}:lights/replies/set")),
        ..options()
    };
    assert_eq!(
        admit_component(&f.m, &policy, CLIENT, "lights/kitchen/set", &replying, 2)
            .expect("admitted"),
        Some("lights/replies/set".to_string())
    );
    assert_eq!(
        admit_component(&f.m, &policy, CLIENT, "lights/kitchen/set", &options(), 2)
            .expect("admitted"),
        None
    );
}

// ── status_to ───────────────────────────────────────────────────────────

fn naming(status_to: &str) -> MqttPublishOptions {
    MqttPublishOptions {
        status_to: Some(status_to.to_string()),
        ..options()
    }
}

/// A refusal is `StatusTo` with the address as stated and the given reason.
fn is_status_to(refusal: &PublishResult, address: &str, why: &StatusToRefusal) -> bool {
    matches!(
        refusal,
        PublishResult::MqttRefused(MqttRefusal::StatusTo { address: a, why: w })
            if a == address && w == why
    )
}

impl Fixture {
    /// Replace the fixture app's policy with `edit` applied to it.
    fn edit_policy(&self, edit: impl FnOnce(&mut brenn_lib::access::AppPolicy)) {
        let mut apps = (*self.m.apps.load()).clone();
        edit(apps.get_mut(APP).unwrap().policy_mut());
        self.m.apps.store(Arc::new(apps));
    }
}

#[tokio::test]
async fn a_malformed_status_to_is_refused() {
    let f = fixture().await;
    for address in [
        "light-status",
        "brenn:bad name",
        "ephemeral:ticks",
        "brenn:",
    ] {
        let refusal = expect_refused(
            f.send(ADDR, MqttPayload::Inline(b"on".to_vec()), &naming(address))
                .await,
        );
        assert!(
            is_status_to(&refusal, address, &StatusToRefusal::Malformed),
            "{address}: {refusal:?}"
        );
        assert_eq!(
            refusal.signal_kind(),
            Some(brenn_obs::security::DenialKind::MalformedAddress)
        );
    }
    f.assert_spent_nothing().await;
}

#[tokio::test]
async fn a_status_to_without_the_publish_grant_is_refused() {
    let f = fixture().await;
    f.edit_policy(|policy| {
        policy.grants = brenn_lib::access::GrantSet::default();
        policy.grants.insert(AppCapability::MqttPublish);
    });
    let refusal = expect_refused(
        f.send(ADDR, MqttPayload::Inline(b"on".to_vec()), &naming(STATUS))
            .await,
    );
    assert!(
        is_status_to(&refusal, STATUS, &StatusToRefusal::GrantAbsent),
        "{refusal:?}"
    );
    assert_eq!(
        refusal.signal_kind(),
        Some(brenn_obs::security::DenialKind::MissingSender)
    );
    f.assert_spent_nothing().await;
}

/// The right is the publish right: a channel the publisher may only read is
/// refused, and an address outside the ACL answers the same whether or not
/// the channel exists.
#[tokio::test]
async fn a_status_to_outside_the_publish_acl_is_refused_whether_or_not_it_exists() {
    let f = fixture().await;
    f.edit_policy(|policy| {
        policy.acls.brenn_publish = vec![ChannelMatcher::Exact("records".to_string())];
        policy
            .acls
            .brenn_subscribe
            .push(ChannelMatcher::Exact("light-status".to_string()));
    });
    assert!(
        f.policy().allows_brenn_delivery("light-status"),
        "the channel is readable"
    );
    for address in [STATUS, "brenn:nowhere"] {
        let refusal = expect_refused(
            f.send(ADDR, MqttPayload::Inline(b"on".to_vec()), &naming(address))
                .await,
        );
        assert!(
            is_status_to(&refusal, address, &StatusToRefusal::AclDenied),
            "{address}: {refusal:?}"
        );
        assert_eq!(
            refusal.signal_kind(),
            Some(brenn_obs::security::DenialKind::AclDenied)
        );
    }
    f.assert_spent_nothing().await;
}

#[tokio::test]
async fn a_status_to_not_in_the_directory_is_refused() {
    let f = fixture().await;
    let refusal = expect_refused(
        f.send(
            ADDR,
            MqttPayload::Inline(b"on".to_vec()),
            &naming("brenn:nowhere"),
        )
        .await,
    );
    assert!(
        is_status_to(&refusal, "brenn:nowhere", &StatusToRefusal::Unknown),
        "{refusal:?}"
    );
    assert_eq!(
        refusal.signal_kind(),
        Some(brenn_obs::security::DenialKind::UnknownChannel)
    );
    f.assert_spent_nothing().await;
}

/// A topic so long that a status about it could never fit the body cap is
/// refused at the publish, and an argument error carries no denial kind.
#[tokio::test]
async fn a_status_to_whose_statuses_cannot_fit_the_body_cap_is_refused() {
    let f = fixture().await;
    let max = f.m.max_body_bytes();
    let topic = format!("lights/{}/set", "k".repeat(max - 200));
    let addr = format!("mqtt:{CLIENT}:{topic}");
    let len = brenn_envelope::delivery::max_encoded_len(CLIENT, &topic);
    assert!(len > max, "the fixture topic's statuses are over the cap");
    let refusal = expect_refused(
        f.send(&addr, MqttPayload::Inline(b"on".to_vec()), &naming(STATUS))
            .await,
    );
    assert!(
        is_status_to(
            &refusal,
            STATUS,
            &StatusToRefusal::StatusOverBodyCap { len, max }
        ),
        "{refusal:?}"
    );
    assert_eq!(refusal.signal_kind(), None);
    f.assert_spent_nothing().await;

    // Without a `status_to` the same topic is admitted.
    f.send(&addr, MqttPayload::Inline(b"on".to_vec()), &options())
        .await
        .expect("committed");
}

/// The target's grant, ACL and client are answered before the `status_to`,
/// and the `status_to` before the QoS, content type and payload.
#[tokio::test]
async fn the_status_to_is_asked_after_the_target_and_before_the_arguments() {
    let f = fixture().await;
    let bad = naming("brenn:nowhere");
    let fixture = &f;
    let send = |addr: &'static str, opts: MqttPublishOptions| async move {
        expect_refused(
            fixture
                .send(addr, MqttPayload::Inline(b"on".to_vec()), &opts)
                .await,
        )
    };

    let refusal = send("mqtt:home:lights/kitchen/get", bad.clone()).await;
    assert!(
        matches!(refusal, PublishResult::AclDenied(_)),
        "{refusal:?}"
    );
    let refusal = send("mqtt:loft:lights/kitchen/set", bad.clone()).await;
    assert!(
        matches!(refusal, PublishResult::UnknownChannel(ref a) if a == "mqtt:loft:lights/kitchen/set"),
        "{refusal:?}"
    );

    for opts in [
        MqttPublishOptions {
            qos: 3,
            ..bad.clone()
        },
        MqttPublishOptions {
            content_type: Some("not a type".to_string()),
            ..bad.clone()
        },
    ] {
        let refusal = send(ADDR, opts).await;
        assert!(
            is_status_to(&refusal, "brenn:nowhere", &StatusToRefusal::Unknown),
            "{refusal:?}"
        );
    }
    let two = held(&f, &[("a", b"one"), ("b", b"two")]);
    let refusal = expect_refused(f.send(ADDR, MqttPayload::Attached(two), &bad).await);
    assert!(
        is_status_to(&refusal, "brenn:nowhere", &StatusToRefusal::Unknown),
        "{refusal:?}"
    );

    f.edit_policy(|policy| {
        policy.grants = brenn_lib::access::GrantSet::default();
        policy.grants.insert(AppCapability::MessagingPublish);
    });
    let refusal = send(ADDR, bad).await;
    assert!(
        matches!(refusal, PublishResult::MissingSender),
        "{refusal:?}"
    );
    f.assert_spent_nothing().await;
}

#[tokio::test]
async fn the_committed_row_carries_the_status_to() {
    let f = fixture().await;
    let committed = f
        .send(ADDR, MqttPayload::Inline(b"on".to_vec()), &naming(STATUS))
        .await
        .expect("committed");
    let rows = f.rows(&f.outbound).await;
    let [row] = rows.as_slice() else {
        panic!("one row, got {}", rows.len());
    };
    assert_eq!(row.message_id, committed.message_id);
    assert_eq!(mqtt_transport(row).status_to.as_deref(), Some(STATUS));
    assert!(
        f.rows(&f.status).await.is_empty(),
        "admission publishes no status"
    );
}

// ── A closed egress channel ─────────────────────────────────────────────

fn egress_reader() -> ParticipantId {
    crate::mqtt_outbound::mqtt_outbound_participant()
}

impl Fixture {
    /// Close `home`'s egress channel as a reload's removal does, leaving the
    /// client registered and the channel in the directory.
    async fn close_home(&self) {
        let taken = self
            .m
            .detach_subscriber_taking_all(
                EGRESS_HOME,
                &egress_reader(),
                self.outbound.resolved_channel.retain_depth,
                crate::mqtt_outbound::MQTT_OUTBOUND_NOISE,
            )
            .await;
        assert!(taken.is_some(), "the fixture's reader held a position");
    }

    fn full_budget(&self) -> u32 {
        self.m.apps.load().get(APP).unwrap().messaging_send_budget()
    }
}

/// A publish admitted and committed after the channel was closed, the client
/// still registered and the channel still in the directory, is answered as for
/// an unknown client: nothing is stored and the drawn budget is refunded. The
/// send-rate token it drew shows it passed admission.
#[tokio::test]
async fn a_commit_to_a_closed_egress_channel_is_unknown_and_refunded() {
    let f = fixture().await;
    f.close_home().await;
    let refusal = expect_refused(f.send_inline(b"on").await);
    assert!(
        matches!(&refusal, PublishResult::UnknownChannel(a) if a == ADDR),
        "{refusal:?}"
    );
    assert!(f.rows(&f.outbound).await.is_empty(), "nothing stored");
    assert!(f.rate_drawn(), "the publish passed admission");
    assert_eq!(f.budget().await, Some(f.full_budget()), "budget refunded");

    // The other client's channel is still in service.
    f.send(OTHER_ADDR, MqttPayload::Inline(b"on".to_vec()), &options())
        .await
        .expect("committed");
    assert_eq!(f.rows(&f.other).await.len(), 1);
}

/// A publish that passed admission while the channel was in service, and whose
/// commit comes after the close and after the channel left the directory, is
/// refused at the commit. The publish is held at its budget draw by the
/// database lock — admission takes no lock before it — and the close and the
/// directory removal happen through that held lock.
#[tokio::test]
async fn a_commit_admitted_before_the_close_and_landing_after_it_is_refused() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    let f = fixture().await;
    let conn = f.m.db.lock().await;
    let mut publish = Box::pin(f.send_inline(b"on"));
    assert!(
        matches!(
            publish
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop())),
            Poll::Pending
        ),
        "the publish waits on the database lock"
    );
    assert!(
        f.rate_drawn(),
        "the publish passed admission before the close"
    );
    crate::db::delete_subscriber_cursor(&conn, f.outbound.uuid, &egress_reader());
    assert!(f.m.directory.remove_channel(&f.outbound.uuid));
    drop(conn);

    let refusal = expect_refused(publish.await);
    assert!(
        matches!(&refusal, PublishResult::UnknownChannel(a) if a == ADDR),
        "{refusal:?}"
    );
    assert!(f.rows(&f.outbound).await.is_empty(), "nothing stored");
    assert_eq!(f.budget().await, Some(f.full_budget()), "budget refunded");
}

/// Polls `fut` once with a waker that does nothing and asserts it is pending.
/// A future pending on the database lock holds its place in the lock's queue,
/// and a later `.await` finds the lock handed to it.
fn poll_pending<F: std::future::Future + ?Sized>(fut: std::pin::Pin<&mut F>, what: &str) {
    use std::task::{Context, Poll, Waker};
    assert!(
        matches!(
            fut.poll(&mut Context::from_waker(Waker::noop())),
            Poll::Pending
        ),
        "{what}"
    );
}

/// A publish whose commit is queued on the database lock ahead of the close's
/// take is committed and is in what the take returns. The database lock hands
/// itself over in queue order, so the order is fixed: the publish is parked at
/// its commit by a holder queued behind its budget draw, and the take queues
/// after it.
#[tokio::test]
async fn a_commit_queued_before_the_take_is_in_what_the_take_returns() {
    let f = fixture().await;
    let held = f.m.db.lock().await;
    let mut publish = Box::pin(f.send_inline(b"on"));
    poll_pending(publish.as_mut(), "the publish waits at its budget draw");
    let mut holder = Box::pin(f.m.db.lock());
    poll_pending(holder.as_mut(), "the holder queues behind the publish");
    drop(held);
    poll_pending(
        publish.as_mut(),
        "the publish draws its budget and waits at its commit",
    );
    let held = holder.await;
    let reader = egress_reader();
    let mut take = Box::pin(f.m.detach_subscriber_taking_all(
        EGRESS_HOME,
        &reader,
        f.outbound.resolved_channel.retain_depth,
        crate::mqtt_outbound::MQTT_OUTBOUND_NOISE,
    ));
    poll_pending(take.as_mut(), "the take queues behind the commit");
    drop(held);

    let (committed, taken) = tokio::join!(publish, take);
    let committed = committed.expect("committed ahead of the take");
    let unseen = taken.expect("the fixture's reader held a position").unseen;
    assert_eq!(
        unseen
            .iter()
            .map(|(_, envelope)| envelope.message_id)
            .collect::<Vec<_>>(),
        vec![committed.message_id],
        "the take returns the commit for its report"
    );
}

/// A publish whose commit is queued on the database lock behind the close's
/// take is refused: the take reads what is unread and gives up the position in
/// one hold, so no commit lands between the two. The take queues behind the
/// publish's budget draw and ahead of its commit.
#[tokio::test]
async fn a_commit_queued_behind_the_take_is_refused_and_not_in_what_it_returns() {
    let f = fixture().await;
    let held = f.m.db.lock().await;
    let mut publish = Box::pin(f.send_inline(b"on"));
    poll_pending(publish.as_mut(), "the publish waits at its budget draw");
    assert!(
        f.rate_drawn(),
        "the publish passed admission before the close"
    );
    let reader = egress_reader();
    let mut take = Box::pin(f.m.detach_subscriber_taking_all(
        EGRESS_HOME,
        &reader,
        f.outbound.resolved_channel.retain_depth,
        crate::mqtt_outbound::MQTT_OUTBOUND_NOISE,
    ));
    poll_pending(take.as_mut(), "the take queues behind the budget draw");
    drop(held);
    poll_pending(
        publish.as_mut(),
        "the publish draws its budget and waits at its commit, behind the take",
    );

    let (taken, published) = tokio::join!(take, publish);
    let unseen = taken.expect("the fixture's reader held a position").unseen;
    assert!(unseen.is_empty(), "nothing was committed before the take");
    let refusal = expect_refused(published);
    assert!(
        matches!(&refusal, PublishResult::UnknownChannel(a) if a == ADDR),
        "{refusal:?}"
    );
    assert!(f.rows(&f.outbound).await.is_empty(), "nothing stored");
    assert_eq!(f.budget().await, Some(f.full_budget()), "budget refunded");
}

/// A payload over the body cap refused at the commit leaves no blob behind: the
/// refused append dropped the only hold on it.
#[tokio::test]
async fn an_over_cap_payload_refused_at_the_commit_leaves_no_blob() {
    let f = fixture().await;
    f.close_home().await;
    let over = vec![b'x'; f.m.max_body_bytes() + 1];
    let refusal = expect_refused(f.send_inline(&over).await);
    assert!(
        matches!(refusal, PublishResult::UnknownChannel(_)),
        "{refusal:?}"
    );
    assert_eq!(f.blobs(), (0, 0), "no blob left");
    assert!(f.rows(&f.outbound).await.is_empty(), "nothing stored");
    assert_eq!(f.budget().await, Some(f.full_budget()), "budget refunded");
}

#[tokio::test]
#[should_panic(expected = "whose egress reader holds no position on it")]
async fn a_flushed_mqtt_entry_to_a_closed_egress_channel_panics() {
    let f = fixture().await;
    f.close_home().await;
    let none = HeldAttachments::none();
    f.m.publish_from_wasm(
        COMPONENT,
        &[wasm_mqtt(
            EGRESS_HOME,
            CLIENT,
            "lights/kitchen/set",
            b"on",
            options(),
            &none,
        )],
    )
    .await;
}

/// The position is checked for each egress channel a flush writes to, not only
/// the first: an entry to a closed channel after one to a channel in service
/// still panics.
#[tokio::test]
#[should_panic(expected = "whose egress reader holds no position on it")]
async fn a_flushed_mqtt_entry_to_a_closed_channel_after_an_open_one_panics() {
    let f = fixture().await;
    f.close_home().await;
    let none = HeldAttachments::none();
    let egress_away = crate::mqtt_egress_address(OTHER);
    f.m.publish_from_wasm(
        COMPONENT,
        &[
            wasm_mqtt(&egress_away, OTHER, "lights/b/set", b"1", options(), &none),
            wasm_mqtt(EGRESS_HOME, CLIENT, "lights/a/set", b"2", options(), &none),
        ],
    )
    .await;
}

/// The take returns what the position had not been served, enacts the outrun
/// its window passed under the rung it is given, and forgets the tally with the
/// position.
#[tokio::test]
async fn detach_taking_all_enacts_the_outrun_and_forgets_the_tally() {
    let f = fixture().await;
    let probe = ParticipantId::for_system("probe");
    f.m.attach_subscriber(STATUS, "probe", &probe, Depth::Bounded(8))
        .await;
    for body in ["a", "b", "c"] {
        crate::testutils::insert_bus_message(&f.m, &f.status, body, crate::ChannelScheme::Brenn)
            .await;
    }
    let taken =
        f.m.detach_subscriber_taking_all(STATUS, &probe, Depth::Bounded(1), NoiseLevel::Alarm)
            .await
            .expect("the probe held a position");
    let bodies: Vec<_> = taken
        .unseen
        .iter()
        .map(|(_, envelope)| envelope.body.as_text().unwrap().to_owned())
        .collect();
    assert_eq!(bodies, vec!["c"]);
    assert!(taken.parked.is_empty(), "nothing was parked");
    assert_eq!(
        f.router.alarms.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "a and b were outrun, under the alarm rung"
    );
    assert_eq!(f.m.drop_counter(STATUS, &probe), 0, "the tally went too");
    assert!(
        f.m.detach_subscriber_taking_all(STATUS, &probe, Depth::Bounded(1), NoiseLevel::Alarm)
            .await
            .is_none()
    );
}

// ── deliver_after ───────────────────────────────────────────────────────

impl Fixture {
    /// Every message parked on `home`'s egress channel, soonest release first.
    pub(super) async fn parked_home(&self) -> Vec<brenn_messaging_store::store::DeferredMessage> {
        let store = self.m.store_for(&self.outbound);
        store.deferred_for_sender(&sender()).await
    }

    async fn parked_home_count(&self) -> u64 {
        let store = self.m.store_for(&self.outbound);
        store.deferred_len().await
    }
}

/// A whole-second instant `secs` from now: the database keeps release times
/// at second granularity.
pub(super) fn whole_seconds_from_now(secs: i64) -> chrono::DateTime<Utc> {
    let at = Utc::now() + Duration::seconds(secs);
    chrono::DateTime::from_timestamp(at.timestamp(), 0).expect("representable")
}

/// A future `deliver_after` parks the publish on the egress channel, invisible
/// to retention, with its expiry counted from the release time; the budget and
/// the rate token are spent at the commit.
#[tokio::test]
async fn a_future_deliver_after_parks_with_its_lifetime_from_the_release_time() {
    let f = fixture().await;
    let release_at = whole_seconds_from_now(3600);
    let committed = f
        .send_at(b"on", &options(), release_at)
        .await
        .expect("parked");

    assert!(f.rows(&f.outbound).await.is_empty(), "nothing is retained");
    let parked = f.parked_home().await;
    let [entry] = parked.as_slice() else {
        panic!("one parked row, got {}", parked.len());
    };
    assert_eq!(entry.message_uuid(), committed.message_id);
    assert_eq!(entry.release_at, release_at);
    assert_eq!(entry.envelope.reply_to, None);
    let t = mqtt_transport(&entry.envelope);
    assert_eq!(t.client_slug, CLIENT);
    assert_eq!(t.topic, "lights/kitchen/set");
    assert_eq!(
        t.expires,
        MqttExpiry::At(release_at + Duration::seconds(60)),
        "the lifetime counts from the release time"
    );
    assert_eq!(committed.remaining_budget, Some(99));
    assert_eq!(f.budget().await, Some(99));
    assert!(f.rate_drawn());
}

/// A `deliver_after` at or before now publishes at once, its lifetime counted
/// from the commit.
#[tokio::test]
async fn a_past_deliver_after_commits_at_once_with_its_lifetime_from_the_commit() {
    let f = fixture().await;
    let before = Utc::now();
    let committed = f
        .send_at(b"on", &options(), before - Duration::hours(1))
        .await
        .expect("committed");
    assert_eq!(f.parked_home_count().await, 0, "nothing parked");
    let rows = f.rows(&f.outbound).await;
    let [row] = rows.as_slice() else {
        panic!("one row, got {}", rows.len());
    };
    assert_eq!(row.message_id, committed.message_id);
    let MqttExpiry::At(at) = mqtt_transport(row).expires else {
        panic!("a lifetime in seconds expires");
    };
    assert!(at >= before + Duration::seconds(60), "{at} from the commit");
}

/// A park to a channel whose reader holds no position is answered as for an
/// unknown client: nothing parked, the budget refunded.
#[tokio::test]
async fn a_park_to_a_closed_egress_channel_is_unknown_and_refunded() {
    let f = fixture().await;
    f.close_home().await;
    let refusal = expect_refused(
        f.send_at(b"on", &options(), whole_seconds_from_now(3600))
            .await,
    );
    assert!(
        matches!(&refusal, PublishResult::UnknownChannel(a) if a == ADDR),
        "{refusal:?}"
    );
    assert_eq!(f.parked_home_count().await, 0, "nothing parked");
    assert!(f.rows(&f.outbound).await.is_empty(), "nothing stored");
    assert!(f.rate_drawn(), "the publish passed admission");
    assert_eq!(f.budget().await, Some(f.full_budget()), "budget refunded");
}

/// An over-cap payload whose park is refused leaves no blob: the refused park
/// dropped the only hold on it.
#[tokio::test]
async fn an_over_cap_payload_refused_at_the_park_leaves_no_blob() {
    let f = fixture().await;
    f.close_home().await;
    let over = vec![b'x'; f.m.max_body_bytes() + 1];
    let refusal = expect_refused(
        f.send_at(&over, &options(), whole_seconds_from_now(3600))
            .await,
    );
    assert!(
        matches!(refusal, PublishResult::UnknownChannel(_)),
        "{refusal:?}"
    );
    assert_eq!(f.blobs(), (0, 0), "no blob left");
    assert_eq!(f.budget().await, Some(f.full_budget()), "budget refunded");
}

/// The egress channel's deferred cap is shared by every sender: a full set
/// refuses the park with the cap and refunds the budget, and an immediate
/// publish to the client still commits.
#[tokio::test]
async fn a_full_deferred_set_refuses_the_park_and_refunds() {
    let f = fixture().await;
    let Depth::Bounded(cap) = f.outbound.resolved_channel.retain_depth else {
        panic!("an egress channel's retain depth is bounded");
    };
    let later = Some(whole_seconds_from_now(7200));
    for i in 0..cap {
        crate::testutils::insert_bus_body_from(
            &f.m,
            &f.outbound,
            "someone-else",
            &format!("{i}").as_str().into(),
            crate::ChannelScheme::Brenn,
            later,
            crate::db::utc_to_ns(Utc::now()),
        )
        .await;
    }
    let refusal = expect_refused(
        f.send_at(b"on", &options(), whole_seconds_from_now(3600))
            .await,
    );
    assert!(
        matches!(refusal, PublishResult::DeferredQuotaExceeded { cap: c } if c == cap),
        "{refusal:?}"
    );
    assert_eq!(f.parked_home_count().await, cap, "nothing more parked");
    assert_eq!(f.budget().await, Some(f.full_budget()), "budget refunded");

    f.send_inline(b"on").await.expect("an immediate publish");
    assert_eq!(f.rows(&f.outbound).await.len(), 1);
}

/// A park queued on the database lock ahead of the close's take is parked and
/// is in what the take returns, removed from the channel.
#[tokio::test]
async fn a_park_queued_before_the_take_is_in_what_the_take_returns() {
    let f = fixture().await;
    let release_at = whole_seconds_from_now(3600);
    let held = f.m.db.lock().await;
    let opts = options();
    let mut publish = Box::pin(f.send_at(b"on", &opts, release_at));
    poll_pending(publish.as_mut(), "the publish waits at its budget draw");
    let mut holder = Box::pin(f.m.db.lock());
    poll_pending(holder.as_mut(), "the holder queues behind the publish");
    drop(held);
    poll_pending(
        publish.as_mut(),
        "the publish draws its budget and waits at its park",
    );
    let held = holder.await;
    let reader = egress_reader();
    let mut take = Box::pin(f.m.detach_subscriber_taking_all(
        EGRESS_HOME,
        &reader,
        f.outbound.resolved_channel.retain_depth,
        crate::mqtt_outbound::MQTT_OUTBOUND_NOISE,
    ));
    poll_pending(take.as_mut(), "the take queues behind the park");
    drop(held);

    let (committed, taken) = tokio::join!(publish, take);
    let committed = committed.expect("parked ahead of the take");
    let crate::DetachedTaking { unseen, parked } =
        taken.expect("the fixture's reader held a position");
    assert!(unseen.is_empty());
    assert_eq!(
        parked
            .iter()
            .map(|d| (d.message_uuid(), d.release_at))
            .collect::<Vec<_>>(),
        vec![(committed.message_id, release_at)],
        "the take returns the park for its report"
    );
    assert_eq!(f.parked_home_count().await, 0, "the take removed it");
}

/// A park queued on the database lock behind the close's take is refused: the
/// take removes what is parked and gives up the position in one hold, so no
/// park lands after it.
#[tokio::test]
async fn a_park_queued_behind_the_take_is_refused_and_not_in_what_it_returns() {
    let f = fixture().await;
    let held = f.m.db.lock().await;
    let opts = options();
    let mut publish = Box::pin(f.send_at(b"on", &opts, whole_seconds_from_now(3600)));
    poll_pending(publish.as_mut(), "the publish waits at its budget draw");
    let reader = egress_reader();
    let mut take = Box::pin(f.m.detach_subscriber_taking_all(
        EGRESS_HOME,
        &reader,
        f.outbound.resolved_channel.retain_depth,
        crate::mqtt_outbound::MQTT_OUTBOUND_NOISE,
    ));
    poll_pending(take.as_mut(), "the take queues behind the budget draw");
    drop(held);
    poll_pending(
        publish.as_mut(),
        "the publish draws its budget and waits at its park, behind the take",
    );

    let (taken, published) = tokio::join!(take, publish);
    let crate::DetachedTaking { unseen, parked } =
        taken.expect("the fixture's reader held a position");
    assert!(unseen.is_empty() && parked.is_empty(), "nothing was there");
    let refusal = expect_refused(published);
    assert!(
        matches!(&refusal, PublishResult::UnknownChannel(a) if a == ADDR),
        "{refusal:?}"
    );
    assert_eq!(f.parked_home_count().await, 0, "nothing parked");
    assert_eq!(f.budget().await, Some(f.full_budget()), "budget refunded");
}

/// `Messenger::take_deferred` removes every parked row on the channel, every
/// sender, and leaves retention and the reader's position alone.
#[tokio::test]
async fn take_deferred_removes_every_parked_row_and_keeps_the_position() {
    let f = fixture().await;
    let first = f
        .send_at(b"1", &options(), whole_seconds_from_now(60))
        .await
        .expect("parked");
    let second = f
        .send_at(b"2", &options(), whole_seconds_from_now(120))
        .await
        .expect("parked");
    f.send_inline(b"now").await.expect("committed");

    let taken = f.m.take_deferred(EGRESS_HOME).await;
    assert_eq!(
        taken.iter().map(|d| d.message_uuid()).collect::<Vec<_>>(),
        vec![first.message_id, second.message_id]
    );
    assert_eq!(f.parked_home_count().await, 0);
    assert_eq!(f.rows(&f.outbound).await.len(), 1, "retention untouched");
    f.send_at(b"3", &options(), whole_seconds_from_now(60))
        .await
        .expect("the reader still holds its position");
}

/// A parked payload over the body cap rides as a blob, which the removal
/// releases and the reap deletes.
#[tokio::test]
async fn a_parked_blob_payload_is_reaped_when_the_take_removes_it() {
    let f = fixture().await;
    let over = vec![b'x'; f.m.max_body_bytes() + 1];
    f.send_at(&over, &options(), whole_seconds_from_now(3600))
        .await
        .expect("parked");
    assert_eq!(f.blobs(), (1, 0), "the parked row holds its blob");
    let taken = f.m.take_deferred(EGRESS_HOME).await;
    assert_eq!(taken.len(), 1);
    assert_eq!(f.blobs(), (0, 0), "the take reaped it");
}

// --- Managing a parked MQTT publish ---

/// The fixture's app with only `MqttPublish` among its grants, its topic ACL
/// kept.
pub(super) fn only_the_mqtt_grant(f: &Fixture) {
    let mut apps = (*f.m.apps.load()).clone();
    let policy = apps.get_mut(APP).unwrap().policy_mut();
    policy.grants = brenn_lib::access::GrantSet::default();
    policy.grants.insert(AppCapability::MqttPublish);
    f.m.apps.store(Arc::new(apps));
}

/// The fixture with the app holding every grant, and again holding only
/// `MqttPublish`.
pub(super) async fn grant_sets() -> [(Fixture, &'static str); 2] {
    let only_mqtt = fixture().await;
    only_the_mqtt_grant(&only_mqtt);
    [
        (fixture().await, "all grants"),
        (only_mqtt, "only MqttPublish"),
    ]
}

/// A parked MQTT publish is listed for its sender with the transport naming
/// its client and topic, by an app holding every grant and by one holding
/// only `MqttPublish`.
#[tokio::test]
async fn a_parked_mqtt_publish_is_listed_with_its_transport() {
    for (f, label) in grant_sets().await {
        let release_at = whole_seconds_from_now(3600);
        let committed = f
            .send_at(b"on", &options(), release_at)
            .await
            .unwrap_or_else(|r| panic!("{label}: {r:?}"));
        let listed = f.m.list_pending(APP, None).await;
        let [envelope] = listed.as_slice() else {
            panic!("{label}: one pending message, got {}", listed.len());
        };
        assert_eq!(envelope.message_id, committed.message_id, "{label}");
        assert_eq!(envelope.deliver_after, Some(release_at), "{label}");
        let t = mqtt_transport(envelope);
        assert_eq!(
            (t.client_slug.as_str(), t.topic.as_str()),
            (CLIENT, "lights/kitchen/set"),
            "{label}"
        );
        assert!(
            !crate::is_well_formed_address(EGRESS_HOME),
            "the tool's channel filter refuses an egress address before it reaches the list"
        );
    }
}

/// Cancelling a parked MQTT publish deletes it before it holds a retention
/// position: a later release pass finds nothing and the reader never sees it.
#[tokio::test]
async fn a_cancelled_mqtt_publish_is_never_released() {
    for (f, label) in grant_sets().await {
        let release_at = whole_seconds_from_now(3600);
        let committed = f
            .send_at(b"on", &options(), release_at)
            .await
            .unwrap_or_else(|r| panic!("{label}: {r:?}"));
        let result = f.m.cancel(APP, committed.message_id).await;
        assert!(
            matches!(&result, CancelResult::Ok { envelope } if envelope.message_id == committed.message_id),
            "{label}: {result:?}"
        );
        assert_eq!(f.parked_home_count().await, 0, "{label}");
        f.m.release_due_messages(release_at + Duration::seconds(1))
            .await;
        assert!(
            f.rows(&f.outbound).await.is_empty(),
            "{label}: never retained"
        );
        assert!(f.m.list_pending(APP, None).await.is_empty(), "{label}");
    }
}

/// A released MQTT publish answers as any retained message: past recall.
#[tokio::test]
async fn a_released_mqtt_publish_is_already_delivered() {
    let f = fixture().await;
    let committed = f.send_inline(b"on").await.expect("committed");
    assert!(matches!(
        f.m.cancel(APP, committed.message_id).await,
        CancelResult::AlreadyDelivered
    ));
    assert!(matches!(
        f.m.edit(
            APP,
            committed.message_id,
            EditFields {
                body: Some(MessageBody::text("off")),
                ..Default::default()
            }
        )
        .await,
        EditResult::AlreadyDelivered
    ));
}

/// An app holding none of the three grants is still refused as having no
/// sender.
#[tokio::test]
async fn an_app_without_the_three_grants_has_no_sender() {
    let f = fixture().await;
    let committed = f
        .send_at(b"on", &options(), whole_seconds_from_now(3600))
        .await
        .expect("parked");
    let mut apps = (*f.m.apps.load()).clone();
    apps.get_mut(APP).unwrap().policy_mut().grants = brenn_lib::access::GrantSet::default();
    f.m.apps.store(Arc::new(apps));
    assert!(f.m.list_pending(APP, None).await.is_empty());
    assert!(matches!(
        f.m.cancel(APP, committed.message_id).await,
        CancelResult::MissingSender
    ));
    assert_eq!(f.parked_home_count().await, 1);
}

/// An app left holding only `MqttPublish` cannot rewrite a `brenn:` message it
/// parked while it held `MessagingPublish`: the edit is refused on the
/// channel's publish grant and the row is unchanged, though the app still
/// lists and cancels it.
#[tokio::test]
async fn the_mqtt_grant_alone_does_not_edit_a_parked_bus_message() {
    let f = fixture().await;
    let release_at = whole_seconds_from_now(3600);
    let result =
        f.m.publish(
            ORIGIN,
            APP,
            STATUS,
            "on".into(),
            Urgency::Normal,
            None,
            Some(release_at),
            None,
        )
        .await;
    let PublishResult::Ok { message_id, .. } = result else {
        panic!("parked: {result:?}");
    };
    only_the_mqtt_grant(&f);
    let edits = [
        EditFields {
            body: Some(MessageBody::text("off")),
            ..Default::default()
        },
        EditFields {
            deliver_after: Some(None),
            ..Default::default()
        },
    ];
    for fields in edits {
        let result = f.m.edit(APP, message_id, fields).await;
        assert!(
            matches!(&result, EditResult::Refused { to, refused: PublishResult::MissingSender }
                if to == STATUS),
            "{result:?}"
        );
    }
    let listed = f.m.list_pending(APP, None).await;
    let [envelope] = listed.as_slice() else {
        panic!("one pending message, got {}", listed.len());
    };
    assert_eq!(envelope.message_id, message_id);
    assert_eq!(envelope.body.as_bytes(), b"on", "body unchanged");
    assert_eq!(
        envelope.deliver_after,
        Some(release_at),
        "schedule unchanged"
    );
    assert!(matches!(
        f.m.cancel(APP, message_id).await,
        CancelResult::Ok { .. }
    ));
}
