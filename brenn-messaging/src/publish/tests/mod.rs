mod attacher_attachments;
mod attachments;
mod body_kinds;
mod chat_roles;
mod check_publish;
mod conversation;
mod delivery_status;
mod dispatch_row;
mod impetus;
mod ingress;
mod mqtt;
mod mqtt_edit;
mod publish_core;
mod scheme_parity;
mod surface;
mod surface_port_channel;
mod system;
mod text_only_backstop;
mod transport_ingress;
mod wasm;
mod wasm_attachments;

use super::*;
use crate::config::{
    Depth, MessagingGlobalConfig, NoiseLevel, ResolvedChannel, ResolvedMessagingConfig,
    ResolvedSubscription, Sink,
};
use crate::db::init_db_memory;
use crate::db::upsert_channels;
use crate::store::RingStores;
use crate::testutils::{ephemeral_channel_entry, test_channel_entry};
use crate::{
    ChannelEntry, ChannelScheme, MessagingDirectory, SubscriberEntry, SubscriberEntryKind, WakeMin,
    WakeRouter, canonical_address,
};
use brenn_envelope::chat::{ChatLeaf, chat_bare_name};
use indexmap::IndexMap;
use std::sync::atomic::{AtomicU64, Ordering};

/// Track router calls in a thread-safe accumulator for tests.
/// `deliver_returns` controls the `deliver` return:
///   0 → `Ok(false)` (sleeping bridge),
///   1 → `Ok(true)`  (active bridge accepted),
///   2 → `Err(...)`  (bridge raced with shutdown / send failed) —
///       used by F26 tests to exercise the `dispatch_row` Err arm.
#[derive(Default)]
pub(super) struct CountingRouter {
    // Records (subscriber, formatted payload) per delivery call. The surface feed
    // names its target by registration key, so its entry carries the key's slug;
    // an ingress delivery carries the participant it was addressed to.
    // Stores ParticipantId directly so the mock stays opaque — test assertions
    // call as_conversation_id() or compare ParticipantId directly rather than
    // baking the conversation-kind assumption into shared mock infrastructure.
    pub(super) deliveries: tokio::sync::Mutex<Vec<(ParticipantId, String)>>,
    /// `(body, retained_seq)` per row-less fold-0 context feed.
    pub(super) contexts: tokio::sync::Mutex<Vec<(String, i64)>>,
    /// The envelope of each live delivery, for assertions the formatted payload
    /// cannot carry — the scheme it was stamped with, above all.
    pub(super) fed: tokio::sync::Mutex<Vec<Arc<crate::MessageEnvelope>>>,
    pub(super) deliver_returns: AtomicU64,
    pub(super) eager_wakes: AtomicU64,
    pub(super) alarms: AtomicU64,
    /// When set, no attached session holds any channel, so every attach feed
    /// finds no target.
    pub(super) no_attached_session: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl WakeRouter for CountingRouter {
    async fn deliver(
        &self,
        key: &crate::SubscriberEntryKind,
        envelope: &Arc<crate::MessageEnvelope>,
        _retained_seq: i64,
    ) -> Result<bool, String> {
        use crate::format::ConversationShape;
        self.deliveries.lock().await.push((
            ParticipantId::for_surface(key.slug()),
            serde_json::to_string(&envelope.shaped::<ConversationShape>()).unwrap(),
        ));
        self.fed.lock().await.push(Arc::clone(envelope));
        match self.deliver_returns.load(Ordering::SeqCst) {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err("simulated bridge-died-mid-send".to_string()),
        }
    }
    async fn deliver_ingress(
        &self,
        _key: &crate::SubscriberEntryKind,
        subscriber: &ParticipantId,
        event: &crate::ingress::Event,
    ) -> Result<bool, String> {
        self.deliveries
            .lock()
            .await
            .push((subscriber.clone(), format!("ingress:{}", event.source)));
        match self.deliver_returns.load(Ordering::SeqCst) {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err("simulated bridge-died-mid-send".to_string()),
        }
    }
    async fn deliver_context(
        &self,
        _key: &crate::SubscriberEntryKind,
        envelope: &Arc<crate::MessageEnvelope>,
        retained_seq: i64,
    ) {
        self.contexts
            .lock()
            .await
            .push((envelope.body.as_text().unwrap().to_owned(), retained_seq));
    }
    fn spawn_eager_wake(&self, _key: &crate::SubscriberEntryKind, _subscriber: &ParticipantId) {
        self.eager_wakes.fetch_add(1, Ordering::SeqCst);
    }

    fn delivery_shape(&self, key: &crate::SubscriberEntryKind) -> crate::DeliveryShape {
        crate::default_delivery_shape(key)
    }

    fn alarm(&self, _channel: &str, _subscriber: &ParticipantId, _count: u64) {
        self.alarms.fetch_add(1, Ordering::SeqCst);
    }

    fn any_attach_session_subscribed(
        &self,
        _channel: &str,
        _targets: &[crate::store::targets::AttachFeedTarget],
    ) -> bool {
        !self.no_attached_session.load(Ordering::SeqCst)
    }
}

pub(super) const CHAT_PREFIX: &str = "chat";

/// Deep enough that no chat test can lose a message to ring overflow while
/// being small enough to be obviously not the thing under test.
const CHAT_RING_DEPTH: u64 = 8;

/// The chat-tree scaffolding a chat suite needs: the four leaves of each
/// `(app, conversation)` pair as channels, the conversation rows a publish is
/// attributed to, and a messenger over the lot.
///
/// The suites differ in what they *author* — which policies the apps carry,
/// which pairs exist, whether a channel outside the tree is wanted. How a chat
/// messenger is assembled is not one of the differences, so it lives only here.
pub(super) struct ChatFixture {
    /// `(app slug, conversation id)` pairs to mint the four chat leaves for.
    pub(super) leaves: Vec<(String, i64)>,
    /// `(conversation id, owning app slug)` — each conversation a suite
    /// publishes from must have a row or the publish is unattributable.
    pub(super) conversations: Vec<(i64, String)>,
    /// The apps map, policies already authored by the caller.
    pub(super) apps: IndexMap<String, brenn_lib::config::AppConfig>,
    /// Durable channels outside the chat tree, for a suite that needs to show
    /// where chat authority stops.
    pub(super) extra_durable: Vec<ChannelEntry>,
}

impl ChatFixture {
    pub(super) async fn build(self) -> Arc<Messenger> {
        let ChatFixture {
            leaves,
            conversations,
            apps,
            extra_durable,
        } = self;
        let db = init_db_memory();

        let durable: Vec<_> = leaves
            .iter()
            .flat_map(|(app, id)| {
                [ChatLeaf::In, ChatLeaf::Out].into_iter().map(move |leaf| {
                    test_channel_entry(&chat_bare_name(CHAT_PREFIX, app, leaf, *id), vec![])
                })
            })
            .chain(extra_durable)
            .collect();
        let nondurable: Vec<_> = leaves
            .iter()
            .flat_map(|(app, id)| {
                [ChatLeaf::Stream, ChatLeaf::Wake]
                    .into_iter()
                    .map(move |leaf| {
                        ephemeral_channel_entry(
                            &chat_bare_name(CHAT_PREFIX, app, leaf, *id),
                            CHAT_RING_DEPTH,
                        )
                    })
            })
            .collect();

        {
            let conn = db.lock().await;
            conn.execute(
                "INSERT INTO users (id, username, password_hash, created_at) \
                 VALUES (1, 'bob', 'h', '2024-01-01')",
                [],
            )
            .unwrap();
            for (id, app) in &conversations {
                conn.execute(
                    "INSERT INTO conversations (id, user_id, status, app_slug, created_at, updated_at) \
                     VALUES (?1, 1, 'active', ?2, '2024-01-01', '2024-01-01')",
                    rusqlite::params![id, app],
                )
                .unwrap();
            }
            upsert_channels(&conn, &durable);
        }

        let stores = Arc::new(RingStores::build(&nondurable));
        let directory = Arc::new(MessagingDirectory::with_entries(
            durable.into_iter().chain(nondurable).collect(),
        ));

        Messenger::new(
            db,
            directory,
            Arc::from("test-source"),
            Arc::new(apps),
            Arc::new(CountingRouter::default()) as Arc<dyn WakeRouter>,
            MessagingGlobalConfig::default(),
        )
        .with_ring_stores(stores)
    }
}

pub(super) async fn build_messenger(
    deliver_returns: u64,
) -> (Arc<Messenger>, Uuid, i64, i64, Arc<CountingRouter>) {
    build_messenger_with(deliver_returns, vec![], std::collections::HashMap::new()).await
}

/// [`build_messenger`] with `extra_subscribers` added to the channel and
/// `surface_policies` installed as Surface-kind registrations — the shape a
/// fold-0 surface subscriber needs to resolve as a context-feed target.
pub(super) async fn build_messenger_with(
    deliver_returns: u64,
    extra_subscribers: Vec<SubscriberEntry>,
    surface_policies: std::collections::HashMap<String, brenn_lib::access::AppPolicy>,
) -> (Arc<Messenger>, Uuid, i64, i64, Arc<CountingRouter>) {
    let db = init_db_memory();
    let conn = db.lock().await;
    // Users / conversations.
    conn.execute(
        "INSERT INTO users (id, username, password_hash, created_at) \
             VALUES (1, 'bob', 'h', '2024-01-01')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO users (id, username, password_hash, created_at) \
             VALUES (2, 'alice', 'h', '2024-01-01')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO conversations (id, user_id, status, app_slug, created_at, updated_at) \
             VALUES (1, 1, 'active', 'pa-bob', '2024-01-01', '2024-01-01')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO conversations (id, user_id, status, app_slug, created_at, updated_at) \
             VALUES (2, 2, 'active', 'pa-alice', '2024-01-01', '2024-01-01')",
        [],
    )
    .unwrap();
    let channel_uuid = Uuid::new_v4();
    let entry = ChannelEntry {
        uuid: channel_uuid,
        address: canonical_address("pa-alice"),
        description: None,
        resolved_channel: ResolvedChannel {
            send_rate: Default::default(),
            push_depth: Depth::Unbounded,
            retain_depth: Depth::Unbounded,
            standing_retain_depth: Depth::Unbounded,
            noise: NoiseLevel::Silent,
            sink: Sink::Drop,
            wake_min: WakeMin::Normal,
            non_text: false,
            untyped_content_type: None,
        },
        // Subscribers populated below: pa-alice is push-enabled (Unbounded).
        subscribers: std::iter::once(SubscriberEntry {
            kind: SubscriberEntryKind::App("pa-alice".to_string()),
            push_depth: Depth::Unbounded,
            retain_depth: Depth::Unbounded,
            noise: NoiseLevel::Silent,
            wake_min: Some(WakeMin::Normal),
        })
        .chain(extra_subscribers)
        .collect(),
        transport_type: ChannelScheme::Brenn,
        mount: None,
    };
    upsert_channels(&conn, std::slice::from_ref(&entry));
    drop(conn);

    let directory = Arc::new(MessagingDirectory::with_entries(vec![entry]));

    // Build apps map. pa-bob = sender; pa-alice = subscriber target.
    let mut apps_raw: IndexMap<String, brenn_lib::config::AppConfig> = IndexMap::new();
    apps_raw.insert(
        "pa-bob".to_string(),
        test_app_config(
            "pa-bob",
            Some(ResolvedMessagingConfig {
                send_budget: 100,
                subscriptions: vec![],
            }),
            vec!["bob".to_string()],
        ),
    );
    apps_raw.insert(
        "pa-alice".to_string(),
        test_app_config(
            "pa-alice",
            Some(ResolvedMessagingConfig {
                send_budget: 100,
                subscriptions: vec![ResolvedSubscription {
                    channel_uuid,
                    channel_address: canonical_address("pa-alice"),
                    push_depth: Depth::Unbounded,
                    retain_depth: Depth::Unbounded,
                    noise: NoiseLevel::Silent,
                    wake_min: WakeMin::Normal,
                }],
            }),
            vec!["alice".to_string()],
        ),
    );
    let apps = Arc::new(apps_raw);

    let router = Arc::new(CountingRouter::default());
    router
        .deliver_returns
        .store(deliver_returns, Ordering::SeqCst);
    let messenger = Messenger::new(
        db.clone(),
        directory,
        Arc::from("test-source"),
        apps,
        router.clone() as Arc<dyn WakeRouter>,
        MessagingGlobalConfig::default(),
    )
    .with_subscriber_registrations(crate::testutils::surface_registrations(surface_policies));
    // A subscriber holds a position or it is owed nothing, so the fixture attaches
    // the App subscriber's conversation exactly as boot does.
    messenger.attach_conversation_subscribers().await;
    (messenger, channel_uuid, 1, 2, router)
}

/// Whether `subscriber` is owed anything on the fixture's channel — the whole of
/// what a commit leaves behind for a position-holding subscriber.
pub(super) async fn owed_on_gate_channel(m: &Arc<Messenger>, subscriber: &ParticipantId) -> bool {
    m.store_for_address(&canonical_address("pa-alice"))
        .has_deliverable(subscriber)
        .await
}

pub(super) fn test_app_config(
    slug: &str,
    messaging: Option<ResolvedMessagingConfig>,
    allowed_users: Vec<String>,
) -> brenn_lib::config::AppConfig {
    crate::test_support::test_app_config(slug, messaging, allowed_users)
}
