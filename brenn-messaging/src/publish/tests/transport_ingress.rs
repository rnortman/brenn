//! Transport ingress tests: `ingress_payload` classifies a payload into a body
//! or a blob; `publish_transport_ingress` stores it with its transport
//! metadata, writes a blob payload once and holds it on every row, skips a
//! retained replay that repeats the newest value for its topic, and panics
//! fail-fast on every host-bug input.
//!
//! Production items are reached via `use super::super::*;` (directly from
//! `publish/mod.rs`); the cross-family shared fixtures (`CountingRouter`,
//! `test_app_config`) are declared `pub(super)` in `tests/mod.rs` and pulled in
//! by the named `use super::{…};` below. `build_webhook_messenger` is used only
//! by this family, so it lives here rather than in the harness.

use super::super::*;
use super::{CountingRouter, test_app_config};
use crate::config::{
    Depth, NoiseLevel, ResolvedChannel, ResolvedMessagingConfig, ResolvedSubscription, Sink,
};
use crate::db::init_db_memory;
use crate::db::upsert_channels;
use crate::testutils::{TempBlobDir, install_blob_store, install_blob_store_with};
use crate::{
    ChannelEntry, ChannelScheme, MQTT_ADDRESS_PREFIX, MessagingDirectory, MessagingGlobalConfig,
    SubscriberEntry, SubscriberEntryKind, Urgency, WEBHOOK_ADDRESS_PREFIX, WakeMin, WakeRouter,
    mqtt_channel_uuid_from_address, webhook_channel_uuid_from_slug,
};
use brenn_messaging_store::blob::BlobLimits;
use indexmap::IndexMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::super::ingress::Kind;

/// `cover = true` stamps the covering delivery policy (`Webhook` grant + exact
/// matcher) so the Point-A gate admits the subscriber; `cover = false` leaves the
/// app with no covering policy so the gate denies it (test-2 deny variant).
async fn build_webhook_messenger(
    cover: bool,
) -> (
    Arc<Messenger>,
    Arc<ChannelEntry>,
    brenn_db::Db,
    Arc<CountingRouter>,
) {
    let db = init_db_memory();
    let conn = db.lock().await;
    conn.execute(
        "INSERT INTO users (id, username, password_hash, created_at) \
         VALUES (1, 'alice', 'h', '2024-01-01')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO conversations (id, user_id, status, app_slug, created_at, updated_at) \
         VALUES (1, 1, 'active', 'myapp', '2024-01-01', '2024-01-01')",
        [],
    )
    .unwrap();
    let slug = "wh-test";
    let channel_uuid = webhook_channel_uuid_from_slug(slug);
    let address = format!("{WEBHOOK_ADDRESS_PREFIX}{slug}");
    let entry = Arc::new(ChannelEntry {
        uuid: channel_uuid,
        address: address.clone(),
        description: None,
        resolved_channel: ResolvedChannel {
            send_rate: Default::default(),
            push_depth: Depth::Unbounded,
            retain_depth: Depth::Unbounded,
            standing_retain_depth: Depth::Unbounded,
            noise: NoiseLevel::Silent,
            sink: Sink::Drop,
            wake_min: WakeMin::Normal,
            non_text: true,
            untyped_content_type: None,
        },
        subscribers: vec![SubscriberEntry {
            kind: SubscriberEntryKind::App("myapp".to_string()),
            push_depth: Depth::Unbounded,
            retain_depth: Depth::Unbounded,
            noise: NoiseLevel::Silent,
            wake_min: Some(WakeMin::Normal),
        }],
        transport_type: ChannelScheme::Webhook,
        mount: Some(format!("/webhooks/{slug}")),
    });
    upsert_channels(&conn, std::slice::from_ref(&*entry));
    drop(conn);

    let directory = Arc::new(MessagingDirectory::with_entries(vec![(*entry).clone()]));
    let mut apps_raw: IndexMap<String, brenn_lib::config::AppConfig> = IndexMap::new();
    let mut myapp = test_app_config(
        "myapp",
        Some(ResolvedMessagingConfig {
            send_budget: 0, // zero — host-originated must bypass this
            subscriptions: vec![ResolvedSubscription {
                channel_uuid,
                channel_address: address.clone(),
                push_depth: Depth::Unbounded,
                retain_depth: Depth::Unbounded,
                noise: NoiseLevel::Silent,
                wake_min: WakeMin::Normal,
            }],
        }),
        vec!["alice".to_string()],
    );
    // Delivery-time gate: a `webhook:` channel needs the
    // `Webhook` grant + an exact `webhook` matcher, which `test_app_config` (brenn
    // only) does not stamp. Omit it for the deny variant (test-2).
    if cover {
        myapp
            .policy_mut()
            .grants
            .insert(brenn_envelope::grants::AppCapability::Webhook);
        myapp
            .policy_mut()
            .acls
            .webhook
            .push(brenn_lib::access::acl::WebhookMatcher {
                endpoint: slug.to_string(),
            });
    }
    apps_raw.insert("myapp".to_string(), myapp);
    let router = Arc::new(CountingRouter::default());
    let messenger = Messenger::new(
        db.clone(),
        directory,
        Arc::from("webhook-test"),
        Arc::new(apps_raw),
        router.clone() as Arc<dyn WakeRouter>,
        MessagingGlobalConfig::default(),
    );
    (messenger, entry, db, router)
}

/// Mirror of `build_webhook_messenger` for an `mqtt:` channel: one MQTT
/// channel with a single app subscriber and a zero send-budget
/// app (host-originated ingress must bypass the budget).
/// `cover = true` stamps the covering delivery policy (`MqttSubscribe` grant +
/// covering matcher); `cover = false` denies via the Point-A gate (test-2).
async fn build_mqtt_messenger(
    cover: bool,
) -> (
    Arc<Messenger>,
    Arc<ChannelEntry>,
    brenn_db::Db,
    Arc<CountingRouter>,
) {
    let db = init_db_memory();
    let conn = db.lock().await;
    conn.execute(
        "INSERT INTO users (id, username, password_hash, created_at) \
         VALUES (1, 'alice', 'h', '2024-01-01')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO conversations (id, user_id, status, app_slug, created_at, updated_at) \
         VALUES (1, 1, 'active', 'myapp', '2024-01-01', '2024-01-01')",
        [],
    )
    .unwrap();
    let address = format!("{MQTT_ADDRESS_PREFIX}homeassistant:home/+/state");
    let channel_uuid = mqtt_channel_uuid_from_address(&address);
    let entry = Arc::new(ChannelEntry {
        uuid: channel_uuid,
        address: address.clone(),
        description: None,
        resolved_channel: ResolvedChannel {
            send_rate: Default::default(),
            push_depth: Depth::Unbounded,
            retain_depth: Depth::Unbounded,
            standing_retain_depth: Depth::Unbounded,
            noise: NoiseLevel::Silent,
            sink: Sink::Drop,
            wake_min: WakeMin::Normal,
            non_text: true,
            untyped_content_type: None,
        },
        subscribers: vec![SubscriberEntry {
            kind: SubscriberEntryKind::App("myapp".to_string()),
            push_depth: Depth::Unbounded,
            retain_depth: Depth::Unbounded,
            noise: NoiseLevel::Silent,
            wake_min: Some(WakeMin::Normal),
        }],
        transport_type: ChannelScheme::Mqtt,
        mount: None,
    });
    upsert_channels(&conn, std::slice::from_ref(&*entry));
    drop(conn);

    let directory = Arc::new(MessagingDirectory::with_entries(vec![(*entry).clone()]));
    let mut apps_raw: IndexMap<String, brenn_lib::config::AppConfig> = IndexMap::new();
    let mut myapp = test_app_config(
        "myapp",
        Some(ResolvedMessagingConfig {
            send_budget: 0, // zero — host-originated must bypass this
            subscriptions: vec![ResolvedSubscription {
                channel_uuid,
                channel_address: address.clone(),
                push_depth: Depth::Unbounded,
                retain_depth: Depth::Unbounded,
                noise: NoiseLevel::Silent,
                wake_min: WakeMin::Normal,
            }],
        }),
        vec!["alice".to_string()],
    );
    // Delivery-time gate: an `mqtt:` channel needs the
    // `MqttSubscribe` grant + a covering `mqtt_subscribe` matcher for
    // `(homeassistant, home/+/state)`. Omit it for the deny variant (test-2).
    if cover {
        myapp
            .policy_mut()
            .grants
            .insert(brenn_envelope::grants::AppCapability::MqttSubscribe);
        myapp
            .policy_mut()
            .acls
            .mqtt_subscribe
            .push(brenn_lib::access::acl::MqttMatcher {
                client: "homeassistant".to_string(),
                topic_filter: "home/+/state".to_string(),
            });
    }
    apps_raw.insert("myapp".to_string(), myapp);
    let router = Arc::new(CountingRouter::default());
    let messenger = Messenger::new(
        db.clone(),
        directory,
        Arc::from("mqtt-test"),
        Arc::new(apps_raw),
        router.clone() as Arc<dyn WakeRouter>,
        MessagingGlobalConfig::default(),
    );
    (messenger, entry, db, router)
}

const MQTT_ADDRESS: &str = "mqtt:homeassistant:home/+/state";

/// A conditional append is for an `mqtt:` channel only; on a webhook channel
/// it is a host bug.
#[tokio::test]
#[should_panic(expected = "which is not an mqtt: channel")]
async fn a_conditional_append_on_a_webhook_channel_panics() {
    let (messenger, channel, _, _) = build_webhook_messenger(true).await;
    let payload = messenger.ingress_payload(None, b"{}").unwrap();
    messenger
        .publish_transport_ingress(
            channel,
            "webhook:wh-test",
            "key1",
            &payload,
            webhook_transport(),
            Urgency::Low,
            crate::IngressAppend::UnlessRepeatsNewestForTopic,
        )
        .await;
}

/// Retained (positioned) message rows on this fixture's single channel.
async fn retained_message_count(messenger: &Arc<Messenger>) -> i64 {
    let conn = messenger.db().lock().await;
    conn.query_row(
        "SELECT COUNT(*) FROM messaging_messages WHERE retained_seq IS NOT NULL",
        [],
        |r| r.get(0),
    )
    .expect("count retained messages")
}

/// The ingress publish inserts the row and signals the dispatcher. No
/// inline deliver or eager-wake occurs on the publish call stack.
#[tokio::test]
async fn publish_transport_ingress_commits_without_inline_dispatch() {
    let (messenger, channel, _db, router) = build_webhook_messenger(true).await;
    let payload = messenger.ingress_payload(None, b"hi").unwrap();
    let outcome = messenger
        .publish_transport_ingress(
            channel.clone(),
            "webhook:wh-test",
            "k",
            &payload,
            webhook_transport(),
            Urgency::Normal,
            crate::IngressAppend::Always,
        )
        .await;
    assert_eq!(outcome, IngressOutcome::Appended);

    // The message is in retention, where every subscriber's position can reach it.
    assert_eq!(
        retained_message_count(&messenger).await,
        1,
        "the message must be committed into retention"
    );
    // No inline router calls — all dispatch is off-stack.
    assert_eq!(
        router.eager_wakes.load(Ordering::SeqCst),
        0,
        "publish_transport_ingress must not call spawn_eager_wake inline"
    );
    assert_eq!(
        router.deliveries.lock().await.len(),
        0,
        "publish_transport_ingress must not call deliver inline"
    );
}

/// An ingress publish on an `Mqtt` channel stores the row with
/// `envelope_type='mqtt'` and a non-NULL `channel_uuid`, bypasses the
/// send-budget (app has `send_budget: 0`), and does no inline dispatch.
#[tokio::test]
async fn publish_transport_ingress_mqtt_stores_typed_row() {
    let (messenger, channel, db, router) = build_mqtt_messenger(true).await;
    let payload = messenger.ingress_payload(None, b"22.5").unwrap();
    messenger
        .publish_transport_ingress(
            channel.clone(),
            MQTT_ADDRESS,
            "homeassistant",
            &payload,
            mqtt_transport(),
            Urgency::Normal,
            crate::IngressAppend::Always,
        )
        .await;

    {
        let conn = db.lock().await;
        let (envelope_type, channel_uuid_len): (String, i64) = conn
            .query_row(
                "SELECT envelope_type, length(channel_uuid) FROM messaging_messages",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(envelope_type, "mqtt", "row must be typed 'mqtt'");
        assert_eq!(
            channel_uuid_len, 16,
            "channel_uuid must be non-NULL (16-byte UUID)"
        );
    }
    assert_eq!(retained_message_count(&messenger).await, 1);
    assert_eq!(router.eager_wakes.load(Ordering::SeqCst), 0);
    assert_eq!(router.deliveries.lock().await.len(), 0);
}

/// `received_at` shared by the fixtures.
fn fixture_received_at() -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::from_timestamp(1_700_000_000, 0).expect("valid timestamp")
}

fn mqtt_transport() -> crate::TransportMeta {
    crate::TransportMeta::Mqtt(crate::MqttTransport {
        client_slug: "homeassistant".to_owned(),
        topic: "home/kitchen/state".to_owned(),
        qos: 1,
        received_at: fixture_received_at(),
        retained: false,
        response_topic: None,
        correlation_data_base64: None,
        user_properties: Vec::new(),
    })
}

fn webhook_transport() -> crate::TransportMeta {
    crate::TransportMeta::Webhook(crate::WebhookTransport {
        headers: vec![("x-signature".to_owned(), "[redacted]".to_owned())],
        key_id: "k".to_owned(),
        client_ip: "192.0.2.1".to_owned(),
        received_at: fixture_received_at(),
        endpoint_slug: "wh-test".to_owned(),
    })
}

/// The stored row's body bytes, content type and transport column.
async fn stored_row(db: &brenn_db::Db) -> (Vec<u8>, Option<String>, Option<String>) {
    let conn = db.lock().await;
    conn.query_row(
        "SELECT body, content_type, transport FROM messaging_messages",
        [],
        |r| {
            let body: rusqlite::types::Value = r.get(0)?;
            let body = match body {
                rusqlite::types::Value::Blob(b) => b,
                rusqlite::types::Value::Text(t) => t.into_bytes(),
                other => panic!("unexpected body column {other:?}"),
            };
            Ok((body, r.get(1)?, r.get(2)?))
        },
    )
    .expect("one stored message")
}

/// The channel's retained envelopes, oldest first.
async fn stored_envelopes(
    messenger: &Arc<Messenger>,
    channel: &ChannelEntry,
) -> Vec<crate::MessageEnvelope> {
    let conn = messenger.db().lock().await;
    crate::db::load_channel_retained_tail(&conn, channel.uuid, Depth::Unbounded)
        .into_iter()
        .map(|(_, envelope)| envelope)
        .collect()
}

/// A non-text payload on an `mqtt:` channel is stored byte-exact with its
/// content type and the transport metadata.
#[tokio::test]
async fn a_binary_mqtt_payload_is_stored_with_its_type_and_transport() {
    let (messenger, channel, db, _) = build_mqtt_messenger(true).await;
    let bytes = [0u8, 0xFF, 0x10, 0x80];
    let payload = messenger
        .ingress_payload(Some("application/octet-stream"), bytes)
        .unwrap();
    messenger
        .publish_transport_ingress(
            channel,
            MQTT_ADDRESS,
            "homeassistant",
            &payload,
            mqtt_transport(),
            Urgency::Normal,
            crate::IngressAppend::Always,
        )
        .await;
    let (body, content_type, transport) = stored_row(&db).await;
    assert_eq!(body, bytes);
    assert_eq!(content_type.as_deref(), Some("application/octet-stream"));
    let transport: crate::TransportMeta =
        serde_json::from_str(&transport.expect("transport column set")).unwrap();
    assert_eq!(transport, mqtt_transport());
    assert_eq!(retained_message_count(&messenger).await, 1);
}

/// A webhook payload is stored the same way.
#[tokio::test]
async fn a_binary_webhook_payload_is_stored_with_its_type_and_transport() {
    let (messenger, channel, db, _) = build_webhook_messenger(true).await;
    let bytes = [0xDEu8, 0xAD, 0xBE, 0xEF];
    let payload = messenger
        .ingress_payload(Some("application/octet-stream"), bytes)
        .unwrap();
    messenger
        .publish_transport_ingress(
            channel,
            "webhook:wh-test",
            "k",
            &payload,
            webhook_transport(),
            Urgency::Normal,
            crate::IngressAppend::Always,
        )
        .await;
    let (body, content_type, transport) = stored_row(&db).await;
    assert_eq!(body, bytes);
    assert_eq!(content_type.as_deref(), Some("application/octet-stream"));
    let transport: crate::TransportMeta =
        serde_json::from_str(&transport.expect("transport column set")).unwrap();
    assert_eq!(transport, webhook_transport());
}

#[tokio::test]
#[should_panic(expected = "only Webhook and Mqtt are valid")]
async fn ingress_on_a_brenn_channel_panics() {
    let (messenger, channel, _, _) = build_mqtt_messenger(true).await;
    let mut entry = (*channel).clone();
    entry.transport_type = ChannelScheme::Brenn;
    let payload = messenger.ingress_payload(None, b"22.5").unwrap();
    messenger
        .publish_transport_ingress(
            Arc::new(entry),
            "brenn:x",
            "homeassistant",
            &payload,
            mqtt_transport(),
            Urgency::Normal,
            crate::IngressAppend::Always,
        )
        .await;
}

#[tokio::test]
#[should_panic(expected = "transport metadata on channel")]
async fn ingress_with_another_schemes_transport_panics() {
    let (messenger, channel, _, _) = build_mqtt_messenger(true).await;
    let payload = messenger.ingress_payload(None, b"x").unwrap();
    messenger
        .publish_transport_ingress(
            channel,
            MQTT_ADDRESS,
            "homeassistant",
            &payload,
            webhook_transport(),
            Urgency::Normal,
            crate::IngressAppend::Always,
        )
        .await;
}

/// Outbound MQTT metadata names the `mqtt` scheme, so the scheme assertion
/// alone would pass it on an `mqtt:` ingress channel; the ingress path refuses
/// it by variant.
#[tokio::test]
#[should_panic(expected = "outbound MQTT metadata on ingress channel")]
async fn publish_transport_ingress_panics_on_outbound_mqtt_metadata() {
    let (messenger, channel, _, _) = build_mqtt_messenger(true).await;
    let payload = messenger.ingress_payload(None, b"on").unwrap();
    messenger
        .publish_transport_ingress(
            channel,
            MQTT_ADDRESS,
            "homeassistant",
            &payload,
            crate::TransportMeta::MqttPublish(crate::MqttPublishTransport {
                client_slug: "homeassistant".to_owned(),
                topic: "home/kitchen/set".to_owned(),
                qos: 1,
                retain: false,
                content_type: None,
                expires: crate::MqttExpiry::At(fixture_received_at()),
                status_to: None,
                response_topic: None,
            }),
            Urgency::Normal,
            crate::IngressAppend::Always,
        )
        .await;
}

/// The options stated on a typed port are outbound metadata too, and are
/// refused on an ingress channel the same way.
#[tokio::test]
#[should_panic(expected = "outbound MQTT metadata on ingress channel")]
async fn publish_transport_ingress_panics_on_typed_port_options() {
    let (messenger, channel, _, _) = build_mqtt_messenger(true).await;
    let payload = messenger.ingress_payload(None, b"on").unwrap();
    messenger
        .publish_transport_ingress(
            channel,
            MQTT_ADDRESS,
            "homeassistant",
            &payload,
            crate::TransportMeta::MqttPortPublish(crate::MqttPortOptions {
                qos: Some(1),
                ..crate::MqttPortOptions::default()
            }),
            Urgency::Normal,
            crate::IngressAppend::UnlessRepeatsNewestForTopic,
        )
        .await;
}

// --- Classification ---

/// The body a payload was classified as; panics on a blob payload.
fn body_of(payload: &IngressPayload) -> &crate::MessageBody {
    match &payload.kind {
        Kind::Body(body) => body,
        Kind::Blob { .. } => panic!("expected a body payload, got {payload:?}"),
    }
}

/// The content type of a blob payload; panics on a body payload.
fn blob_type_of(payload: &IngressPayload) -> &str {
    match &payload.kind {
        Kind::Blob { content_type, .. } => content_type,
        Kind::Body(_) => panic!("expected a blob payload, got {payload:?}"),
    }
}

#[tokio::test]
async fn a_content_type_the_bus_does_not_accept_is_refused() {
    let (messenger, _, _, _) = build_mqtt_messenger(true).await;
    for ct in ["octet-stream", ""] {
        assert!(
            matches!(
                messenger.ingress_payload(Some(ct), b"x"),
                Err(IngressRefusal::InvalidContentType { .. })
            ),
            "{ct:?} must be refused"
        );
    }
    let long = format!("application/{}", "x".repeat(250));
    assert!(matches!(
        messenger.ingress_payload(Some(&long), b"x"),
        Err(IngressRefusal::InvalidContentType { .. })
    ));
}

#[tokio::test]
async fn a_text_type_over_bytes_that_are_not_utf8_is_refused() {
    let (messenger, _, _, _) = build_mqtt_messenger(true).await;
    assert_eq!(
        messenger
            .ingress_payload(Some("text/plain"), [0xFF, 0xFE])
            .unwrap_err(),
        IngressRefusal::NotUtf8 {
            content_type: "text/plain".to_owned()
        }
    );
}

#[tokio::test]
async fn untyped_bytes_that_are_not_utf8_are_typed_octet_stream() {
    let (messenger, _, _, _) = build_mqtt_messenger(true).await;
    let payload = messenger.ingress_payload(None, [0xFF, 0x00]).unwrap();
    let body = body_of(&payload);
    assert_eq!(body.content_type(), Some("application/octet-stream"));
    assert_eq!(body.as_bytes(), &[0xFF, 0x00]);
}

#[tokio::test]
async fn untyped_utf8_is_untyped_text_and_a_typed_payload_keeps_its_type() {
    let (messenger, _, _, _) = build_mqtt_messenger(true).await;
    let payload = messenger.ingress_payload(None, b"22.5").unwrap();
    assert_eq!(*body_of(&payload), crate::MessageBody::text("22.5"));
    let payload = messenger
        .ingress_payload(Some("image/png"), [0x89, b'P'])
        .unwrap();
    assert_eq!(body_of(&payload).content_type(), Some("image/png"));
}

/// The body cap is the boundary: at it a body, one byte over it a blob of the
/// stated type, or `application/octet-stream` when none is stated.
#[tokio::test]
async fn a_payload_over_the_body_cap_is_a_blob() {
    let (messenger, _, _, _) = build_mqtt_messenger(true).await;
    let cap = messenger.max_body_bytes();
    let at_cap = messenger.ingress_payload(None, vec![b'a'; cap]).unwrap();
    assert_eq!(body_of(&at_cap).len(), cap);
    let over = messenger
        .ingress_payload(Some("text/plain"), vec![b'a'; cap + 1])
        .unwrap();
    assert_eq!(blob_type_of(&over), "text/plain");
    assert_eq!(over.len(), cap + 1);
    let untyped = messenger
        .ingress_payload(None, vec![b'a'; cap + 1])
        .unwrap();
    assert_eq!(blob_type_of(&untyped), "application/octet-stream");
}

// --- Blob carriage ---

/// An `mqtt:` messenger with a blob store of `limits`.
async fn mqtt_messenger_with_blobs(
    limits: Option<BlobLimits>,
) -> (Arc<Messenger>, Arc<ChannelEntry>, TempBlobDir) {
    let (messenger, channel, _, _) = build_mqtt_messenger(true).await;
    let (messenger, dir) = match limits {
        Some(limits) => install_blob_store_with(messenger, limits).await,
        None => install_blob_store(messenger).await,
    };
    (messenger, channel, dir)
}

async fn publish_mqtt(
    messenger: &Arc<Messenger>,
    channel: &Arc<ChannelEntry>,
    payload: &IngressPayload,
    append: crate::IngressAppend,
) -> IngressOutcome {
    messenger
        .publish_transport_ingress(
            Arc::clone(channel),
            MQTT_ADDRESS,
            "homeassistant",
            payload,
            mqtt_transport(),
            Urgency::Normal,
            append,
        )
        .await
}

/// The bytes of the blob a stored envelope names as `payload`.
async fn payload_blob_bytes(
    messenger: &Arc<Messenger>,
    envelope: &crate::MessageEnvelope,
) -> Vec<u8> {
    let name = brenn_envelope::AttachmentName::new(crate::PAYLOAD_ATTACHMENT).unwrap();
    let reference = envelope
        .attachments
        .get(&name)
        .expect("the row names a payload attachment");
    let hold = messenger.retain_blob(&reference.id).await.unwrap();
    hold.read(0, reference.size as usize).unwrap()
}

/// A payload over the body cap is stored as an empty text body with the one
/// attachment `payload`, whose bytes read back equal, typed as published.
#[tokio::test]
async fn an_over_cap_payload_rides_as_the_payload_attachment() {
    let (messenger, channel, _dir) = mqtt_messenger_with_blobs(None).await;
    let bytes: Vec<u8> = (0..messenger.max_body_bytes() + 100)
        .map(|i| (i % 251) as u8)
        .collect();
    let payload = messenger
        .ingress_payload(Some("application/octet-stream"), bytes.clone())
        .unwrap();
    assert_eq!(
        publish_mqtt(&messenger, &channel, &payload, crate::IngressAppend::Always).await,
        IngressOutcome::Appended
    );
    let envelopes = stored_envelopes(&messenger, &channel).await;
    assert_eq!(envelopes.len(), 1);
    let envelope = &envelopes[0];
    assert_eq!(envelope.body, crate::MessageBody::text(""));
    assert_eq!(envelope.transport, Some(mqtt_transport()));
    assert_eq!(envelope.attachments.len(), 1);
    let (_, reference) = envelope.attachments.iter().next().unwrap();
    assert_eq!(reference.size, bytes.len() as u64);
    assert_eq!(reference.content_type, "application/octet-stream");
    assert_eq!(payload_blob_bytes(&messenger, envelope).await, bytes);
}

/// One payload published twice writes one blob, named by both rows.
#[tokio::test]
async fn one_payload_on_two_publishes_writes_one_blob() {
    let (messenger, channel, _dir) = mqtt_messenger_with_blobs(None).await;
    let bytes = vec![7u8; messenger.max_body_bytes() + 1];
    let payload = messenger.ingress_payload(None, bytes.clone()).unwrap();
    for _ in 0..2 {
        assert_eq!(
            publish_mqtt(&messenger, &channel, &payload, crate::IngressAppend::Always).await,
            IngressOutcome::Appended
        );
    }
    let envelopes = stored_envelopes(&messenger, &channel).await;
    let ids: Vec<_> = envelopes
        .iter()
        .map(|e| e.attachments.iter().next().unwrap().1.id.clone())
        .collect();
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0], ids[1], "both rows name the one blob");
    assert_eq!(messenger.blob_store().unwrap().usage().sealed, 1);
}

/// A blob payload on a spent budget is refused: nothing stored, nothing
/// charged.
#[tokio::test]
async fn a_blob_payload_on_a_spent_budget_is_refused() {
    let (messenger, channel, _dir) = mqtt_messenger_with_blobs(Some(BlobLimits {
        max_blob_bytes: 1 << 20,
        budget_bytes: 1024,
    }))
    .await;
    let payload = messenger
        .ingress_payload(None, vec![1u8; messenger.max_body_bytes() + 1])
        .unwrap();
    let outcome = publish_mqtt(&messenger, &channel, &payload, crate::IngressAppend::Always).await;
    assert!(
        matches!(
            outcome,
            IngressOutcome::BlobRefused(crate::BlobRefusal::BudgetExhausted { .. })
        ),
        "{outcome:?}"
    );
    assert_eq!(retained_message_count(&messenger).await, 0);
    assert_eq!(messenger.blob_store().unwrap().usage().charged_bytes, 0);
}

/// A blob payload over the store's blob cap is refused `TooLarge`.
#[tokio::test]
async fn a_blob_payload_over_the_blob_cap_is_refused() {
    let (messenger, channel, _dir) = mqtt_messenger_with_blobs(Some(BlobLimits {
        max_blob_bytes: 70_000,
        budget_bytes: 1 << 20,
    }))
    .await;
    let payload = messenger.ingress_payload(None, vec![1u8; 70_001]).unwrap();
    let outcome = publish_mqtt(&messenger, &channel, &payload, crate::IngressAppend::Always).await;
    assert!(
        matches!(
            outcome,
            IngressOutcome::BlobRefused(crate::BlobRefusal::TooLarge { .. })
        ),
        "{outcome:?}"
    );
    assert_eq!(retained_message_count(&messenger).await, 0);
}

#[tokio::test]
#[should_panic(expected = "no blob store")]
async fn a_blob_payload_without_a_blob_store_panics() {
    let (messenger, channel, _, _) = build_mqtt_messenger(true).await;
    let payload = messenger
        .ingress_payload(None, vec![1u8; messenger.max_body_bytes() + 1])
        .unwrap();
    publish_mqtt(&messenger, &channel, &payload, crate::IngressAppend::Always).await;
}

// --- Retained replay ---

/// A replay whose body repeats the newest row for its topic adds no row, text
/// or not.
#[tokio::test]
async fn a_repeated_body_payload_adds_no_row() {
    let (messenger, channel, _, _) = build_mqtt_messenger(true).await;
    for (ct, bytes) in [
        (None, &b"22.5"[..]),
        (Some("image/png"), &[0x89u8, 0x00][..]),
    ] {
        let first = messenger.ingress_payload(ct, bytes).unwrap();
        assert_eq!(
            publish_mqtt(&messenger, &channel, &first, crate::IngressAppend::Always).await,
            IngressOutcome::Appended
        );
        let replay = messenger.ingress_payload(ct, bytes).unwrap();
        assert_eq!(
            publish_mqtt(
                &messenger,
                &channel,
                &replay,
                crate::IngressAppend::UnlessRepeatsNewestForTopic
            )
            .await,
            IngressOutcome::Repeat
        );
    }
    assert_eq!(retained_message_count(&messenger).await, 2);
}

/// A retained replay arriving on a channel whose pre-upgrade rows the boot
/// pass evicted has no row to repeat: it is appended, carrying `retained`.
#[tokio::test]
async fn a_retained_replay_after_the_eviction_is_appended_as_retained() {
    let (messenger, channel, db, _) = build_mqtt_messenger(true).await;
    {
        let conn = db.lock().await;
        let pre_upgrade = format!(
            r#"{{"mqtt":{{"client_slug":"homeassistant","topic":"home/kitchen/state","qos":1,"received_at":"{}"}}}}"#,
            fixture_received_at().to_rfc3339()
        );
        conn.execute(
            "INSERT INTO messaging_messages
                 (uuid, channel_uuid, source, sender, body, urgency, publish_ts_ns, created_at,
                  envelope_type, retained_seq, transport)
             VALUES (X'01', ?1, 's', 'homeassistant', '22.5', 'normal', 0, 'now', 'mqtt', 1, ?2)",
            rusqlite::params![channel.uuid.as_bytes().to_vec(), pre_upgrade],
        )
        .unwrap();
        conn.execute(
            "UPDATE messaging_channels SET last_retained_seq = 1 WHERE uuid = ?1",
            rusqlite::params![channel.uuid.as_bytes().to_vec()],
        )
        .unwrap();
        brenn_messaging_store::db::run_messaging_migrations(&conn);
    }
    assert_eq!(
        retained_message_count(&messenger).await,
        0,
        "the boot pass evicted it"
    );

    let crate::TransportMeta::Mqtt(mut retained) = mqtt_transport() else {
        unreachable!("the fixture's transport is mqtt")
    };
    retained.retained = true;
    let replay = messenger.ingress_payload(None, b"22.5").unwrap();
    assert_eq!(
        messenger
            .publish_transport_ingress(
                Arc::clone(&channel),
                MQTT_ADDRESS,
                "homeassistant",
                &replay,
                crate::TransportMeta::Mqtt(retained.clone()),
                Urgency::Normal,
                crate::IngressAppend::UnlessRepeatsNewestForTopic,
            )
            .await,
        IngressOutcome::Appended
    );
    let stored = stored_envelopes(&messenger, &channel).await;
    assert_eq!(stored.len(), 1);
    assert_eq!(
        stored[0].transport,
        Some(crate::TransportMeta::Mqtt(retained))
    );
}

/// A replay that differs from the newest row for its topic is appended.
#[tokio::test]
async fn a_changed_body_payload_is_appended() {
    let (messenger, channel, _, _) = build_mqtt_messenger(true).await;
    let first = messenger.ingress_payload(None, b"22.5").unwrap();
    publish_mqtt(&messenger, &channel, &first, crate::IngressAppend::Always).await;
    let replay = messenger.ingress_payload(None, b"23.0").unwrap();
    assert_eq!(
        publish_mqtt(
            &messenger,
            &channel,
            &replay,
            crate::IngressAppend::UnlessRepeatsNewestForTopic
        )
        .await,
        IngressOutcome::Appended
    );
}

/// A replay whose blob payload repeats the newest row adds no row and writes
/// no blob; one of equal size and different bytes is appended.
#[tokio::test]
async fn a_repeated_blob_payload_adds_no_row_and_writes_no_blob() {
    let (messenger, channel, _dir) = mqtt_messenger_with_blobs(None).await;
    let len = messenger.max_body_bytes() * 2 + 3;
    let bytes: Vec<u8> = (0..len).map(|i| (i % 13) as u8).collect();
    let first = messenger.ingress_payload(None, bytes.clone()).unwrap();
    publish_mqtt(&messenger, &channel, &first, crate::IngressAppend::Always).await;
    drop(first);

    let replay = messenger.ingress_payload(None, bytes.clone()).unwrap();
    assert_eq!(
        publish_mqtt(
            &messenger,
            &channel,
            &replay,
            crate::IngressAppend::UnlessRepeatsNewestForTopic
        )
        .await,
        IngressOutcome::Repeat
    );
    assert_eq!(messenger.blob_store().unwrap().usage().sealed, 1);

    let mut changed = bytes.clone();
    changed[len - 1] ^= 0xFF;
    let replay = messenger.ingress_payload(None, changed.clone()).unwrap();
    assert_eq!(
        publish_mqtt(
            &messenger,
            &channel,
            &replay,
            crate::IngressAppend::UnlessRepeatsNewestForTopic
        )
        .await,
        IngressOutcome::Appended
    );
    assert_eq!(retained_message_count(&messenger).await, 2);
    let envelopes = stored_envelopes(&messenger, &channel).await;
    assert_eq!(payload_blob_bytes(&messenger, &envelopes[1]).await, changed);
}

/// Publishes `payload` as a retained replay carrying `transport`.
async fn replay_mqtt(
    messenger: &Arc<Messenger>,
    channel: &Arc<ChannelEntry>,
    payload: &IngressPayload,
    transport: crate::MqttTransport,
) -> IngressOutcome {
    messenger
        .publish_transport_ingress(
            Arc::clone(channel),
            MQTT_ADDRESS,
            "homeassistant",
            payload,
            crate::TransportMeta::Mqtt(transport),
            Urgency::Normal,
            crate::IngressAppend::UnlessRepeatsNewestForTopic,
        )
        .await
}

/// The fixture's MQTT transport as a retained replay delivers it: `retained`
/// set, at another QoS and receive time.
fn replayed_transport() -> crate::MqttTransport {
    let crate::TransportMeta::Mqtt(mut transport) = mqtt_transport() else {
        unreachable!("the fixture's transport is mqtt")
    };
    transport.retained = true;
    transport.qos = 0;
    transport.received_at = fixture_received_at() + chrono::Duration::seconds(60);
    transport
}

/// Each publisher property a replay changes, on an equal payload.
fn changed_publisher_properties() -> Vec<crate::MqttTransport> {
    let mut response_topic = replayed_transport();
    response_topic.response_topic = Some("home/kitchen/reply".to_owned());
    let mut correlation = replayed_transport();
    correlation.correlation_data_base64 = Some("AAH/".to_owned());
    let mut user_properties = replayed_transport();
    user_properties.user_properties = vec![("k".to_owned(), "v".to_owned())];
    vec![response_topic, correlation, user_properties]
}

/// A replay of an equal body payload repeats the newest row though its
/// `retained`, QoS and receive time differ; one whose Response Topic,
/// Correlation Data or user properties differ is appended, so the newest row
/// states the properties the broker now holds.
#[tokio::test]
async fn a_body_replay_with_changed_publisher_properties_is_appended() {
    let (messenger, channel, _, _) = build_mqtt_messenger(true).await;
    let first = messenger.ingress_payload(None, b"22.5").unwrap();
    publish_mqtt(&messenger, &channel, &first, crate::IngressAppend::Always).await;
    assert_eq!(
        replay_mqtt(&messenger, &channel, &first, replayed_transport()).await,
        IngressOutcome::Repeat
    );
    for (index, changed) in changed_publisher_properties().into_iter().enumerate() {
        assert_eq!(
            replay_mqtt(&messenger, &channel, &first, changed.clone()).await,
            IngressOutcome::Appended,
            "{changed:?}"
        );
        assert_eq!(retained_message_count(&messenger).await, index as i64 + 2);
        let stored = stored_envelopes(&messenger, &channel).await;
        assert_eq!(
            stored.last().unwrap().transport,
            Some(crate::TransportMeta::Mqtt(changed))
        );
    }
}

/// The same holds for a blob payload: equal bytes with changed publisher
/// properties are appended.
#[tokio::test]
async fn a_blob_replay_with_changed_publisher_properties_is_appended() {
    let (messenger, channel, _dir) = mqtt_messenger_with_blobs(None).await;
    let bytes: Vec<u8> = (0..messenger.max_body_bytes() + 7)
        .map(|i| (i % 11) as u8)
        .collect();
    let first = messenger.ingress_payload(None, bytes.clone()).unwrap();
    publish_mqtt(&messenger, &channel, &first, crate::IngressAppend::Always).await;
    let replay = messenger.ingress_payload(None, bytes.clone()).unwrap();
    assert_eq!(
        replay_mqtt(&messenger, &channel, &replay, replayed_transport()).await,
        IngressOutcome::Repeat
    );
    for (index, changed) in changed_publisher_properties().into_iter().enumerate() {
        let replay = messenger.ingress_payload(None, bytes.clone()).unwrap();
        assert_eq!(
            replay_mqtt(&messenger, &channel, &replay, changed.clone()).await,
            IngressOutcome::Appended,
            "{changed:?}"
        );
        assert_eq!(retained_message_count(&messenger).await, index as i64 + 2);
    }
}

/// A read of the newest row's blob that the store fails is not a repeat: the
/// replay is appended and the failure logged at `error`.
#[tokio::test]
#[tracing_test::traced_test]
async fn a_failed_read_of_the_compared_blob_appends_the_replay() {
    let (messenger, channel, dir) = mqtt_messenger_with_blobs(None).await;
    let bytes: Vec<u8> = (0..messenger.max_body_bytes() + 5)
        .map(|i| (i % 7) as u8)
        .collect();
    let first = messenger.ingress_payload(None, bytes.clone()).unwrap();
    publish_mqtt(&messenger, &channel, &first, crate::IngressAppend::Always).await;
    drop(first);
    let stored = stored_envelopes(&messenger, &channel).await;
    let name = brenn_envelope::AttachmentName::new(crate::PAYLOAD_ATTACHMENT).unwrap();
    let id = stored[0].attachments.get(&name).unwrap().id.clone();
    // A directory in the blob's place opens, and every read of it fails.
    let path = dir.path().join(id.as_str());
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();

    let replay = messenger.ingress_payload(None, bytes).unwrap();
    assert_eq!(
        replay_mqtt(&messenger, &channel, &replay, replayed_transport()).await,
        IngressOutcome::Appended
    );
    assert_eq!(retained_message_count(&messenger).await, 2);
    assert!(logs_contain("appending the replay"));
    assert!(logs_contain(id.as_str()));
    std::fs::remove_dir(&path).unwrap();
}

// --- The attach feed ---

/// An `mqtt:` messenger whose channel's one subscriber is the surface `wall`,
/// registered with a policy that covers delivery on the channel.
async fn build_surface_mqtt_messenger() -> (Arc<Messenger>, Arc<ChannelEntry>, Arc<CountingRouter>)
{
    let db = init_db_memory();
    let channel_uuid = mqtt_channel_uuid_from_address(MQTT_ADDRESS);
    let entry = Arc::new(ChannelEntry {
        uuid: channel_uuid,
        address: MQTT_ADDRESS.to_string(),
        description: None,
        resolved_channel: ResolvedChannel {
            send_rate: Default::default(),
            push_depth: Depth::Bounded(8),
            retain_depth: Depth::Bounded(8),
            standing_retain_depth: Depth::Bounded(8),
            noise: NoiseLevel::Silent,
            sink: Sink::Drop,
            wake_min: WakeMin::Normal,
            non_text: true,
            untyped_content_type: None,
        },
        subscribers: vec![SubscriberEntry {
            kind: SubscriberEntryKind::Surface("wall".to_string()),
            push_depth: Depth::Bounded(8),
            retain_depth: Depth::Bounded(8),
            noise: NoiseLevel::Silent,
            wake_min: None,
        }],
        transport_type: ChannelScheme::Mqtt,
        mount: None,
    });
    {
        let conn = db.lock().await;
        upsert_channels(&conn, std::slice::from_ref(&*entry));
    }
    let mut policy = brenn_lib::access::AppPolicy::default();
    policy
        .grants
        .insert(brenn_envelope::grants::AppCapability::MqttSubscribe);
    policy
        .acls
        .mqtt_subscribe
        .push(brenn_lib::access::acl::MqttMatcher {
            client: "homeassistant".to_string(),
            topic_filter: "home/+/state".to_string(),
        });
    let router = Arc::new(CountingRouter::default());
    let messenger = Messenger::new(
        db,
        Arc::new(MessagingDirectory::with_entries(vec![(*entry).clone()])),
        Arc::from("mqtt-test"),
        Arc::new(IndexMap::new()),
        Arc::clone(&router) as Arc<dyn WakeRouter>,
        MessagingGlobalConfig::default(),
    )
    .with_subscriber_registrations(crate::testutils::surface_registrations(
        [("wall".to_string(), policy)].into_iter().collect(),
    ));
    (messenger, entry, router)
}

/// A committed `mqtt:` row reaches the attached surface session when it
/// arrives, as the row a subscriber reads back out of retention: same id,
/// body, sender, scheme and transport metadata.
#[tokio::test]
async fn an_ingress_row_is_fed_to_an_attached_surface_session() {
    let (messenger, channel, router) = build_surface_mqtt_messenger().await;
    let payload = messenger.ingress_payload(None, b"22.5").unwrap();
    let outcome = publish_mqtt(&messenger, &channel, &payload, crate::IngressAppend::Always).await;
    assert_eq!(outcome, IngressOutcome::Appended);

    let fed = router.fed.lock().await.clone();
    assert_eq!(fed.len(), 1, "one row, fed once");
    let stored = stored_envelopes(&messenger, &channel).await;
    assert_eq!(stored.len(), 1);
    let (fed, stored) = (&fed[0], &stored[0]);
    assert_eq!(fed.message_id, stored.message_id);
    assert_eq!(fed.channel, MQTT_ADDRESS);
    assert_eq!(fed.sender, stored.sender);
    assert_eq!(fed.source, stored.source);
    assert_eq!(fed.body, stored.body);
    assert_eq!(fed.envelope_type, ChannelScheme::Mqtt);
    assert_eq!(fed.transport, Some(mqtt_transport()));
    assert_eq!(fed.transport, stored.transport);
    assert_eq!(fed.attachments, stored.attachments);
}

/// An over-cap payload is fed with its `payload` attachment, which opens to
/// the published bytes.
#[tokio::test]
async fn an_over_cap_ingress_payload_is_fed_with_its_attachment() {
    let (messenger, channel, router) = build_surface_mqtt_messenger().await;
    let (messenger, _dir) = install_blob_store(messenger).await;
    let bytes: Vec<u8> = (0..messenger.max_body_bytes() + 100)
        .map(|i| (i % 251) as u8)
        .collect();
    let payload = messenger
        .ingress_payload(Some("application/octet-stream"), bytes.clone())
        .unwrap();
    let outcome = publish_mqtt(&messenger, &channel, &payload, crate::IngressAppend::Always).await;
    assert_eq!(outcome, IngressOutcome::Appended);

    let fed = router.fed.lock().await.clone();
    assert_eq!(fed.len(), 1);
    assert_eq!(fed[0].transport, Some(mqtt_transport()));
    assert_eq!(payload_blob_bytes(&messenger, &fed[0]).await, bytes);
}

/// With no attached session holding the channel, nothing is fed; the row is
/// in retention for the next subscribe.
#[tokio::test]
async fn an_ingress_row_with_no_attached_session_is_not_fed() {
    let (messenger, channel, router) = build_surface_mqtt_messenger().await;
    router.no_attached_session.store(true, Ordering::SeqCst);
    let payload = messenger.ingress_payload(None, b"22.5").unwrap();
    publish_mqtt(&messenger, &channel, &payload, crate::IngressAppend::Always).await;
    assert!(router.fed.lock().await.is_empty());
    assert_eq!(retained_message_count(&messenger).await, 1);
}

/// A replay that repeats the newest row writes nothing and feeds nothing.
#[tokio::test]
async fn a_repeated_ingress_row_is_not_fed_again() {
    let (messenger, channel, router) = build_surface_mqtt_messenger().await;
    let payload = messenger.ingress_payload(None, b"22.5").unwrap();
    let append = crate::IngressAppend::UnlessRepeatsNewestForTopic;
    assert_eq!(
        publish_mqtt(&messenger, &channel, &payload, append).await,
        IngressOutcome::Appended
    );
    assert_eq!(
        publish_mqtt(&messenger, &channel, &payload, append).await,
        IngressOutcome::Repeat
    );
    assert_eq!(router.fed.lock().await.len(), 1);
}

/// A webhook channel's subscribers are conversations and components, none an
/// attacher, so its ingress feeds nothing.
#[tokio::test]
async fn a_webhook_ingress_row_feeds_no_attacher() {
    let (messenger, channel, _db, router) = build_webhook_messenger(true).await;
    let payload = messenger.ingress_payload(None, b"{}").unwrap();
    messenger
        .publish_transport_ingress(
            channel,
            "webhook:wh-test",
            "key1",
            &payload,
            webhook_transport(),
            Urgency::Normal,
            crate::IngressAppend::Always,
        )
        .await;
    assert!(router.fed.lock().await.is_empty());
}
