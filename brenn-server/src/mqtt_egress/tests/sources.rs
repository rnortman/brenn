//! A client with port channels beside its egress channel: how a port
//! channel's row becomes the reader's item, the head read across sources,
//! and the hub's per-client passes over every source.

use std::num::NonZeroU32;

use brenn_envelope::topic_template::TopicTemplate;
use brenn_envelope::{MqttPortOptions, PublishParameters};
use brenn_lib::mqtt::MqttLifetime;
use brenn_messaging_store::store::NewMessage;

use super::*;

const STATE: &str = "brenn:egress/mqtt/home/port/lamp/state";
const LEVEL: &str = "brenn:egress/mqtt/home/port/lamp/level";

/// `lamp`'s `state` port bound to `devices/{device}/state` on the client,
/// QoS 2, retained, a minute's lifetime, statuses to Bob's channel.
fn state_binding() -> MqttBoundOutput {
    MqttBoundOutput {
        client: CLIENT.to_string(),
        owner: brenn_lib::messaging::PortOwner::Consumer("lamp".to_string()),
        port: "state".to_string(),
        address: STATE.to_string(),
        template: TopicTemplate::parse("devices/{device}/state").unwrap(),
        qos: 2,
        retain: true,
        lifetime: MqttLifetime::Seconds(NonZeroU32::new(60).unwrap()),
        outcomes: Some(BOB_STATUS.to_string()),
        reply_topic: None,
    }
}

/// `lamp`'s `level` port bound to one topic, QoS 0, never expiring, no
/// outcomes.
fn level_binding() -> MqttBoundOutput {
    MqttBoundOutput {
        client: CLIENT.to_string(),
        owner: brenn_lib::messaging::PortOwner::Consumer("lamp".to_string()),
        port: "level".to_string(),
        address: LEVEL.to_string(),
        template: TopicTemplate::parse("lamp/level").unwrap(),
        qos: 0,
        retain: false,
        lifetime: MqttLifetime::Forever,
        outcomes: None,
        reply_topic: None,
    }
}

fn parameters(pairs: &[(&str, &str)]) -> PublishParameters {
    pairs
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

/// A port channel's message, as the component flush commits it: no
/// transport metadata unless its publisher stated options.
struct PortMessage<'a> {
    address: &'a str,
    sender: String,
    body: MessageBody,
    parameters: PublishParameters,
    attachments: HeldAttachments,
    publish_ts: DateTime<Utc>,
    transport: Option<TransportMeta>,
}

impl<'a> PortMessage<'a> {
    fn new(address: &'a str, body: &str, parameters: PublishParameters) -> Self {
        Self {
            address,
            sender: identity(BOB),
            body: MessageBody::text(body),
            parameters,
            attachments: HeldAttachments::none(),
            publish_ts: Utc::now(),
            transport: None,
        }
    }

    async fn commit(self, f: &Fixture) -> Uuid {
        f.messenger
            .store_for_address(self.address)
            .append(NewMessage {
                source: "test".to_string(),
                sender: self.sender,
                body: self.body,
                urgency: Urgency::Normal,
                envelope_type: ChannelScheme::Brenn,
                transport: self.transport,
                reply_to: None,
                delivery_deadline: None,
                impetus: None,
                publish_ts_ns: utc_to_ns(self.publish_ts),
                parameters: self.parameters,
                message_id: None,
                attachments: self.attachments,
            })
            .await
            .committed
            .message_uuid
    }
}

/// A `state` message for `device`.
fn state(device: &str, body: &str) -> PortMessage<'static> {
    PortMessage::new(STATE, body, parameters(&[("device", device)]))
}

fn unsendable(item: &EgressItem) -> (&EgressKey, &EgressMeta, &str) {
    match item {
        EgressItem::Unsendable { key, meta, reason } => (key, meta, reason),
        other => panic!("expected an unsendable item, got {other:?}"),
    }
}

#[tokio::test]
async fn a_port_channel_message_is_sent_with_the_bindings_options() {
    let f = Fixture::with_bound(&[state_binding()]).await;
    let bus = f.hub.open(CLIENT).await.bus;
    let id = state("porch", "on").commit(&f).await;

    let head = bus.unhanded(10).await;
    assert_eq!(ids(&head), vec![id]);
    let sent = message(&head[0]);
    assert_eq!(sent.key.channel, STATE);
    assert_eq!(sent.sender, identity(BOB));
    assert_eq!(sent.payload.as_ref(), b"on");
    let publish = &sent.publish;
    assert_eq!(publish.client_slug, CLIENT);
    assert_eq!(publish.topic, "devices/porch/state");
    assert_eq!(publish.qos, 2);
    assert!(publish.retain);
    assert_eq!(publish.status_to.as_deref(), Some(BOB_STATUS));
    assert_eq!(publish.content_type, None, "untyped text sends none");
    assert_eq!(publish.response_topic, None);

    let envelope = &f
        .messenger
        .store_for_address(STATE)
        .unseen_head(&f.hub.participant, Depth::Bounded(WINDOW), 1)
        .await
        .unwrap()[0]
        .1;
    assert_eq!(
        publish.expires,
        MqttExpiry::At(envelope.publish_ts + chrono::Duration::seconds(60)),
        "a message never parked expires its lifetime after its commit"
    );
    assert_eq!(bus.advance(&sent.key).await, Advanced::Moved);
    assert!(bus.unhanded(10).await.is_empty());
}

#[tokio::test]
async fn a_released_message_expires_its_lifetime_after_its_release_time() {
    let f = Fixture::with_bound(&[state_binding()]).await;
    let _bus = f.hub.open(CLIENT).await.bus;
    state("porch", "on").commit(&f).await;
    let head = f
        .messenger
        .store_for_address(STATE)
        .unseen_head(&f.hub.participant, Depth::Bounded(WINDOW), 1)
        .await
        .unwrap();
    let released = head[0].1.publish_ts + chrono::Duration::seconds(300);
    let envelope = MessageEnvelope {
        deferred_until: Some(released),
        ..MessageEnvelope::clone(&head[0].1)
    };
    let sources = f.hub.sources_of(CLIENT);
    let (publish, missing) = sources[1].publish(&envelope);
    assert_eq!(missing, None);
    assert_eq!(
        publish.expires,
        MqttExpiry::At(released + chrono::Duration::seconds(60))
    );

    let forever = Source {
        binding: Some(Arc::new(level_binding())),
        ..sources[1].clone()
    };
    assert_eq!(forever.publish(&envelope).0.expires, MqttExpiry::Never);
}

#[tokio::test]
async fn a_typed_body_and_a_blob_give_their_own_content_types() {
    let f = Fixture::with_bound(&[state_binding()]).await;
    let bus = f.hub.open(CLIENT).await.bus;
    let typed = PortMessage {
        body: MessageBody::from_parts(Some("application/json"), b"{\"on\":true}").unwrap(),
        ..state("porch", "")
    }
    .commit(&f)
    .await;
    let blob = seal_blob(&f.messenger, b"a blob payload");
    let attached = PortMessage {
        attachments: held(&[("payload", &blob)]),
        ..state("porch", "")
    }
    .commit(&f)
    .await;
    drop(blob);

    let head = bus.unhanded(10).await;
    assert_eq!(ids(&head), vec![typed, attached]);
    assert_eq!(
        message(&head[0]).publish.content_type.as_deref(),
        Some("application/json")
    );
    assert_eq!(message(&head[0]).payload.as_ref(), b"{\"on\":true}");
    assert_eq!(
        message(&head[1]).publish.content_type.as_deref(),
        Some("application/octet-stream"),
        "the blob's content type, as sealed"
    );
    assert_eq!(message(&head[1]).payload.as_ref(), b"a blob payload");
}

#[tokio::test]
async fn each_message_the_session_cannot_carry_is_unsendable_with_its_reason() {
    let f = Fixture::with_bound(&[state_binding()]).await;
    let bus = f.hub.open(CLIENT).await.bus;
    let one = seal_blob(&f.messenger, b"one");
    let two = seal_blob(&f.messenger, b"two");
    let big = seal_blob(&f.messenger, &[7u8; PAYLOAD_CAP as usize + 1]);
    let both = PortMessage {
        attachments: held(&[("payload", &one)]),
        ..state("porch", "and a body")
    }
    .commit(&f)
    .await;
    let several = PortMessage {
        attachments: held(&[("payload", &one), ("extra", &two)]),
        ..state("porch", "")
    }
    .commit(&f)
    .await;
    let over_inline = state("porch", &"x".repeat(PAYLOAD_CAP as usize + 1))
        .commit(&f)
        .await;
    let over_blob = PortMessage {
        attachments: held(&[("payload", &big)]),
        ..state("porch", "")
    }
    .commit(&f)
    .await;

    let head = bus.unhanded(10).await;
    assert_eq!(ids(&head), vec![both, several, over_inline, over_blob]);
    let reasons: Vec<&str> = head.iter().map(|item| unsendable(item).2).collect();
    assert!(
        reasons[0].contains("a body and an attachment"),
        "{}",
        reasons[0]
    );
    assert!(reasons[1].contains("2 attachments"), "{}", reasons[1]);
    let over = format!(
        "{} bytes, over the client's outbound payload cap of {PAYLOAD_CAP} bytes",
        PAYLOAD_CAP + 1
    );
    assert!(reasons[2].contains(&over), "{}", reasons[2]);
    assert!(reasons[3].contains(&over), "{}", reasons[3]);
    let (key, meta, _) = unsendable(&head[0]);
    assert_eq!(key.channel, STATE);
    assert_eq!(meta.topic, "devices/porch/state");
    assert_eq!(meta.qos, 2);
    assert_eq!(meta.status_to.as_deref(), Some(BOB_STATUS));
    drop((one, two, big));
}

#[tokio::test]
async fn a_placeholder_the_parameters_do_not_name_is_unsendable_under_the_template() {
    let f = Fixture::with_bound(&[state_binding()]).await;
    let bus = f.hub.open(CLIENT).await.bus;
    let id = PortMessage::new(STATE, "on", parameters(&[("room", "porch")]))
        .commit(&f)
        .await;

    let head = bus.unhanded(10).await;
    let (_, meta, reason) = unsendable(&head[0]);
    assert_eq!(meta.id, id);
    assert_eq!(
        meta.topic, "devices/{device}/state",
        "the template as written"
    );
    assert!(reason.contains("`device`"), "{reason}");
}

/// `state_binding` with a reply topic of its own parameter.
fn replying_binding() -> MqttBoundOutput {
    MqttBoundOutput {
        reply_topic: Some(TopicTemplate::parse("devices/{device}/reply").unwrap()),
        ..state_binding()
    }
}

#[tokio::test]
async fn the_bindings_reply_topic_is_rendered_as_the_response_topic() {
    let f = Fixture::with_bound(&[replying_binding()]).await;
    let bus = f.hub.open(CLIENT).await.bus;
    let id = state("porch", "on").commit(&f).await;

    let head = bus.unhanded(10).await;
    assert_eq!(ids(&head), vec![id]);
    let publish = &message(&head[0]).publish;
    assert_eq!(publish.topic, "devices/porch/state");
    assert_eq!(
        publish.response_topic.as_deref(),
        Some("devices/porch/reply")
    );
}

#[tokio::test]
async fn a_reply_topic_placeholder_the_parameters_do_not_name_is_unsendable() {
    let f = Fixture::with_bound(&[state_binding()]).await;
    let bus = f.hub.open(CLIENT).await.bus;
    let id = state("porch", "on").commit(&f).await;
    // The message was published under a binding whose reply topic it could
    // render; the rebind's names a parameter it does not carry.
    f.hub.rebind(MqttBoundOutput {
        reply_topic: Some(TopicTemplate::parse("devices/{room}/reply").unwrap()),
        ..state_binding()
    });

    let head = bus.unhanded(10).await;
    let (_, meta, reason) = unsendable(&head[0]);
    assert_eq!(meta.id, id);
    assert_eq!(
        meta.topic, "devices/porch/state",
        "the topic itself renders"
    );
    assert_eq!(
        reason,
        "its parameters name no `room`, which the binding's reply topic uses"
    );
}

#[tokio::test]
async fn sources_are_read_each_in_order_and_interleaved_by_sendable_time() {
    let f = Fixture::with_bound(&[state_binding(), level_binding()]).await;
    let bus = f.hub.open(CLIENT).await.bus;
    // Every port message is stamped before the client channel's, committed
    // now.
    let t0 = Utc::now() - chrono::Duration::seconds(10);
    let at = |s: i64| t0 + chrono::Duration::seconds(s);
    let level_1 = PortMessage {
        publish_ts: at(1),
        ..PortMessage::new(LEVEL, "1", PublishParameters::new())
    }
    .commit(&f)
    .await;
    let state_1 = PortMessage {
        publish_ts: at(2),
        ..state("porch", "a")
    }
    .commit(&f)
    .await;
    let level_2 = PortMessage {
        publish_ts: at(3),
        ..PortMessage::new(LEVEL, "2", PublishParameters::new())
    }
    .commit(&f)
    .await;
    let client = f.commit(b"stated", HeldAttachments::none()).await;
    // Committed after `client` and stamped earlier: a source's own order is
    // its channel's, whatever the times say.
    let state_2 = PortMessage {
        publish_ts: at(0),
        ..state("porch", "b")
    }
    .commit(&f)
    .await;

    assert_eq!(
        ids(&bus.unhanded(10).await),
        vec![level_1, state_1, state_2, level_2, client]
    );
    assert_eq!(
        ids(&bus.unhanded(2).await),
        vec![level_1, state_1],
        "the limit is over every source together"
    );
    let first = bus.unhanded(1).await;
    assert_eq!(bus.advance(&message(&first[0]).key).await, Advanced::Moved);
    assert_eq!(
        ids(&bus.unhanded(10).await),
        vec![state_1, state_2, level_2, client],
        "the advance moved only its own source"
    );
    assert_eq!(bus.window_depth(), Some(WINDOW as usize));
}

#[tokio::test]
#[should_panic(expected = "a channel it does not read")]
async fn an_advance_on_a_channel_the_client_does_not_read_panics() {
    let f = Fixture::with_bound(&[state_binding()]).await;
    let bus = f.hub.open(CLIENT).await.bus;
    let _ = bus
        .advance(&EgressKey {
            channel: "brenn:egress/mqtt/home/port/lamp/other".to_string(),
            seq: MessageSeq(1),
        })
        .await;
}

#[tokio::test]
async fn a_fresh_position_on_a_port_channel_skips_what_it_retains() {
    let f = Fixture::with_bound(&[state_binding()]).await;
    state("porch", "old").commit(&f).await;

    let opened = f.hub.open(CLIENT).await;
    assert!(!opened.resumed);
    assert!(opened.bus.unhanded(10).await.is_empty());
    let later = state("porch", "new").commit(&f).await;
    assert_eq!(ids(&opened.bus.unhanded(10).await), vec![later]);
}

#[tokio::test]
async fn the_restart_pass_tells_the_outcomes_channel_of_a_port_message() {
    let f = Fixture::with_bound(&[state_binding(), level_binding()]).await;
    let bus = f.hub.open(CLIENT).await.bus;
    state("porch", "on").commit(&f).await;
    PortMessage::new(LEVEL, "3", PublishParameters::new())
        .commit(&f)
        .await;
    for item in bus.unhanded(10).await {
        assert_eq!(bus.advance(&message(&item).key).await, Advanced::Moved);
    }

    assert_eq!(f.hub.tell_restarted(CLIENT, 42).await, 1);
    let bodies = f.bodies().await;
    assert_eq!(bodies.len(), 1, "{bodies:?}");
    assert!(
        matches!(
            &bodies[0],
            delivery::StatusBody::Restarted(restarted) if restarted.found_at_ms == 42
        ),
        "{bodies:?}"
    );
}

#[tokio::test]
async fn close_reports_what_every_source_held() {
    let f = Fixture::with_bound(&[state_binding(), level_binding()]).await;
    let _bus = f.hub.open(CLIENT).await.bus;
    let named = state("porch", "on").commit(&f).await;
    PortMessage::new(LEVEL, "3", PublishParameters::new())
        .commit(&f)
        .await;
    f.commit_n(1).await;

    f.hub.close(CLIENT).await;
    let statuses = f.statuses().await;
    assert_eq!(statuses.len(), 1, "{statuses:?}");
    assert_eq!(statuses[0].message_id, named);
    assert_eq!(
        statuses[0].kind,
        delivery::DeliveryKind::Dropped {
            cause: delivery::DeliveryDropCause::Removed
        }
    );
    assert_eq!(
        statuses[0].mqtt.as_ref().unwrap().topic,
        "devices/porch/state"
    );
    let alerts = f.alerts().await;
    assert_eq!(alerts.len(), 1, "{alerts:?}");
    assert!(alerts[0].1.contains("2 message(s)"), "{}", alerts[0].1);
    assert!(
        f.hub.sources_of(CLIENT).len() == 1,
        "the client's bound outputs are forgotten with it"
    );
}

#[tokio::test]
async fn the_overflow_is_summed_over_the_sources() {
    let f = Fixture::with_bound(&[level_binding()]).await;
    let bus = f.hub.open(CLIENT).await.bus;
    f.commit_n(WINDOW as usize + 1).await;
    for i in 0..WINDOW + 2 {
        PortMessage::new(LEVEL, &i.to_string(), PublishParameters::new())
            .commit(&f)
            .await;
    }
    for _ in 0..2 {
        let head = bus.unhanded(10).await;
        let keys: Vec<EgressKey> = head.iter().map(|item| message(item).key.clone()).collect();
        let client_key = keys.iter().find(|key| key.channel == ADDRESS).unwrap();
        let level_key = keys.iter().find(|key| key.channel == LEVEL).unwrap();
        assert_eq!(bus.advance(client_key).await, Advanced::Moved);
        assert_eq!(bus.advance(level_key).await, Advanced::Moved);
    }
    assert_eq!(f.hub.counts(CLIENT).overflow, 1 + 2);
}

#[tokio::test]
async fn a_source_opened_under_a_running_reader_joins_its_head_read() {
    let f = Fixture::with_channels(&[state_binding(), level_binding()], &[state_binding()]).await;
    let bus = f.hub.open(CLIENT).await.bus;
    PortMessage::new(LEVEL, "old", PublishParameters::new())
        .commit(&f)
        .await;
    assert_eq!(f.hub.sources_of(CLIENT).len(), 2);

    f.hub.open_source(level_binding()).await;
    assert_eq!(f.hub.sources_of(CLIENT).len(), 3);
    assert!(
        bus.unhanded(10).await.is_empty(),
        "a fresh position skips what an earlier binding left"
    );
    let later = PortMessage::new(LEVEL, "new", PublishParameters::new())
        .commit(&f)
        .await;
    let head = bus.unhanded(10).await;
    assert_eq!(ids(&head), vec![later]);
    assert_eq!(message(&head[0]).publish.topic, "lamp/level");
    assert_eq!(bus.advance(&message(&head[0]).key).await, Advanced::Moved);
}

#[tokio::test]
async fn a_source_of_a_client_not_yet_open_is_attached_by_its_open() {
    let f = Fixture::with_channels(&[state_binding()], &[]).await;
    f.hub.open_source(state_binding()).await;
    state("porch", "old").commit(&f).await;

    let opened = f.hub.open(CLIENT).await;
    assert!(
        opened.bus.unhanded(10).await.is_empty(),
        "the position is created by the open, which skips what the channel held"
    );
    let later = state("porch", "new").commit(&f).await;
    assert_eq!(ids(&opened.bus.unhanded(10).await), vec![later]);
}

#[tokio::test]
#[should_panic(expected = "opened twice")]
async fn opening_a_source_the_hub_reads_panics() {
    let f = Fixture::with_bound(&[state_binding()]).await;
    f.hub.open_source(state_binding()).await;
}

#[tokio::test]
async fn closing_one_source_reports_what_it_held_and_leaves_the_others() {
    let f = Fixture::with_bound(&[state_binding(), level_binding()]).await;
    let bus = f.hub.open(CLIENT).await.bus;
    let named = state("porch", "on").commit(&f).await;
    let level = PortMessage::new(LEVEL, "3", PublishParameters::new())
        .commit(&f)
        .await;
    let client = f.commit_n(1).await;

    f.hub.close_source(STATE).await;
    let statuses = f.statuses().await;
    assert_eq!(statuses.len(), 1, "{statuses:?}");
    assert_eq!(statuses[0].message_id, named);
    assert_eq!(
        statuses[0].kind,
        delivery::DeliveryKind::Dropped {
            cause: delivery::DeliveryDropCause::Removed
        }
    );
    assert!(f.alerts().await.is_empty(), "a told message raises nothing");
    assert_eq!(f.hub.sources_of(CLIENT).len(), 2);

    let head = bus.unhanded(10).await;
    let mut read = ids(&head);
    read.sort();
    let mut expected = vec![level, client[0]];
    expected.sort();
    assert_eq!(read, expected, "the other sources are still read");
    for item in &head {
        assert_eq!(bus.advance(&message(item).key).await, Advanced::Moved);
    }
}

#[tokio::test]
async fn closing_a_source_reports_an_unnamed_message_by_count() {
    let f = Fixture::with_bound(&[level_binding()]).await;
    let _bus = f.hub.open(CLIENT).await.bus;
    for i in 0..2 {
        PortMessage::new(LEVEL, &i.to_string(), PublishParameters::new())
            .commit(&f)
            .await;
    }

    f.hub.close_source(LEVEL).await;
    assert!(f.statuses().await.is_empty());
    let alerts = f.alerts().await;
    assert_eq!(alerts.len(), 1, "{alerts:?}");
    assert!(alerts[0].1.contains("2 message(s)"), "{}", alerts[0].1);
    assert!(
        alerts[0]
            .1
            .contains(&format!("the binding of port channel {LEVEL} was removed")),
        "the alert names the binding: {}",
        alerts[0].1
    );
    assert!(
        !alerts[0].1.contains("the client was removed"),
        "the client stays: {}",
        alerts[0].1
    );
}

#[tokio::test]
async fn an_advance_over_a_message_of_a_closed_source_answers_closed() {
    let f = Fixture::with_bound(&[state_binding(), level_binding()]).await;
    let bus = f.hub.open(CLIENT).await.bus;
    let id = state("porch", "on").commit(&f).await;
    let level = PortMessage::new(LEVEL, "3", PublishParameters::new())
        .commit(&f)
        .await;
    let head = bus.unhanded(10).await;
    let key_of = |id: Uuid| {
        head.iter()
            .map(message)
            .find(|sent| sent.id == id)
            .unwrap()
            .key
            .clone()
    };

    f.hub.close_source(STATE).await;
    assert_eq!(bus.advance(&key_of(id)).await, Advanced::Closed);
    assert_eq!(bus.advance(&key_of(level)).await, Advanced::Moved);
    let statuses = f.statuses().await;
    assert_eq!(
        statuses.len(),
        1,
        "the close reported it, once: {statuses:?}"
    );
    assert_eq!(statuses[0].message_id, id);
}

#[tokio::test]
async fn a_rebind_applies_to_a_message_still_on_the_channel() {
    let f = Fixture::with_bound(&[state_binding()]).await;
    let bus = f.hub.open(CLIENT).await.bus;
    state("porch", "on").commit(&f).await;

    f.hub.rebind(MqttBoundOutput {
        template: TopicTemplate::parse("lamps/{device}").unwrap(),
        qos: 0,
        retain: false,
        outcomes: None,
        ..state_binding()
    });
    let head = bus.unhanded(10).await;
    let publish = &message(&head[0]).publish;
    assert_eq!(publish.topic, "lamps/porch");
    assert_eq!(publish.qos, 0);
    assert!(!publish.retain);
    assert_eq!(publish.status_to, None);
    assert_eq!(
        f.hub.sources_of(CLIENT)[1].binding.as_ref().unwrap().qos,
        0,
        "a later open reads the new options too"
    );
}

#[tokio::test]
#[should_panic(expected = "names another port")]
async fn a_rebind_naming_another_port_panics() {
    let f = Fixture::with_bound(&[state_binding()]).await;
    f.hub.rebind(MqttBoundOutput {
        port: "level".to_string(),
        ..state_binding()
    });
}

// ── Options a publisher on a typed port stated ──────────────────────────

fn stated(options: MqttPortOptions) -> Option<TransportMeta> {
    Some(TransportMeta::MqttPortPublish(options))
}

fn seconds(n: u32) -> MqttLifetime {
    MqttLifetime::Seconds(NonZeroU32::new(n).unwrap())
}

/// `state`'s message as committed and held at the head, with `transport`
/// and `deferred_until` laid over it.
async fn held_state(
    f: &Fixture,
    transport: Option<TransportMeta>,
    deferred_until: Option<DateTime<Utc>>,
) -> MessageEnvelope {
    state("porch", "on").commit(f).await;
    let head = f
        .messenger
        .store_for_address(STATE)
        .unseen_head(&f.hub.participant, Depth::Bounded(WINDOW), 10)
        .await
        .unwrap();
    MessageEnvelope {
        transport,
        deferred_until,
        ..MessageEnvelope::clone(&head.last().unwrap().1)
    }
}

/// Each option the publisher stated replaces the binding's, one at a time,
/// against a binding that states the opposite; what it did not state is the
/// binding's.
#[tokio::test]
async fn each_stated_option_replaces_the_bindings_and_no_other() {
    let f = Fixture::with_bound(&[state_binding()]).await;
    let _bus = f.hub.open(CLIENT).await.bus;
    let sources = f.hub.sources_of(CLIENT);
    let source = &sources[1];

    let envelope = held_state(&f, None, None).await;
    let from = envelope.publish_ts;
    let minute = MqttExpiry::At(from + chrono::Duration::seconds(60));
    for (options, qos, retain, expires) in [
        (MqttPortOptions::default(), 2, true, minute),
        (
            MqttPortOptions {
                qos: Some(0),
                ..Default::default()
            },
            0,
            true,
            minute,
        ),
        (
            MqttPortOptions {
                retain: Some(false),
                ..Default::default()
            },
            2,
            false,
            minute,
        ),
        (
            MqttPortOptions {
                lifetime: Some(MqttLifetime::Forever),
                ..Default::default()
            },
            2,
            true,
            MqttExpiry::Never,
        ),
    ] {
        let envelope = MessageEnvelope {
            transport: stated(options),
            ..envelope.clone()
        };
        let (publish, unsendable) = source.publish(&envelope);
        assert_eq!(unsendable, None);
        assert_eq!(
            (publish.qos, publish.retain, publish.expires),
            (qos, retain, expires),
            "{options:?}"
        );
        assert_eq!(publish.topic, "devices/porch/state", "{options:?}");
        assert_eq!(
            publish.status_to.as_deref(),
            Some(BOB_STATUS),
            "{options:?}"
        );
    }

    let never = Source {
        binding: Some(Arc::new(MqttBoundOutput {
            address: STATE.to_string(),
            port: "state".to_string(),
            ..level_binding()
        })),
        ..source.clone()
    };
    let all = MqttPortOptions {
        qos: Some(1),
        retain: Some(true),
        lifetime: Some(seconds(30)),
    };
    let (publish, _) = never.publish(&MessageEnvelope {
        transport: stated(all),
        ..envelope.clone()
    });
    assert_eq!(
        (publish.qos, publish.retain, publish.expires),
        (
            1,
            true,
            MqttExpiry::At(from + chrono::Duration::seconds(30))
        )
    );
}

/// A stated lifetime counts from the release time of a parked message, as the
/// binding's does.
#[tokio::test]
async fn a_stated_lifetime_counts_from_the_release_time() {
    let f = Fixture::with_bound(&[state_binding()]).await;
    let _bus = f.hub.open(CLIENT).await.bus;
    let released = Utc::now() + chrono::Duration::seconds(300);
    let envelope = held_state(
        &f,
        stated(MqttPortOptions {
            lifetime: Some(seconds(10)),
            ..Default::default()
        }),
        Some(released),
    )
    .await;
    let (publish, _) = f.hub.sources_of(CLIENT)[1].publish(&envelope);
    assert_eq!(
        publish.expires,
        MqttExpiry::At(released + chrono::Duration::seconds(10))
    );
}

/// A rebind between the publish and the hand-off changes the options the
/// publisher left to the binding and not the ones it stated.
#[tokio::test]
async fn a_rebind_changes_the_unstated_options_and_not_the_stated() {
    let f = Fixture::with_bound(&[state_binding()]).await;
    let bus = f.hub.open(CLIENT).await.bus;
    PortMessage {
        transport: stated(MqttPortOptions {
            qos: Some(1),
            lifetime: Some(MqttLifetime::Forever),
            ..Default::default()
        }),
        ..state("porch", "on")
    }
    .commit(&f)
    .await;

    f.hub.rebind(MqttBoundOutput {
        qos: 0,
        retain: false,
        lifetime: MqttLifetime::Seconds(NonZeroU32::new(5).unwrap()),
        ..state_binding()
    });
    let head = bus.unhanded(10).await;
    let publish = &message(&head[0]).publish;
    assert_eq!(publish.qos, 1, "stated");
    assert_eq!(publish.expires, MqttExpiry::Never, "stated");
    assert!(!publish.retain, "the new binding's");
}

/// The stated options ride beside the binding's reply topic.
#[tokio::test]
async fn stated_options_are_sent_with_the_bindings_reply_topic() {
    let f = Fixture::with_bound(&[replying_binding()]).await;
    let _bus = f.hub.open(CLIENT).await.bus;
    let envelope = held_state(
        &f,
        stated(MqttPortOptions {
            qos: Some(0),
            ..Default::default()
        }),
        None,
    )
    .await;
    let (publish, _) = f.hub.sources_of(CLIENT)[1].publish(&envelope);
    assert_eq!(publish.qos, 0);
    assert_eq!(
        publish.response_topic.as_deref(),
        Some("devices/porch/reply")
    );
}

#[tokio::test]
#[should_panic(expected = "not the options of a port publish")]
async fn a_port_channel_row_with_a_foreign_transport_panics() {
    let f = Fixture::with_bound(&[state_binding()]).await;
    let _bus = f.hub.open(CLIENT).await.bus;
    let envelope = held_state(
        &f,
        Some(TransportMeta::MqttPublish(super::transport(
            "devices/porch/state",
        ))),
        None,
    )
    .await;
    f.hub.sources_of(CLIENT)[1].publish(&envelope);
}
