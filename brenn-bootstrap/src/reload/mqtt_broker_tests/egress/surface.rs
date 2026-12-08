//! A component placed on a surface with its ports bound to MQTT, against the
//! real broker, in both directions.
//!
//! The page is stood in for at the server's edge, where a real session meets
//! the bus: an attach session registered on the surface and holding the
//! `mqtt:` channel stands in for a subscribed page, and the messenger's
//! attacher publish, under the surface's scope and the instance's
//! attribution, for a page publishing on its bound output. What a frame on the
//! wire turns into at that edge is the attach server's own suites' business.

use std::time::Duration;

use rumqttc::mqttbytes::QoS;
use tokio::sync::mpsc;
use uuid::Uuid;

use brenn_attach_server::registry::{
    AttachSessionGuard, AttachSessionHandle, PUSH_QUEUE_FRAMES, SessionCaps, SessionPush,
};
use brenn_envelope::TransportMeta;
use brenn_envelope::delivery::{DeliveryDropCause, DeliveryKind};
use brenn_lib::messaging::{AttachScope, PortOwner, mqtt_port_channel_address};
use brenn_messaging::config_reload::{Outcome, ReloadStatus};
use brenn_messaging::{AttachBatchPublish, MissingChannelPosture, PublishResult, Urgency};
use brenn_messaging_store::blob::HeldAttachments;
use brenn_mqtt::broker_gate;
use brenn_mqtt::state::ConnectorHealthLabel;
use brenn_mqtt::test_support::{
    BrokerHarness, await_puback, certs, direct_publisher_acked, wait_for_health,
};

use super::super::super::driver::TriggerSource;
use super::super::super::driver::tests::{
    BootFixture, Booted, READER, SHELL_PLANE_BINDINGS, SHELL_PLANE_PORTS, Tree, boot_with,
    description_channels, document,
};
use super::super::{
    BROKER_WAIT_SECS, CLIENT, await_filter_at_broker, await_unsubscribe_at_broker, trusted_ca,
};
use super::{
    TOPIC_PREFIX, await_statuses, client_block, egress_alerts, expiry_of, kinds, next_publish,
    status_channel, statuses, subscriber, whole_seconds_from_now, window,
};

/// The surface every case declares.
pub(super) const SURFACE: &str = "desk";

/// The instance placed on [`SURFACE`].
const INSTANCE: &str = "lamp";

/// The kind [`INSTANCE`]'s class ships as.
const KIND: &str = "lamp";

/// The lifetime the bound output states, in seconds.
const LIFETIME_SECS: u16 = 20;

/// The topic `state` is bound to, when it is bound to MQTT.
fn state_topic() -> String {
    format!("{TOPIC_PREFIX}/surface/state")
}

/// The topic `command` is bound to, when it is bound to MQTT.
fn command_topic() -> String {
    format!("{TOPIC_PREFIX}/surface/set")
}

/// The Response Topic `command`'s binding states.
fn reply_topic() -> String {
    format!("{TOPIC_PREFIX}/surface/reply")
}

/// `state`'s `mqtt:` address.
fn state_address() -> String {
    format!("mqtt:{CLIENT}:{}", state_topic())
}

/// The port channel `command`'s binding creates.
fn port_channel() -> String {
    mqtt_port_channel_address(
        CLIENT,
        &PortOwner::Surface {
            surface: SURFACE.to_string(),
            instance: INSTANCE.to_string(),
        },
        "command",
    )
}

/// The words [`INSTANCE`]'s class requires and is granted: the DOM pair the
/// surface's one chrome instance holds, and what the byte-carrying fixture
/// artifact imports.
const WORDS: &str = "ports, calls, dom, page-dom";

/// The class [`INSTANCE`] runs: one input and one output.
fn class_spec() -> String {
    format!(
        "component Lamp {{\n    {}\n    in state;\n    out command;\n{SHELL_PLANE_PORTS}}}\n",
        brenn_dsl::fixture_text::processor_header(WORDS),
    )
}

/// The two surface trees a case serves from: brenn's own, holding the kernel,
/// and a bundle holding the kinds the case installs.
pub(super) struct Assets {
    kernel: tempfile::TempDir,
    bundle: tempfile::TempDir,
}

impl Assets {
    pub(super) fn new() -> Self {
        Self {
            kernel: tempfile::tempdir().expect("brenn's own surface tree"),
            bundle: tempfile::tempdir().expect("a bundle surface tree"),
        }
    }
}

/// Install `kind` under the class `spec`, in the module root and in `assets`'
/// bundle: built from the fixture `artifact` and its import profile when one
/// is named; a string-contract build with no imports otherwise.
pub(super) fn install_kind(
    tree: &Tree,
    assets: &Assets,
    kind: &str,
    spec: &str,
    artifact: Option<&str>,
) {
    let modules = tree.modules();
    std::fs::create_dir_all(&modules).expect("a module root");
    std::fs::write(modules.join(format!("{kind}.brenn")), spec)
        .expect("the class module is writable");
    let (bytes, imports) = match artifact {
        Some(artifact) => {
            let staged = tempfile::tempdir().expect("a staging dir");
            let path = staged.path().join(artifact);
            let bytes = crate::consumers::fixture_artifact(artifact);
            std::fs::write(&path, &bytes).expect("stage the artifact");
            (bytes, brenn_wasm::processor_component_imports(&path))
        }
        None => (
            format!("component-bytes-for-{kind}").into_bytes(),
            Vec::new(),
        ),
    };
    brenn_surface_server::test_fixtures::write_processor_tree_from_bytes(
        assets.bundle.path(),
        kind,
        &bytes,
        spec.as_bytes(),
        imports,
        true,
        |_| {},
    );
}

/// Install [`KIND`]: built against the byte-carrying contract, from the
/// `processor-bytes-test` fixture artifact, when `bytes`; a string-contract
/// build otherwise.
fn install_lamp(tree: &Tree, assets: &Assets, bytes: bool) {
    install_kind(
        tree,
        assets,
        KIND,
        &class_spec(),
        bytes.then_some("brenn_processor_bytes_test.wasm"),
    );
}

/// Where the two ports are bound.
struct Bindings {
    /// `state` reads [`state_topic`] when set, the channel `feed` when not.
    state_on_mqtt: bool,
    /// `command` publishes to [`command_topic`] at this QoS when set, to the
    /// channel `sink` when not.
    command_qos: Option<u8>,
}

/// The channels `feed` and `sink`, which a placed instance's ports not bound
/// to MQTT read and publish.
pub(super) const FEED_AND_SINK: &str = r#"channel feed at "brenn:surface-feed" {
    push_depth = 1;
    retain_depth = 4;
    standing_retain_depth = 4;
}

channel sink at "brenn:surface-sink" {
    push_depth = 1;
    retain_depth = 4;
    standing_retain_depth = 4;
}
"#;

/// A document declaring client `ha` at `port`, the status channel, and
/// [`SURFACE`] with [`INSTANCE`] placed on it, its ports bound as `bindings`
/// says. The MQTT output states every option: retained, [`LIFETIME_SECS`],
/// outcomes to the status channel, replies to [`reply_topic`].
fn surface_document(port: u16, ca_file: &std::path::Path, bindings: &Bindings) -> String {
    let state = if bindings.state_on_mqtt {
        format!(
            "in state <- \"{}\" {{ push_depth = 1; retain_depth = 4; }}",
            state_address()
        )
    } else {
        "in state <- feed { push_depth = 1; }".to_string()
    };
    let command = match bindings.command_qos {
        Some(qos) => format!(
            "out command -> \"mqtt:{CLIENT}:{topic}\" {{\n            qos = {qos};\n            \
             retain = true;\n            lifetime_secs = {LIFETIME_SECS};\n            \
             outcomes = status;\n            reply_topic = \"{reply}\";\n        }}",
            topic = command_topic(),
            reply = reply_topic(),
        ),
        None => "out command -> sink;".to_string(),
    };
    let body = format!(
        r#"{client}
{status}
{descriptions}{FEED_AND_SINK}
surface {SURFACE} {{
    grants = [subscribe, publish];
    new {INSTANCE}: Lamp {{
        grants = [{WORDS}];
        chrome = true;
        {state}
        {command}
{SHELL_PLANE_BINDINGS}    }}
}}
"#,
        client = client_block(CLIENT, port, ca_file, 1, 1),
        status = status_channel(""),
        descriptions = description_channels(SURFACE, &[KIND]),
    );
    format!("use @{KIND}::*;\n{}", document(&body))
}

/// Boot `tree` serving [`SURFACE`] from `assets`, its kinds already
/// installed, with a live MQTT subsystem and a dispatcher, and wait for `ha`
/// to connect.
pub(super) async fn boot_surface(tree: &Tree, assets: &Assets) -> Booted {
    brenn_surface_server::test_fixtures::write_kernel_pair(assets.kernel.path());
    let booted = boot_with(
        tree,
        BootFixture {
            surface_assets: Some(assets.kernel.path().to_path_buf()),
            surface_bundle: Some(assets.bundle.path().to_path_buf()),
            mqtt_live: true,
            dispatcher: true,
            ..BootFixture::default()
        },
    )
    .await;
    wait_for_health(
        &booted.mqtt.0,
        CLIENT,
        &[ConnectorHealthLabel::Connected],
        BROKER_WAIT_SECS,
        "the client never connected",
    )
    .await;
    booted
}

/// Hand the wake router the registry the surface's sessions register in, as
/// the server does once its state exists, so a committed row reaches an
/// attached session.
pub(super) fn wire_attach_registry(booted: &Booted) {
    let mut state = brenn_server::test_support::state::test_state(&booted.db);
    state.attach_registry = booted.driver.env().attach_registry.clone();
    booted.router.set_state(state);
}

/// A stand-in page on [`SURFACE`] subscribed to `channel`: the registry guard
/// that keeps it attached and the queue its live rows arrive on.
pub(super) fn attach_page(
    booted: &Booted,
    channel: &str,
) -> (AttachSessionGuard, mpsc::Receiver<SessionPush>) {
    let (push_tx, push_rx) = mpsc::channel(PUSH_QUEUE_FRAMES);
    let mut handle = AttachSessionHandle::for_test(READER);
    handle.push_tx = push_tx;
    handle
        .active_channels
        .lock()
        .expect("the session's channel set")
        .insert(channel.to_string());
    let guard = booted
        .driver
        .env()
        .attach_registry
        .try_register(SURFACE, handle, SessionCaps::UNCAPPED)
        .expect("uncapped registration");
    (guard, push_rx)
}

/// The next live row pushed to a stand-in page.
pub(super) async fn next_live(
    push_rx: &mut mpsc::Receiver<SessionPush>,
    what: &str,
) -> brenn_attach_server::registry::LiveDelivery {
    loop {
        let push = tokio::time::timeout(Duration::from_secs(BROKER_WAIT_SECS), push_rx.recv())
            .await
            .unwrap_or_else(|_| {
                panic!("{what}: nothing reached the page within {BROKER_WAIT_SECS}s")
            })
            .unwrap_or_else(|| panic!("{what}: the session's queue closed"));
        match push {
            SessionPush::Live(delivery) => return delivery,
            SessionPush::DeferredView(_) => continue,
        }
    }
}

/// Publish `body` on [`port_channel`] as the page does for [`INSTANCE`], and
/// answer the committed message's id.
async fn page_publish(booted: &Booted, body: &str) -> Uuid {
    match booted
        .messenger
        .publish_from_attacher(
            AttachScope::surface(SURFACE),
            Some(INSTANCE),
            &port_channel(),
            body.into(),
            Urgency::Normal,
            HeldAttachments::none(),
        )
        .await
    {
        PublishResult::Ok { message_id, .. } => message_id,
        refused => panic!("the page's publish on its bound port was refused: {refused:?}"),
    }
}

/// Reload `tree` onto `bindings` and answer the applied status.
async fn reload_onto(
    booted: &mut Booted,
    tree: &Tree,
    port: u16,
    ca_file: &std::path::Path,
    bindings: &Bindings,
) -> ReloadStatus {
    reload_document(booted, tree, &surface_document(port, ca_file, bindings)).await
}

/// Reload `tree` onto `document` and answer the status, which must be
/// applied.
pub(super) async fn reload_document(
    booted: &mut Booted,
    tree: &Tree,
    document: &str,
) -> ReloadStatus {
    tree.write(document);
    booted.driver.reload(TriggerSource::Signal).await;
    let status = booted.last_status().await;
    assert_eq!(status.outcome, Outcome::Applied, "{:?}", status.refusals);
    status
}

/// A message the broker delivers on the bound filter reaches the attached
/// page when it arrives, as the row the channel retains, with the MQTT
/// metadata in its `transport`; one that arrives with no page attached is
/// retained for the next subscribe.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_on_a_bound_filter_reaches_the_attached_page_live() {
    broker_gate!();

    let harness = BrokerHarness::start();
    let (_ca_dir, ca_file) = trusted_ca();
    let assets = Assets::new();
    let bindings = Bindings {
        state_on_mqtt: true,
        command_qos: None,
    };
    let tree = Tree::holding(&surface_document(harness.port, &ca_file, &bindings));
    install_lamp(&tree, &assets, true);
    let booted = boot_surface(&tree, &assets).await;
    wire_attach_registry(&booted);
    let address = state_address();
    let topic = state_topic();
    brenn_mqtt::test_support::wait_for_filter_acked(
        &booted.mqtt.0,
        CLIENT,
        &topic,
        BROKER_WAIT_SECS,
        "the broker never granted the surface's filter",
    )
    .await;

    let (page, mut pushes) = attach_page(&booted, &address);
    let (publisher, mut acks) = direct_publisher_acked(harness.port, certs::ca_pem_bytes()).await;
    publisher
        .publish(topic.clone(), QoS::AtLeastOnce, false, b"warm".to_vec())
        .await
        .expect("the broker took the publish");
    await_puback(&mut acks, "the state publish").await;

    let delivery = next_live(&mut pushes, "the live row").await;
    let envelope = &delivery.envelope;
    assert_eq!(envelope.body.as_text(), Some("warm"));
    let Some(TransportMeta::Mqtt(mqtt)) = &envelope.transport else {
        panic!("the row carries its MQTT metadata: {envelope:?}");
    };
    assert_eq!(mqtt.client_slug, CLIENT);
    assert_eq!(mqtt.topic, topic);
    assert!(!mqtt.retained, "forwarded live, not replayed");
    let rows = window(&booted, &address).await;
    let [row] = rows.as_slice() else {
        panic!("one row on the channel, got {rows:?}");
    };
    assert_eq!(
        **envelope, *row,
        "the page is handed the row the channel retains"
    );

    // Detached: nothing to hand it to, and the channel keeps it for the
    // page's next subscribe.
    drop(page);
    drop(pushes);
    publisher
        .publish(topic.clone(), QoS::AtLeastOnce, false, b"cool".to_vec())
        .await
        .expect("the broker took the publish");
    await_puback(&mut acks, "the second state publish").await;
    let rows = brenn_mqtt::test_support::poll_until(
        BROKER_WAIT_SECS,
        || async {
            let rows = window(&booted, &address).await;
            (rows.len() >= 2).then_some(rows)
        },
        || async { format!("{address} never held the second row") },
    )
    .await;
    assert_eq!(rows[1].body.as_text(), Some("cool"));

    booted.stop_mqtt();
}

/// A page's publish on its bound output arrives on the binding's topic with
/// the binding's QoS, retain flag, lifetime and Response Topic; the binding's
/// outcomes channel is told `handed` then `delivered` on the surface's
/// authority; the row is the instance's, with no transport metadata.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pages_publish_on_a_bound_output_arrives_and_tells_its_outcomes() {
    broker_gate!();

    let harness = BrokerHarness::start();
    let (_ca_dir, ca_file) = trusted_ca();
    let assets = Assets::new();
    let bindings = Bindings {
        state_on_mqtt: false,
        command_qos: Some(1),
    };
    let tree = Tree::holding(&surface_document(harness.port, &ca_file, &bindings));
    install_lamp(&tree, &assets, true);
    let booted = boot_surface(&tree, &assets).await;
    let topic = command_topic();
    let mut live = subscriber(harness.port, &topic).await;

    let id = page_publish(&booted, "on").await;
    let publish = next_publish(&mut live, "the page's publish").await;
    assert_eq!(&publish.topic[..], topic.as_bytes());
    assert_eq!(&publish.payload[..], b"on");
    assert_eq!(publish.qos, QoS::AtLeastOnce);
    let expiry = expiry_of(&publish);
    assert!(
        (u32::from(LIFETIME_SECS) - 5..=u32::from(LIFETIME_SECS)).contains(&expiry),
        "expiry {expiry} is not what remained of {LIFETIME_SECS}s"
    );
    assert_eq!(
        publish
            .properties
            .as_ref()
            .and_then(|props| props.response_topic.as_deref()),
        Some(reply_topic().as_str()),
    );
    assert_eq!(
        kinds(&await_statuses(&booted, 2).await),
        vec![(id, DeliveryKind::Handed), (id, DeliveryKind::Delivered)],
    );

    let rows = window(&booted, &port_channel()).await;
    let [row] = rows.as_slice() else {
        panic!("one row on the port channel, got {rows:?}");
    };
    assert_eq!(row.message_id, id);
    assert_eq!(row.sender, format!("surface:{SURFACE}#{INSTANCE}"));
    assert!(row.transport.is_none(), "{row:?}");

    let mut late = subscriber(harness.port, &topic).await;
    let retained = next_publish(&mut late, "the retained message").await;
    assert!(retained.retain, "the binding's retain flag was sent");
    let refused = egress_alerts(&booted, "status not published", CLIENT);
    assert!(refused.is_empty(), "{refused:?}");

    booted.stop_mqtt();
}

/// A reload binds the page's output to MQTT, and the page's publish is sent;
/// a reload that retunes only the binding's QoS leaves the surface as it was
/// and the next publish goes out at the new QoS; a reload that moves the
/// output off MQTT closes the port channel, and the message the page had
/// parked there is told `dropped`, `removed` on the surface's authority.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bound_output_added_retuned_and_removed_by_reload() {
    broker_gate!();

    let harness = BrokerHarness::start();
    let (_ca_dir, ca_file) = trusted_ca();
    let assets = Assets::new();
    let unbound = Bindings {
        state_on_mqtt: false,
        command_qos: None,
    };
    let tree = Tree::holding(&surface_document(harness.port, &ca_file, &unbound));
    install_lamp(&tree, &assets, true);
    let mut booted = boot_surface(&tree, &assets).await;
    let topic = command_topic();
    let mut live = subscriber(harness.port, &topic).await;

    let status = reload_onto(
        &mut booted,
        &tree,
        harness.port,
        &ca_file,
        &Bindings {
            state_on_mqtt: false,
            command_qos: Some(1),
        },
    )
    .await;
    assert_eq!(status.delta.surfaces_changed, vec![SURFACE.to_string()]);
    let first = page_publish(&booted, "first").await;
    assert_eq!(
        &next_publish(&mut live, "the first publish").await.payload[..],
        b"first"
    );
    await_statuses(&booted, 2).await;

    let status = reload_onto(
        &mut booted,
        &tree,
        harness.port,
        &ca_file,
        &Bindings {
            state_on_mqtt: false,
            command_qos: Some(2),
        },
    )
    .await;
    assert!(
        status.delta.surfaces_changed.is_empty(),
        "a retune of the QoS reloads no page: {:?}",
        status.delta
    );
    let second = page_publish(&booted, "second").await;
    assert_eq!(
        &next_publish(&mut live, "the retuned publish").await.payload[..],
        b"second"
    );
    let found = await_statuses(&booted, 4).await;
    assert_eq!(
        kinds(&found),
        vec![
            (first, DeliveryKind::Handed),
            (first, DeliveryKind::Delivered),
            (second, DeliveryKind::Handed),
            (second, DeliveryKind::Delivered),
        ],
    );
    for status in &found[2..] {
        assert_eq!(
            status.mqtt.as_ref().map(|mqtt| mqtt.qos),
            Some(2),
            "sent at the retuned QoS: {status:?}"
        );
    }

    let release_at = whole_seconds_from_now(600);
    let parked = booted
        .messenger
        .publish_batch_from_attacher(
            AttachScope::surface(SURFACE),
            Some(INSTANCE),
            &[AttachBatchPublish {
                channel_address: &port_channel(),
                body: "someday".into(),
                urgency: Urgency::Normal,
                publish_ts_ns: chrono::Utc::now()
                    .timestamp_nanos_opt()
                    .expect("a representable now"),
                deliver_after: Some(release_at),
                attachments: &HeldAttachments::none(),
                message_id: None,
                parameters: Default::default(),
                mqtt: None,
            }],
            MissingChannelPosture::Invariant,
        )
        .await
        .expect("no supplied id is held");
    assert_eq!(parked, 0, "the deferred entry parks");
    let parked_id: Uuid = {
        let uuid = booted
            .messenger
            .directory()
            .resolve(&port_channel())
            .expect("the port channel exists")
            .uuid;
        let conn = booted.db.lock().await;
        let id: Vec<u8> = conn
            .query_row(
                "SELECT uuid FROM messaging_messages \
                 WHERE channel_uuid = ?1 AND deliver_after IS NOT NULL",
                rusqlite::params![uuid.as_bytes().to_vec()],
                |row| row.get(0),
            )
            .expect("the parked row");
        Uuid::from_slice(&id).expect("a message id is a UUID")
    };

    let status = reload_onto(&mut booted, &tree, harness.port, &ca_file, &unbound).await;
    assert_eq!(status.delta.surfaces_changed, vec![SURFACE.to_string()]);
    assert!(
        booted
            .messenger
            .directory()
            .resolve(&port_channel())
            .is_none(),
        "the port channel is closed"
    );
    let found = statuses(&booted).await;
    assert_eq!(
        kinds(&found[4..]),
        vec![(
            parked_id,
            DeliveryKind::Dropped {
                cause: DeliveryDropCause::Removed
            }
        )],
    );
    let refused = egress_alerts(&booted, "status not published", CLIENT);
    assert!(refused.is_empty(), "{refused:?}");

    booted.stop_mqtt();
}

/// A reload that binds the page's input to an MQTT filter subscribes the
/// broker to it, and one that moves the input off MQTT unsubscribes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bound_input_added_and_removed_by_reload_moves_the_brokers_subscription() {
    broker_gate!();

    let harness = BrokerHarness::start();
    let (_ca_dir, ca_file) = trusted_ca();
    let assets = Assets::new();
    let unbound = Bindings {
        state_on_mqtt: false,
        command_qos: None,
    };
    let tree = Tree::holding(&surface_document(harness.port, &ca_file, &unbound));
    install_lamp(&tree, &assets, true);
    let mut booted = boot_surface(&tree, &assets).await;
    let address = state_address();
    let topic = state_topic();

    let status = reload_onto(
        &mut booted,
        &tree,
        harness.port,
        &ca_file,
        &Bindings {
            state_on_mqtt: true,
            command_qos: None,
        },
    )
    .await;
    assert_eq!(status.delta.mqtt_subscribed, vec![address.clone()]);
    await_filter_at_broker(&booted.mqtt.0, &status, CLIENT, &address, &topic).await;

    let since = harness.log_len();
    let status = reload_onto(&mut booted, &tree, harness.port, &ca_file, &unbound).await;
    assert_eq!(status.delta.mqtt_unsubscribed, vec![address.clone()]);
    await_unsubscribe_at_broker(&harness, &status, since, &address, &topic).await;

    booted.stop_mqtt();
}

/// A kind built against the string contract carries only text. Its output
/// bound to an MQTT topic is served, because the binding states it text-only;
/// its input bound to an MQTT filter is refused, because every `mqtt:` channel
/// is `non_text`, naming the port, the channel and the contract, and nothing
/// is touched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_string_contract_kind_may_publish_to_mqtt_and_may_not_read_it() {
    broker_gate!();

    let harness = BrokerHarness::start();
    let (_ca_dir, ca_file) = trusted_ca();
    let assets = Assets::new();
    let unbound = Bindings {
        state_on_mqtt: false,
        command_qos: None,
    };
    let tree = Tree::holding(&surface_document(harness.port, &ca_file, &unbound));
    install_lamp(&tree, &assets, false);
    let mut booted = boot_surface(&tree, &assets).await;

    let publishing = Bindings {
        state_on_mqtt: false,
        command_qos: Some(1),
    };
    reload_onto(&mut booted, &tree, harness.port, &ca_file, &publishing).await;
    let mut live = subscriber(harness.port, &command_topic()).await;
    page_publish(&booted, "text").await;
    assert_eq!(
        &next_publish(&mut live, "the string-contract page's publish")
            .await
            .payload[..],
        b"text"
    );

    tree.write(&surface_document(
        harness.port,
        &ca_file,
        &Bindings {
            state_on_mqtt: true,
            command_qos: Some(1),
        },
    ));
    booted.driver.reload(TriggerSource::Signal).await;
    let status = booted.last_status().await;
    assert_eq!(status.outcome, Outcome::Refused, "{:?}", status.delta);
    let [refusal] = status.refusals.as_slice() else {
        panic!("one refusal, got {:?}", status.refusals);
    };
    assert!(
        refusal.contains("input port \"state\"")
            && refusal.contains(&state_address())
            && refusal.contains("brenn:processor@0.1.0"),
        "{refusal}"
    );
    assert!(
        booted
            .messenger
            .directory()
            .resolve(&state_address())
            .is_none(),
        "the refused reload minted no channel"
    );

    booted.stop_mqtt();
}
