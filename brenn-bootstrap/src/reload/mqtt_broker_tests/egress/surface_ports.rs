//! Components placed on a surface whose outputs declare port parameters or
//! are typed to MQTT, against the real broker: the `processor-params-test` and
//! `processor-mqtt-port-test` fixture artifacts, which `bound.rs` drives as
//! backend consumers, here installed as surface kinds.
//!
//! The page is stood in for on the wire: a socket attached to the surface's
//! own route sends each publish as the page's flush does, a v7 `PublishBatch`
//! entry carrying the parameters, the stated options and an id seed, so the
//! served profile's forms and the attach server's checks are what admit or
//! refuse it. What the guest's call turns into before the flush is the
//! kernel's suites' business.

use std::collections::BTreeSet;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use rumqttc::mqttbytes::QoS;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

use brenn_attach_proto::{
    BatchEntry, ClientFrame, PublishBatchOutcome, ServerFrame, Urgency, WireMessage,
    publisher_message_id,
};
use brenn_attach_server::profile::{AttachProfile, PortForm};
use brenn_envelope::delivery::DeliveryKind;
use brenn_envelope::{MqttLifetime, MqttPortOptions, PublishParameters, TransportMeta};
use brenn_lib::messaging::{PortOwner, mqtt_port_channel_address};
use brenn_messaging::config_reload::ReloadStatus;
use brenn_messaging_store::store::DeferralOutcome;
use brenn_mqtt::broker_gate;
use brenn_mqtt::test_support::{BrokerHarness, log_records_publish_from, session_client_id};
use brenn_server::state::SurfaceLookup;
use brenn_server::test_support::TEST_BUILD_ID;
use brenn_server::test_support::http::{http_to_ws_url, setup_authenticated_user, surface_ws_open};

use super::super::super::driver::tests::{
    Booted, SHELL_PLANE_BINDINGS, SHELL_PLANE_PORTS, Tree, description_channels, document,
};
use super::super::{BROKER_WAIT_SECS, CLIENT, trusted_ca};
use super::surface::{
    Assets, FEED_AND_SINK, SURFACE, attach_page, boot_surface, install_kind, next_live,
    reload_document, wire_attach_registry,
};
use super::{
    STATUS, TOPIC_PREFIX, await_statuses, client_block, egress_alerts, expiry_of, kinds,
    next_publish, status_channel, statuses, subscriber, whole_seconds_from_now, window,
};
use crate::surface_ws_tests::{SurfaceWs, decode_server, next_server_frame, open_attachment, send};

/// The instance running the `processor-params-test` artifact, and its kind.
const LAMPS: &str = "lamps";

/// The instance running the `processor-mqtt-port-test` artifact, and its kind.
const SESSIONS: &str = "sessions";

/// The lifetime each binding states, in seconds.
const LIFETIME_SECS: u16 = 20;

/// The lifetime the typed publish states, in seconds.
const STATED_LIFETIME_SECS: u32 = 40;

/// The words [`LAMPS`]'s class requires and is granted: the fixture's imports
/// and the DOM pair the surface's one chrome instance holds.
const LAMPS_WORDS: &str = "ports, log, blobs, dom, page-dom";

/// The words [`SESSIONS`]'s class requires and is granted: the fixture's
/// imports.
const SESSIONS_WORDS: &str = "ports, log, blobs, mqtt-port";

/// The parameters [`LAMPS`]'s `state` port declares, and the topic levels its
/// binding writes them into, in order.
#[derive(Clone, Copy)]
enum LampForm {
    /// `state(device)`, bound to `desk/{device}/<leaf>`.
    Device,
    /// `state(device, room)`, bound to `desk/{room}/{device}/<leaf>`.
    RoomAndDevice,
}

impl LampForm {
    fn declaration(self) -> &'static str {
        match self {
            Self::Device => "state(device)",
            Self::RoomAndDevice => "state(device, room)",
        }
    }

    fn levels(self) -> &'static str {
        match self {
            Self::Device => "{device}",
            Self::RoomAndDevice => "{room}/{device}",
        }
    }

    fn names(self) -> BTreeSet<String> {
        match self {
            Self::Device => ["device"].map(str::to_string).into(),
            Self::RoomAndDevice => ["device", "room"].map(str::to_string).into(),
        }
    }
}

/// How the document is written.
#[derive(Clone, Copy)]
struct Shape {
    lamp_form: LampForm,
    /// The last level of `state`'s topic template.
    state_leaf: &'static str,
}

const FIRST: Shape = Shape {
    lamp_form: LampForm::Device,
    state_leaf: "state",
};

/// [`LAMPS`]'s class: the params fixture's ports, `state` declaring `form`.
fn lamps_spec(form: LampForm) -> String {
    format!(
        "component Lamps {{\n    {}\n    in in;\n    out report;\n    out {};\n    \
         out plain;\n{SHELL_PLANE_PORTS}}}\n",
        brenn_dsl::fixture_text::processor_header(LAMPS_WORDS),
        form.declaration(),
    )
}

/// [`SESSIONS`]'s class: the mqtt-port fixture's ports.
fn sessions_spec() -> String {
    format!(
        "component Sessions {{\n    {}\n    in in;\n    optional in delivery;\n    \
         out report;\n    out session(id) on mqtt;\n}}\n",
        brenn_dsl::fixture_text::processor_header(SESSIONS_WORDS),
    )
}

/// `state`'s topic for `levels`, the rendered parameter levels, under `leaf`.
fn state_topic(levels: &str, leaf: &str) -> String {
    format!("{TOPIC_PREFIX}/desk/{levels}/{leaf}")
}

/// The Response Topic `state`'s binding renders for `levels`.
fn state_reply(levels: &str) -> String {
    format!("{TOPIC_PREFIX}/desk/{levels}/reply")
}

/// `session`'s topic for the session `id`.
fn session_topic(id: &str) -> String {
    format!("{TOPIC_PREFIX}/desk/sessions/{id}")
}

/// The Response Topic `session`'s binding renders for the session `id`.
fn session_reply(id: &str) -> String {
    format!("{TOPIC_PREFIX}/desk/sessions/{id}/reply")
}

/// The port channel `instance`'s `port` binding creates.
fn port_channel(instance: &str, port: &str) -> String {
    mqtt_port_channel_address(
        CLIENT,
        &PortOwner::Surface {
            surface: SURFACE.to_string(),
            instance: instance.to_string(),
        },
        port,
    )
}

/// The sender a row `instance` publishes carries.
fn sender_of(instance: &str) -> String {
    format!("surface:{SURFACE}#{instance}")
}

/// Install both kinds with [`LAMPS`]'s `state` declaring `form`.
fn install_kinds(tree: &Tree, assets: &Assets, form: LampForm) {
    install_kind(
        tree,
        assets,
        LAMPS,
        &lamps_spec(form),
        Some("brenn_processor_params_test.wasm"),
    );
    install_kind(
        tree,
        assets,
        SESSIONS,
        &sessions_spec(),
        Some("brenn_processor_mqtt_port_test.wasm"),
    );
}

/// A document declaring client `ha` at `port`, the status channel, and
/// [`SURFACE`] with both instances placed on it, written as `shape` says.
///
/// [`LAMPS`]'s `state` is bound to its template under [`TOPIC_PREFIX`], QoS 1,
/// retained, [`LIFETIME_SECS`], outcomes to the status channel, with a
/// rendered `reply_topic`. [`SESSIONS`]'s typed `session` is bound to
/// `desk/sessions/{id}`, QoS 0, not retained, [`LIFETIME_SECS`], outcomes to
/// the status channel, which its `delivery` input reads.
fn surface_document(port: u16, ca_file: &std::path::Path, shape: Shape) -> String {
    let levels = shape.lamp_form.levels();
    let body = format!(
        r#"{client}
{status}
{descriptions}{FEED_AND_SINK}
surface {SURFACE} {{
    grants = [subscribe, publish];
    new {LAMPS}: Lamps {{
        grants = [{LAMPS_WORDS}];
        chrome = true;
        in in <- feed {{ push_depth = 1; }}
        out report -> sink;
        out state -> "mqtt:{CLIENT}:{state}" {{
            qos = 1;
            retain = true;
            lifetime_secs = {LIFETIME_SECS};
            outcomes = status;
            reply_topic = "{reply}";
        }}
        out plain -> sink;
{SHELL_PLANE_BINDINGS}    }}
    new {SESSIONS}: Sessions {{
        grants = [{SESSIONS_WORDS}];
        in in <- feed {{ push_depth = 1; }}
        in delivery <- status {{ push_depth = 1; retain_depth = 8; }}
        out report -> sink;
        out session -> "mqtt:{CLIENT}:{session}" {{
            qos = 0;
            retain = false;
            lifetime_secs = {LIFETIME_SECS};
            outcomes = status;
            reply_topic = "{session_reply}";
        }}
    }}
}}
"#,
        client = client_block(CLIENT, port, ca_file, 1, 1),
        status = status_channel(""),
        descriptions = description_channels(SURFACE, &[LAMPS, SESSIONS]),
        state = state_topic(levels, shape.state_leaf),
        reply = state_reply(levels),
        session = session_topic("{id}"),
        session_reply = session_reply("{id}"),
    );
    format!("use @{LAMPS}::*;\nuse @{SESSIONS}::*;\n{}", document(&body))
}

/// Install both kinds and boot on [`FIRST`] against `harness`.
async fn boot_first(harness: &BrokerHarness, ca_file: &std::path::Path) -> (Tree, Assets, Booted) {
    let assets = Assets::new();
    let tree = Tree::holding(&surface_document(harness.port, ca_file, FIRST));
    install_kinds(&tree, &assets, FIRST.lamp_form);
    let booted = boot_surface(&tree, &assets).await;
    (tree, assets, booted)
}

/// The runtime [`SURFACE`] is served from.
fn served(booted: &Booted) -> Arc<brenn_surface_server::SurfaceRuntime> {
    match booted.driver.env().surfaces.lookup(SURFACE) {
        SurfaceLookup::Ready(runtime) => runtime,
        SurfaceLookup::Reconfiguring => panic!("{SURFACE} is mid-swap"),
        SurfaceLookup::Unknown => panic!("{SURFACE} is not served"),
    }
}

/// [`SURFACE`]'s socket route, served by the production router, and a
/// signed-in user's session token.
struct PageRoute {
    url: String,
    token: String,
}

impl PageRoute {
    /// Attach a page through the route: the served profile, the attach
    /// session and its checks are the ones a browser's page meets.
    async fn open(&self) -> SurfaceWs {
        let mut page = surface_ws_open(&self.url, &self.token).await;
        match open_attachment(&mut page).await {
            ServerFrame::Welcome { .. } => page,
            other => panic!("expected Welcome after the handshake, got {other:?}"),
        }
    }
}

/// Serve the production router over `booted`'s surfaces and attach registry,
/// and sign a user in.
///
/// Served here rather than by the server crate's test server, whose panic
/// check needs a current-thread runtime the broker cases do not run on; a
/// panicking session ends the socket, which the case then fails on.
async fn serve_route(booted: &Booted) -> PageRoute {
    let mut state = brenn_server::test_support::state::test_state(&booted.db);
    state.surfaces = booted.driver.env().surfaces.clone();
    state.attach_registry = booted.driver.env().attach_registry.clone();
    let app = brenn_server::router::build_router(state, None, 0, 2576)
        .into_make_service_with_connect_info::<std::net::SocketAddr>();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a local port");
    let addr = listener.local_addr().expect("a bound address");
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("the router serves");
    });
    let (token, _) = setup_authenticated_user(&booted.db).await;
    PageRoute {
        url: http_to_ws_url(
            &format!("http://{addr}"),
            &format!("/surface/{SURFACE}/ws?build={TEST_BUILD_ID}"),
        ),
        token,
    }
}

/// One port publish a stand-in page makes.
struct PagePublish<'a> {
    instance: &'a str,
    port: &'a str,
    body: &'a str,
    parameters: &'a [(&'a str, &'a str)],
    mqtt: Option<MqttPortOptions>,
    deliver_after: Option<chrono::DateTime<chrono::Utc>>,
}

/// Send `publish` on `page` as the page's flush does after a call of either
/// function: one entry under the instance's attribution, carrying its
/// parameters, its stated options and a fresh id seed.
async fn send_entry(page: &mut SurfaceWs, publish: &PagePublish<'_>) -> Uuid {
    let seed = Uuid::new_v4();
    let parameters: PublishParameters = publish
        .parameters
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
    let mut entry = BatchEntry::new(
        port_channel(publish.instance, publish.port),
        publish.body.into(),
        Urgency::Normal,
    )
    .parameters(parameters)
    .id_seed(seed);
    if let Some(options) = publish.mqtt {
        entry = entry.mqtt(options);
    }
    if let Some(at) = publish.deliver_after {
        entry = entry.deliver_after(u64::try_from(at.timestamp_millis()).expect("after the epoch"));
    }
    send(
        page,
        &ClientFrame::PublishBatch {
            attribution: Some(publish.instance.to_string()),
            correlation: 1,
            publishes: vec![entry],
            deferred_ops: Vec::new(),
        },
    )
    .await;
    seed
}

/// Publish `publish` from `page` and answer the message's id: the server
/// admits the entry and commits it under the id derived from the surface's
/// identity, the instance and the seed, which is the id the page's host
/// answered the component.
async fn page_publish(booted: &Booted, page: &mut SurfaceWs, publish: PagePublish<'_>) -> Uuid {
    let seed = send_entry(page, &publish).await;
    loop {
        match next_server_frame(page).await {
            ServerFrame::PublishBatchResult {
                correlation,
                outcome,
            } => {
                assert_eq!(correlation, 1);
                assert_eq!(
                    outcome,
                    PublishBatchOutcome::Ok,
                    "the server took the entry"
                );
                break;
            }
            ServerFrame::DeferredView { .. } => continue,
            other => panic!("expected the batch's answer, got {other:?}"),
        }
    }
    publisher_message_id(
        served(booted).profile.attacher().as_str(),
        Some(publish.instance),
        seed,
    )
}

/// Read `page` until the server closes it, panicking on an answer: the
/// violation path answers nothing.
async fn closed_unanswered(page: &mut SurfaceWs) {
    let wait = Duration::from_secs(BROKER_WAIT_SECS);
    loop {
        let message = tokio::time::timeout(wait, page.next())
            .await
            .unwrap_or_else(|_| panic!("the page was not closed within {BROKER_WAIT_SECS}s"));
        let frame = match message {
            None | Some(Err(_)) | Some(Ok(Message::Close(_))) => return,
            Some(Ok(Message::Text(text))) => decode_server(WireMessage::Text(text.to_string())),
            Some(Ok(Message::Binary(bytes))) => decode_server(WireMessage::Binary(bytes.to_vec())),
            Some(Ok(_)) => continue,
        };
        match frame {
            ServerFrame::Heartbeat | ServerFrame::DeferredView { .. } => {}
            other => panic!("the refused entry was answered: {other:?}"),
        }
    }
}

/// Reload `tree` onto `shape`, reinstalling [`LAMPS`]'s kind for its form,
/// and answer the applied status.
async fn reload_onto(
    booted: &mut Booted,
    tree: &Tree,
    assets: &Assets,
    port: u16,
    ca_file: &std::path::Path,
    shape: Shape,
) -> ReloadStatus {
    install_kinds(tree, assets, shape.lamp_form);
    reload_document(booted, tree, &surface_document(port, ca_file, shape)).await
}

/// The surface serves both placements with the forms their classes declare: a
/// parameterized port's names, untyped; a typed port's, typed because the
/// instance holds `mqtt-port`, with the outcome port its `delivery` input.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_surface_serves_each_placed_ports_form() {
    broker_gate!();

    let harness = BrokerHarness::start();
    let (_ca_dir, ca_file) = trusted_ca();
    let (_tree, _assets, booted) = boot_first(&harness, &ca_file).await;

    let runtime = served(&booted);
    let component = |instance: &str| {
        runtime
            .resolved
            .components
            .iter()
            .find(|component| component.instance == instance)
            .unwrap_or_else(|| panic!("{instance} is placed"))
    };
    assert_eq!(
        component(LAMPS).port_parameters,
        [("state".to_string(), LampForm::Device.names())].into()
    );
    assert!(component(LAMPS).mqtt_typed_ports.is_empty());
    assert_eq!(
        component(SESSIONS).mqtt_typed_ports,
        [("session".to_string(), Some("delivery".to_string()))].into()
    );
    assert_eq!(
        runtime
            .profile
            .port_forms(Some(LAMPS), &port_channel(LAMPS, "state")),
        Some(
            &[PortForm {
                parameters: LampForm::Device.names(),
                typed: false,
            }][..]
        )
    );
    assert_eq!(
        runtime
            .profile
            .port_forms(Some(SESSIONS), &port_channel(SESSIONS, "session")),
        Some(
            &[PortForm {
                parameters: ["id".to_string()].into(),
                typed: true,
            }][..]
        )
    );
    assert_eq!(
        runtime
            .profile
            .port_forms(Some(LAMPS), &port_channel(SESSIONS, "session")),
        None,
        "another instance's port is no port of this one"
    );

    booted.stop_mqtt();
}

/// A page's parameterized publish arrives on the topic its parameters render,
/// with the binding's QoS, retain flag and lifetime and the Response Topic its
/// `reply_topic` renders; the outcomes channel is told `handed` then
/// `delivered` under the id the page answered; the row carries the
/// parameters, the instance's sender and no transport.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pages_parameterized_publish_arrives_on_its_rendered_topic() {
    broker_gate!();

    let harness = BrokerHarness::start();
    let (_ca_dir, ca_file) = trusted_ca();
    let (_tree, _assets, booted) = boot_first(&harness, &ca_file).await;
    let topic = state_topic("porch", "state");
    let mut live = subscriber(harness.port, &topic).await;
    let mut page = serve_route(&booted).await.open().await;

    let id = page_publish(
        &booted,
        &mut page,
        PagePublish {
            instance: LAMPS,
            port: "state",
            body: "on",
            parameters: &[("device", "porch")],
            mqtt: None,
            deliver_after: None,
        },
    )
    .await;
    assert_eq!(
        id.get_version_num(),
        5,
        "a page's id is derived, not minted"
    );

    let publish = next_publish(&mut live, "the page's parameterized publish").await;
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
        Some(state_reply("porch").as_str()),
    );
    assert_eq!(
        kinds(&await_statuses(&booted, 2).await),
        vec![(id, DeliveryKind::Handed), (id, DeliveryKind::Delivered)],
    );

    let rows = window(&booted, &port_channel(LAMPS, "state")).await;
    let [row] = rows.as_slice() else {
        panic!("one row on the port channel, got {rows:?}");
    };
    assert_eq!(row.message_id, id);
    assert_eq!(row.sender, sender_of(LAMPS));
    assert_eq!(
        row.parameters,
        [("device".to_string(), "porch".to_string())].into()
    );
    assert!(row.transport.is_none(), "{row:?}");

    let mut late = subscriber(harness.port, &topic).await;
    let retained = next_publish(&mut late, "the retained message").await;
    assert!(retained.retain, "the binding's retain flag was sent");
    let refused = egress_alerts(&booted, "status not published", CLIENT);
    assert!(refused.is_empty(), "{refused:?}");

    booted.stop_mqtt();
}

/// A page's typed publish arrives with the QoS, retain flag and lifetime it
/// stated over the binding's, on the topic and Response Topic its parameter
/// renders; the row carries the stated options as its transport; and the
/// page, reading its outcome port's channel, is handed a `delivered` report
/// whose message id is the id its publish answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pages_typed_publish_arrives_with_its_stated_options_and_reports_to_its_outcome_port() {
    broker_gate!();

    let harness = BrokerHarness::start();
    let (_ca_dir, ca_file) = trusted_ca();
    let (_tree, _assets, booted) = boot_first(&harness, &ca_file).await;
    wire_attach_registry(&booted);
    let (_reader, mut pushes) = attach_page(&booted, STATUS);
    let mut page = serve_route(&booted).await.open().await;
    let topic = session_topic("s1");
    let mut live = subscriber(harness.port, &topic).await;

    let stated = MqttPortOptions {
        qos: Some(1),
        retain: Some(true),
        lifetime: Some(MqttLifetime::Seconds(
            NonZeroU32::new(STATED_LIFETIME_SECS).expect("a non-zero lifetime"),
        )),
    };
    let id = page_publish(
        &booted,
        &mut page,
        PagePublish {
            instance: SESSIONS,
            port: "session",
            body: "open",
            parameters: &[("id", "s1")],
            mqtt: Some(stated),
            deliver_after: None,
        },
    )
    .await;

    let publish = next_publish(&mut live, "the page's typed publish").await;
    assert_eq!(&publish.topic[..], topic.as_bytes());
    assert_eq!(&publish.payload[..], b"open");
    assert_eq!(
        publish.qos,
        QoS::AtLeastOnce,
        "the stated QoS, not the binding's 0"
    );
    let expiry = expiry_of(&publish);
    assert!(
        (STATED_LIFETIME_SECS - 5..=STATED_LIFETIME_SECS).contains(&expiry),
        "expiry {expiry} is not what remained of the stated {STATED_LIFETIME_SECS}s"
    );
    assert_eq!(
        publish
            .properties
            .as_ref()
            .and_then(|props| props.response_topic.as_deref()),
        Some(session_reply("s1").as_str()),
    );

    let rows = window(&booted, &port_channel(SESSIONS, "session")).await;
    let [row] = rows.as_slice() else {
        panic!("one row on the port channel, got {rows:?}");
    };
    assert_eq!(row.message_id, id);
    assert_eq!(row.sender, sender_of(SESSIONS));
    assert_eq!(
        row.transport,
        Some(TransportMeta::MqttPortPublish(stated)),
        "the stated options ride the row"
    );

    // The outcomes channel is the one `delivery` reads, so the page holding
    // it is handed each report as it lands.
    let mut handed = Vec::new();
    while handed.len() < 2 {
        let delivery = next_live(&mut pushes, "a report on the outcome port").await;
        let body = delivery.envelope.body.as_text().expect("a status is text");
        match brenn_envelope::delivery::decode(body).expect("a v1 status") {
            brenn_envelope::delivery::StatusBody::Message(status) => handed.push(status),
            other => panic!("expected a message status, got {other:?}"),
        }
    }
    assert_eq!(
        kinds(&handed),
        vec![(id, DeliveryKind::Handed), (id, DeliveryKind::Delivered)],
        "the page reads the reports under the id its publish answered"
    );

    let mut late = subscriber(harness.port, &topic).await;
    let retained = next_publish(&mut late, "the retained message").await;
    assert!(retained.retain, "the stated retain flag, not the binding's");

    booted.stop_mqtt();
}

/// The server, not the page, decides whether stated options are admitted:
/// options on [`LAMPS`]'s `state`, which its class does not type, fit no form
/// the surface serves, so the page is closed unanswered and nothing is
/// committed or sent; the same entry without them is admitted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pages_stated_options_on_a_port_not_typed_close_the_page() {
    broker_gate!();

    let harness = BrokerHarness::start();
    let (_ca_dir, ca_file) = trusted_ca();
    let (_tree, _assets, booted) = boot_first(&harness, &ca_file).await;
    let topic = state_topic("attic", "state");
    let channel = port_channel(LAMPS, "state");
    let route = serve_route(&booted).await;
    let mut page = route.open().await;

    let stating = PagePublish {
        instance: LAMPS,
        port: "state",
        body: "on",
        parameters: &[("device", "attic")],
        mqtt: Some(MqttPortOptions {
            qos: Some(0),
            ..MqttPortOptions::default()
        }),
        deliver_after: None,
    };
    send_entry(&mut page, &stating).await;
    closed_unanswered(&mut page).await;
    assert!(
        window(&booted, &channel).await.is_empty(),
        "nothing committed"
    );

    let mut page = route.open().await;
    let mut live = subscriber(harness.port, &topic).await;
    let id = page_publish(
        &booted,
        &mut page,
        PagePublish {
            mqtt: None,
            ..stating
        },
    )
    .await;
    assert_eq!(
        &next_publish(&mut live, "the entry without options")
            .await
            .topic[..],
        topic.as_bytes()
    );
    let rows = window(&booted, &channel).await;
    let [row] = rows.as_slice() else {
        panic!("one row on the port channel, got {rows:?}");
    };
    assert_eq!(row.message_id, id);
    assert!(row.transport.is_none(), "{row:?}");

    booted.stop_mqtt();
}

/// A deferred parameterized publish the page cancels before its release is
/// never sent and told nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deferred_parameterized_publish_the_page_cancels_is_never_sent() {
    broker_gate!();

    let harness = BrokerHarness::start();
    let (_ca_dir, ca_file) = trusted_ca();
    let (_tree, _assets, booted) = boot_first(&harness, &ca_file).await;
    let topic = state_topic("hall", "state");
    let channel = port_channel(LAMPS, "state");
    let mut page = serve_route(&booted).await.open().await;

    let since = harness.log_len();
    let release_at = whole_seconds_from_now(3);
    let id = page_publish(
        &booted,
        &mut page,
        PagePublish {
            instance: LAMPS,
            port: "state",
            body: "later",
            parameters: &[("device", "hall")],
            mqtt: None,
            deliver_after: Some(release_at),
        },
    )
    .await;
    let parked = booted
        .messenger
        .deferred_view_for_sender(&channel, &sender_of(LAMPS))
        .await;
    let [held] = parked.as_slice() else {
        panic!("one parked message, got {parked:?}");
    };
    assert_eq!(held.envelope.message_id, id, "parked under the answered id");
    assert_eq!(
        held.envelope.parameters,
        [("device".to_string(), "hall".to_string())].into()
    );

    assert_eq!(
        booted
            .messenger
            .cancel_deferred_for_sender(&channel, &sender_of(LAMPS), id, chrono::Utc::now())
            .await,
        DeferralOutcome::Applied,
        "the page cancels by the id it was answered"
    );

    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(chrono::Utc::now() > release_at, "waited past the release");
    assert!(
        !log_records_publish_from(&harness.log()[since..], &session_client_id(CLIENT), &topic),
        "nothing sent"
    );
    assert!(
        window(&booted, &channel).await.is_empty(),
        "nothing released"
    );
    assert!(statuses(&booted).await.is_empty(), "nothing told");

    booted.stop_mqtt();
}

/// A reload that changes a placed class's port parameters changes the surface
/// once, and the served profile then holds a page's entry to the new
/// declaration; a reload that retunes only the binding's template changes no
/// surface, and a message the page parked before it is sent under the new
/// template at its release.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_class_fact_reload_changes_the_surface_and_a_template_retune_does_not() {
    broker_gate!();

    let harness = BrokerHarness::start();
    let (_ca_dir, ca_file) = trusted_ca();
    let (tree, assets, mut booted) = boot_first(&harness, &ca_file).await;

    let both = Shape {
        lamp_form: LampForm::RoomAndDevice,
        state_leaf: "state",
    };
    let status = reload_onto(&mut booted, &tree, &assets, harness.port, &ca_file, both).await;
    assert_eq!(status.delta.surfaces_changed, vec![SURFACE.to_string()]);
    assert_eq!(
        served(&booted)
            .profile
            .port_forms(Some(LAMPS), &port_channel(LAMPS, "state")),
        Some(
            &[PortForm {
                parameters: LampForm::RoomAndDevice.names(),
                typed: false,
            }][..]
        ),
        "the served form follows the class"
    );
    let topic = state_topic("den/porch", "state");
    let mut live = subscriber(harness.port, &topic).await;
    // Opened after the class-fact reload, which closes the surface's pages.
    let mut page = serve_route(&booted).await.open().await;
    page_publish(
        &booted,
        &mut page,
        PagePublish {
            instance: LAMPS,
            port: "state",
            body: "on",
            parameters: &[("device", "porch"), ("room", "den")],
            mqtt: None,
            deliver_after: None,
        },
    )
    .await;
    assert_eq!(
        &next_publish(&mut live, "the publish under the new declaration")
            .await
            .topic[..],
        topic.as_bytes()
    );
    await_statuses(&booted, 2).await;

    let release_at = whole_seconds_from_now(4);
    let parked = page_publish(
        &booted,
        &mut page,
        PagePublish {
            instance: LAMPS,
            port: "state",
            body: "queued",
            parameters: &[("device", "porch"), ("room", "den")],
            mqtt: None,
            deliver_after: Some(release_at),
        },
    )
    .await;
    let retuned_topic = state_topic("den/porch", "status");
    let mut retuned = subscriber(harness.port, &retuned_topic).await;
    let status = reload_onto(
        &mut booted,
        &tree,
        &assets,
        harness.port,
        &ca_file,
        Shape {
            state_leaf: "status",
            ..both
        },
    )
    .await;
    assert!(
        status.delta.surfaces_changed.is_empty(),
        "a template retune reloads no page: {:?}",
        status.delta
    );
    assert!(
        chrono::Utc::now() < release_at,
        "the retune landed before release"
    );

    let publish = next_publish(&mut retuned, "the queued publish").await;
    assert_eq!(&publish.topic[..], retuned_topic.as_bytes());
    assert_eq!(&publish.payload[..], b"queued");
    let found = await_statuses(&booted, 4).await;
    assert_eq!(
        kinds(&found[2..]),
        vec![
            (parked, DeliveryKind::Handed),
            (parked, DeliveryKind::Delivered)
        ],
    );

    booted.stop_mqtt();
}
