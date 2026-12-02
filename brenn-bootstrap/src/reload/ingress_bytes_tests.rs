//! Transport ingress end to end: a payload handed to the real
//! `MqttEventRouterImpl`, or a request posted over TCP to the server's real
//! router and handled by the real `WebhookEventRouterImpl`, is published by the
//! real `Messenger`, dispatched to the 0.2.0 `processor-sdk-bytes-test`
//! fixture, and read back from the report the fixture publishes of what the
//! guest SDK's accessors return.
//!
//! MQTT: three channels, each read by its own instance of the fixture and
//! reported on its own channel: `mqtt:broker:cam/front` is tuned with
//! `untyped_content_type`, `mqtt:broker:raw/front` and
//! `mqtt:broker:plain/front` declare none. Webhook: `webhook:inbox` is under an
//! `application/octet-stream` endpoint, `webhook:form` under an
//! `application/x-www-form-urlencoded` one, `webhook:plainhook` under the
//! default `application/json`.

use std::sync::Arc;

use brenn_lib::config::PACKAGED;
use brenn_lib::messaging::Urgency;
use brenn_messaging::format::ConversationEnvelopes;
use brenn_messaging::query::MessageQuery;
use brenn_mqtt::{InboundPublish, InboundRouting, MqttEventRouter};
use brenn_server::mqtt_router::{IngressRoute, MqttEventRouterImpl};
use brenn_server::webhook_router::WebhookEventRouterImpl;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};

use super::driver::tests::{
    BootFixture, Booted, READER, Tree, bodies_on, boot_with, document_subscribing_acl, hex,
    install_package_from, poll_until, staged_module,
};

/// The declared client every channel here is minted on.
const CLIENT: &str = "broker";
/// Typed `application/octet-stream` when the broker supplies no type.
const CAM: &str = "mqtt:broker:cam/front";
/// No declared type, under a tuning block.
const RAW: &str = "mqtt:broker:raw/front";
/// No tuning block.
const PLAIN: &str = "mqtt:broker:plain/front";
/// Bytes that are not UTF-8.
const NOT_UTF8: &[u8] = &[0xff, 0xd8, 0x00, 0x7f];

/// The document: one client, the two prefix tunings, and one fixture
/// instance per channel, each reporting on `brenn:report-<name>`. The reader
/// agent may read the `cam/` channels, as a conversation's
/// `MessageChannelGet` does.
fn ingress_document() -> String {
    let reports: String = ["cam", "raw", "plain"]
        .iter()
        .map(|name| {
            format!(
                "channel report_{name} at \"brenn:report-{name}\" {{\n    push_depth = 1;\n    \
                 retain_depth = 16;\n    standing_retain_depth = 16;\n}}\n"
            )
        })
        .collect();
    let instances: String = [("cam", CAM), ("raw", RAW), ("plain", PLAIN)]
        .iter()
        .map(|(name, address)| {
            format!(
                "new feeder-{name}: Feeder {{\n    grants = [ports, log];\n    \
                 in feed <- \"{address}\" {{ push_depth = 4; retain_depth = 4; }}\n    \
                 out report -> report_{name};\n}}\n"
            )
        })
        .collect();
    document_subscribing_acl(
        &format!(
            r#"mqtt_client {CLIENT} {{
    url = "mqtts://127.0.0.1:8883";
    qos = 1;
}}

channel at prefix "mqtt:broker:cam/" {{
    push_depth = 1;
    retain_depth = 16;
    standing_retain_depth = 16;
    untyped_content_type = "application/octet-stream";
}}
channel at prefix "mqtt:broker:raw/" {{
    push_depth = 1;
    retain_depth = 16;
    standing_retain_depth = 16;
}}
{reports}{PACKAGED}component Feeder {{
    abi = processor;
    requires = [ports, log];
    in feed;
    out report;
}}
{PACKAGED}
{instances}"#
        ),
        &[],
        &["topic_filter \"mqtt:broker:cam/#\""],
    )
}

/// The booted process, with the dispatcher running, and an ingress router
/// that publishes through its messenger over the three channels' routes.
async fn boot_ingress() -> (Tree, tempfile::TempDir, Booted, MqttEventRouterImpl) {
    let tree = Tree::holding(&ingress_document());
    let components = tempfile::tempdir().expect("a components root");
    install_package_from(
        components.path(),
        &staged_module(&tree),
        "brenn_processor_sdk_bytes_test.wasm",
    );
    let booted = boot_with(
        &tree,
        BootFixture {
            components_roots: vec![components.path().to_path_buf()],
            dispatcher: true,
            ..BootFixture::default()
        },
    )
    .await;
    let routes = [CAM, RAW, PLAIN]
        .iter()
        .map(|address| {
            let entry = booted
                .messenger
                .directory()
                .resolve(address)
                .expect("the binding mints the channel");
            IngressRoute {
                client_slug: CLIENT.to_string(),
                topic_filter: address
                    .strip_prefix("mqtt:broker:")
                    .expect("an mqtt address on the client")
                    .to_string(),
                channel_address: address.to_string(),
                channel_uuid: entry.uuid,
                urgency: Urgency::Normal,
            }
        })
        .collect();
    let router = MqttEventRouterImpl::new();
    let mut state = brenn_server::test_support::state::test_state(&booted.db);
    state.messenger = Some(Arc::clone(&booted.messenger));
    router.set_state(state, routes);
    (tree, components, booted, router)
}

/// The messages on `channel` as the fixture reported them, from the first
/// report on `report` whose `feed` window holds `wanted` of them; panics if
/// none arrives.
async fn reported(booted: &mut Booted, report: &str, channel: &str, wanted: usize) -> Vec<Value> {
    let messenger = Arc::clone(&booted.messenger);
    let found = poll_until(
        &format!("reports of {wanted} message(s) on {channel}"),
        1,
        booted.dispatcher.as_mut(),
        async || {
            bodies_on(&messenger, report)
                .await
                .iter()
                .filter_map(|body| {
                    let report: Value = serde_json::from_str(body).expect("a report is JSON");
                    let entries: Vec<Value> = report["windows"]
                        .as_array()
                        .expect("windows")
                        .iter()
                        .flat_map(|window| window["envelopes"].as_array().expect("envelopes"))
                        .filter(|entry| entry["header"]["channel"] == channel)
                        .cloned()
                        .collect();
                    (entries.len() == wanted).then_some(entries)
                })
                .collect::<Vec<_>>()
        },
    )
    .await;
    found.into_iter().next().expect("one report")
}

/// `entry`'s `mqtt_transport` is a live message's metadata — client, the
/// actual topic, the delivery QoS, a clear RETAIN flag, and a receive time
/// within `[from, to]` — and the header's `transport` key carries the same
/// value.
fn assert_mqtt_transport(entry: &Value, topic: &str, from: DateTime<Utc>, to: DateTime<Utc>) {
    let transport = &entry["mqtt_transport"]["ok"];
    assert_eq!(transport["client_slug"], CLIENT, "{entry}");
    assert_eq!(transport["topic"], topic, "{entry}");
    assert_eq!(transport["qos"], 1, "{entry}");
    assert_eq!(transport["retained"], false, "{entry}");
    let received: DateTime<Utc> = transport["received_at"]
        .as_str()
        .expect("a receive time")
        .parse()
        .expect("an RFC 3339 instant");
    assert!(
        from <= received && received <= to,
        "{received} in [{from}, {to}]"
    );
    assert_eq!(entry["header"]["transport"], json!({ "mqtt": transport }));
}

/// The webhook accessor refuses an MQTT message with the named error kind.
fn assert_webhook_refusal(entry: &Value) {
    let failed = json!({ "err": "processing-failed" });
    assert_eq!(entry["webhook_transport"], failed, "{entry}");
}

/// A binary payload with its own Content-Type: the fixture reads it
/// byte-exact under that type, `mqtt_transport()` returns the metadata, and
/// the webhook accessor refuses it. A conversation reading the channel is
/// shown the placeholder and the metadata, never the bytes.
#[tokio::test(flavor = "multi_thread")]
async fn a_typed_binary_payload_reaches_a_component_byte_exact() {
    let (_tree, _components, mut booted, router) = boot_ingress().await;

    let from = Utc::now();
    router
        .deliver_inbound(
            CLIENT,
            "cam/front",
            InboundPublish::new(NOT_UTF8.to_vec(), Some("image/jpeg".to_string()), 1, false),
            InboundRouting::ByTopic,
        )
        .await;
    let to = Utc::now();

    let entries = reported(&mut booted, "brenn:report-cam", CAM, 1).await;
    let entry = &entries[0];
    assert_eq!(entry["content_type"], "image/jpeg", "{entry}");
    assert_eq!(entry["hex"], hex(NOT_UTF8), "{entry}");
    assert_mqtt_transport(entry, "cam/front", from, to);
    assert_webhook_refusal(entry);

    let shown = booted
        .messenger
        .query(&MessageQuery {
            channel: CAM.to_string(),
            limit: 10,
            before: None,
            after: None,
            sender: None,
            search: None,
            calling_app_slug: READER.to_string(),
        })
        .await
        .expect("the reader may read the channel");
    let shown = serde_json::to_value(ConversationEnvelopes(&shown)).expect("serializes");
    let shown = &shown[0];
    assert_eq!(
        shown["body"],
        json!({ "binary": true, "content_type": "image/jpeg", "size": NOT_UTF8.len() }),
        "{shown}"
    );
    assert_eq!(shown["transport"], entry["header"]["transport"], "{shown}");
    assert!(
        !shown.to_string().contains(&hex(NOT_UTF8)),
        "no encoding of the bytes reaches a conversation: {shown}"
    );
}

/// A binary payload with no Content-Type is typed by the channel's
/// `untyped_content_type` and read byte-exact under it; on a channel that
/// declares none, the same payload is typed `application/octet-stream`.
#[tokio::test(flavor = "multi_thread")]
async fn an_untyped_binary_payload_takes_the_channels_declared_type_or_octet_stream() {
    let (_tree, _components, mut booted, router) = boot_ingress().await;

    let from = Utc::now();
    for topic in ["cam/front", "raw/front"] {
        router
            .deliver_inbound(
                CLIENT,
                topic,
                InboundPublish::new(NOT_UTF8.to_vec(), None, 1, false),
                InboundRouting::ByTopic,
            )
            .await;
    }
    let to = Utc::now();

    let entries = reported(&mut booted, "brenn:report-cam", CAM, 1).await;
    let entry = &entries[0];
    assert_eq!(entry["content_type"], "application/octet-stream", "{entry}");
    assert_eq!(entry["hex"], hex(NOT_UTF8), "{entry}");
    assert_mqtt_transport(entry, "cam/front", from, to);

    let entries = reported(&mut booted, "brenn:report-raw", RAW, 1).await;
    let entry = &entries[0];
    assert_eq!(entry["content_type"], "application/octet-stream", "{entry}");
    assert_eq!(entry["hex"], hex(NOT_UTF8), "{entry}");
    assert_mqtt_transport(entry, "raw/front", from, to);
}

/// An untyped UTF-8 payload on a channel with no tuning block is the untyped
/// text body, with its metadata in `transport`.
#[tokio::test(flavor = "multi_thread")]
async fn an_untyped_text_payload_reaches_a_component_as_text_with_its_transport() {
    let (_tree, _components, mut booted, router) = boot_ingress().await;

    let from = Utc::now();
    router
        .deliver_inbound(
            CLIENT,
            "plain/front",
            InboundPublish::new(b"21.5".to_vec(), None, 1, false),
            InboundRouting::ByTopic,
        )
        .await;
    let to = Utc::now();

    let entries = reported(&mut booted, "brenn:report-plain", PLAIN, 1).await;
    let entry = &entries[0];
    assert_eq!(entry["content_type"], Value::Null, "{entry}");
    assert_eq!(entry["as_text"], "21.5", "{entry}");
    assert_mqtt_transport(entry, "plain/front", from, to);
    assert_webhook_refusal(entry);
}

/// A retained PUBLISH carrying a Response Topic, Correlation Data and two
/// user properties of one name reaches a component's header and a
/// conversation's JSON with all four.
#[tokio::test(flavor = "multi_thread")]
async fn the_publish_properties_reach_a_component_and_a_conversation() {
    let (_tree, _components, mut booted, router) = boot_ingress().await;

    router
        .deliver_inbound(
            CLIENT,
            "cam/front",
            InboundPublish {
                bytes: b"on".to_vec().into(),
                content_type: Some("text/plain".to_string()),
                qos: 1,
                retained: true,
                response_topic: Some("cam/front/reply".to_string()),
                correlation_data: Some(vec![0x00, 0x01, 0xff].into()),
                user_properties: vec![
                    ("site".to_string(), "north".to_string()),
                    ("site".to_string(), "south".to_string()),
                ],
            },
            InboundRouting::ByTopic,
        )
        .await;

    let entries = reported(&mut booted, "brenn:report-cam", CAM, 1).await;
    let entry = &entries[0];
    let transport = &entry["mqtt_transport"]["ok"];
    assert_eq!(transport["retained"], true, "{entry}");
    assert_eq!(transport["response_topic"], "cam/front/reply", "{entry}");
    assert_eq!(transport["correlation_data_base64"], "AAH/", "{entry}");
    assert_eq!(
        transport["user_properties"],
        json!([["site", "north"], ["site", "south"]]),
        "{entry}"
    );
    assert_eq!(entry["header"]["transport"], json!({ "mqtt": transport }));

    let shown = booted
        .messenger
        .query(&MessageQuery {
            channel: CAM.to_string(),
            limit: 10,
            before: None,
            after: None,
            sender: None,
            search: None,
            calling_app_slug: READER.to_string(),
        })
        .await
        .expect("the reader may read the channel");
    let shown = serde_json::to_value(ConversationEnvelopes(&shown)).expect("serializes");
    assert_eq!(
        shown[0]["transport"], entry["header"]["transport"],
        "{shown}"
    );
}

// ── Webhook ──────────────────────────────────────────────────────────────

/// Its endpoint types bodies `application/octet-stream`.
const INBOX: &str = "webhook:inbox";
/// Its endpoint types bodies `application/x-www-form-urlencoded`, a non-text
/// type.
const FORM: &str = "webhook:form";
/// The default `application/json` endpoint.
const PLAINHOOK: &str = "webhook:plainhook";
/// The bearer token both endpoints verify, under the token id `phone`.
const TOKEN: &str = "s3cret";

/// The document: the three endpoints over the token in `secret`, and one
/// fixture instance owning each endpoint, reporting on `brenn:report-<slug>`.
fn webhook_document(secret: &std::path::Path) -> String {
    let secret = secret.display();
    let blocks: String = [
        (
            "inbox",
            "    content_type = \"application/octet-stream\";\n",
        ),
        (
            "form",
            "    content_type = \"application/x-www-form-urlencoded\";\n",
        ),
        ("plainhook", ""),
    ]
    .iter()
    .map(|(slug, content_type)| {
        format!(
            "webhook {slug} {{\n    mount = \"/webhooks/{slug}\";\n    \
             transport_ceiling_bytes = 65536;\n{content_type}    signature {{\n        \
             scheme = bearer-token;\n        header = \"authorization\";\n    }}\n    \
             token phone {{ secret_file = \"{secret}\"; }}\n}}\n\
             channel report_{slug} at \"brenn:report-{slug}\" {{\n    push_depth = 1;\n    \
             retain_depth = 16;\n    standing_retain_depth = 16;\n}}\n\
             new feeder-{slug}: Feeder {{\n    grants = [ports, log];\n    \
             in feed <- \"webhook:{slug}\" {{ push_depth = 4; retain_depth = 4; }}\n    \
             out report -> report_{slug};\n}}\n"
        )
    })
    .collect();
    document_subscribing_acl(
        &format!(
            r#"{PACKAGED}component Feeder {{
    abi = processor;
    requires = [ports, log];
    in feed;
    out report;
}}
{PACKAGED}
{blocks}"#
        ),
        &[],
        &[],
    )
}

/// The booted process, with the dispatcher running and the server's router
/// serving its endpoint table over TCP, the real webhook event router
/// publishing through its messenger. Answers the server's address.
async fn boot_webhooks() -> (Tree, tempfile::TempDir, Booted, std::net::SocketAddr) {
    let tree = Tree::new();
    let secret = tree.secret("inbox.token", TOKEN);
    tree.write(&webhook_document(&secret));
    let components = tempfile::tempdir().expect("a components root");
    install_package_from(
        components.path(),
        &staged_module(&tree),
        "brenn_processor_sdk_bytes_test.wasm",
    );
    let booted = boot_with(
        &tree,
        BootFixture {
            components_roots: vec![components.path().to_path_buf()],
            dispatcher: true,
            ..BootFixture::default()
        },
    )
    .await;
    let mut state = brenn_server::test_support::state::test_state(&booted.db);
    state.messenger = Some(Arc::clone(&booted.messenger));
    state.webhook = Arc::clone(&booted.webhook);
    let events = Arc::new(WebhookEventRouterImpl::new());
    events.set_state(state.clone());
    booted.webhook.set_router(events);
    let app = brenn_server::router::build_router(state, None, 0, 2576)
        .into_make_service_with_connect_info::<std::net::SocketAddr>();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a local port");
    let addr = listener.local_addr().expect("the bound address");
    tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("the test server serves");
    });
    (tree, components, booted, addr)
}

/// POST `body` to `/webhooks/<slug>` on `addr` as `content_type`, carrying
/// the bearer token; answers the response's status code.
async fn post(addr: std::net::SocketAddr, slug: &str, content_type: &str, body: &[u8]) -> u16 {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr)
        .await
        .expect("the test server accepts");
    let head = format!(
        "POST /webhooks/{slug} HTTP/1.1\r\nhost: 127.0.0.1\r\ncontent-type: {content_type}\r\n\
         authorization: {TOKEN}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    stream
        .write_all(head.as_bytes())
        .await
        .expect("the head is sent");
    stream.write_all(body).await.expect("the body is sent");
    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .await
        .expect("the response is read");
    let response = String::from_utf8_lossy(&response);
    response
        .strip_prefix("HTTP/1.1 ")
        .and_then(|rest| rest.get(..3))
        .expect("an HTTP/1.1 status line")
        .parse()
        .expect("a numeric status")
}

/// A non-UTF-8 body posted to a non-text endpoint is read by the fixture
/// byte-exact under the endpoint's type, and `webhook_transport()` returns the
/// slug, the token id, the client address, the receive time and the headers
/// with the credential masked; the MQTT accessor refuses it.
#[tokio::test(flavor = "multi_thread")]
async fn a_non_utf8_webhook_body_reaches_a_component_byte_exact() {
    let (_tree, _components, mut booted, addr) = boot_webhooks().await;

    let from = Utc::now();
    let status = post(addr, "inbox", "application/octet-stream", NOT_UTF8).await;
    let to = Utc::now();
    assert_eq!(status, 204);

    let entries = reported(&mut booted, "brenn:report-inbox", INBOX, 1).await;
    let entry = &entries[0];
    assert_eq!(entry["content_type"], "application/octet-stream", "{entry}");
    assert_eq!(entry["hex"], hex(NOT_UTF8), "{entry}");
    let transport = &entry["webhook_transport"]["ok"];
    assert_eq!(transport["endpoint_slug"], "inbox", "{entry}");
    assert_eq!(transport["key_id"], "phone", "{entry}");
    assert_eq!(transport["client_ip"], "127.0.0.1", "{entry}");
    let received: DateTime<Utc> = transport["received_at"]
        .as_str()
        .expect("a receive time")
        .parse()
        .expect("an RFC 3339 instant");
    assert!(
        from <= received && received <= to,
        "{received} in [{from}, {to}]"
    );
    let headers = transport["headers"].as_array().expect("headers");
    for (name, value) in [
        ("authorization", "[redacted]"),
        ("content-type", "application/octet-stream"),
    ] {
        assert!(
            headers.contains(&json!([name, value])),
            "{name}: {value} in {entry}"
        );
    }
    assert_eq!(
        entry["header"]["transport"],
        json!({ "webhook": transport })
    );
    assert_eq!(
        entry["mqtt_transport"],
        json!({ "err": "processing-failed" }),
        "{entry}"
    );
}

/// A JSON body on the default endpoint is the text body typed
/// `application/json`, with its metadata in `transport`.
#[tokio::test(flavor = "multi_thread")]
async fn a_json_webhook_body_reaches_a_component_as_typed_text_with_its_transport() {
    let (_tree, _components, mut booted, addr) = boot_webhooks().await;

    let body = br#"{"kind":"ping"}"#;
    assert_eq!(post(addr, "plainhook", "application/json", body).await, 204);

    let entries = reported(&mut booted, "brenn:report-plainhook", PLAINHOOK, 1).await;
    let entry = &entries[0];
    assert_eq!(entry["content_type"], "application/json", "{entry}");
    assert_eq!(entry["as_text"], r#"{"kind":"ping"}"#, "{entry}");
    let transport = &entry["webhook_transport"]["ok"];
    assert_eq!(transport["endpoint_slug"], "plainhook", "{entry}");
    assert_eq!(transport["key_id"], "phone", "{entry}");
    assert_eq!(
        entry["header"]["transport"],
        json!({ "webhook": transport })
    );
}

/// An endpoint of a non-text type admits a body that is not UTF-8, and a
/// UTF-8 body on it reaches a component as a non-text body of that type.
#[tokio::test(flavor = "multi_thread")]
async fn a_non_text_endpoint_admits_any_bytes_and_delivers_a_non_text_body() {
    let (_tree, _components, mut booted, addr) = boot_webhooks().await;

    let form = "application/x-www-form-urlencoded";
    assert_eq!(post(addr, "form", form, NOT_UTF8).await, 204);
    assert_eq!(post(addr, "form", form, b"a=1&b=2").await, 204);

    let entries = reported(&mut booted, "brenn:report-form", FORM, 2).await;
    for (entry, bytes) in entries.iter().zip([NOT_UTF8, b"a=1&b=2".as_slice()]) {
        assert_eq!(entry["content_type"], form, "{entry}");
        assert_eq!(entry["hex"], hex(bytes), "{entry}");
        assert_eq!(entry["as_text"], "malformed", "a non-text body: {entry}");
        assert_eq!(
            entry["webhook_transport"]["ok"]["endpoint_slug"], "form",
            "{entry}"
        );
    }
}
