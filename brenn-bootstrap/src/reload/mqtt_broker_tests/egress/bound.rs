//! A component's `out` port bound to an MQTT topic template, against the real
//! broker. The component publishes on the port as on any port; the message
//! lands on the binding's port channel, and the client's reader sends it with
//! the binding's QoS, retain flag, lifetime and reply topic on the rendered
//! topic and tells the binding's `outcomes` channel what became of it.
//!
//! The `processor-params-test` fixture publishes on its parameterized `state`
//! port and reports the id each publish returned; the `processor-blobs-test`
//! fixture publishes a body beside an attachment, which an MQTT message cannot
//! carry; the `processor-mqtt-port-test` fixture publishes on its `session`
//! port, declared `on mqtt`, stating QoS, retain flag and lifetime itself.

use std::time::Duration;

use rumqttc::mqttbytes::QoS;
use uuid::Uuid;

use brenn_envelope::delivery::{DeliveryDropCause, DeliveryKind};
use brenn_lib::messaging::{MessageEnvelope, mqtt_port_channel_address};
use brenn_messaging::config_reload::Outcome;
use brenn_mqtt::broker_gate;
use brenn_mqtt::test_support::{BrokerHarness, log_records_publish_from, session_client_id};

use super::super::super::driver::TriggerSource;
use super::super::super::driver::tests::{Booted, Tree};
use super::super::{BROKER_WAIT_SECS, trusted_ca};
use super::{
    TOPIC_PREFIX, activation_failures, await_received, await_statuses, boot_connected, closed_port,
    egress_document_with, kinds, next_publish, sender_conversation, status_channel, statuses,
    subscriber, wake, whole_seconds_from_now, window,
};

/// The consumer every case here declares.
const BOUND: &str = "bound-component";

/// The lifetime every binding here states, in seconds.
const LIFETIME_SECS: u16 = 20;

/// The channel the fixture's `report` port writes, which the cases read each
/// activation's results off.
const REPORT: &str = "brenn:bound-report";

/// The topic `state` renders for the device `device`.
fn state_topic(device: &str) -> String {
    format!("{TOPIC_PREFIX}/devices/{device}/state")
}

/// The Response Topic `state`'s `reply_topic` renders for the device `device`.
fn reply_topic(device: &str) -> String {
    format!("{TOPIC_PREFIX}/devices/{device}/reply")
}

/// The report channel and the sink the fixture's other output writes.
fn report_and_sink() -> String {
    format!(
        r#"{status}channel bound_report at "{REPORT}" {{
    push_depth = 1;
    retain_depth = 64;
    standing_retain_depth = 64;
}}
channel bound_sink at "brenn:bound-sink" {{
    push_depth = 1;
    retain_depth = 64;
    standing_retain_depth = 64;
}}
"#,
        status = status_channel(""),
    )
}

/// [`egress_document_with`] over `clients`, with the status channel
/// `brenn:status` and, when `bound_to` names a client, [`BOUND`] running the
/// `processor-params-test` fixture: its `state` port bound to
/// `devices/{device}/state` under [`TOPIC_PREFIX`] on that client, QoS 1,
/// retained, [`LIFETIME_SECS`], outcomes to `brenn:status`, replies to
/// `devices/{device}/reply` under [`TOPIC_PREFIX`].
fn params_document(
    clients: &[(&str, u16)],
    ca_file: &std::path::Path,
    bound_to: Option<&str>,
) -> String {
    let component = bound_to.map_or_else(String::new, |client| {
        format!(
            r#"{packaged}component ParamsTest {{
    abi = processor;
    requires = [ports, log, blobs];
    in in;
    out report;
    out state(device);
    out plain;
}}
{packaged}
new {BOUND}: ParamsTest {{
    grants = [ports, log, blobs];
    in in <- work {{ push_depth = 4; }}
    out report -> bound_report;
    out state -> "mqtt:{client}:{TOPIC_PREFIX}/devices/{{device}}/state" {{
        qos = 1;
        retain = true;
        lifetime_secs = {LIFETIME_SECS};
        outcomes = status;
        reply_topic = "{TOPIC_PREFIX}/devices/{{device}}/reply";
    }}
    out plain -> bound_sink;
}}
"#,
            packaged = brenn_lib::config::PACKAGED,
        )
    });
    egress_document_with(
        clients,
        ca_file,
        &format!("{}{component}", report_and_sink()),
    )
}

/// [`egress_document_with`] over the one client `ha` at `port`, with
/// [`BOUND`] running the `processor-blobs-test` fixture: its `a` port bound
/// to the one topic `blob` under [`TOPIC_PREFIX`], QoS 1, [`LIFETIME_SECS`],
/// outcomes to `brenn:status`.
fn blobs_document(port: u16, ca_file: &std::path::Path) -> String {
    egress_document_with(
        &[("ha", port)],
        ca_file,
        &format!(
            r#"{channels}{packaged}component BlobsTest {{
    abi = processor;
    requires = [ports, log, blobs];
    in in;
    optional in feed;
    out report;
    out a;
    out b;
}}
{packaged}
new {BOUND}: BlobsTest {{
    grants = [ports, log, blobs];
    in in <- work {{ push_depth = 4; }}
    out report -> bound_report;
    out a -> "mqtt:ha:{TOPIC_PREFIX}/blob" {{
        qos = 1;
        lifetime_secs = {LIFETIME_SECS};
        outcomes = status;
    }}
    out b -> bound_sink;
}}
"#,
            channels = report_and_sink(),
            packaged = brenn_lib::config::PACKAGED,
        ),
    )
}

/// The topic `session` renders for the session `id`.
fn session_topic(id: &str) -> String {
    format!("{TOPIC_PREFIX}/sessions/{id}")
}

/// [`egress_document_with`] over the one client `ha` at `port`, with
/// [`BOUND`] running the `processor-mqtt-port-test` fixture: its typed
/// `session` port bound to `sessions/{id}` under [`TOPIC_PREFIX`], QoS 1, not
/// retained, [`LIFETIME_SECS`], outcomes to `brenn:status`, replies to
/// `sessions/{id}/reply` under [`TOPIC_PREFIX`]; its `delivery` input bound
/// to `brenn:status`, never woken by it.
fn typed_document(port: u16, ca_file: &std::path::Path) -> String {
    egress_document_with(
        &[("ha", port)],
        ca_file,
        &format!(
            r#"{channels}{packaged}component MqttPortTest {{
    abi = processor;
    requires = [ports, log, blobs, mqtt-port];
    in in;
    optional in delivery;
    out report;
    out session(id) on mqtt;
}}
{packaged}
new {BOUND}: MqttPortTest {{
    grants = [ports, log, blobs, mqtt-port];
    in in <- work {{ push_depth = 4; }}
    in delivery <- status {{ push_depth = 0; }}
    out report -> bound_report;
    out session -> "mqtt:ha:{TOPIC_PREFIX}/sessions/{{id}}" {{
        qos = 1;
        retain = false;
        lifetime_secs = {LIFETIME_SECS};
        outcomes = status;
        reply_topic = "{TOPIC_PREFIX}/sessions/{{id}}/reply";
    }}
}}
"#,
            channels = report_and_sink(),
            packaged = brenn_lib::config::PACKAGED,
        ),
    )
}

/// Wake [`BOUND`] with `script` on `work`, as the sender agent.
async fn wake_bound(booted: &Booted, conversation: i64, script: &str) {
    wake(booted, conversation, script.to_string()).await;
}

/// Every result the fixture has reported on [`REPORT`], oldest first.
async fn results(booted: &Booted) -> Vec<String> {
    window(booted, REPORT)
        .await
        .into_iter()
        .flat_map(|envelope| {
            let report: serde_json::Value =
                serde_json::from_str(envelope.body.as_text().expect("a report is text"))
                    .expect("a report is JSON");
            report["results"]
                .as_array()
                .expect("a report holds its results")
                .iter()
                .map(|result| result.as_str().expect("a result is a word").to_string())
                .collect::<Vec<_>>()
        })
        .collect()
}

/// The fixture's results once there are `count`.
async fn await_results(booted: &Booted, count: usize) -> Vec<String> {
    brenn_mqtt::test_support::poll_until(
        BROKER_WAIT_SECS,
        || async {
            let found = results(booted).await;
            (found.len() >= count).then_some(found)
        },
        || async { format!("{BOUND} never reported {count} results") },
    )
    .await
}

/// The id a `pp` result reports.
fn returned_id(result: &str) -> Uuid {
    let id = result
        .strip_prefix("id:")
        .unwrap_or_else(|| panic!("the publish was refused: {result}"));
    Uuid::parse_str(id).expect("the fixture reports a UUID")
}

/// The rows of [`BOUND`]'s port channel for `port` on `ha`, oldest first.
async fn port_channel_rows(booted: &Booted, port: &str) -> Vec<MessageEnvelope> {
    window(booted, &mqtt_port_channel_address("ha", BOUND, port)).await
}

/// The Message Expiry Interval `publish` carried.
fn expiry_of(publish: &rumqttc::mqttbytes::v5::Publish) -> u32 {
    publish
        .properties
        .as_ref()
        .and_then(|props| props.message_expiry_interval)
        .expect("a bound lifetime is sent as a Message Expiry Interval")
}

/// A publish on a bound port arrives on the topic its parameter renders, with
/// the binding's QoS, retain flag and lifetime and the Response Topic its
/// `reply_topic` renders; the binding's outcomes channel
/// is told `handed` then `delivered` under the id the call returned, and the
/// row on the port channel is the component's, under that id, with its
/// parameters and no transport metadata.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bound_ports_publish_arrives_on_its_rendered_topic_and_tells_its_outcomes() {
    broker_gate!();

    let harness = BrokerHarness::start();
    let (_ca_dir, ca_file) = trusted_ca();
    let components = tempfile::tempdir().expect("a components root");
    let tree = Tree::holding(&params_document(
        &[("ha", harness.port)],
        &ca_file,
        Some("ha"),
    ));
    let booted = boot_connected(&tree, components.path(), "brenn_processor_params_test.wasm").await;
    let conversation = sender_conversation(&booted).await;
    let topic = state_topic("porch");
    let mut live = subscriber(harness.port, &topic).await;

    wake_bound(&booted, conversation, "pp state on device=porch").await;
    let publish = next_publish(&mut live, "the bound port's publish").await;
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
        Some(reply_topic("porch").as_str()),
        "the binding's reply topic, rendered with the publish's parameters"
    );

    let [result] = await_results(&booted, 1)
        .await
        .try_into()
        .expect("one result");
    let id = returned_id(&result);
    assert_eq!(
        kinds(&await_statuses(&booted, 2).await),
        vec![(id, DeliveryKind::Handed), (id, DeliveryKind::Delivered)],
    );
    let rows = port_channel_rows(&booted, "state").await;
    let [row] = rows.as_slice() else {
        panic!("one row on the port channel, got {rows:?}");
    };
    assert_eq!(row.message_id, id);
    assert_eq!(
        row.sender,
        brenn_lib::messaging::ParticipantId::for_wasm(BOUND).as_str()
    );
    assert!(row.transport.is_none(), "{row:?}");
    assert_eq!(
        row.parameters,
        [("device".to_string(), "porch".to_string())].into()
    );

    // The broker kept it as the topic's retained message: a subscriber that
    // arrives afterwards is handed it with the retain flag set.
    let mut late = subscriber(harness.port, &topic).await;
    let retained = next_publish(&mut late, "the retained message").await;
    assert!(retained.retain, "the binding's retain flag was sent");
    assert_eq!(&retained.payload[..], b"on");
    assert!(activation_failures(&booted).is_empty());

    booted.stop_mqtt();
}

/// A deferred publish on a bound port is sent and told nothing before its
/// release, and is sent after it with the binding's lifetime counted from the
/// release time, not from the publish.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deferred_publish_on_a_bound_port_counts_its_lifetime_from_its_release() {
    broker_gate!();

    let harness = BrokerHarness::start();
    let (_ca_dir, ca_file) = trusted_ca();
    let components = tempfile::tempdir().expect("a components root");
    let tree = Tree::holding(&params_document(
        &[("ha", harness.port)],
        &ca_file,
        Some("ha"),
    ));
    let booted = boot_connected(&tree, components.path(), "brenn_processor_params_test.wasm").await;
    let conversation = sender_conversation(&booted).await;
    let topic = state_topic("hall");
    let mut live = subscriber(harness.port, &topic).await;

    let since = harness.log_len();
    let release_at = whole_seconds_from_now(6);
    wake_bound(
        &booted,
        conversation,
        &format!(
            "pp state later device=hall @{}",
            release_at.timestamp_millis()
        ),
    )
    .await;
    let [result] = await_results(&booted, 1)
        .await
        .try_into()
        .expect("one result");
    let id = returned_id(&result);
    assert!(
        port_channel_rows(&booted, "state").await.is_empty(),
        "a parked publish holds no place on the port channel"
    );
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert!(
        statuses(&booted).await.is_empty(),
        "nothing told before release"
    );
    assert!(
        !log_records_publish_from(&harness.log()[since..], &session_client_id("ha"), &topic),
        "nothing sent before release"
    );

    let publish = next_publish(&mut live, "the released publish").await;
    assert!(chrono::Utc::now() >= release_at, "sent at or after release");
    assert_eq!(&publish.payload[..], b"later");
    // Counted from the publish, six of its seconds would be gone already.
    let expiry = expiry_of(&publish);
    assert!(
        (u32::from(LIFETIME_SECS) - 3..=u32::from(LIFETIME_SECS)).contains(&expiry),
        "expiry {expiry} is not counted from the release"
    );
    assert_eq!(
        kinds(&await_statuses(&booted, 2).await),
        vec![(id, DeliveryKind::Handed), (id, DeliveryKind::Delivered)],
    );
    let rows = port_channel_rows(&booted, "state").await;
    let [row] = rows.as_slice() else {
        panic!("one row on the port channel, got {rows:?}");
    };
    assert_eq!(row.deferred_until, Some(release_at));
    assert!(activation_failures(&booted).is_empty());

    booted.stop_mqtt();
}

/// A body beside an attachment, which one MQTT payload cannot carry, is
/// accepted at the call, reported `rejected` with the reason on the binding's
/// outcomes channel and no `handed`, and never reaches the broker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_body_beside_an_attachment_is_rejected_and_never_sent() {
    broker_gate!();

    let harness = BrokerHarness::start();
    let (_ca_dir, ca_file) = trusted_ca();
    let components = tempfile::tempdir().expect("a components root");
    let tree = Tree::holding(&blobs_document(harness.port, &ca_file));
    let booted = boot_connected(&tree, components.path(), "brenn_processor_blobs_test.wasm").await;
    let conversation = sender_conversation(&booted).await;
    let topic = format!("{TOPIC_PREFIX}/blob");

    let since = harness.log_len();
    wake_bound(
        &booted,
        conversation,
        "create text/plain\nwrite 0 0 6869\nseal 0\npublish a hello payload=0",
    )
    .await;
    assert_eq!(
        await_results(&booted, 4).await,
        vec!["writer:0", "ok", "blob:0", "ok"],
        "the call accepts what the binding cannot send"
    );
    let found = await_statuses(&booted, 1).await;
    let rows = port_channel_rows(&booted, "a").await;
    let [row] = rows.as_slice() else {
        panic!("one row on the port channel, got {rows:?}");
    };
    let [status] = found.as_slice() else {
        panic!("one status, got {found:?}");
    };
    assert_eq!(status.message_id, row.message_id);
    let DeliveryKind::Rejected { reason } = &status.kind else {
        panic!("the message is rejected, got {status:?}");
    };
    assert!(
        reason.contains("a body and an attachment"),
        "the reason says why: {reason}"
    );

    // A later message on the same channel is sent, so the reader has passed
    // the rejected one: had it been sent, the broker would have logged it
    // first.
    wake_bound(&booted, conversation, "publish a after").await;
    await_received(&harness, since, "ha", &[&topic]).await;
    assert_eq!(
        brenn_mqtt::test_support::log_publishes_from(
            &harness.log()[since..],
            &session_client_id("ha"),
            &topic
        ),
        1,
        "only the sendable message reached the broker"
    );
    assert!(activation_failures(&booted).is_empty());

    booted.stop_mqtt();
}

/// A reload that removes the client a port is bound to must change its
/// consumer, which is retired before the client's reader: the message the
/// component had parked on the port channel is taken and told `dropped`,
/// `removed` on the consumer's own authority, and the reload applies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reload_removing_the_client_retires_the_bound_consumer_first() {
    broker_gate!();

    let harness = BrokerHarness::start();
    let (_ca_dir, ca_file) = trusted_ca();
    let components = tempfile::tempdir().expect("a components root");
    let spare = closed_port();
    let tree = Tree::holding(&params_document(
        &[("ha", harness.port), ("spare", spare)],
        &ca_file,
        Some("ha"),
    ));
    let mut booted =
        boot_connected(&tree, components.path(), "brenn_processor_params_test.wasm").await;
    let conversation = sender_conversation(&booted).await;
    let port_channel = mqtt_port_channel_address("ha", BOUND, "state");

    let release_at = whole_seconds_from_now(600);
    wake_bound(
        &booted,
        conversation,
        &format!(
            "pp state someday device=attic @{}",
            release_at.timestamp_millis()
        ),
    )
    .await;
    let [result] = await_results(&booted, 1)
        .await
        .try_into()
        .expect("one result");
    let parked = returned_id(&result);

    tree.write(&params_document(&[("spare", spare)], &ca_file, None));
    booted.driver.reload(TriggerSource::Signal).await;
    let status = booted.last_status().await;
    assert_eq!(status.outcome, Outcome::Applied, "{:?}", status.refusals);
    assert_eq!(status.delta.mqtt_clients_removed, vec!["ha".to_string()]);
    assert_eq!(status.delta.consumers_removed, vec![BOUND.to_string()]);
    assert!(
        booted
            .messenger
            .directory()
            .resolve(&port_channel)
            .is_none()
    );
    assert_eq!(
        kinds(&statuses(&booted).await),
        vec![(
            parked,
            DeliveryKind::Dropped {
                cause: DeliveryDropCause::Removed
            }
        )],
    );
    let refused = super::egress_alerts(&booted, "status not published", "ha");
    assert!(refused.is_empty(), "{refused:?}");
    assert!(activation_failures(&booted).is_empty());

    booted.stop_mqtt();
}

/// A typed port's publish arrives with the QoS, retain flag and lifetime its
/// publisher stated, against a binding that states others, and with the
/// binding's Response Topic; its outcomes arrive on the input port
/// `outcome-port` names, under the id the call returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_typed_ports_publish_arrives_with_its_stated_options_and_its_outcomes_where_named() {
    broker_gate!();

    let harness = BrokerHarness::start();
    let (_ca_dir, ca_file) = trusted_ca();
    let components = tempfile::tempdir().expect("a components root");
    let tree = Tree::holding(&typed_document(harness.port, &ca_file));
    let booted = boot_connected(
        &tree,
        components.path(),
        "brenn_processor_mqtt_port_test.wasm",
    )
    .await;
    let conversation = sender_conversation(&booted).await;
    let topic = session_topic("s1");
    let mut live = subscriber(harness.port, &topic).await;

    wake_bound(
        &booted,
        conversation,
        "outcome session; mp session on id=s1 qos:2 retain:true life:600",
    )
    .await;
    let publish = next_publish(&mut live, "the typed port's publish").await;
    assert_eq!(&publish.payload[..], b"on");
    let expiry = expiry_of(&publish);
    assert!(
        (595..=600).contains(&expiry),
        "expiry {expiry} is what remained of the stated 600s, not the binding's {LIFETIME_SECS}s"
    );
    assert_eq!(
        publish
            .properties
            .as_ref()
            .and_then(|props| props.response_topic.as_deref()),
        Some(format!("{TOPIC_PREFIX}/sessions/s1/reply").as_str()),
        "the binding's reply topic, rendered with the publish's parameters"
    );

    let results = await_results(&booted, 2).await;
    let [named, published] = results.as_slice() else {
        panic!("two results, got {results:?}");
    };
    assert_eq!(
        named, "delivery",
        "the input port bound to the outcomes channel"
    );
    let id = returned_id(published);
    let found = await_statuses(&booted, 2).await;
    assert_eq!(
        kinds(&found),
        vec![(id, DeliveryKind::Handed), (id, DeliveryKind::Delivered)],
    );
    for status in &found {
        assert_eq!(
            status.mqtt.as_ref().map(|mqtt| mqtt.qos),
            Some(2),
            "sent at the stated QoS, not the binding's: {status:?}"
        );
    }

    // The binding states no retain flag; the publisher's made the broker keep
    // it as the topic's retained message.
    let mut late = subscriber(harness.port, &topic).await;
    let retained = next_publish(&mut late, "the retained message").await;
    assert!(retained.retain, "the stated retain flag was sent");
    assert_eq!(&retained.payload[..], b"on");
    assert!(activation_failures(&booted).is_empty());

    booted.stop_mqtt();
}

/// An empty body with a stated retain flag clears the topic's retained
/// message: a subscriber arriving afterwards is handed nothing retained, so
/// the first publish it sees is the next live one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_retained_publish_on_a_typed_port_clears_the_retained_message() {
    broker_gate!();

    let harness = BrokerHarness::start();
    let (_ca_dir, ca_file) = trusted_ca();
    let components = tempfile::tempdir().expect("a components root");
    let tree = Tree::holding(&typed_document(harness.port, &ca_file));
    let booted = boot_connected(
        &tree,
        components.path(),
        "brenn_processor_mqtt_port_test.wasm",
    )
    .await;
    let conversation = sender_conversation(&booted).await;
    let topic = session_topic("s2");
    let mut live = subscriber(harness.port, &topic).await;

    wake_bound(
        &booted,
        conversation,
        "mp session on id=s2 retain:true; mp session - id=s2 retain:true",
    )
    .await;
    assert_eq!(
        &next_publish(&mut live, "the retained publish")
            .await
            .payload[..],
        b"on"
    );
    assert!(
        next_publish(&mut live, "the clear")
            .await
            .payload
            .is_empty(),
        "an empty body is sent as an empty payload"
    );
    await_statuses(&booted, 4).await;

    let mut late = subscriber(harness.port, &topic).await;
    wake_bound(&booted, conversation, "mp session after id=s2").await;
    let first = next_publish(&mut late, "the late subscriber's first publish").await;
    assert_eq!(
        &first.payload[..],
        b"after",
        "the late subscriber was handed no retained message"
    );
    assert!(!first.retain);
    assert!(activation_failures(&booted).is_empty());

    booted.stop_mqtt();
}
