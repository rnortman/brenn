//! A port publishing into a port channel under a real `Messenger`:
//! `processor-params-test`'s `state` port is bound to
//! `brenn:egress/mqtt/home/port/<slug>/state`, the channel an `out` port bound
//! to an MQTT topic publishes into, and admitted to it by the one exact
//! `brenn_publish` entry boot writes for such a binding. Its `plain` port is
//! bound to an ordinary durable channel.
//!
//! Every new text message on the consumer's `in` channel is a script; the
//! fixture's report lists what each command returned.

use super::non_text::{READER, activate, attach_subscribers, durable, report_channel, results};
use super::*;

use brenn_envelope::grants::AppCapability;
use brenn_lib::access::AppPolicy;
use brenn_lib::access::acl::ChannelMatcher;
use brenn_messaging::Messenger;
use brenn_messaging::mqtt_outbound::mqtt_port_channel_entry;
use std::collections::HashMap;

const PARAMS_WASM: &str = "brenn-wasm/target/components/brenn_processor_params_test.wasm";

/// The client the port channel's address names.
const CLIENT: &str = "home";

/// A messenger holding the consumer's script, report, `plain` and port
/// channels, and the consumer over it.
struct Rig {
    messenger: Arc<Messenger>,
    script: ChannelEntry,
    report: ChannelEntry,
    port_channel: ChannelEntry,
    plain: ChannelEntry,
    cfg: WasmConsumerConfig,
    _blobs: testutils::TempBlobDir,
}

/// The consumer's publish authority as boot builds it for a port bound to
/// MQTT: the exact entry naming its port channel, beside a prefix entry
/// covering every name outside the egress namespace.
fn policy(port_channel: &str) -> AppPolicy {
    let mut policy = AppPolicy::with_grants(&[AppCapability::MessagingPublish]);
    let bare = port_channel
        .strip_prefix("brenn:")
        .expect("a port channel is a brenn: address");
    policy.acls.brenn_publish = vec![
        ChannelMatcher::Exact(bare.to_string()),
        ChannelMatcher::Prefix(String::new()),
    ];
    policy
}

/// The rig as `slug`, the egress reader holding its position on the port
/// channel when `in_service`.
async fn rig(slug: &str, in_service: bool) -> Rig {
    let script = durable(
        &format!("brenn:pc-in-{slug}"),
        false,
        &[(slug, Depth::Unbounded, Depth::Unbounded)],
    );
    let report = report_channel(&format!("brenn:pc-report-{slug}"));
    let plain = durable(&format!("brenn:pc-plain-{slug}"), false, &[]);
    let port_channel = mqtt_port_channel_entry(
        CLIENT,
        &brenn_lib::messaging::PortOwner::Consumer(slug.to_string()),
        "state",
        &brenn_lib::messaging::config::SystemChannelTuning::default(),
        &MessagingGlobalConfig::default(),
    );
    let entries = [
        script.clone(),
        report.clone(),
        plain.clone(),
        port_channel.clone(),
    ];
    let blobs = testutils::TempBlobDir::new();
    let messenger = attach_subscribers(
        testutils::install_blob_store_at(
            super::non_text::unattached_messenger(&entries, HashMap::new()).await,
            blobs.path(),
        )
        .await,
        &entries,
    )
    .await;
    if in_service {
        testutils::attach_egress_reader_at(&messenger, &port_channel.address).await;
    }

    let outputs = vec![
        output("report", &report),
        output("state", &port_channel),
        output("plain", &plain),
    ];
    let acl_policy = policy(&port_channel.address);
    let output_acl: brenn_wasm::OutputAclFn =
        Arc::new(move |addr: &str| match ChannelScheme::split(addr) {
            Some((scheme, name)) => {
                brenn_lib::messaging::gates::publish_acl_allows(&acl_policy, scheme, name)
            }
            None => false,
        });
    let component = Arc::new(ProcessorComponent::load(ProcessorLoadSpec {
        declared_out_ports: ["report", "state", "plain"]
            .into_iter()
            .map(String::from)
            .collect(),
        port_parameters: [(
            "state".to_string(),
            ["device".to_string()].into_iter().collect(),
        )]
        .into_iter()
        .collect(),
        output_ports: output_specs(&outputs),
        input_amplification_mt: test_amp_map(),
        grants: [
            ComponentGrant::Ports,
            ComponentGrant::Log,
            ComponentGrant::Blobs,
        ]
        .into_iter()
        .collect(),
        alerter: noop_proc_alerter(),
        output_acl,
        blob_host: Some(crate::blob_host_over(&messenger).expect("the messenger has a blob store")),
        ..ProcessorLoadSpec::minimal(std::path::Path::new(PARAMS_WASM), slug)
    }));
    let cfg = consumer(
        slug,
        component,
        &messenger,
        vec![input(slug, "in", &script)],
        outputs,
    );
    Rig {
        messenger,
        script,
        report,
        port_channel,
        plain,
        cfg,
        _blobs: blobs,
    }
}

impl Rig {
    /// Hand the consumer `script`, activate it once, and return the result
    /// words of the one report it published.
    async fn run(&self, script: &str) -> Vec<String> {
        testutils::insert_bus_message(&self.messenger, &self.script, script, ChannelScheme::Brenn)
            .await;
        activate(&self.cfg).await;
        let reader = ParticipantId::for_wasm(READER);
        let reports: Vec<serde_json::Value> = testutils::owed_everywhere(&self.messenger, &reader)
            .await
            .into_iter()
            .filter(|(channel, _)| *channel == self.report.address)
            .map(|(_, envelope)| {
                serde_json::from_str(envelope.body.as_text().expect("a report is text"))
                    .expect("a report is JSON")
            })
            .collect();
        testutils::consume_owed(&self.messenger, &self.report.address, &reader).await;
        let [report] = reports.as_slice() else {
            panic!("one activation, one report: {reports:?}");
        };
        results(report).into_iter().map(String::from).collect()
    }

    /// Every row retained on `entry`, oldest first.
    async fn rows(&self, entry: &ChannelEntry) -> Vec<brenn_envelope::MessageEnvelope> {
        testutils::retained_on(&self.messenger, &entry.address)
            .await
            .into_iter()
            .map(|(_, envelope)| envelope)
            .collect()
    }
}

/// The id a `pp` result word carries.
fn id_of(word: &str) -> uuid::Uuid {
    let id = word
        .strip_prefix("id:")
        .unwrap_or_else(|| panic!("{word:?} is not an id"));
    uuid::Uuid::parse_str(id).expect("the fixture reports the id as a UUID")
}

/// Epoch milliseconds an hour from now: a `deliver-after` no test reaches.
fn an_hour_on() -> u64 {
    let at = chrono::Utc::now() + chrono::Duration::hours(1);
    u64::try_from(at.timestamp_millis()).expect("after the epoch")
}

#[tokio::test]
async fn a_publish_lands_on_the_port_channel_with_its_parameters_and_id() {
    let rig = rig("pc-lands", true).await;
    let words = rig.run("pp state on device=kitchen").await;
    let [word] = words.as_slice() else {
        panic!("one result: {words:?}");
    };
    let id = id_of(word);

    let rows = rig.rows(&rig.port_channel).await;
    let [row] = rows.as_slice() else {
        panic!("one row on the port channel: {rows:?}");
    };
    assert_eq!(
        row.message_id, id,
        "committed under the id the call returned"
    );
    assert_eq!(
        row.transport, None,
        "a port channel's row names no transport"
    );
    assert_eq!(row.body.as_text().expect("a text body"), "on");
    assert_eq!(
        row.parameters,
        [("device".to_string(), "kitchen".to_string())]
            .into_iter()
            .collect()
    );
    assert_eq!(
        row.sender,
        ParticipantId::for_wasm("pc-lands").as_str(),
        "published by the consumer whose binding created the channel"
    );
    assert!(rig.rows(&rig.plain).await.is_empty());
}

/// The handle the specification scaffold generates for a parameterized port
/// publishes with its parameters and does not trap.
#[tokio::test]
async fn the_generated_handle_lands_on_the_port_channel_with_its_parameters_and_id() {
    let rig = rig("pc-handle", true).await;
    let words = rig.run("handle state on kitchen").await;
    let [word] = words.as_slice() else {
        panic!("one result: {words:?}");
    };
    let id = id_of(word);

    let rows = rig.rows(&rig.port_channel).await;
    let [row] = rows.as_slice() else {
        panic!("one row on the port channel: {rows:?}");
    };
    assert_eq!(
        row.message_id, id,
        "committed under the id the handle returned"
    );
    assert_eq!(row.transport, None);
    assert_eq!(
        row.body
            .as_text()
            .expect("the handle publishes untyped text"),
        r#"{"text":"on"}"#
    );
    assert_eq!(
        row.parameters,
        [("device".to_string(), "kitchen".to_string())]
            .into_iter()
            .collect()
    );
    assert!(rig.rows(&rig.plain).await.is_empty());

    assert_eq!(
        rig.run("handle state off a/b").await,
        ["invalid-parameter"],
        "a bad value through the handle is the function's refusal"
    );
    assert_eq!(rig.rows(&rig.port_channel).await.len(), 1);
}

#[tokio::test]
async fn a_parked_publish_is_in_its_ports_window_alone_and_is_edited_and_cancelled() {
    let rig = rig("pc-parked", true).await;
    let at = an_hour_on();
    let words = rig.run(&format!("pp state first device=hall @{at}")).await;
    id_of(&words[0]);
    assert!(
        rig.rows(&rig.port_channel).await.is_empty(),
        "a parked message is not retained, so the reader cannot see it"
    );

    assert_eq!(
        rig.run("parked state; parked plain; edit state 0 second")
            .await,
        ["first", "-", "ok"]
    );
    assert_eq!(
        rig.run("parked state; cancel state 0").await,
        ["second", "ok"]
    );
    assert_eq!(rig.run("parked state").await, ["-"]);
    assert!(rig.rows(&rig.port_channel).await.is_empty());
}

#[tokio::test]
async fn a_parameterless_publish_on_the_parameterized_port_traps_and_publishes_nothing() {
    let rig = rig("pc-trap", true).await;
    testutils::insert_bus_message(
        &rig.messenger,
        &rig.script,
        "plain state on",
        ChannelScheme::Brenn,
    )
    .await;
    activate(&rig.cfg).await;
    assert!(rig.rows(&rig.port_channel).await.is_empty());
    assert!(
        testutils::owed_everywhere(&rig.messenger, &ParticipantId::for_wasm(READER))
            .await
            .is_empty(),
        "a trapped activation publishes no report"
    );
}

#[tokio::test]
async fn a_bad_parameter_value_is_refused_at_the_call() {
    let rig = rig("pc-value", true).await;
    assert_eq!(
        rig.run("pp state on device=a/b; pp state on device=$sys")
            .await,
        ["invalid-parameter", "invalid-parameter"]
    );
    assert!(rig.rows(&rig.port_channel).await.is_empty());
}

/// The reader's position on a port channel is what makes a commit there
/// reach the broker; a component publishing into one is retired before the
/// position is given up, so a flush that finds none is a host bug.
#[tokio::test]
#[should_panic(expected = "whose egress reader holds no position on it")]
async fn a_flush_to_a_port_channel_with_no_reader_position_panics() {
    let rig = rig("pc-unread", false).await;
    rig.run("pp state on device=kitchen").await;
}
