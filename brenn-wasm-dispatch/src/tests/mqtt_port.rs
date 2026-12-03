//! A typed port publishing into its port channel under a real `Messenger`:
//! `processor-mqtt-port-test`'s `session` port, declared `on mqtt` with the
//! parameter `id`, is bound to `brenn:egress/mqtt/home/port/<slug>/session`
//! and admitted to it by the one exact `brenn_publish` entry boot writes for
//! such a binding. Its `delivery` input is bound to a channel the rig names as
//! `session`'s outcome destination when asked to.
//!
//! Every new text message on the consumer's `in` channel is a script; the
//! fixture's report lists what each command returned.

use super::non_text::{READER, activate, attach_subscribers, durable, report_channel, results};
use super::*;

use std::num::NonZeroU32;

use brenn_envelope::grants::AppCapability;
use brenn_envelope::{MqttLifetime, MqttPortOptions, TransportMeta};
use brenn_lib::access::AppPolicy;
use brenn_lib::access::acl::ChannelMatcher;
use brenn_messaging::Messenger;
use brenn_messaging::mqtt_outbound::mqtt_port_channel_entry;
use std::collections::HashMap;

const MQTT_PORT_WASM: &str = "brenn-wasm/target/components/brenn_processor_mqtt_port_test.wasm";

/// The client the port channel's address names.
const CLIENT: &str = "home";

/// A messenger holding the consumer's script, report, delivery and port
/// channels, and the consumer over it.
struct Rig {
    messenger: Arc<Messenger>,
    script: ChannelEntry,
    report: ChannelEntry,
    port_channel: ChannelEntry,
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
/// channel. `session`'s outcomes reach `delivery` when `outcomes_read`, and
/// no input port otherwise.
async fn rig(slug: &str, outcomes_read: bool) -> Rig {
    let script = durable(
        &format!("brenn:mp-in-{slug}"),
        false,
        &[(slug, Depth::Unbounded, Depth::Unbounded)],
    );
    let report = report_channel(&format!("brenn:mp-report-{slug}"));
    let delivery = durable(
        &format!("brenn:mp-delivery-{slug}"),
        false,
        &[(slug, Depth::Unbounded, Depth::Unbounded)],
    );
    let port_channel = mqtt_port_channel_entry(
        CLIENT,
        &brenn_lib::messaging::PortOwner::Consumer(slug.to_string()),
        "session",
        &brenn_lib::messaging::config::SystemChannelTuning::default(),
        &MessagingGlobalConfig::default(),
    );
    let entries = [
        script.clone(),
        report.clone(),
        delivery.clone(),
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
    testutils::attach_egress_reader_at(&messenger, &port_channel.address).await;

    let outputs = vec![output("report", &report), output("session", &port_channel)];
    let acl_policy = policy(&port_channel.address);
    let output_acl: brenn_wasm::OutputAclFn =
        Arc::new(move |addr: &str| match ChannelScheme::split(addr) {
            Some((scheme, name)) => {
                brenn_lib::messaging::gates::publish_acl_allows(&acl_policy, scheme, name)
            }
            None => false,
        });
    let mut amplification = test_amp_map();
    amplification.insert("delivery".to_string(), 1000);
    let component = Arc::new(ProcessorComponent::load(ProcessorLoadSpec {
        declared_out_ports: ["report", "session"]
            .into_iter()
            .map(String::from)
            .collect(),
        port_parameters: [(
            "session".to_string(),
            ["id".to_string()].into_iter().collect(),
        )]
        .into_iter()
        .collect(),
        mqtt_typed_ports: [(
            "session".to_string(),
            outcomes_read.then(|| "delivery".to_string()),
        )]
        .into(),
        output_ports: output_specs(&outputs),
        input_amplification_mt: amplification,
        grants: [
            ComponentGrant::Ports,
            ComponentGrant::Log,
            ComponentGrant::Blobs,
            ComponentGrant::MqttPort,
        ]
        .into_iter()
        .collect(),
        alerter: noop_proc_alerter(),
        output_acl,
        blob_host: Some(crate::blob_host_over(&messenger).expect("the messenger has a blob store")),
        ..ProcessorLoadSpec::minimal(std::path::Path::new(MQTT_PORT_WASM), slug)
    }));
    let cfg = consumer(
        slug,
        component,
        &messenger,
        vec![
            input(slug, "in", &script),
            input(slug, "delivery", &delivery),
        ],
        outputs,
    );
    Rig {
        messenger,
        script,
        report,
        port_channel,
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

    /// Every row retained on the port channel, oldest first.
    async fn rows(&self) -> Vec<brenn_envelope::MessageEnvelope> {
        testutils::retained_on(&self.messenger, &self.port_channel.address)
            .await
            .into_iter()
            .map(|(_, envelope)| envelope)
            .collect()
    }
}

/// The id a publish's result word carries.
fn id_of(word: &str) -> uuid::Uuid {
    let id = word
        .strip_prefix("id:")
        .unwrap_or_else(|| panic!("{word:?} is not an id"));
    uuid::Uuid::parse_str(id).expect("the fixture reports the id as a UUID")
}

/// The row transport a publish stating `options` commits.
fn stated(options: MqttPortOptions) -> Option<TransportMeta> {
    Some(TransportMeta::MqttPortPublish(options))
}

/// Each committed row carries exactly what its publisher stated, under the id
/// the call returned and with its parameters; a publish stating nothing
/// commits no transport, as a parameterized publish does.
#[tokio::test]
async fn a_typed_publish_commits_exactly_the_options_it_states() {
    let rig = rig("mp-stated", false).await;
    let words = rig
        .run(
            "mp session on id=s1 qos:2 retain:true life:90; \
             mp session off id=s2 retain:false; \
             mp session idle id=s3 life:forever; \
             mp session plain id=s4",
        )
        .await;
    let ids: Vec<uuid::Uuid> = words.iter().map(|w| id_of(w)).collect();

    let rows = rig.rows().await;
    assert_eq!(rows.len(), 4, "{rows:?}");
    let seconds = MqttLifetime::Seconds(NonZeroU32::new(90).expect("nonzero"));
    let expected = [
        (
            "on",
            "s1",
            stated(MqttPortOptions {
                qos: Some(2),
                retain: Some(true),
                lifetime: Some(seconds),
            }),
        ),
        (
            "off",
            "s2",
            stated(MqttPortOptions {
                retain: Some(false),
                ..MqttPortOptions::default()
            }),
        ),
        (
            "idle",
            "s3",
            stated(MqttPortOptions {
                lifetime: Some(MqttLifetime::Forever),
                ..MqttPortOptions::default()
            }),
        ),
        ("plain", "s4", None),
    ];
    for ((row, id), (body, param, transport)) in rows.iter().zip(&ids).zip(expected) {
        assert_eq!(row.message_id, *id, "committed under the returned id");
        assert_eq!(row.body.as_text().expect("a text body"), body);
        assert_eq!(
            row.parameters,
            [("id".to_string(), param.to_string())]
                .into_iter()
                .collect()
        );
        assert_eq!(row.transport, transport, "{body}");
        assert_eq!(
            row.sender,
            ParticipantId::for_wasm("mp-stated").as_str(),
            "published by the consumer whose binding created the channel"
        );
    }
}

/// The generated handle carries its parameters struct and the stated options
/// to the same row, and an empty body with a stated retain flag — the clear
/// of a retained topic — commits as an empty text body.
#[tokio::test]
async fn the_generated_handle_and_an_empty_retained_publish_commit_their_options() {
    let rig = rig("mp-handle", false).await;
    let words = rig
        .run("handle session on s1 qos:0; mp session - id=s1 retain:true")
        .await;
    let ids: Vec<uuid::Uuid> = words.iter().map(|w| id_of(w)).collect();

    let rows = rig.rows().await;
    let [handled, cleared] = rows.as_slice() else {
        panic!("two rows on the port channel: {rows:?}");
    };
    assert_eq!(handled.message_id, ids[0]);
    assert_eq!(
        handled.body.as_text().expect("the handle publishes text"),
        r#"{"text":"on"}"#
    );
    assert_eq!(
        handled.body.content_type(),
        None,
        "the handle publishes untyped text"
    );
    assert_eq!(
        handled.parameters,
        [("id".to_string(), "s1".to_string())].into_iter().collect()
    );
    assert_eq!(
        handled.transport,
        stated(MqttPortOptions {
            qos: Some(0),
            ..MqttPortOptions::default()
        })
    );
    assert_eq!(cleared.message_id, ids[1]);
    assert_eq!(cleared.body.as_text().expect("a text body"), "");
    assert_eq!(
        cleared.transport,
        stated(MqttPortOptions {
            retain: Some(true),
            ..MqttPortOptions::default()
        })
    );
}

/// A QoS above 2 and a parameter value the topic cannot carry are refused at
/// the call, through the function and the handle alike, and nothing is
/// committed.
#[tokio::test]
async fn an_invalid_option_or_parameter_is_refused_at_the_call() {
    let rig = rig("mp-invalid", false).await;
    assert_eq!(
        rig.run(
            "mp session on id=s1 qos:3; handle session on s1 qos:7; \
             mp session on id=a/b qos:1; handle session on a/b qos:1"
        )
        .await,
        [
            "invalid-option",
            "invalid-option",
            "invalid-parameter",
            "invalid-parameter"
        ]
    );
    assert!(rig.rows().await.is_empty());
}

/// A parked typed message keeps what its publisher stated across an edit of
/// its body, and commits it at release with the edited body.
#[tokio::test]
async fn a_parked_typed_message_keeps_its_options_across_an_edit() {
    let rig = rig("mp-parked", false).await;
    let at = chrono::Utc::now() + chrono::Duration::hours(1);
    let at_ms = u64::try_from(at.timestamp_millis()).expect("after the epoch");
    let words = rig
        .run(&format!(
            "mp session first id=s1 qos:2 retain:true life:30 @{at_ms}"
        ))
        .await;
    let id = id_of(&words[0]);
    assert!(
        rig.rows().await.is_empty(),
        "a parked message is not retained"
    );

    assert_eq!(
        rig.run("parked session; edit session 0 second").await,
        ["first", "ok"]
    );
    rig.messenger
        .release_due_messages(at + chrono::Duration::seconds(1))
        .await;

    let rows = rig.rows().await;
    let [row] = rows.as_slice() else {
        panic!("one row on the port channel: {rows:?}");
    };
    assert_eq!(row.message_id, id);
    assert_eq!(row.body.as_text().expect("a text body"), "second");
    assert_eq!(
        row.transport,
        stated(MqttPortOptions {
            qos: Some(2),
            retain: Some(true),
            lifetime: Some(MqttLifetime::Seconds(NonZeroU32::new(30).expect("nonzero"))),
        }),
        "the edit replaced the body and left the stated options"
    );
}

/// `outcome-port` names the input port the load spec maps the typed port's
/// outcomes to, and answers `none` when there is none.
#[tokio::test]
async fn outcome_port_names_the_input_its_outcomes_reach() {
    let read = rig("mp-outcome", true).await;
    assert_eq!(
        read.run("outcome session; outcome session").await,
        ["delivery", "delivery"]
    );
    let unread = rig("mp-no-outcome", false).await;
    assert_eq!(unread.run("outcome session").await, ["none"]);
}

/// A typed publish on a port the class does not declare `on mqtt` traps the
/// activation: nothing is committed and no report is published.
#[tokio::test]
async fn a_typed_publish_on_a_generic_port_traps_and_publishes_nothing() {
    let rig = rig("mp-trap", false).await;
    testutils::insert_bus_message(
        &rig.messenger,
        &rig.script,
        "mp session on id=s1; mp report on",
        ChannelScheme::Brenn,
    )
    .await;
    activate(&rig.cfg).await;
    assert!(rig.rows().await.is_empty());
    assert!(
        testutils::owed_everywhere(&rig.messenger, &ParticipantId::for_wasm(READER))
            .await
            .is_empty(),
        "a trapped activation publishes no report"
    );
}
