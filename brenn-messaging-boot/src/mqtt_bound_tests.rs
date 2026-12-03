//! The bound-output records boot builds for `out` ports bound to an MQTT
//! topic, the port channels the plan mints for them, and how a consumer's
//! output resolves to one.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;

use brenn_envelope::grants::AppCapability;
use brenn_lib::access::acl::ChannelMatcher;
use brenn_lib::config::BrennConfig;
use brenn_lib::messaging::config::{
    Depth, MqttOutputKeysRaw, NoiseLevel, SurfaceConfigRaw, SurfaceOutputRaw,
    WasmConsumerConfigRaw, WasmConsumerOutputRaw,
};
use brenn_lib::messaging::{ComponentGrant, PortOwner, SubscriberEntryKind, egress_channel_uuid};
use brenn_lib::mqtt::config::{MqttClientIdentity, resolve_client_identities};
use brenn_lib::mqtt::outbound::MqttLifetime;
use brenn_messaging::mqtt_outbound::{MQTT_OUTBOUND_COMPONENT, mqtt_port_channel_entry};
use indexmap::IndexMap;

use super::{assert_outcomes_channels_exist, mqtt_bound_outputs};
use crate::test_fixtures::{
    brenn_entry, dir_of, durable_channel, minimal_mqtt_client, out_raw, resolve, sub_raw,
};
use crate::{PlanInputs, plan_messaging};

const PORT_CHANNEL: &str = "brenn:egress/mqtt/home/port/sensor/state";

fn clients(slugs: &[&str]) -> IndexMap<String, MqttClientIdentity> {
    let raw: Vec<_> = slugs.iter().map(|slug| minimal_mqtt_client(slug)).collect();
    resolve_client_identities(&raw)
}

/// `out` with its MQTT keys as `state` leaves them.
fn stating(
    mut out: WasmConsumerOutputRaw,
    state: impl FnOnce(&mut MqttOutputKeysRaw),
) -> WasmConsumerOutputRaw {
    state(&mut out.mqtt);
    out
}

/// `out` with its MQTT keys as `state` leaves them.
fn surface_stating(
    mut out: SurfaceOutputRaw,
    state: impl FnOnce(&mut MqttOutputKeysRaw),
) -> SurfaceOutputRaw {
    state(&mut out.mqtt);
    out
}

/// An `out state(device)` port bound to `channel` with `qos = 1` and a one-hour
/// lifetime, on a consumer subscribed to `brenn:in`.
fn bound_out(channel: &str) -> WasmConsumerOutputRaw {
    stating(out_raw("state", channel), |k| {
        k.qos = Some(1);
        k.lifetime_secs = Some(MqttLifetime::Seconds(NonZeroU32::new(3600).unwrap()));
    })
}

fn sensor(out: WasmConsumerOutputRaw) -> WasmConsumerConfigRaw {
    let mut consumer = WasmConsumerConfigRaw::minimal("sensor", "processor-demo", &["brenn:in"]);
    consumer.grants = vec![ComponentGrant::Ports];
    consumer.declared_out_ports = vec![out.port.clone()];
    consumer.port_parameters =
        BTreeMap::from([(out.port.clone(), BTreeSet::from(["device".to_string()]))]);
    consumer.outputs = vec![out];
    consumer
}

/// Resolve `consumers` as the plan does, with the records of their bindings
/// to the `home` client.
fn resolve_bound(
    consumers: &[WasmConsumerConfigRaw],
    dir: &brenn_lib::messaging::MessagingDirectory,
) -> Vec<crate::ResolvedWasmConsumer> {
    let records = mqtt_bound_outputs(consumers, &[], &clients(&["home"]), 64 * 1024);
    crate::resolve_wasm_consumers(
        consumers,
        dir,
        "64MiB",
        &IndexMap::new(),
        &records,
        &crate::auto::AutoWiring::default(),
    )
}

fn records_of(out: WasmConsumerOutputRaw) -> Vec<brenn_messaging::mqtt_outbound::MqttBoundOutput> {
    mqtt_bound_outputs(&[sensor(out)], &[], &clients(&["home"]), 64 * 1024)
}

#[test]
fn a_bound_output_records_what_its_binding_states() {
    let [record] = records_of(stating(
        bound_out("mqtt:home:devices/{device}/state"),
        |k| k.outcomes = Some("brenn:outcomes".to_string()),
    ))
    .try_into()
    .unwrap();
    assert_eq!(record.client, "home");
    assert_eq!(record.owner, PortOwner::Consumer("sensor".to_string()));
    assert_eq!(record.port, "state");
    assert_eq!(record.address, PORT_CHANNEL);
    assert_eq!(record.template.placeholders(), BTreeSet::from(["device"]),);
    assert_eq!(
        record.template.render(&BTreeMap::from([(
            "device".to_string(),
            "lamp".to_string()
        )])),
        Ok("devices/lamp/state".to_string())
    );
    assert_eq!(record.qos, 1);
    assert!(!record.retain, "retain is false when the binding omits it");
    assert_eq!(
        record.lifetime,
        MqttLifetime::Seconds(NonZeroU32::new(3600).unwrap())
    );
    assert_eq!(record.outcomes.as_deref(), Some("brenn:outcomes"));
    assert_eq!(record.reply_topic, None);
}

#[test]
fn a_bound_output_records_its_reply_topic_as_a_template() {
    let [record] = records_of(stating(
        bound_out("mqtt:home:devices/{device}/state"),
        |k| k.reply_topic = Some("devices/{device}/reply".to_string()),
    ))
    .try_into()
    .unwrap();
    let reply = record.reply_topic.expect("the binding states one");
    assert_eq!(
        reply.render(&BTreeMap::from([(
            "device".to_string(),
            "lamp".to_string()
        )])),
        Ok("devices/lamp/reply".to_string())
    );
}

#[test]
fn an_output_bound_to_a_channel_has_no_record() {
    let consumer = WasmConsumerConfigRaw {
        outputs: vec![out_raw("state", "brenn:state")],
        ..sensor(bound_out("mqtt:home:t"))
    };
    assert!(mqtt_bound_outputs(&[consumer], &[], &clients(&["home"]), 64 * 1024).is_empty());
}

#[test]
fn an_mqtt_key_on_a_channel_output_panics() {
    let channel = || out_raw("state", "brenn:state");
    let cases = [
        ("qos", stating(channel(), |k| k.qos = Some(0))),
        ("retain", stating(channel(), |k| k.retain = Some(true))),
        (
            "lifetime_secs",
            stating(channel(), |k| k.lifetime_secs = Some(MqttLifetime::Forever)),
        ),
        (
            "outcomes",
            stating(channel(), |k| k.outcomes = Some("brenn:x".to_string())),
        ),
        (
            "reply_topic",
            stating(channel(), |k| k.reply_topic = Some("r".to_string())),
        ),
    ];
    for (key, out) in cases {
        let refused = std::panic::catch_unwind(|| records_of(out)).expect_err(key);
        let message = refused.downcast::<String>().expect("a formatted panic");
        assert!(
            message.contains(&format!("states `{key}`, but its channel")),
            "{key}: {message}"
        );
    }
}

/// Every refusal of what a binding states, by the words of its panic.
#[test]
fn a_binding_boot_cannot_honour_panics() {
    // Within the address's own length limit as written; over the topic limit
    // once the placeholder takes its longest value.
    let long = "x".repeat(brenn_envelope::topic_template::MAX_TOPIC_BYTES - 10);
    let cases: Vec<(WasmConsumerOutputRaw, &str)> = vec![
        (bound_out("mqtt:ghost:t"), "no [[mqtt_client]] \"ghost\""),
        (bound_out("mqtt:home:a/+/b"), "contains `+` or `#`"),
        (
            bound_out("mqtt:home:a/x{device}"),
            "a brace that is not a whole",
        ),
        (
            bound_out("mqtt:home:a/{room}"),
            "uses `{room}`, which is no parameter",
        ),
        (
            stating(bound_out("mqtt:home:t"), |k| k.qos = None),
            "states no `qos`",
        ),
        (
            stating(bound_out("mqtt:home:t"), |k| k.qos = Some(3)),
            "MQTT QoS is 0, 1 or 2",
        ),
        (
            stating(bound_out("mqtt:home:t"), |k| k.lifetime_secs = None),
            "states no `lifetime_secs`",
        ),
        (
            bound_out(&format!("mqtt:home:{long}/{{device}}")),
            "over MQTT's 65535",
        ),
        (
            stating(bound_out("mqtt:home:t"), |k| {
                k.outcomes = Some("ephemeral:outcomes".to_string())
            }),
            "delivery statuses are published to a brenn: channel",
        ),
        (
            stating(bound_out("mqtt:home:t"), |k| {
                k.reply_topic = Some("r/#".to_string())
            }),
            "reply_topic = \"r/#\": the topic template contains `+` or `#`",
        ),
        (
            stating(bound_out("mqtt:home:t"), |k| {
                k.reply_topic = Some("r/{room}".to_string())
            }),
            "the `reply_topic` uses `{room}`, which is no parameter",
        ),
        (
            stating(bound_out("mqtt:home:t"), |k| {
                k.reply_topic = Some(format!("{long}/{{device}}"))
            }),
            "the `reply_topic` can render a topic of",
        ),
    ];
    for (out, expected) in cases {
        let channel = out.channel.clone();
        let refused = std::panic::catch_unwind(|| records_of(out)).expect_err(expected);
        let message = refused.downcast::<String>().expect("a formatted panic");
        assert!(message.contains(expected), "{channel:?}: {message}");
    }
}

/// A status names the topic, so a template a status about could not fit the
/// body cap is refused, sized by the widest value a placeholder can take.
#[test]
fn a_status_over_the_body_cap_panics_and_one_within_it_does_not() {
    let out = || {
        stating(bound_out("mqtt:home:devices/{device}/state"), |k| {
            k.outcomes = Some("brenn:outcomes".to_string())
        })
    };
    let widest = brenn_envelope::delivery::max_encoded_len(
        "home",
        &format!("devices/{}/state", "\\".repeat(128)),
    );
    let consumers = [sensor(out())];
    mqtt_bound_outputs(&consumers, &[], &clients(&["home"]), widest);
    let refused = std::panic::catch_unwind(|| {
        mqtt_bound_outputs(&consumers, &[], &clients(&["home"]), widest - 1)
    })
    .expect_err("one byte under the widest status");
    let message = refused.downcast::<String>().expect("a formatted panic");
    assert!(
        message.contains("a delivery status about this binding's topics"),
        "{message}"
    );
}

#[test]
fn an_undeclared_outcomes_channel_panics_and_a_declared_one_passes() {
    let records = records_of(stating(bound_out("mqtt:home:t"), |k| {
        k.outcomes = Some("brenn:outcomes".to_string())
    }));
    assert_outcomes_channels_exist(&records, &dir_of(vec![brenn_entry("brenn:outcomes")]));
    let refused = std::panic::catch_unwind(|| {
        assert_outcomes_channels_exist(&records, &dir_of(vec![brenn_entry("brenn:other")]))
    })
    .expect_err("no such channel");
    let message = refused.downcast::<String>().expect("a formatted panic");
    assert!(
        message.contains("which is not a declared channel"),
        "{message}"
    );
}

/// The output resolves to its port channel and is served the binding's own
/// `non_text`, though the channel carries any body. Binding the port is its
/// authorization: boot injects the exact matcher and the publish capability,
/// and asks no authored ACL and no `mqtt` grant.
#[test]
fn a_bound_output_resolves_to_its_port_channel_with_an_injected_grant() {
    let entry = mqtt_port_channel_entry(
        "home",
        &PortOwner::Consumer("sensor".to_string()),
        "state",
        &Default::default(),
        &Default::default(),
    );
    assert!(entry.resolved_channel.non_text);
    let dir = dir_of(vec![brenn_entry("brenn:in"), entry]);
    let resolved = resolve_bound(
        &[sensor(bound_out("mqtt:home:devices/{device}/state"))],
        &dir,
    );
    let [consumer] = resolved.as_slice() else {
        panic!("one consumer");
    };
    let [output] = consumer.outputs.as_slice() else {
        panic!("one output");
    };
    assert_eq!(output.channel_address, PORT_CHANNEL);
    assert_eq!(output.channel_uuid, egress_channel_uuid(PORT_CHANNEL));
    assert!(!output.non_text, "the binding stated no non_text");
    assert_eq!(
        consumer.policy.acls.brenn_publish,
        vec![ChannelMatcher::Exact(
            "egress/mqtt/home/port/sensor/state".to_string()
        )]
    );
    assert!(consumer.policy.grants.has(AppCapability::MessagingPublish));
    assert!(!consumer.policy.grants.has(AppCapability::MqttPublish));
    assert!(
        consumer
            .policy
            .allows_brenn_publish("egress/mqtt/home/port/sensor/state")
    );

    let stated = WasmConsumerOutputRaw {
        non_text: true,
        ..bound_out("mqtt:home:devices/{device}/state")
    };
    let resolved = resolve_bound(&[sensor(stated)], &dir);
    assert!(resolved[0].outputs[0].non_text);
}

/// Two consumers with a bound port of the same name each resolve to their
/// own port channel, with a grant on that channel alone.
#[test]
fn two_consumers_with_a_port_of_one_name_resolve_to_their_own_port_channels() {
    let lamp_channel = "brenn:egress/mqtt/home/port/lamp/state";
    let entry = |consumer: &str| {
        mqtt_port_channel_entry(
            "home",
            &PortOwner::Consumer(consumer.to_string()),
            "state",
            &Default::default(),
            &Default::default(),
        )
    };
    let dir = dir_of(vec![
        brenn_entry("brenn:in"),
        entry("sensor"),
        entry("lamp"),
    ]);
    let lamp = WasmConsumerConfigRaw {
        slug: "lamp".to_string(),
        ..sensor(bound_out("mqtt:home:lamps/{device}/state"))
    };
    let resolved = resolve_bound(
        &[sensor(bound_out("mqtt:home:devices/{device}/state")), lamp],
        &dir,
    );
    for (slug, address) in [("sensor", PORT_CHANNEL), ("lamp", lamp_channel)] {
        let consumer = resolved
            .iter()
            .find(|consumer| consumer.slug == slug)
            .unwrap_or_else(|| panic!("{slug} resolved"));
        let [output] = consumer.outputs.as_slice() else {
            panic!("one output");
        };
        assert_eq!(output.channel_address, address, "{slug}");
        let bare = address.strip_prefix("brenn:").unwrap();
        assert_eq!(
            consumer.policy.acls.brenn_publish,
            vec![ChannelMatcher::Exact(bare.to_string())],
            "{slug}"
        );
    }
}

/// An `mqtt:` output the plan holds no record of is a host bug.
#[test]
#[should_panic(expected = "the plan holds no record of the binding")]
fn a_bound_output_with_no_record_panics() {
    let dir = dir_of(vec![
        brenn_entry("brenn:in"),
        mqtt_port_channel_entry(
            "home",
            &PortOwner::Consumer("sensor".to_string()),
            "state",
            &Default::default(),
            &Default::default(),
        ),
    ]);
    crate::resolve_wasm_consumers(
        &[sensor(bound_out("mqtt:home:devices/{device}/state"))],
        &dir,
        "64MiB",
        &IndexMap::new(),
        &[],
        &crate::auto::AutoWiring::default(),
    );
}

/// The port channel is the binding's to create; an output written straight
/// at its address is in the egress namespace and refused as any is.
#[test]
#[should_panic(expected = "which is in the egress namespace")]
fn an_output_written_at_a_port_channel_address_panics() {
    let entry = mqtt_port_channel_entry(
        "home",
        &PortOwner::Consumer("sensor".to_string()),
        "state",
        &Default::default(),
        &Default::default(),
    );
    let dir = dir_of(vec![brenn_entry("brenn:in"), entry]);
    resolve(&[sensor(out_raw("state", PORT_CHANNEL))], &dir);
}

/// An io port is one channel in both directions, and a topic published to is
/// not the filter subscribed from.
#[test]
#[should_panic(expected = "in both directions")]
fn an_input_and_output_of_one_name_on_mqtt_panic() {
    let entry = mqtt_port_channel_entry(
        "home",
        &PortOwner::Consumer("sensor".to_string()),
        "state",
        &Default::default(),
        &Default::default(),
    );
    let dir = dir_of(vec![
        brenn_entry("brenn:in"),
        brenn_entry("brenn:in2"),
        entry,
    ]);
    let mut consumer = sensor(bound_out("mqtt:home:t"));
    consumer.subscriptions.push(sub_raw("brenn:in2", "state"));
    resolve_bound(&[consumer], &dir);
}

fn plan_of(config: &BrennConfig) -> crate::MessagingPlan {
    let clients = resolve_client_identities(&config.mqtt_clients);
    plan_messaging(&PlanInputs {
        config,
        apps: None,
        mqtt_clients: &clients,
        tool_registry: None,
        replay_store_paths: &[],
        device_location_users: &[],
    })
    .expect("a channel-declaring document configures messaging")
}

fn document(out: WasmConsumerOutputRaw) -> BrennConfig {
    let mut config = BrennConfig::default();
    config
        .channels
        .push(durable_channel("brenn:surface.index", Depth::Unbounded));
    config
        .channels
        .push(durable_channel("brenn:in", Depth::Bounded(4)));
    config.mqtt_clients = vec![minimal_mqtt_client("home")];
    let mut consumer = sensor(out);
    consumer.subscribe_acl = vec![brenn_lib::access::raw::ChannelMatcherRaw::Exact(
        "in".to_string(),
    )];
    config.wasm_consumers = vec![consumer];
    config
}

/// The plan mints the port channel in the egress family, puts the egress
/// reader on it after the client channel, resolves the output to it, and
/// carries the record.
#[test]
fn a_plan_mints_the_port_channel_with_the_reader_subscribed() {
    let plan = plan_of(&document(bound_out("mqtt:home:devices/{device}/state")));

    let entry = plan
        .directory
        .resolve(PORT_CHANNEL)
        .expect("the port channel is minted");
    assert_eq!(entry.uuid, egress_channel_uuid(PORT_CHANNEL));
    assert!(entry.capabilities().durable);
    assert!(entry.resolved_channel.non_text);
    assert_eq!(entry.resolved_channel.retain_depth, Depth::Bounded(256));
    let participant = SubscriberEntryKind::System(MQTT_OUTBOUND_COMPONENT.to_string());
    let [subscriber] = entry.subscribers.as_slice() else {
        panic!("exactly one subscriber, the egress reader");
    };
    assert_eq!(subscriber.kind, participant);
    assert_eq!(subscriber.noise, NoiseLevel::Alarm);

    let spec = plan
        .system_participants
        .iter()
        .find(|spec| spec.component == MQTT_OUTBOUND_COMPONENT)
        .expect("the reader is declared");
    assert_eq!(spec.subscriptions, ["brenn:egress/mqtt/home", PORT_CHANNEL]);

    let [record] = plan.mqtt_bound_outputs.as_slice() else {
        panic!("one record");
    };
    assert_eq!(record.address, PORT_CHANNEL);
    assert_eq!(
        plan.wasm_consumers[0].outputs[0].channel_address,
        PORT_CHANNEL
    );
}

/// An operator tunes a port channel as it tunes a client channel, by an exact
/// block on its address; a block naming a port channel no binding creates is
/// refused as any unminted egress name is.
#[test]
fn an_exact_tuning_block_sizes_a_port_channel_and_one_naming_none_panics() {
    let tuning = |address: &str| brenn_lib::messaging::config::ChannelConfigRaw {
        push_depth: Some(Depth::Bounded(4)),
        retain_depth: Some(Depth::Bounded(32)),
        standing_retain_depth: Some(Depth::Bounded(32)),
        ..brenn_lib::messaging::config::ChannelConfigRaw::minimal(address)
    };

    let mut config = document(bound_out("mqtt:home:devices/{device}/state"));
    config.channels.push(tuning(PORT_CHANNEL));
    let plan = plan_of(&config);
    let entry = plan.directory.resolve(PORT_CHANNEL).unwrap();
    assert_eq!(entry.resolved_channel.retain_depth, Depth::Bounded(32));

    let mut config = document(bound_out("mqtt:home:devices/{device}/state"));
    config
        .channels
        .push(tuning("brenn:egress/mqtt/home/port/sensor/other"));
    let Err(refused) = std::panic::catch_unwind(|| plan_of(&config)) else {
        panic!("no such binding");
    };
    let message = refused.downcast::<String>().expect("a formatted panic");
    assert!(
        message.contains("tunes a channel this config never mints"),
        "{message}"
    );
}

/// The plan checks `outcomes` against the channels the document declares.
#[test]
#[should_panic(expected = "which is not a declared channel")]
fn a_plan_with_an_undeclared_outcomes_channel_panics() {
    plan_of(&document(stating(bound_out("mqtt:home:t"), |k| {
        k.outcomes = Some("brenn:outcomes".to_string())
    })));
}

/// `sensor`, its `state` port declared `on mqtt`.
fn typed_sensor(out: WasmConsumerOutputRaw) -> WasmConsumerConfigRaw {
    let mut consumer = sensor(out);
    consumer.mqtt_typed_ports = BTreeSet::from(["state".to_string()]);
    consumer
}

#[test]
#[should_panic(expected = "output port \"state\" is declared `on mqtt` and bound to \
                           Some(\"brenn:state\"); a typed port is bound to an `mqtt:` address")]
fn a_typed_port_bound_off_mqtt_panics() {
    mqtt_bound_outputs(
        &[typed_sensor(out_raw("state", "brenn:state"))],
        &[],
        &clients(&["home"]),
        64 * 1024,
    );
}

/// The typed set reaches the resolved consumer as lowering carried it.
#[test]
fn a_resolved_consumer_carries_its_typed_ports() {
    let dir = dir_of(vec![brenn_entry("brenn:in"), port_channel_entry()]);
    let resolved = resolve_bound(
        &[typed_sensor(bound_out("mqtt:home:devices/{device}/state"))],
        &dir,
    );
    assert_eq!(
        resolved[0].mqtt_typed_ports.keys().collect::<Vec<_>>(),
        ["state"]
    );
}

#[test]
#[should_panic(
    expected = "port \"ghost\" is declared `on mqtt` but is not in the class's \
                           declared out-port vocabulary"
)]
fn a_typed_name_that_is_no_declared_out_port_panics() {
    let dir = dir_of(vec![brenn_entry("brenn:in"), port_channel_entry()]);
    let mut consumer = typed_sensor(bound_out("mqtt:home:devices/{device}/state"));
    consumer.mqtt_typed_ports.insert("ghost".to_string());
    resolve_bound(&[consumer], &dir);
}

#[test]
#[should_panic(expected = "port \"in\" is declared `on mqtt` and is read as well as written")]
fn a_typed_name_that_is_also_an_input_panics() {
    let dir = dir_of(vec![brenn_entry("brenn:in"), port_channel_entry()]);
    let mut consumer = typed_sensor(bound_out("mqtt:home:devices/{device}/state"));
    consumer.declared_out_ports.push("in".to_string());
    consumer.mqtt_typed_ports.insert("in".to_string());
    resolve_bound(&[consumer], &dir);
}

fn port_channel_entry() -> brenn_lib::messaging::ChannelEntry {
    mqtt_port_channel_entry(
        "home",
        &PortOwner::Consumer("sensor".to_string()),
        "state",
        &Default::default(),
        &Default::default(),
    )
}

/// The typed ports of `consumer`, each with its outcome port, resolved
/// against a directory that declares `brenn:in`, `brenn:outcomes`,
/// `brenn:acks` and the port channel.
fn outcome_ports(consumer: WasmConsumerConfigRaw) -> BTreeMap<String, Option<String>> {
    let dir = dir_of(vec![
        brenn_entry("brenn:in"),
        brenn_entry("brenn:outcomes"),
        brenn_entry("brenn:acks"),
        port_channel_entry(),
    ]);
    resolve_bound(&[consumer], &dir).remove(0).mqtt_typed_ports
}

fn reporting_to(outcomes: Option<&str>) -> WasmConsumerOutputRaw {
    stating(bound_out("mqtt:home:devices/{device}/state"), |k| {
        k.outcomes = outcomes.map(str::to_string)
    })
}

/// A typed port's outcome port is the input bound to its `outcomes` channel,
/// and `None` wherever no report would reach the component.
#[test]
fn the_outcome_port_is_the_input_bound_to_the_outcomes_channel() {
    assert_eq!(
        outcome_ports(typed_sensor(reporting_to(Some("brenn:in")))),
        BTreeMap::from([("state".to_string(), Some("in".to_string()))]),
        "an `in` port bound to the outcomes channel",
    );
    assert_eq!(
        outcome_ports(typed_sensor(reporting_to(Some("brenn:outcomes")))),
        BTreeMap::from([("state".to_string(), None)]),
        "an outcomes channel no input is bound to",
    );
    assert_eq!(
        outcome_ports(typed_sensor(reporting_to(None))),
        BTreeMap::from([("state".to_string(), None)]),
        "no outcomes",
    );
    assert_eq!(
        outcome_ports(sensor(reporting_to(Some("brenn:in")))),
        BTreeMap::new(),
        "a generic port has no outcome port",
    );

    // An `io` port bound to a declared channel lowers to a subscription and an
    // output that share its name.
    let mut with_io = typed_sensor(reporting_to(Some("brenn:acks")));
    with_io.subscriptions.push(sub_raw("brenn:acks", "acks"));
    with_io.outputs.push(out_raw("acks", "brenn:acks"));
    with_io.declared_out_ports.push("acks".to_string());
    with_io.publish_acl = vec![brenn_lib::access::raw::ChannelMatcherRaw::Exact(
        "acks".to_string(),
    )];
    assert_eq!(
        outcome_ports(with_io),
        BTreeMap::from([("state".to_string(), Some("acks".to_string()))]),
        "an `io` port bound to the outcomes channel",
    );
}

const SURFACE_PORT_CHANNEL: &str = "brenn:egress/mqtt/home/surface/deskbar/protobar/command";

/// `protobar`'s `command` port on the surface `deskbar`, bound to `channel`
/// with `qos = 1` and a one-minute lifetime.
fn surface_bound_out(channel: &str) -> SurfaceOutputRaw {
    SurfaceOutputRaw {
        instance: "protobar".to_string(),
        port: "command".to_string(),
        channel: Some(channel.to_string()),
        urgency: None,
        publish_per_activation: None,
        publish_capacity: None,
        non_text: false,
        mqtt: MqttOutputKeysRaw {
            qos: Some(1),
            retain: None,
            lifetime_secs: Some(MqttLifetime::Seconds(NonZeroU32::new(60).unwrap())),
            outcomes: None,
            reply_topic: None,
        },
    }
}

fn desk(out: SurfaceOutputRaw) -> SurfaceConfigRaw {
    SurfaceConfigRaw {
        outputs: vec![out],
        ..crate::test_fixtures::minimal_surface_raw()
    }
}

fn surface_records_of(
    out: SurfaceOutputRaw,
) -> Vec<brenn_messaging::mqtt_outbound::MqttBoundOutput> {
    mqtt_bound_outputs(&[], &[desk(out)], &clients(&["home"]), 64 * 1024)
}

/// A surface output bound to an MQTT topic yields a record owned by its
/// instance, after every consumer's.
#[test]
fn a_surface_bound_output_records_what_its_binding_states() {
    let records = mqtt_bound_outputs(
        &[sensor(bound_out("mqtt:home:devices/{device}/state"))],
        &[desk(surface_stating(
            surface_bound_out("mqtt:home:lamp/set"),
            |k| {
                k.retain = Some(true);
                k.outcomes = Some("brenn:outcomes".to_string());
                k.reply_topic = Some("lamp/reply".to_string());
            },
        ))],
        &clients(&["home"]),
        64 * 1024,
    );
    let [consumer, surface] = records.as_slice() else {
        panic!("two records: {records:?}");
    };
    assert_eq!(consumer.address, PORT_CHANNEL);
    assert_eq!(
        surface.owner,
        PortOwner::Surface {
            surface: "deskbar".to_string(),
            instance: "protobar".to_string(),
        }
    );
    assert_eq!(surface.address, SURFACE_PORT_CHANNEL);
    assert_eq!(surface.client, "home");
    assert_eq!(surface.port, "command");
    assert_eq!(surface.qos, 1);
    assert!(surface.retain);
    assert_eq!(surface.outcomes.as_deref(), Some("brenn:outcomes"));
    assert!(surface.template.placeholders().is_empty());
    assert!(surface.reply_topic.is_some());
}

/// Each refusal of a binding boot cannot honour fires for a surface output,
/// naming the surface and the instance; a placeholder is refused because this
/// port declares no parameter.
#[test]
fn a_surface_binding_boot_cannot_honour_panics() {
    let cases: Vec<(SurfaceOutputRaw, &str)> = vec![
        (
            surface_bound_out("mqtt:ghost:t"),
            "no [[mqtt_client]] \"ghost\"",
        ),
        (
            surface_bound_out("mqtt:home:a/{device}"),
            "uses `{device}`, which is no parameter the port declares (it declares None)",
        ),
        (
            surface_stating(surface_bound_out("mqtt:home:t"), |k| k.qos = None),
            "states no `qos`",
        ),
        (
            surface_stating(surface_bound_out("mqtt:home:t"), |k| k.lifetime_secs = None),
            "states no `lifetime_secs`",
        ),
        (
            surface_stating(surface_bound_out("mqtt:home:t"), |k| {
                k.reply_topic = Some("r/{room}".to_string())
            }),
            "the `reply_topic` uses `{room}`",
        ),
        (
            surface_stating(surface_bound_out("mqtt:home:t"), |k| {
                k.outcomes = Some("ephemeral:outcomes".to_string())
            }),
            "delivery statuses are published to a brenn: channel",
        ),
        (
            surface_bound_out("brenn:state"),
            "states `qos`, but its channel Some(\"brenn:state\") is not an `mqtt:` address",
        ),
    ];
    for (out, expected) in cases {
        let channel = out.channel.clone();
        let refused = std::panic::catch_unwind(|| surface_records_of(out)).expect_err(expected);
        let message = refused.downcast::<String>().expect("a formatted panic");
        assert!(message.contains(expected), "{channel:?}: {message}");
        assert!(
            message
                .contains("[[surface]] \"deskbar\": output instance \"protobar\" port \"command\""),
            "{message}"
        );
    }
}

/// A surface output's template and `reply_topic` are held to its instance's
/// declared parameters, as a consumer output's are.
#[test]
fn a_surface_bound_output_takes_its_instances_port_parameters() {
    let mut surface = desk(surface_stating(
        surface_bound_out("mqtt:home:{room}/{lamp}/set"),
        |k| k.reply_topic = Some("{room}/{lamp}/ack".to_string()),
    ));
    surface.components[0].port_parameters = BTreeMap::from([(
        "command".to_string(),
        BTreeSet::from(["lamp".to_string(), "room".to_string()]),
    )]);
    let records = mqtt_bound_outputs(&[], &[surface], &clients(&["home"]), 64 * 1024);
    let [record] = records.as_slice() else {
        panic!("one record: {records:?}");
    };
    assert_eq!(record.template.placeholders().len(), 2);
    assert!(record.reply_topic.is_some());
}

#[test]
#[should_panic(
    expected = "output instance \"protobar\" port \"command\" is declared `on mqtt` \
                           and bound to Some(\"brenn:state\"); a typed port is bound to an \
                           `mqtt:` address"
)]
fn a_surface_typed_port_bound_off_mqtt_panics() {
    let out = surface_stating(surface_bound_out("brenn:state"), |k| {
        k.qos = None;
        k.lifetime_secs = None;
    });
    let mut surface = desk(out);
    surface.components[0].mqtt_typed_ports = BTreeSet::from(["command".to_string()]);
    mqtt_bound_outputs(&[], &[surface], &clients(&["home"]), 64 * 1024);
}

/// A surface output on a channel, stating none of the five keys, has no
/// record.
#[test]
fn a_surface_output_bound_to_a_channel_has_no_record() {
    let out = surface_stating(surface_bound_out("brenn:state"), |k| {
        k.qos = None;
        k.lifetime_secs = None;
    });
    assert!(surface_records_of(out).is_empty());
}

/// The plan mints a surface instance's port channel with the egress reader
/// subscribed, resolves the output to it, and admits the surface's publish
/// there by the injected entry.
#[test]
fn a_plan_mints_a_surface_port_channel_with_the_reader_subscribed() {
    let mut surface = desk(surface_bound_out("mqtt:home:lamp/set"));
    surface.grants = vec![brenn_lib::messaging::AttachGrant::Publish];
    let config = BrennConfig {
        channels: crate::test_fixtures::surface_description_channels(
            "deskbar",
            &["protobar", "chrome"],
        ),
        mqtt_clients: vec![minimal_mqtt_client("home")],
        surfaces: vec![surface.implying_component_vocabularies()],
        ..BrennConfig::default()
    };
    let plan = plan_of(&config);

    let entry = plan
        .directory
        .resolve(SURFACE_PORT_CHANNEL)
        .expect("the port channel is minted");
    assert_eq!(entry.uuid, egress_channel_uuid(SURFACE_PORT_CHANNEL));
    assert!(entry.resolved_channel.non_text);
    let participant = SubscriberEntryKind::System(MQTT_OUTBOUND_COMPONENT.to_string());
    assert!(entry.subscribers.iter().any(|s| s.kind == participant));
    let spec = plan
        .system_participants
        .iter()
        .find(|spec| spec.component == MQTT_OUTBOUND_COMPONENT)
        .expect("the reader is declared");
    assert_eq!(
        spec.subscriptions,
        ["brenn:egress/mqtt/home", SURFACE_PORT_CHANNEL]
    );
    let [record] = plan.mqtt_bound_outputs.as_slice() else {
        panic!("one record");
    };
    assert_eq!(record.address, SURFACE_PORT_CHANNEL);
    let surface = &plan.surfaces[0];
    assert_eq!(surface.outputs[0].channel_address, SURFACE_PORT_CHANNEL);
    assert!(
        surface
            .policy
            .allows_brenn_publish("egress/mqtt/home/surface/deskbar/protobar/command")
    );
}
