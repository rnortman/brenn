//! The component `out` ports a document binds to an MQTT topic: one
//! [`MqttBoundOutput`] per binding, built from the raw consumer and surface
//! outputs, and the refusals boot makes of what the binding states.
//!
//! The config front end refuses the same things; these asserts are what holds
//! a hand-built or mis-lowered config to them.

use std::collections::BTreeSet;

use brenn_envelope::delivery;
use brenn_envelope::port_parameters::MAX_PORT_PARAMETER_VALUE_BYTES;
use brenn_envelope::topic_template::{MAX_TOPIC_BYTES, TopicTemplate};
use brenn_lib::messaging::config::{MqttOutputKeysRaw, SurfaceConfigRaw, WasmConsumerConfigRaw};
use brenn_lib::messaging::{
    ChannelScheme, MessagingDirectory, PortOwner, mqtt_port_channel_address,
};
use brenn_lib::mqtt::address::{is_mqtt_address, parse_mqtt_address};
use brenn_lib::mqtt::config::MqttClientIdentity;
use brenn_messaging::mqtt_outbound::MqttBoundOutput;
use indexmap::IndexMap;

/// One record per consumer `out` port whose `channel` is an `mqtt:` address,
/// in declaration order, then one per surface output whose `channel` is, in
/// declaration order.
///
/// `max_body_bytes` is the bus's body cap, which every delivery status about a
/// bound port's messages must fit.
///
/// A surface output's port parameters are its instance's class's, as a
/// consumer output's are its class's.
///
/// # Panics
///
/// On an output that is not bound to `mqtt:` and whose port the class
/// declares `on mqtt`; on any output not bound to `mqtt:` that states any of
/// `qos`, `retain`, `lifetime_secs`, `outcomes` or `reply_topic`; and, for a
/// bound output, on a malformed address, an undeclared client, a malformed
/// template or `reply_topic`, a placeholder of either the port does not
/// declare as a parameter, a missing or out-of-range `qos`, a missing
/// `lifetime_secs`, a template or `reply_topic` whose longest rendering is
/// over the MQTT topic limit, an `outcomes` channel that is not `brenn:`, or a
/// status that would not fit `max_body_bytes`.
pub(crate) fn mqtt_bound_outputs(
    consumers: &[WasmConsumerConfigRaw],
    surfaces: &[SurfaceConfigRaw],
    mqtt_clients: &IndexMap<String, MqttClientIdentity>,
    max_body_bytes: usize,
) -> Vec<MqttBoundOutput> {
    let mut records = Vec::new();
    for consumer in consumers {
        for out in &consumer.outputs {
            let context = format!(
                "[[wasm_consumer]] {:?}: output port {:?}",
                consumer.slug, out.port
            );
            match out.channel.as_deref().filter(|c| is_mqtt_address(c)) {
                Some(address) => records.push(bound_output(
                    &context,
                    PortOwner::Consumer(consumer.slug.clone()),
                    &out.port,
                    &out.mqtt,
                    address,
                    consumer.port_parameters.get(&out.port),
                    mqtt_clients,
                    max_body_bytes,
                )),
                None => {
                    assert!(
                        !consumer.mqtt_typed_ports.contains(&out.port),
                        "{context} is declared `on mqtt` and bound to {:?}; a typed port is \
                         bound to an `mqtt:` address",
                        out.channel,
                    );
                    assert_no_mqtt_keys(&context, out.channel.as_deref(), &out.mqtt);
                }
            }
        }
    }
    for surface in surfaces {
        for out in &surface.outputs {
            let context = format!(
                "[[surface]] {:?}: output instance {:?} port {:?}",
                surface.slug, out.instance, out.port
            );
            // An output naming no declared component is refused where the
            // surface's bindings are resolved.
            let component = surface
                .components
                .iter()
                .find(|comp| comp.instance.as_deref().unwrap_or(&comp.kind) == out.instance);
            match out.channel.as_deref().filter(|c| is_mqtt_address(c)) {
                Some(address) => records.push(bound_output(
                    &context,
                    PortOwner::Surface {
                        surface: surface.slug.clone(),
                        instance: out.instance.clone(),
                    },
                    &out.port,
                    &out.mqtt,
                    address,
                    component.and_then(|comp| comp.port_parameters.get(&out.port)),
                    mqtt_clients,
                    max_body_bytes,
                )),
                None => {
                    assert!(
                        !component.is_some_and(|comp| comp.mqtt_typed_ports.contains(&out.port)),
                        "{context} is declared `on mqtt` and bound to {:?}; a typed port is \
                         bound to an `mqtt:` address",
                        out.channel,
                    );
                    assert_no_mqtt_keys(&context, out.channel.as_deref(), &out.mqtt);
                }
            }
        }
    }
    records
}

/// Hold every bound output's `outcomes` channel to one `directory` declares.
///
/// Run once the directory holds every operator-declared channel.
///
/// # Panics
///
/// On an `outcomes` address the directory does not resolve.
pub(crate) fn assert_outcomes_channels_exist(
    records: &[MqttBoundOutput],
    directory: &MessagingDirectory,
) {
    for record in records {
        let Some(outcomes) = record.outcomes.as_deref() else {
            continue;
        };
        assert!(
            directory.resolve(outcomes).is_some(),
            "{}: output port {:?} reports outcomes to {outcomes:?}, which is not a declared \
             channel — declare it as a brenn: channel, or drop `outcomes`",
            record.owner,
            record.port,
        );
    }
}

fn assert_no_mqtt_keys(context: &str, channel: Option<&str>, keys: &MqttOutputKeysRaw) {
    for (key, set) in [
        ("qos", keys.qos.is_some()),
        ("retain", keys.retain.is_some()),
        ("lifetime_secs", keys.lifetime_secs.is_some()),
        ("outcomes", keys.outcomes.is_some()),
        ("reply_topic", keys.reply_topic.is_some()),
    ] {
        assert!(
            !set,
            "{context} states `{key}`, but its channel {channel:?} is not an `mqtt:` address — \
             `{key}` belongs only to an output bound to an MQTT topic",
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn bound_output(
    context: &str,
    owner: PortOwner,
    port: &str,
    keys: &MqttOutputKeysRaw,
    address: &str,
    declared: Option<&BTreeSet<String>>,
    mqtt_clients: &IndexMap<String, MqttClientIdentity>,
    max_body_bytes: usize,
) -> MqttBoundOutput {
    let parsed = parse_mqtt_address(address)
        .unwrap_or_else(|e| panic!("{context} is bound to {address:?}, which is malformed: {e}"));
    assert!(
        mqtt_clients.contains_key(&parsed.client),
        "{context} is bound to {address:?}, but no [[mqtt_client]] {:?} is declared",
        parsed.client,
    );
    let template = TopicTemplate::parse(&parsed.topic)
        .unwrap_or_else(|why| panic!("{context} is bound to {address:?}: {why}"));
    assert_template(context, "the topic template", &template, declared);
    let reply_topic = keys.reply_topic.as_deref().map(|text| {
        let reply = TopicTemplate::parse(text)
            .unwrap_or_else(|why| panic!("{context}: reply_topic = {text:?}: {why}"));
        assert_template(context, "the `reply_topic`", &reply, declared);
        reply
    });
    let qos = keys
        .qos
        .unwrap_or_else(|| panic!("{context} is bound to {address:?} and states no `qos`"));
    assert!(qos <= 2, "{context}: qos = {qos}; MQTT QoS is 0, 1 or 2");
    let lifetime = keys.lifetime_secs.unwrap_or_else(|| {
        panic!("{context} is bound to {address:?} and states no `lifetime_secs`")
    });
    if let Some(outcomes) = keys.outcomes.as_deref() {
        assert_eq!(
            ChannelScheme::of(outcomes),
            Some(ChannelScheme::Brenn),
            "{context}: outcomes = {outcomes:?}; delivery statuses are published to a brenn: \
             channel",
        );
        let len = delivery::max_encoded_len(&parsed.client, &widest_topic(&template));
        assert!(
            len <= max_body_bytes,
            "{context}: a delivery status about this binding's topics can be {len} bytes, over \
             messaging.max_body_bytes = {max_body_bytes}; shorten the topic template or raise \
             the body cap",
        );
    }
    MqttBoundOutput {
        address: mqtt_port_channel_address(&parsed.client, &owner, port),
        client: parsed.client,
        owner,
        port: port.to_owned(),
        template,
        qos,
        retain: keys.retain.unwrap_or(false),
        lifetime,
        outcomes: keys.outcomes.clone(),
        reply_topic,
    }
}

/// That every placeholder of `template` is a parameter in `declared`, and that
/// its longest rendering fits an MQTT topic. `which` names the template.
fn assert_template(
    context: &str,
    which: &str,
    template: &TopicTemplate,
    declared: Option<&BTreeSet<String>>,
) {
    for name in template.placeholders() {
        assert!(
            declared.is_some_and(|params| params.contains(name)),
            "{context}: {which} uses `{{{name}}}`, which is no parameter the port declares (it \
             declares {declared:?})",
        );
    }
    let longest = template.max_rendered_len();
    assert!(
        longest <= MAX_TOPIC_BYTES,
        "{context}: {which} can render a topic of {longest} bytes (its text and \
         {MAX_PORT_PARAMETER_VALUE_BYTES} per placeholder), over MQTT's {MAX_TOPIC_BYTES}",
    );
}

/// The topic whose delivery status is longest: every placeholder filled with
/// the longest legal value of the character JSON escapes widest.
fn widest_topic(template: &TopicTemplate) -> String {
    let widest = "\\".repeat(MAX_PORT_PARAMETER_VALUE_BYTES);
    let parameters = template
        .placeholders()
        .into_iter()
        .map(|name| (name.to_owned(), widest.clone()))
        .collect();
    template
        .render(&parameters)
        .expect("every placeholder is named")
}

#[cfg(test)]
#[path = "mqtt_bound_tests.rs"]
mod tests;
