//! The MQTT egress channels, one `brenn:egress/mqtt/<client>` per configured
//! MQTT client, and the `system:mqtt-outbound` participant declared as their
//! subscriber.
//!
//! Every admitted publish to an `mqtt:<client>:<topic>` address is committed
//! to `<client>`'s durable egress channel, with its MQTT options as the
//! envelope's `MqttPublish` transport metadata. A port channel,
//! `brenn:egress/mqtt/<client>/port/<consumer>/<port>` for a consumer's port or
//! `brenn:egress/mqtt/<client>/surface/<surface>/<instance>/<port>` for a
//! surface instance's, holds the publishes of one component port bound to a
//! topic on `<client>`, with no transport metadata.
//!
//! The participant is derived in every plan, with no client too, and its
//! policy is one prefix matcher over the whole family, so it is the same for
//! every client set: a reload that adds the first client finds the
//! participant already there, and only its subscriptions move.

use brenn_lib::access::acl::ChannelMatcher;

use crate::config::{
    MessagingGlobalConfig, NoiseLevel, SystemChannelTuning, resolve_system_channel,
};
use crate::system::SystemParticipantSpec;
use crate::{
    ChannelEntry, ChannelScheme, MQTT_EGRESS_PREFIX, ParticipantId, PortOwner, egress_channel_uuid,
    mqtt_egress_address, mqtt_port_channel_address,
};
use brenn_envelope::grants::AppCapability;
use brenn_envelope::topic_template::TopicTemplate;
use brenn_lib::access::AppPolicy;
use brenn_lib::mqtt::outbound::MqttLifetime;

/// System-participant component name; the identity is `system:mqtt-outbound`.
pub const MQTT_OUTBOUND_COMPONENT: &str = "mqtt-outbound";

/// The egress reader's identity, under which it holds its position on every
/// egress channel and against which an MQTT commit is checked.
pub fn mqtt_outbound_participant() -> ParticipantId {
    ParticipantId::for_system(MQTT_OUTBOUND_COMPONENT)
}

/// The participant's overflow rung, on every egress channel it subscribes to:
/// a message the window drops before the reader reached it is counted and
/// raised to the operator by the bus.
pub const MQTT_OUTBOUND_NOISE: NoiseLevel = NoiseLevel::Alarm;

/// The directory entry for `client`'s egress channel,
/// `brenn:egress/mqtt/<client>`: durable `brenn:`, its uuid derived from the
/// address, depths and the forced `non_text` from the system-channel
/// resolver, no subscriber pre-set.
pub fn mqtt_egress_entry(
    client: &str,
    tuning: &SystemChannelTuning,
    defaults: &MessagingGlobalConfig,
) -> ChannelEntry {
    egress_family_entry(
        mqtt_egress_address(client),
        format!(
            "MQTT publishes admitted for delivery through the client `{client}`, each bound for \
             the topic in its transport metadata"
        ),
        tuning,
        defaults,
    )
}

/// The directory entry for the port channel of `owner`'s `out` port `port`
/// bound to an MQTT topic on `client` ([`mqtt_port_channel_address`]): an
/// egress-family channel exactly as [`mqtt_egress_entry`]'s, its messages
/// carrying no transport metadata.
pub fn mqtt_port_channel_entry(
    client: &str,
    owner: &PortOwner,
    port: &str,
    tuning: &SystemChannelTuning,
    defaults: &MessagingGlobalConfig,
) -> ChannelEntry {
    egress_family_entry(
        mqtt_port_channel_address(client, owner, port),
        format!(
            "Publishes of {owner}'s port `{port}`, sent through the MQTT client `{client}` with \
             its binding's options"
        ),
        tuning,
        defaults,
    )
}

fn egress_family_entry(
    address: String,
    description: String,
    tuning: &SystemChannelTuning,
    defaults: &MessagingGlobalConfig,
) -> ChannelEntry {
    let resolved_channel = resolve_system_channel(&address, tuning, defaults);
    ChannelEntry {
        uuid: egress_channel_uuid(&address),
        resolved_channel,
        description: Some(description),
        address,
        subscribers: vec![],
        transport_type: ChannelScheme::Brenn,
        mount: None,
    }
}

/// One component `out` port bound to a topic template on an MQTT client: what
/// the binding states, and the port channel it creates.
///
/// The port's messages carry no transport metadata; the client's egress reader
/// sends each with these options, read when the message is handed to the
/// broker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MqttBoundOutput {
    /// The `[[mqtt_client]]` slug the binding names.
    pub client: String,
    /// The publisher the port channel was created for.
    pub owner: PortOwner,
    /// The bound port's name.
    pub port: String,
    /// The port channel ([`mqtt_port_channel_address`]).
    pub address: String,
    /// The topic each message is sent to, its placeholders filled from the
    /// message's parameters.
    pub template: TopicTemplate,
    /// 0, 1 or 2.
    pub qos: u8,
    pub retain: bool,
    /// Counted from when a message may first be sent.
    pub lifetime: MqttLifetime,
    /// The `brenn:` channel each message's delivery statuses go to; `None`
    /// reports a failure to the operator instead.
    pub outcomes: Option<String>,
    /// The topic each message is sent with as its MQTT 5 Response Topic, on
    /// `client`, its placeholders filled from the message's parameters; `None`
    /// sends none.
    pub reply_topic: Option<TopicTemplate>,
}

/// The `system:mqtt-outbound` participant: subscribed to the egress channel of
/// each of `clients`, in the order given, then to the port channel of each of
/// `bound`, publishing nothing. Its policy is `MessagingSubscribe` and one
/// `brenn_subscribe` prefix matcher over the egress family, whatever the
/// clients. Its overflow rung is [`MQTT_OUTBOUND_NOISE`].
pub fn mqtt_outbound_spec<'a>(
    clients: impl IntoIterator<Item = &'a str>,
    bound: &[MqttBoundOutput],
) -> SystemParticipantSpec {
    let mut policy = AppPolicy::default();
    policy.grants.insert(AppCapability::MessagingSubscribe);
    policy
        .acls
        .brenn_subscribe
        .push(ChannelMatcher::Prefix(MQTT_EGRESS_PREFIX.to_string()));
    SystemParticipantSpec {
        component: MQTT_OUTBOUND_COMPONENT,
        policy,
        subscriptions: clients
            .into_iter()
            .map(mqtt_egress_address)
            .chain(bound.iter().map(|output| output.address.clone()))
            .collect(),
        noise: MQTT_OUTBOUND_NOISE,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Depth, EGRESS_DEFAULT_RETAIN_DEPTH};

    #[test]
    fn the_entry_is_durable_brenn_with_the_family_window_and_non_text() {
        let entry = mqtt_egress_entry(
            "home",
            &SystemChannelTuning::default(),
            &MessagingGlobalConfig::default(),
        );
        assert_eq!(entry.address, "brenn:egress/mqtt/home");
        assert_eq!(entry.transport_type, ChannelScheme::Brenn);
        assert!(entry.capabilities().durable);
        assert_eq!(entry.uuid, egress_channel_uuid("brenn:egress/mqtt/home"));
        assert_eq!(
            entry.resolved_channel.retain_depth,
            EGRESS_DEFAULT_RETAIN_DEPTH
        );
        assert_eq!(entry.resolved_channel.retain_depth, Depth::Bounded(256));
        assert!(entry.resolved_channel.non_text);
        assert!(entry.subscribers.is_empty());
        assert!(entry.mount.is_none());
    }

    #[test]
    fn a_port_channel_entry_is_an_egress_channel_at_its_address() {
        let entry = mqtt_port_channel_entry(
            "home",
            &PortOwner::Consumer("etl".to_owned()),
            "out",
            &SystemChannelTuning::default(),
            &MessagingGlobalConfig::default(),
        );
        let address = "brenn:egress/mqtt/home/port/etl/out";
        assert_eq!(entry.address, address);
        assert_eq!(entry.transport_type, ChannelScheme::Brenn);
        assert!(entry.capabilities().durable);
        assert_eq!(entry.uuid, egress_channel_uuid(address));
        assert_eq!(
            entry.resolved_channel.retain_depth,
            EGRESS_DEFAULT_RETAIN_DEPTH
        );
        assert!(entry.resolved_channel.non_text);
        assert!(entry.subscribers.is_empty());
        let spec = mqtt_outbound_spec([], &[]);
        assert!(
            spec.policy
                .allows_brenn_delivery("egress/mqtt/home/port/etl/out")
        );
    }

    #[test]
    fn a_surface_port_channel_entry_names_its_instance() {
        let owner = PortOwner::Surface {
            surface: "desk".to_owned(),
            instance: "lamp".to_owned(),
        };
        let entry = mqtt_port_channel_entry(
            "home",
            &owner,
            "command",
            &SystemChannelTuning::default(),
            &MessagingGlobalConfig::default(),
        );
        let address = "brenn:egress/mqtt/home/surface/desk/lamp/command";
        assert_eq!(entry.address, address);
        assert_eq!(entry.uuid, egress_channel_uuid(address));
        assert!(entry.resolved_channel.non_text);
        assert_eq!(
            entry.description.as_deref(),
            Some(
                "Publishes of [[surface]] \"desk\" instance \"lamp\"'s port `command`, sent \
                 through the MQTT client `home` with its binding's options"
            )
        );
        let spec = mqtt_outbound_spec([], &[]);
        assert!(
            spec.policy
                .allows_brenn_delivery("egress/mqtt/home/surface/desk/lamp/command")
        );
    }

    #[test]
    fn the_spec_subscribes_to_each_client_channel_under_one_prefix_policy() {
        let spec = mqtt_outbound_spec(["home", "away"], &[]);
        assert_eq!(spec.component, "mqtt-outbound");
        assert_eq!(
            spec.subscriptions,
            vec![
                "brenn:egress/mqtt/home".to_string(),
                "brenn:egress/mqtt/away".to_string()
            ]
        );
        assert_eq!(spec.noise, NoiseLevel::Alarm);
        assert!(spec.policy.grants.has(AppCapability::MessagingSubscribe));
        assert!(!spec.policy.grants.has(AppCapability::MessagingPublish));
        assert!(spec.policy.acls.brenn_publish.is_empty());
        assert_eq!(
            spec.policy.acls.brenn_subscribe,
            vec![ChannelMatcher::Prefix("egress/mqtt/".to_string())]
        );
        assert!(spec.policy.allows_brenn_delivery("egress/mqtt/home"));
    }

    #[test]
    fn the_policy_is_the_same_for_every_client_set() {
        let none = mqtt_outbound_spec([], &[]);
        assert!(none.subscriptions.is_empty());
        assert_eq!(none.policy, mqtt_outbound_spec(["home"], &[]).policy);
        assert_eq!(none.noise, NoiseLevel::Alarm);
    }
}
