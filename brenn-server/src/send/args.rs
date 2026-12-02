//! The arguments of a conversation's send, read in one place. A door's `to`
//! picks the destination by its scheme, and the keys read are the ones that
//! destination has: a text body, `urgency`, `reply_to` and
//! `delivery_deadline` for a channel; a payload, `qos`, `retain`,
//! `lifetime_s`, `status_to` and `reply_to` for an MQTT topic. Each `Err` is
//! the text the caller answers with.

pub(crate) mod mqtt;

use brenn_common::{MAX_LOGGED_UNTRUSTED_BYTES, sanitize_untrusted_str};
use brenn_envelope::BodyError;
use brenn_lib::mcp_tool_names::MCP_BRENN_PREFIX;
use brenn_lib::messaging::{ChannelScheme, MessageBody, Urgency};
use brenn_lib::mqtt::MqttPublishOptions;
use brenn_lib::mqtt::address::{MqttAddress, parse_topic_name};
use brenn_messaging::ChannelPublishOptions;
use brenn_render::tools::messaging::MCP_MESSAGE_SEND_TOOL;
use brenn_render::tools::mqtt::MCP_MQTT_SEND_TOOL;
use chrono::{DateTime, Utc};

use crate::messaging_intercept::{MESSAGING_TOOL, parse_optional_rfc3339};

/// Where a send's arguments arrive, and so which destinations it takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Door {
    /// `BrennSend`: a channel.
    BrennSend,
    /// `MqttSend`: an MQTT topic.
    MqttSend,
    /// `brenn-tool send`: a channel, with files attached, or an MQTT topic,
    /// with one file as the payload.
    SendFiles,
}

/// The tool a send is called and answered as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Tool {
    BrennSend,
    MqttSend,
}

impl Door {
    /// The tool a send to `to` at this door is: the door's own, or for
    /// `brenn-tool send` the one that takes `to`'s scheme (`BrennSend` when
    /// `to` is absent or of no scheme).
    pub(crate) fn tool(self, to: Option<&str>) -> Tool {
        match self {
            Door::BrennSend => Tool::BrennSend,
            Door::MqttSend => Tool::MqttSend,
            Door::SendFiles => match to.and_then(ChannelScheme::of) {
                Some(ChannelScheme::Mqtt) => Tool::MqttSend,
                _ => Tool::BrennSend,
            },
        }
    }
}

impl Tool {
    /// The MCP name of this tool.
    pub(crate) fn tool_name(self) -> &'static str {
        match self {
            Tool::BrennSend => MCP_MESSAGE_SEND_TOOL,
            Tool::MqttSend => MCP_MQTT_SEND_TOOL,
        }
    }

    /// The catalog's name of this tool, without the MCP prefix.
    pub(crate) fn short_name(self) -> &'static str {
        self.tool_name()
            .strip_prefix(MCP_BRENN_PREFIX)
            .expect("a send tool's MCP name carries the brenn prefix")
    }

    /// The warn-log category of an argument rejection for this tool.
    pub(crate) fn rejection_context(self) -> &'static str {
        match self {
            Tool::BrennSend => MESSAGING_TOOL,
            Tool::MqttSend => "mqtt tool",
        }
    }
}

/// A send's `to`, admitted by its door, with the destination its scheme
/// picks.
#[derive(Debug)]
pub(crate) struct Target<'a> {
    pub(crate) door: Door,
    pub(crate) tool: Tool,
    pub(crate) to: &'a str,
    /// The topic, for an MQTT destination; `None` for a channel.
    pub(crate) topic: Option<MqttAddress>,
}

/// The `to` argument: present, a string and not empty.
pub(crate) fn to(input: &serde_json::Value) -> Result<&str, String> {
    match input.get("to").and_then(|v| v.as_str()) {
        Some(s) if !s.is_empty() => Ok(s),
        _ => Err("missing or empty `to` argument".to_string()),
    }
}

/// The `to` argument: present, a non-empty string, of a scheme `door` takes.
/// A `to` of another door's scheme is refused naming the door that takes it.
pub(crate) fn target(door: Door, input: &serde_json::Value) -> Result<Target<'_>, String> {
    let to = to(input)?;
    let tool = door.tool(Some(to));
    if let Some(refusal) = misdirected(tool, ChannelScheme::of(to)) {
        tracing::debug!(
            tool = tool.tool_name(),
            to = %sanitize_untrusted_str(to, MAX_LOGGED_UNTRUSTED_BYTES),
            "send called with an address of another door's scheme"
        );
        return Err(refusal);
    }
    let topic = match tool {
        Tool::BrennSend => None,
        Tool::MqttSend => Some(parse_topic_name(to).map_err(|e| e.to_string())?),
    };
    Ok(Target {
        door,
        tool,
        to,
        topic,
    })
}

/// The refusal of a `to` of `scheme` called as `tool`, when another tool
/// takes it or no tool sends to it.
fn misdirected(tool: Tool, scheme: Option<ChannelScheme>) -> Option<String> {
    let redirect = match (tool, scheme?) {
        (_, ChannelScheme::PwaPush) => "Use PwaPushSend for `pwa_push:` addresses.",
        (_, ChannelScheme::Webhook) => "`webhook:` channels are inbound-only in this version.",
        (Tool::BrennSend, ChannelScheme::Mqtt) => "Use MqttSend for `mqtt:` addresses.",
        (Tool::MqttSend, ChannelScheme::Brenn) => "Use BrennSend for `brenn:` addresses.",
        _ => return None,
    };
    Some(match tool {
        Tool::BrennSend => format!(
            "BrennSend only accepts `brenn:` and `ephemeral:` addresses. {redirect} \
             Use MessageChannelList to discover available channels."
        ),
        Tool::MqttSend => format!("MqttSend only accepts `mqtt:` addresses. {redirect}"),
    })
}

/// One send's arguments, read for its destination.
#[derive(Debug)]
pub(crate) struct SendArgs<'a> {
    pub(crate) tool: Tool,
    /// The destination address as given.
    pub(crate) to: &'a str,
    pub(crate) destination: Destination<'a>,
    /// The release time; the publish decides whether it parks.
    pub(crate) deliver_after: Option<DateTime<Utc>>,
}

/// What a send states for its destination.
#[derive(Debug)]
pub(crate) enum Destination<'a> {
    /// A channel: a text body and the options a channel's subscribers read.
    /// Forwarded attachments are read and admitted by `send::prepare`.
    Channel {
        body: MessageBody,
        options: ChannelOptions,
    },
    /// An MQTT topic: the payload as given and the publisher's options. The
    /// options' `content_type` is the payload's, filled when it is prepared.
    Mqtt {
        address: MqttAddress,
        payload: mqtt::ArgPayload<'a>,
        options: MqttPublishOptions,
    },
}

/// The options of a send to a channel.
#[derive(Debug)]
pub(crate) struct ChannelOptions {
    pub(crate) urgency: Urgency,
    pub(crate) reply_to: Option<String>,
    pub(crate) delivery_deadline: Option<DateTime<Utc>>,
}

impl ChannelOptions {
    /// These options as the path takes them.
    pub(crate) fn as_publish(&self) -> ChannelPublishOptions<'_> {
        ChannelPublishOptions {
            urgency: self.urgency,
            reply_to: self.reply_to.as_deref(),
            delivery_deadline: self.delivery_deadline,
        }
    }
}

/// Every argument of a send to `target` but forwarded attachments, in the
/// order its destination's reader takes them. The first refusal is returned.
pub(crate) fn parse<'a>(
    target: Target<'a>,
    input: &'a serde_json::Value,
) -> Result<SendArgs<'a>, String> {
    let Target {
        door,
        tool,
        to,
        topic,
    } = target;
    let (destination, deliver_after) = match topic {
        None => channel(input)?,
        Some(address) => {
            let read = match door {
                Door::SendFiles => mqtt::parse_file,
                Door::BrennSend | Door::MqttSend => mqtt::parse,
            };
            let mqtt::MqttPublishArgs {
                address,
                payload,
                qos,
                retain,
                lifetime,
                status_to,
                reply_to,
                deliver_after,
            } = read(address, input)?;
            let options = MqttPublishOptions {
                qos,
                retain,
                lifetime,
                content_type: None,
                status_to,
                reply_to,
            };
            (
                Destination::Mqtt {
                    address,
                    payload,
                    options,
                },
                deliver_after,
            )
        }
    };
    Ok(SendArgs {
        tool,
        to,
        destination,
        deliver_after,
    })
}

/// A channel send's arguments: `body` with `content_type`, the refused
/// `wake` and `impetus`, `urgency`, `reply_to`, `deliver_after`,
/// `delivery_deadline`.
fn channel(
    input: &serde_json::Value,
) -> Result<(Destination<'static>, Option<DateTime<Utc>>), String> {
    let body = text_body(body(input)?, input.get("content_type"))?;
    // Reject legacy `wake` key — reject-and-teach so a stale-habit LLM isn't
    // silently downgraded to the `urgency` default.
    if input.get("wake").is_some() {
        return Err(WAKE_REFUSAL.to_string());
    }
    // Reject `impetus` by name rather than ignoring it: carried
    // user-interaction authority is not an LLM's to assert, and a model probing
    // for it hears "no" instead of silence.
    if input.get("impetus").is_some() {
        return Err(
            "unknown field `impetus`; a message's user-interaction authority is set \
             by the server, never by a tool call"
                .to_string(),
        );
    }
    let urgency = channel_urgency(input)?;
    let reply_to = channel_reply_to(input);
    let deliver_after = parse_optional_rfc3339(input.get("deliver_after"))?;
    let delivery_deadline = parse_optional_rfc3339(input.get("delivery_deadline"))?;
    Ok((
        Destination::Channel {
            body,
            options: ChannelOptions {
                urgency,
                reply_to,
                delivery_deadline,
            },
        },
        deliver_after,
    ))
}

/// A channel send's `body`, as given: present and a string.
pub(crate) fn body(input: &serde_json::Value) -> Result<&str, String> {
    input
        .get("body")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "missing `body` argument".to_string())
}

/// A channel send's `urgency`, `low` when absent or not a string.
pub(crate) fn channel_urgency(input: &serde_json::Value) -> Result<Urgency, String> {
    urgency(
        input
            .get("urgency")
            .and_then(|v| v.as_str())
            .unwrap_or("low"),
    )
}

/// A channel send's `reply_to`, when given as a string.
pub(crate) fn channel_reply_to(input: &serde_json::Value) -> Option<String> {
    input
        .get("reply_to")
        .and_then(|v| v.as_str())
        .map(str::to_string)
}

/// The refusal of the legacy `wake` key.
pub(crate) const WAKE_REFUSAL: &str =
    "unknown field `wake`; use `urgency` (\"very-low\", \"low\", \"normal\", \"high\")";

/// An `urgency` value, or the refusal naming the four.
pub(crate) fn urgency(given: &str) -> Result<Urgency, String> {
    Urgency::parse(given).ok_or_else(|| {
        format!(
            "unknown `urgency` value: {given:?}; \
             must be one of \"very-low\", \"low\", \"normal\", \"high\""
        )
    })
}

/// A conversation's text body with the content type it states, or the
/// rejection naming the type. Only a text type is accepted: a conversation
/// publishes bytes as an attachment, never as a body.
pub(crate) fn text_body(
    body: &str,
    content_type: Option<&serde_json::Value>,
) -> Result<MessageBody, String> {
    let content_type = match content_type {
        None => return Ok(MessageBody::text(body)),
        Some(serde_json::Value::String(ct)) => ct.as_str(),
        Some(_) => return Err("`content_type` must be a string".to_string()),
    };
    let shown = sanitize_untrusted_str(content_type, MAX_LOGGED_UNTRUSTED_BYTES);
    // A refused non-text body is dropped here, before anything can publish it.
    match MessageBody::from_parts(Some(content_type), body.as_bytes()) {
        Ok(built) if built.is_text() => Ok(built),
        Ok(_) => Err(format!(
            "`content_type` {shown:?} is not a text type; a body is text ({}). \
             A conversation publishes bytes as an attachment, never as a body",
            brenn_lib::integration::TEXT_CONTENT_TYPES
        )),
        // `reason` and not the error itself: its `Display` repeats the whole
        // input, which `shown` caps.
        Err(BodyError::InvalidContentType { reason, .. }) => {
            Err(format!("malformed `content_type` {shown:?}: {reason}"))
        }
        Err(e @ BodyError::NotUtf8 { .. }) => {
            unreachable!("a `&str` body is UTF-8, yet from_parts refused it: {e}")
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// Every door refuses each scheme another door takes, or no door sends
    /// to, with the text the door's guard gives.
    #[test]
    fn each_door_refuses_another_doors_scheme_with_its_text() {
        let cases = [
            (
                Door::BrennSend,
                "pwa_push:alice/phone",
                "BrennSend only accepts `brenn:` and `ephemeral:` addresses. Use PwaPushSend \
                 for `pwa_push:` addresses. Use MessageChannelList to discover available \
                 channels.",
            ),
            (
                Door::BrennSend,
                "mqtt:home:cmd/light",
                "BrennSend only accepts `brenn:` and `ephemeral:` addresses. Use MqttSend for \
                 `mqtt:` addresses. Use MessageChannelList to discover available channels.",
            ),
            (
                Door::BrennSend,
                "webhook:hook",
                "BrennSend only accepts `brenn:` and `ephemeral:` addresses. `webhook:` \
                 channels are inbound-only in this version. Use MessageChannelList to discover \
                 available channels.",
            ),
            (
                Door::MqttSend,
                "brenn:status",
                "MqttSend only accepts `mqtt:` addresses. Use BrennSend for `brenn:` addresses.",
            ),
            (
                Door::MqttSend,
                "pwa_push:alice/phone",
                "MqttSend only accepts `mqtt:` addresses. Use PwaPushSend for `pwa_push:` \
                 addresses.",
            ),
            (
                Door::MqttSend,
                "webhook:hook",
                "MqttSend only accepts `mqtt:` addresses. `webhook:` channels are inbound-only \
                 in this version.",
            ),
        ];
        for (door, to, text) in cases {
            let input = json!({ "to": to });
            assert_eq!(target(door, &input).unwrap_err(), text, "{door:?} {to}");
        }
    }

    #[test]
    fn each_door_takes_its_own_schemes() {
        for to in ["brenn:status", "ephemeral:ticks", "local:x", "no-scheme"] {
            let input = json!({ "to": to });
            let target = target(Door::BrennSend, &input).unwrap();
            assert_eq!((target.to, target.topic.is_none()), (to, true));
        }
        let input = json!({ "to": "mqtt:home:cmd/light" });
        let topic = target(Door::MqttSend, &input).unwrap().topic.unwrap();
        assert_eq!(
            (topic.client.as_str(), topic.topic.as_str()),
            ("home", "cmd/light")
        );
        let input = json!({ "to": "ephemeral:ticks" });
        assert_eq!(
            target(Door::MqttSend, &input).unwrap_err(),
            parse_topic_name("ephemeral:ticks").unwrap_err().to_string(),
            "a scheme no door redirects is refused by the topic parser"
        );
        for input in [json!({}), json!({ "to": "" })] {
            for door in [Door::BrennSend, Door::MqttSend] {
                assert_eq!(
                    target(door, &input).unwrap_err(),
                    "missing or empty `to` argument"
                );
            }
        }
    }

    /// `brenn-tool send` takes both destinations, as the tool each scheme
    /// picks, and refuses what neither tool sends to with `BrennSend`'s text.
    #[test]
    fn the_send_files_door_takes_a_channel_and_a_topic() {
        let input = json!({ "to": "brenn:status", "body": "with files" });
        let channel = target(Door::SendFiles, &input).unwrap();
        assert_eq!(
            (channel.tool, channel.topic.is_none()),
            (Tool::BrennSend, true)
        );
        let args = parse(channel, &input).unwrap();
        assert!(matches!(args.destination, Destination::Channel { .. }));

        let input = json!({ "to": "mqtt:home:cam/snap", "lifetime_s": 60, "retain": true });
        let topic = target(Door::SendFiles, &input).unwrap();
        assert_eq!(topic.tool, Tool::MqttSend);
        let args = parse(topic, &input).unwrap();
        let Destination::Mqtt {
            payload, options, ..
        } = args.destination
        else {
            panic!("an MQTT destination");
        };
        assert!(matches!(payload, mqtt::ArgPayload::File));
        assert!(options.retain);

        let input = json!({ "to": "mqtt:home:cam/snap", "lifetime_s": 60, "body": "x" });
        assert_eq!(
            parse(target(Door::SendFiles, &input).unwrap(), &input).unwrap_err(),
            "`body` is given with a file: a file sent to an MQTT topic is the whole payload; \
             drop `body`"
        );
        let input = json!({ "to": "pwa_push:alice/phone" });
        assert_eq!(
            target(Door::SendFiles, &input).unwrap_err(),
            target(Door::BrennSend, &input).unwrap_err()
        );
        assert_eq!(Door::SendFiles.tool(None), Tool::BrennSend);
        assert_eq!(Tool::MqttSend.short_name(), "MqttSend");
        assert_eq!(Tool::BrennSend.short_name(), "BrennSend");
    }

    fn channel_args(input: &serde_json::Value) -> Result<SendArgs<'_>, String> {
        parse(target(Door::BrennSend, input).unwrap(), input)
    }

    #[test]
    fn a_channel_send_reads_its_options_and_defaults_to_low() {
        let input = json!({ "to": "brenn:status", "body": "hi" });
        let args = channel_args(&input).unwrap();
        let Destination::Channel { body, options } = args.destination else {
            panic!("a channel destination");
        };
        assert_eq!(body, MessageBody::text("hi"));
        assert_eq!(options.urgency, Urgency::Low);
        assert_eq!(
            (
                options.reply_to,
                options.delivery_deadline,
                args.deliver_after
            ),
            (None, None, None)
        );
        let input = json!({
            "to": "brenn:status",
            "body": "hi",
            "urgency": "high",
            "reply_to": "brenn:replies",
            "deliver_after": "2030-01-02T03:04:05Z",
            "delivery_deadline": "2030-01-02T04:04:05Z",
        });
        let args = channel_args(&input).unwrap();
        let Destination::Channel { options, .. } = args.destination else {
            panic!("a channel destination");
        };
        assert_eq!(options.urgency, Urgency::High);
        assert_eq!(options.reply_to.as_deref(), Some("brenn:replies"));
        assert!(options.delivery_deadline.is_some() && args.deliver_after.is_some());
    }

    #[test]
    fn a_channel_send_refuses_with_brenn_sends_texts() {
        let cases = [
            (json!({}), "missing `body` argument".to_string()),
            (
                json!({ "body": "x", "wake": "high" }),
                WAKE_REFUSAL.to_string(),
            ),
            (
                json!({ "body": "x", "impetus": true }),
                "unknown field `impetus`; a message's user-interaction authority is set by the \
                 server, never by a tool call"
                    .to_string(),
            ),
            (
                json!({ "body": "x", "urgency": "loud" }),
                "unknown `urgency` value: \"loud\"; must be one of \"very-low\", \"low\", \
                 \"normal\", \"high\""
                    .to_string(),
            ),
            (
                json!({ "body": "x", "content_type": 5 }),
                "`content_type` must be a string".to_string(),
            ),
        ];
        for (mut input, text) in cases {
            input["to"] = json!("brenn:status");
            assert_eq!(channel_args(&input).unwrap_err(), text, "{input}");
        }
        let mut input = json!({ "to": "brenn:status", "body": "x", "content_type": "image/png" });
        assert!(
            channel_args(&input)
                .unwrap_err()
                .starts_with("`content_type` \"image/png\" is not a text type"),
        );
        input["content_type"] = json!("text/plain");
        input["deliver_after"] = json!("soon");
        assert!(
            channel_args(&input)
                .unwrap_err()
                .starts_with("invalid RFC3339 timestamp \"soon\""),
        );
    }

    #[test]
    fn an_mqtt_send_reads_the_publishers_options() {
        let input = json!({
            "to": "mqtt:home:cmd/light",
            "body": "on",
            "qos": 2,
            "retain": true,
            "lifetime_s": "forever",
            "status_to": "brenn:light-status",
            "reply_to": "mqtt:home:cmd/light/result",
            "deliver_after": "2030-01-02T03:04:05Z",
        });
        let args = parse(target(Door::MqttSend, &input).unwrap(), &input).unwrap();
        assert_eq!(
            (args.tool, args.to),
            (Tool::MqttSend, "mqtt:home:cmd/light")
        );
        assert!(args.deliver_after.is_some());
        let Destination::Mqtt {
            address,
            payload,
            options,
        } = args.destination
        else {
            panic!("an MQTT destination");
        };
        assert_eq!(address.client, "home");
        assert!(matches!(payload, mqtt::ArgPayload::Inline(_)));
        assert_eq!(
            options,
            MqttPublishOptions {
                qos: 2,
                retain: true,
                lifetime: brenn_lib::mqtt::MqttLifetime::Forever,
                content_type: None,
                status_to: Some("brenn:light-status".to_string()),
                reply_to: Some("mqtt:home:cmd/light/result".to_string()),
            }
        );
    }
}
