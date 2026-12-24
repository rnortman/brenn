//! A conversation's send, from its arguments to its answer: `BrennSend`,
//! `MqttSend` and `brenn-tool send` each read their arguments through
//! [`args`], are made ready by [`prepare`], are put to the path's admission
//! by [`check`] when bytes are to be uploaded first, publish through [`publish`] on
//! [`brenn_messaging::Messenger::publish_request`] under the conversation's
//! origin, and are answered by [`answer`].

pub(crate) mod answer;
pub(crate) mod args;

use std::sync::Arc;

use brenn_envelope::{OCTET_STREAM, PAYLOAD_ATTACHMENT};
use brenn_lib::mqtt::MqttPublishOptions;
use brenn_messaging::{
    AttachmentName, MessageBody, Messenger, PublishCheck, PublishOrigin, PublishPayload,
    PublishRequest, PublishResult, PublishTo,
};
use brenn_messaging_store::blob::{BlobHold, HeldAttachments};
use brenn_render::bus_messages::{
    AttachmentShown, AttachmentsShown, BodyShown, SentMessage, attachments_shown,
};
use chrono::{DateTime, Utc};

use crate::active_bridge::{ActiveBridge, ToolOutcome};
use crate::intercept_helpers::outcome_rejection;
use crate::messaging_intercept::{
    MESSAGING_TOOL, admit_attachment_reference, held_attachments, missing_messenger,
    resolve_forwarded,
};
use args::{ChannelOptions, Destination, Door, SendArgs, Tool};

/// A send ready for the path: everything but the attachments it names.
pub(crate) struct Outgoing<'a> {
    pub(crate) tool: Tool,
    /// The destination address as given.
    pub(crate) to: &'a str,
    pub(crate) destination: OutgoingTo,
    pub(crate) payload: PublishPayload,
    pub(crate) deliver_after: Option<DateTime<Utc>>,
}

impl Outgoing<'_> {
    /// Declare the one file of a `brenn-tool send` to an MQTT topic, whose
    /// bytes are the payload: its declared type is the MQTT Content Type.
    /// Panics on a send to a channel, which carries its files as attachments.
    pub(crate) fn declare_file(&mut self, content_type: &str) {
        let OutgoingTo::Mqtt { options, .. } = &mut self.destination else {
            panic!(
                "BUG: a file payload declared for a send to channel {}",
                self.to
            );
        };
        options.content_type = Some(content_type.to_string());
    }

    /// Whether the send goes to an MQTT topic.
    pub(crate) fn is_mqtt(&self) -> bool {
        matches!(self.destination, OutgoingTo::Mqtt { .. })
    }
}

/// The options of a prepared send, by destination.
pub(crate) enum OutgoingTo {
    Channel(ChannelOptions),
    Mqtt {
        /// The client the topic is on.
        client: String,
        options: MqttPublishOptions,
    },
}

/// A send's tool call at `door`: its arguments, its attachments, the
/// publish, the answer.
pub(crate) async fn execute(
    bridge: &ActiveBridge,
    door: Door,
    input: &serde_json::Value,
) -> ToolOutcome {
    let (messenger, args) = match parse(bridge, door, input) {
        Ok(parsed) => parsed,
        Err(answer) => return answer,
    };
    let (outgoing, attachments) = match prepare(bridge, messenger, input, args).await {
        Ok(prepared) => prepared,
        Err(answer) => return answer,
    };
    let attachments = match held_attachments(attachments) {
        Ok(attachments) => attachments,
        Err(answer) => return answer,
    };
    publish(bridge, messenger, outgoing, attachments).await
}

/// The bridge's messenger and a send's arguments at `door`, or the answer
/// refusing them. Every argument but an attachment is read before the
/// messenger is asked for, so a call malformed elsewhere is answered as one on
/// a server with no messenger too; attachments are read by [`prepare`].
pub(crate) fn parse<'a>(
    bridge: &'a ActiveBridge,
    door: Door,
    input: &'a serde_json::Value,
) -> Result<(&'a Arc<Messenger>, SendArgs<'a>), ToolOutcome> {
    let tool = door.tool(input.get("to").and_then(|v| v.as_str()));
    let reject =
        |error: String| outcome_rejection(tool.rejection_context(), tool.tool_name(), &error);
    let target = args::target(door, input).map_err(reject)?;
    let args = args::parse(target, input).map_err(reject)?;
    let Some(messenger) = bridge.messenger() else {
        tracing::warn!(
            tool = tool.tool_name(),
            "send: no Messenger configured; returning error to LLM"
        );
        return Err(missing_messenger());
    };
    Ok((messenger, args))
}

/// Admit what a send names and build its payload: for a channel, the text
/// body and each forwarded attachment of `input`'s `attachments`; for an
/// MQTT topic, an inline payload (a blob when it is over the body cap), or
/// the one attachment or file that is the payload beside an empty body.
/// Returns the send and the attachments it names, each with one hold on its
/// blob, or the refusal. A file is not among them: its content type is given
/// by [`Outgoing::declare_file`] and its blob joins the attachments after its
/// bytes arrive.
pub(crate) async fn prepare<'a>(
    bridge: &ActiveBridge,
    messenger: &Messenger,
    input: &serde_json::Value,
    args: SendArgs<'a>,
) -> Result<(Outgoing<'a>, Vec<(AttachmentName, BlobHold)>), ToolOutcome> {
    let SendArgs {
        tool,
        to,
        destination,
        deliver_after,
    } = args;
    let (destination, payload, attachments) = match destination {
        Destination::Channel { body, options } => {
            let forwarded =
                resolve_forwarded(bridge, messenger, MESSAGING_TOOL, tool.tool_name(), input)
                    .await?;
            (
                OutgoingTo::Channel(options),
                PublishPayload::Body(body),
                forwarded,
            )
        }
        Destination::Mqtt {
            address,
            payload,
            mut options,
        } => {
            let (payload, attachments) = match payload {
                args::mqtt::ArgPayload::Inline(outbound) => {
                    let payload = messenger
                        .payload_of_bytes(outbound.bytes, outbound.content_type.as_deref());
                    options.content_type = outbound.content_type;
                    (payload, Vec::new())
                }
                args::mqtt::ArgPayload::Attachment { message_id, name } => {
                    let hold = admit_attachment_reference(
                        bridge,
                        messenger,
                        "`attachment`",
                        message_id,
                        name,
                    )
                    .await?;
                    options.content_type = Some(hold.reference().content_type);
                    let name = AttachmentName::new(name)
                        .expect("an admitted attachment name is well formed");
                    (
                        PublishPayload::Body(MessageBody::text("")),
                        vec![(name, hold)],
                    )
                }
                args::mqtt::ArgPayload::File => {
                    (PublishPayload::Body(MessageBody::text("")), Vec::new())
                }
            };
            let destination = OutgoingTo::Mqtt {
                client: address.client,
                options,
            };
            (destination, payload, attachments)
        }
    };
    Ok((
        Outgoing {
            tool,
            to,
            destination,
            payload,
            deliver_after,
        },
        attachments,
    ))
}

/// Publish a prepared send naming `attachments` under the conversation's
/// origin and answer it: [`answer::committed`], or [`answer::refused`] with
/// the send's tool name.
pub(crate) async fn publish(
    bridge: &ActiveBridge,
    messenger: &Messenger,
    outgoing: Outgoing<'_>,
    attachments: HeldAttachments,
) -> ToolOutcome {
    let Outgoing {
        tool,
        to,
        destination,
        payload,
        deliver_after,
    } = outgoing;
    let (body, attachments_shown) = shown(&payload, &attachments);
    let request = PublishRequest {
        deliver_after,
        attachments,
        ..PublishRequest::new(publish_to(to, &destination), payload)
    };
    let result = messenger
        .publish_request(
            PublishOrigin::Conversation {
                id: bridge.conversation_id,
            },
            &bridge.app_slug,
            request,
        )
        .await;
    match result {
        PublishResult::Ok {
            message_id,
            address,
            remaining_budget,
        } => {
            let agent_address = match destination {
                OutgoingTo::Channel(_) => address.as_str(),
                // The path commits it to an internal channel.
                OutgoingTo::Mqtt { .. } => to,
            };
            bridge
                .record_bus_sent(&SentMessage {
                    message_id: message_id.to_string(),
                    address: agent_address.to_string(),
                    title: None,
                    body,
                    deliver_after,
                    attachments: attachments_shown,
                    reached_no_device: false,
                    change: None,
                })
                .await;
            answer::committed(
                bridge,
                messenger,
                &destination,
                message_id,
                &address,
                remaining_budget,
            )
        }
        refused => refused_as(bridge, tool, to, refused),
    }
}

/// What a [`SentMessage`] says of a payload and the attachments beside it.
fn shown(payload: &PublishPayload, attachments: &HeldAttachments) -> (BodyShown, AttachmentsShown) {
    match payload {
        PublishPayload::Body(body) => (body.into(), attachments_shown(attachments.refs())),
        // It has no other attachment.
        PublishPayload::Oversize {
            bytes,
            content_type,
        } => {
            let payload = AttachmentShown {
                size: bytes.len() as u64,
                content_type: content_type
                    .clone()
                    .unwrap_or_else(|| OCTET_STREAM.to_string()),
            };
            (
                BodyShown::Text(String::new()),
                [(PAYLOAD_ATTACHMENT.to_string(), payload)].into(),
            )
        }
    }
}

/// Whether the path would admit a prepared send now, carrying attachments of
/// `attachment_sizes`, before any of them is uploaded: [`Messenger::check_publish`]
/// as the conversation's app. A refusal is answered, and signalled, as the
/// publish's would be.
pub(crate) fn check(
    bridge: &ActiveBridge,
    messenger: &Messenger,
    outgoing: &Outgoing<'_>,
    attachment_sizes: &[u64],
) -> Result<(), ToolOutcome> {
    let check = PublishCheck::of(
        publish_to(outgoing.to, &outgoing.destination),
        &outgoing.payload,
        attachment_sizes,
    );
    messenger
        .check_publish(&bridge.app_slug, &check)
        .map_err(|refused| refused_as(bridge, outgoing.tool, outgoing.to, refused))
}

/// The answer to a send `tool` made to `to` that the path refused.
fn refused_as(bridge: &ActiveBridge, tool: Tool, to: &str, refused: PublishResult) -> ToolOutcome {
    answer::refused(
        bridge,
        tool.rejection_context(),
        tool.tool_name(),
        to,
        refused,
    )
}

/// The path's destination of a send to `to` with `destination`'s options.
fn publish_to<'o>(to: &'o str, destination: &'o OutgoingTo) -> PublishTo<'o> {
    match destination {
        OutgoingTo::Channel(options) => PublishTo::Channel {
            address: to,
            options: options.as_publish(),
        },
        OutgoingTo::Mqtt { options, .. } => PublishTo::Mqtt {
            address: to,
            options,
        },
    }
}

#[cfg(test)]
mod answer_tests;
#[cfg(test)]
mod mqtt_attachment_tests;
#[cfg(test)]
mod mqtt_tests;
