//! The bus messages of a conversation as its rows keep them: received ones in the
//! cards that [`crate::system_message::render_combined_drain`] writes, sent ones in
//! rows of their own.

use std::collections::BTreeMap;

use brenn_lib::messaging::{Attachments, MessageBody, MessageEnvelope, TransportMeta};
use brenn_lib::mqtt::config::parsed_address_canonical;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::system_message::MESSAGES_TAG;

/// The body of a bus message: its text, or what is said of one that is not text.
/// `size` is in bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum BodyShown {
    Text(String),
    NotText { content_type: String, size: u64 },
}

impl From<&MessageBody> for BodyShown {
    fn from(body: &MessageBody) -> Self {
        match body.as_text() {
            Some(text) => Self::Text(text.to_string()),
            None => Self::NotText {
                content_type: body
                    .content_type()
                    .expect("a non-text body always has a content type")
                    .to_string(),
                size: body.len() as u64,
            },
        }
    }
}

/// What is said of an attachment in place of its content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttachmentShown {
    /// In bytes.
    pub size: u64,
    pub content_type: String,
}

/// The attachments of one message, by name.
pub type AttachmentsShown = BTreeMap<String, AttachmentShown>;

/// What is said of each of `attachments`.
pub fn attachments_shown(attachments: &Attachments) -> AttachmentsShown {
    attachments
        .iter()
        .map(|(name, blob)| {
            let shown = AttachmentShown {
                size: blob.size,
                content_type: blob.content_type.clone(),
            };
            (name.as_str().to_string(), shown)
        })
        .collect()
}

/// What the agent did to a scheduled message before it was due.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SentChange {
    Edited,
    Cancelled,
}

/// A message that the agent sent and Brenn accepted, or a later change of one: the
/// payload of a [`brenn_db::conversation::BUS_SENT`] row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SentMessage {
    pub message_id: String,
    /// The address as the agent knows it.
    pub address: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub body: BodyShown,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deliver_after: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attachments: AttachmentsShown,
    /// Whether it is a push that no device received.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub reached_no_device: bool,
    /// `None` for the send itself. With a change, the other fields are the whole
    /// message as an edit left it, or as it was when it was cancelled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<SentChange>,
}

impl SentMessage {
    /// The record of `change`, made to the scheduled message `envelope`.
    pub fn changed(envelope: &MessageEnvelope, change: SentChange) -> Self {
        let address = match &envelope.transport {
            // Its channel is internal; the agent sent it to the topic.
            Some(TransportMeta::MqttPublish(publish)) => {
                parsed_address_canonical(&publish.client_slug, &publish.topic)
            }
            _ => envelope.channel.clone(),
        };
        Self {
            message_id: envelope.message_id.to_string(),
            address,
            title: None,
            body: (&envelope.body).into(),
            deliver_after: envelope.deliver_after,
            attachments: attachments_shown(&envelope.attachments),
            reached_no_device: false,
            change: Some(change),
        }
    }
}

/// A message that the conversation was given.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(crate) struct ReceivedMessage {
    pub(crate) message_id: String,
    /// For an MQTT message, the filter subscribed to.
    pub(crate) channel: String,
    pub(crate) sender: String,
    pub(crate) publish_ts: DateTime<Utc>,
    pub(crate) body: BodyShown,
    #[serde(default)]
    pub(crate) attachments: AttachmentsShown,
    #[serde(default)]
    transport: Option<ReceivedOver>,
}

/// What is read of a stored [`TransportMeta`]: nothing of any but a received MQTT
/// message.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct ReceivedOver {
    #[serde(default)]
    mqtt: Option<MqttSource>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct MqttSource {
    client_slug: String,
    topic: String,
}

impl ReceivedMessage {
    /// The topic an MQTT message was published on, if the channel does not say it.
    pub(crate) fn other_topic(&self) -> Option<&str> {
        let source = self.transport.as_ref()?.mqtt.as_ref()?;
        let address = parsed_address_canonical(&source.client_slug, &source.topic);
        (address != self.channel).then_some(source.topic.as_str())
    }
}

/// The messages in the text of a card, in the order they were given. `None` if it
/// has no section for them, an error if the section is not in today's shape: cards
/// stored by earlier versions can have another.
///
/// `<brenn-` in a message comes back as `</brenn-`.
pub(crate) fn received_messages(
    card_text: &str,
) -> Option<Result<Vec<ReceivedMessage>, serde_json::Error>> {
    let (_, section) = card_text.split_once(&format!("<{MESSAGES_TAG}>\n"))?;
    let (json, _) = section.split_once(&format!("\n</{MESSAGES_TAG}>"))?;
    Some(serde_json::from_str(json))
}

#[cfg(test)]
mod tests {
    use brenn_lib::messaging::{AttachmentName, BlobId, BlobRef, MqttExpiry, MqttPublishTransport};
    use brenn_messaging::testutils::fixture_envelope;
    use serde_json::json;

    use super::*;

    #[test]
    fn a_change_has_the_whole_message() {
        let due = DateTime::from_timestamp(1_800_000_000, 0);
        let photo = BlobRef {
            id: BlobId::new("5f0c".repeat(8)),
            size: 48213,
            content_type: "image/jpeg".into(),
        };
        let envelope = MessageEnvelope {
            deliver_after: due,
            attachments: Attachments::from_map(
                [(AttachmentName::new("photo").unwrap(), photo)].into(),
            ),
            ..fixture_envelope("brenn:household", "", "dinner".into())
        };
        let photo_shown = AttachmentShown {
            size: 48213,
            content_type: "image/jpeg".to_string(),
        };
        assert_eq!(
            SentMessage::changed(&envelope, SentChange::Edited),
            SentMessage {
                message_id: envelope.message_id.to_string(),
                address: "brenn:household".to_string(),
                title: None,
                body: BodyShown::Text("dinner".to_string()),
                deliver_after: due,
                attachments: [("photo".to_string(), photo_shown)].into(),
                reached_no_device: false,
                change: Some(SentChange::Edited),
            }
        );
    }

    #[test]
    fn a_changed_mqtt_publish_has_its_topic_for_address() {
        let publish = MqttPublishTransport {
            client_slug: "home".to_string(),
            topic: "cam/snapshot".to_string(),
            qos: 1,
            retain: false,
            content_type: Some("image/png".to_string()),
            expires: MqttExpiry::Never,
            status_to: None,
            response_topic: None,
        };
        let envelope = MessageEnvelope {
            transport: Some(TransportMeta::MqttPublish(publish)),
            ..fixture_envelope(
                "brenn:egress/mqtt/home",
                "",
                MessageBody::from_parts(Some("image/png"), &[0xff, 0xd8]).unwrap(),
            )
        };
        let sent = SentMessage::changed(&envelope, SentChange::Cancelled);
        assert_eq!(sent.address, "mqtt:home:cam/snapshot");
        assert_eq!(
            sent.body,
            BodyShown::NotText {
                content_type: "image/png".to_string(),
                size: 2,
            }
        );
        assert_eq!(sent.change, Some(SentChange::Cancelled));
    }

    #[test]
    fn a_stored_row_without_a_change_is_a_send() {
        let row = json!({ "message_id": "m", "address": "brenn:x", "body": "hi" });
        let sent: SentMessage = serde_json::from_value(row.clone()).unwrap();
        assert_eq!(sent.change, None);
        assert_eq!(serde_json::to_value(&sent).unwrap(), row);
    }
}
