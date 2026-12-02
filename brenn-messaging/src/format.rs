//! Pure LLM-facing text formatters for messaging.
//!
//! These are used in two places:
//! - immediate single-message delivery (active bridge)
//! - multi-message wake drain
//!
//! The browser-facing HTML formatter lives in `brenn-render`
//! (`brenn-render/src/tools/messaging.rs`) because it depends on its markdown
//! rendering.

use serde::Serialize;
use serde::ser::SerializeStruct;

use super::{ChannelScheme, MessageEnvelope};
use brenn_lib::messaging::{Attachments, EnvelopeShape, MessageBody, write_attachment_metadata};

/// Heading line that introduces the messaging sub-block in a wake drain.
pub const MESSAGING_BATCH_HEADING: &str = "[Brenn messages]";

/// Heading line that introduces a single immediate-delivery message.
pub const MESSAGING_SINGLE_HEADING: &str = "[Brenn message]";

/// Heading line for a batch of `webhook:` transport messages.
pub const WEBHOOK_BATCH_HEADING: &str = "[Webhook messages]";

/// Heading line for a single immediate `webhook:` transport message.
pub const WEBHOOK_SINGLE_HEADING: &str = "[Webhook message]";

/// Heading line for a batch of `mqtt:` transport messages.
pub const MQTT_BATCH_HEADING: &str = "[MQTT messages]";

/// Heading line for a single immediate `mqtt:` transport message.
pub const MQTT_SINGLE_HEADING: &str = "[MQTT message]";

/// Separator between the heading line and the JSON body in messaging event text.
pub const MESSAGING_HEADING_SEPARATOR: &str = "\n\n";

pub fn single_heading(env: &MessageEnvelope) -> &'static str {
    match env.envelope_type {
        ChannelScheme::Webhook => WEBHOOK_SINGLE_HEADING,
        ChannelScheme::Mqtt => MQTT_SINGLE_HEADING,
        _ => MESSAGING_SINGLE_HEADING,
    }
}

pub fn batch_heading(envelopes: &[MessageEnvelope]) -> &'static str {
    let heading = match envelopes.first() {
        Some(env) if env.envelope_type == ChannelScheme::Webhook => WEBHOOK_BATCH_HEADING,
        Some(env) if env.envelope_type == ChannelScheme::Mqtt => MQTT_BATCH_HEADING,
        _ => MESSAGING_BATCH_HEADING,
    };
    // Assert that all envelopes in the batch share the same transport type.
    // Mixed-transport batches are not currently possible (a subscriber is
    // subscribed to channels of one transport type at a time), so a mismatch
    // indicates an invariant violation — fail fast rather than silently
    // mislabel the LLM-facing output.
    debug_assert!(
        envelopes
            .iter()
            .all(|e| e.envelope_type == envelopes.first().unwrap().envelope_type),
        "batch_heading: mixed-transport batch detected — all envelopes must share the same \
         envelope_type; got: {:?}",
        envelopes
            .iter()
            .map(|e| e.envelope_type)
            .collect::<Vec<_>>()
    );
    heading
}

/// The conversation shape: how a conversation is shown a message.
///
/// A text body is its text, followed by `content_type` when it has one. A
/// non-text body is never shown as bytes: `body` is the placeholder
/// `{"binary":true,"content_type":…,"size":…}`, which no text body can forge
/// because a text body is always a JSON string.
///
/// Each attachment is shown by name with its size and content type; the blob's
/// id is not written.
pub struct ConversationShape;

impl EnvelopeShape for ConversationShape {
    fn serialize_body<S: SerializeStruct>(body: &MessageBody, out: &mut S) -> Result<(), S::Error> {
        match body.as_text() {
            Some(text) => {
                out.serialize_field("body", text)?;
                if let Some(content_type) = body.content_type() {
                    out.serialize_field("content_type", content_type)?;
                }
                Ok(())
            }
            // A non-text body reaches a conversation only as this metadata
            // placeholder; its bytes reach a file through `brenn-tool save`.
            None => out.serialize_field(
                "body",
                &BinaryPlaceholder {
                    binary: true,
                    content_type: body
                        .content_type()
                        .expect("a non-text body always has a content type"),
                    size: body.len(),
                },
            ),
        }
    }

    fn serialize_attachments<S: SerializeStruct>(
        attachments: &Attachments,
        out: &mut S,
    ) -> Result<(), S::Error> {
        write_attachment_metadata(attachments, out)
    }
}

/// What a conversation is shown for a tool result that carries attachments:
/// `{"result": <value>, "message_id": <uuid>, "attachments": {…}}`, the
/// attachments in the conversation shape's metadata form, with no blob id.
pub struct HandedToolResultShape<'a> {
    /// The tool's JSON value.
    pub value: &'a serde_json::Value,
    /// The inbox message the attachments are named by.
    pub handed: &'a crate::HandedToolResult,
}

impl Serialize for HandedToolResultShape<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut out = serializer.serialize_struct("HandedToolResult", 3)?;
        out.serialize_field("result", self.value)?;
        out.serialize_field("message_id", &self.handed.message_id)?;
        write_attachment_metadata(&self.handed.attachments, &mut out)?;
        out.end()
    }
}

#[derive(Serialize)]
struct BinaryPlaceholder<'a> {
    binary: bool,
    content_type: &'a str,
    size: usize,
}

/// A run of envelopes serialized as a JSON array in the conversation shape.
pub struct ConversationEnvelopes<'a>(pub &'a [MessageEnvelope]);

impl Serialize for ConversationEnvelopes<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(|e| e.shaped::<ConversationShape>()))
    }
}

/// Format a single envelope as the LLM-facing single-message text.
/// Used by the immediate dispatch path when the target bridge is active.
///
/// Output shape:
///
/// ```text
/// [Brenn message]
///
/// {"message_id":"...","channel":"brenn:...", ...}
/// ```
pub fn format_messaging_event_single(env: &MessageEnvelope) -> String {
    let heading = single_heading(env);
    let json = serde_json::to_string(&env.shaped::<ConversationShape>())
        .expect("the conversation shape serializes every body");
    format!("{heading}{MESSAGING_HEADING_SEPARATOR}{json}")
}

/// Format a list of envelopes as the LLM-facing batch sub-block. Returns
/// `None` if the list is empty (so the drain path can skip emission).
///
/// Output shape:
///
/// ```text
/// [Brenn messages]
///
/// [{...}, {...}]
/// ```
///
/// Single-message drains use the batch heading with a one-element JSON array —
/// keeping the LLM-facing structure uniform regardless of message count, per the
/// MVP requirement for single-batch multi-message delivery.
pub fn format_messaging_event_batch(envelopes: &[MessageEnvelope]) -> Option<String> {
    if envelopes.is_empty() {
        return None;
    }
    let heading = batch_heading(envelopes);
    let json = serde_json::to_string(&ConversationEnvelopes(envelopes))
        .expect("the conversation shape serializes every body");
    Some(format!("{heading}{MESSAGING_HEADING_SEPARATOR}{json}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Urgency;
    use chrono::Utc;
    use uuid::Uuid;

    fn env(body: &str) -> MessageEnvelope {
        MessageEnvelope {
            message_id: Uuid::new_v4(),
            source: "src".into(),
            channel: "brenn:test".into(),
            sender: "alice".into(),
            publish_ts: Utc::now(),
            body: body.into(),
            reply_to: None,
            delivery_deadline: None,
            deliver_after: None,
            deferred_until: None,
            impetus: None,
            urgency: Urgency::Normal,
            envelope_type: ChannelScheme::Brenn,
            transport: None,
            attachments: Default::default(),
            parameters: Default::default(),
        }
    }

    #[test]
    fn single_event_has_heading() {
        let text = format_messaging_event_single(&env("hi"));
        assert!(text.starts_with(MESSAGING_SINGLE_HEADING));
        // JSON contains body.
        assert!(text.contains("\"body\":\"hi\""));
    }

    #[test]
    fn batch_empty_returns_none() {
        assert!(format_messaging_event_batch(&[]).is_none());
    }

    #[test]
    fn batch_with_two_messages() {
        let text = format_messaging_event_batch(&[env("first"), env("second")]).unwrap();
        assert!(text.starts_with(MESSAGING_BATCH_HEADING));
        // Compact JSON array, both bodies present.
        assert!(text.contains("\"first\""));
        assert!(text.contains("\"second\""));
        // Array form, not pretty-printed.
        assert!(text.contains("[{"));
    }

    #[test]
    fn batch_single_message_uses_array_form() {
        let text = format_messaging_event_batch(&[env("only")]).unwrap();
        assert!(text.contains("[{"));
    }

    fn webhook_env(body: &str) -> MessageEnvelope {
        MessageEnvelope {
            channel: "webhook:my-ep".into(),
            envelope_type: ChannelScheme::Webhook,
            ..env(body)
        }
    }

    /// A webhook-channel envelope renders with the `[Webhook message]` heading
    /// (not the brenn heading). Regression guard: a prefix-check removal or
    /// string typo would produce `[Brenn message]` silently.
    #[test]
    fn webhook_single_uses_webhook_heading() {
        let text = format_messaging_event_single(&webhook_env("payload"));
        assert!(
            text.starts_with(WEBHOOK_SINGLE_HEADING),
            "expected `{WEBHOOK_SINGLE_HEADING}` prefix, got: {:?}",
            &text[..text.len().min(60)]
        );
        assert!(!text.starts_with(MESSAGING_SINGLE_HEADING));
        assert!(text.contains("\"body\":\"payload\""));
    }

    /// A webhook-channel batch renders with the `[Webhook messages]` heading.
    #[test]
    fn webhook_batch_uses_webhook_heading() {
        let text = format_messaging_event_batch(&[webhook_env("a"), webhook_env("b")]).unwrap();
        assert!(
            text.starts_with(WEBHOOK_BATCH_HEADING),
            "expected `{WEBHOOK_BATCH_HEADING}` prefix, got: {:?}",
            &text[..text.len().min(60)]
        );
        assert!(!text.starts_with(MESSAGING_BATCH_HEADING));
    }

    fn mqtt_env(body: &str) -> MessageEnvelope {
        MessageEnvelope {
            channel: "mqtt:ha-sensors".into(),
            envelope_type: ChannelScheme::Mqtt,
            ..env(body)
        }
    }

    /// An mqtt-channel envelope renders with the `[MQTT message]` heading (not
    /// the brenn heading). Regression guard: a missing match arm would silently
    /// produce `[Brenn message]`.
    #[test]
    fn mqtt_single_uses_mqtt_heading() {
        let text = format_messaging_event_single(&mqtt_env("payload"));
        assert!(
            text.starts_with(MQTT_SINGLE_HEADING),
            "expected `{MQTT_SINGLE_HEADING}` prefix, got: {:?}",
            &text[..text.len().min(60)]
        );
        assert!(!text.starts_with(MESSAGING_SINGLE_HEADING));
        assert!(text.contains("\"body\":\"payload\""));
    }

    /// An mqtt-channel batch renders with the `[MQTT messages]` heading.
    #[test]
    fn mqtt_batch_uses_mqtt_heading() {
        let text = format_messaging_event_batch(&[mqtt_env("a"), mqtt_env("b")]).unwrap();
        assert!(
            text.starts_with(MQTT_BATCH_HEADING),
            "expected `{MQTT_BATCH_HEADING}` prefix, got: {:?}",
            &text[..text.len().min(60)]
        );
        assert!(!text.starts_with(MESSAGING_BATCH_HEADING));
    }

    fn fixed(body: MessageBody) -> MessageEnvelope {
        MessageEnvelope {
            message_id: Uuid::nil(),
            publish_ts: chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap(),
            body,
            ..env("")
        }
    }

    const FIXED_HEAD: &str = r#"{"message_id":"00000000-0000-0000-0000-000000000000","source":"src","channel":"brenn:test","sender":"alice","publish_ts":"2023-11-14T22:13:20Z","#;
    const FIXED_TAIL: &str = r#""urgency":"normal","envelope_type":"brenn"}"#;

    /// An untyped text body is shown exactly as the text shape writes it, by
    /// both formatters.
    #[test]
    fn an_untyped_text_body_is_the_text_shape() {
        let e = fixed(MessageBody::text("hi"));
        let json = format!(r#"{FIXED_HEAD}"body":"hi",{FIXED_TAIL}"#);
        assert_eq!(e.to_envelope_json(), json);
        assert_eq!(
            format_messaging_event_single(&e),
            format!("{MESSAGING_SINGLE_HEADING}\n\n{json}")
        );
        assert_eq!(
            format_messaging_event_batch(std::slice::from_ref(&e)).unwrap(),
            format!("{MESSAGING_BATCH_HEADING}\n\n[{json}]")
        );
    }

    #[test]
    fn a_typed_text_body_carries_its_content_type() {
        let body = MessageBody::from_parts(Some("text/markdown"), b"# hi").unwrap();
        let text = format_messaging_event_single(&fixed(body));
        assert!(
            text.ends_with(&format!(
                r##"{FIXED_HEAD}"body":"# hi","content_type":"text/markdown",{FIXED_TAIL}"##
            )),
            "{text}"
        );
    }

    #[test]
    fn a_non_text_body_is_a_placeholder_without_its_bytes() {
        let body = MessageBody::from_parts(Some("image/jpeg"), &[0xff, 0xd8, b'Z', b'Q']).unwrap();
        let batch = format_messaging_event_batch(&[fixed(body)]).unwrap();
        assert!(
            batch.ends_with(&format!(
                r#"[{FIXED_HEAD}"body":{{"binary":true,"content_type":"image/jpeg","size":4}},{FIXED_TAIL}]"#
            )),
            "{batch}"
        );
        assert!(!batch.contains("ZQ"), "{batch}");
    }

    /// A text body whose text is the placeholder's JSON stays a JSON string.
    #[test]
    fn a_text_body_cannot_forge_the_placeholder() {
        let forged = r#"{"binary":true,"content_type":"image/jpeg","size":4}"#;
        let text = format_messaging_event_single(&fixed(MessageBody::text(forged)));
        let json: serde_json::Value =
            serde_json::from_str(text.strip_prefix(MESSAGING_SINGLE_HEADING).unwrap().trim())
                .unwrap();
        assert_eq!(json["body"], serde_json::Value::String(forged.to_string()));
    }

    /// The transport metadata follows `envelope_type` in the conversation
    /// shape, beside the placeholder of a non-text body.
    #[test]
    fn transport_metadata_follows_envelope_type() {
        let body = MessageBody::from_parts(Some("image/jpeg"), &[0xff, 0xd8, b'Z']).unwrap();
        let e = MessageEnvelope {
            channel: "mqtt:broker:cam/front".into(),
            envelope_type: ChannelScheme::Mqtt,
            transport: Some(crate::TransportMeta::Mqtt(crate::MqttTransport {
                client_slug: "broker".into(),
                topic: "cam/front".into(),
                qos: 0,
                received_at: chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap(),
                retained: false,
                response_topic: None,
                correlation_data_base64: None,
                user_properties: Vec::new(),
            })),
            ..fixed(body)
        };
        let text = format_messaging_event_single(&e);
        assert!(text.starts_with(MQTT_SINGLE_HEADING), "{text}");
        assert!(
            text.ends_with(concat!(
                r#""body":{"binary":true,"content_type":"image/jpeg","size":3},"#,
                r#""urgency":"normal","envelope_type":"mqtt","#,
                r#""transport":{"mqtt":{"client_slug":"broker","topic":"cam/front","qos":0,"#,
                r#""received_at":"2023-11-14T22:13:20Z","retained":false}}}"#
            )),
            "{text}"
        );
    }

    fn with_attachments(body: MessageBody) -> MessageEnvelope {
        use brenn_lib::messaging::{AttachmentName, Attachments, BlobId, BlobRef};
        let mut map = std::collections::BTreeMap::new();
        map.insert(
            AttachmentName::new("photo").unwrap(),
            BlobRef {
                id: BlobId::new("5f0c".repeat(8)),
                size: 102_400,
                content_type: "image/jpeg".into(),
            },
        );
        map.insert(
            AttachmentName::new("notes.txt").unwrap(),
            BlobRef {
                id: BlobId::new("9e1d".repeat(8)),
                size: 7,
                content_type: "text/plain".into(),
            },
        );
        MessageEnvelope {
            attachments: Attachments::from_map(map),
            ..fixed(body)
        }
    }

    const ATTACHMENT_METADATA: &str = concat!(
        r#""attachments":{"notes.txt":{"size":7,"content_type":"text/plain"},"#,
        r#""photo":{"size":102400,"content_type":"image/jpeg"}}"#
    );

    /// A conversation is shown each attachment's name, size and content type,
    /// last, and never the blob's id — in the single and the batch text.
    #[test]
    fn attachments_are_shown_by_name_size_and_content_type_without_the_id() {
        let e = with_attachments(MessageBody::text("see attached"));
        let tail = &FIXED_TAIL[..FIXED_TAIL.len() - 1];
        let json = format!(r#"{FIXED_HEAD}"body":"see attached",{tail},{ATTACHMENT_METADATA}}}"#);
        let single = format_messaging_event_single(&e);
        assert_eq!(single, format!("{MESSAGING_SINGLE_HEADING}\n\n{json}"));
        let batch = format_messaging_event_batch(&[e.clone(), e]).unwrap();
        assert_eq!(
            batch,
            format!("{MESSAGING_BATCH_HEADING}\n\n[{json},{json}]")
        );
        for text in [&single, &batch] {
            assert!(!text.contains("5f0c5f0c"), "{text}");
            assert!(!text.contains("9e1d9e1d"), "{text}");
        }
    }

    /// A tool result handed with attachments is the value, the inbox message's
    /// id, and the attachments as the conversation shape writes them: no blob id.
    #[test]
    fn a_handed_tool_result_shows_the_value_message_id_and_attachment_metadata() {
        let e = with_attachments(MessageBody::text(""));
        let handed = crate::HandedToolResult {
            message_id: e.message_id,
            attachments: e.attachments.clone(),
        };
        let value = serde_json::json!({ "pages": 3 });
        let text = serde_json::to_string(&HandedToolResultShape {
            value: &value,
            handed: &handed,
        })
        .unwrap();
        assert_eq!(
            text,
            format!(
                r#"{{"result":{{"pages":3}},"message_id":"{}",{ATTACHMENT_METADATA}}}"#,
                e.message_id
            )
        );
        assert!(!text.contains("5f0c5f0c"), "{text}");
    }

    /// Without attachments the conversation text has no `attachments` key.
    #[test]
    fn no_attachments_writes_no_key() {
        let text = format_messaging_event_single(&fixed(MessageBody::text("hi")));
        assert!(!text.contains("attachments"), "{text}");
    }
}
