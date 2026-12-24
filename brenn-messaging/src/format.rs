//! The conversation shape — how a message is shown to an LLM conversation —
//! and its serializers.
//!
//! The browser-facing HTML formatter lives in `brenn-render`
//! (`brenn-render/src/tools/messaging.rs`) because it depends on its markdown
//! rendering.

use serde::Serialize;
use serde::ser::SerializeStruct;

use super::MessageEnvelope;
use brenn_lib::messaging::{Attachments, EnvelopeShape, MessageBody, write_attachment_metadata};

/// The conversation shape: how a conversation is shown a message.
///
/// A text body is its text, followed by `content_type` when it has one. A
/// non-text body is never shown as bytes: `body` is the placeholder
/// `{"binary":true,"content_type":…,"size":…}`, which no text body can forge
/// because a text body is always a JSON string.
///
/// Each attachment is shown by name with its size and content type; the blob's
/// id is not written.
///
/// Conversations store what they were shown, and it is read back: see
/// [`conversation_batch_json`].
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

/// A conversation's delivery as text: one JSON array in the conversation
/// shape, in the order given. `None` for an empty slice.
///
/// The slice is one delivery and may span every scheme the conversation
/// subscribes to. Nothing in the text is batch-wide: each element carries its
/// own `channel`, `envelope_type` and, where the message came through a
/// transport, `transport`. A one-message delivery is a one-element array.
///
/// The text stays in the conversation's stored card, from which
/// `brenn_render::bus_messages` reads the messages back for the chat that a new
/// session is given. Cards stored in a shape it cannot read are missing there.
pub fn conversation_batch_json(envelopes: &[MessageEnvelope]) -> Option<String> {
    if envelopes.is_empty() {
        return None;
    }
    Some(
        serde_json::to_string(&ConversationEnvelopes(envelopes))
            .expect("the conversation shape serializes every body"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ChannelScheme, Urgency};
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

    /// One envelope in the conversation shape.
    fn shown(e: &MessageEnvelope) -> String {
        serde_json::to_string(&e.shaped::<ConversationShape>()).unwrap()
    }

    #[test]
    fn batch_empty_returns_none() {
        assert!(conversation_batch_json(&[]).is_none());
    }

    #[test]
    fn batch_with_two_messages() {
        let text = conversation_batch_json(&[env("first"), env("second")]).unwrap();
        assert!(text.starts_with("[{"), "{text}");
        assert!(text.ends_with("}]"), "{text}");
        let json: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(json[0]["body"], "first");
        assert_eq!(json[1]["body"], "second");
    }

    #[test]
    fn batch_single_message_uses_array_form() {
        let text = conversation_batch_json(&[env("only")]).unwrap();
        assert!(text.starts_with("[{"), "{text}");
        assert!(text.ends_with("}]"), "{text}");
    }

    /// One delivery spanning `brenn:`, `mqtt:`, `webhook:` and `ephemeral:`
    /// subscriptions is one array in the given order, each element stating
    /// its own channel, envelope type and, on an ingress message, transport.
    #[test]
    fn a_batch_spanning_schemes_is_one_array_of_self_describing_messages() {
        let brenn = env("from brenn");
        let mqtt = MessageEnvelope {
            channel: "mqtt:broker:cam/front".into(),
            envelope_type: ChannelScheme::Mqtt,
            transport: Some(crate::testutils::mqtt_transport("broker", "cam/front")),
            body: MessageBody::from_parts(Some("image/jpeg"), &[0xff, 0xd8, b'Z', b'Q']).unwrap(),
            ..env("")
        };
        let webhook = MessageEnvelope {
            channel: "webhook:my-ep".into(),
            envelope_type: ChannelScheme::Webhook,
            transport: Some(crate::TransportMeta::Webhook(crate::WebhookTransport {
                headers: Vec::new(),
                key_id: "k1".into(),
                client_ip: "192.0.2.1".into(),
                received_at: chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap(),
                endpoint_slug: "my-ep".into(),
            })),
            ..env("from webhook")
        };
        let ephemeral = MessageEnvelope {
            channel: "ephemeral:presence".into(),
            envelope_type: ChannelScheme::Ephemeral,
            ..env("from ephemeral")
        };
        let batch = [brenn, mqtt, webhook, ephemeral];

        let text = conversation_batch_json(&batch).unwrap();
        let elements: Vec<String> = batch.iter().map(shown).collect();
        assert_eq!(text, format!("[{}]", elements.join(",")));
        assert!(!text.contains("ZQ"), "{text}");

        let json: serde_json::Value = serde_json::from_str(&text).unwrap();
        let json = json.as_array().unwrap();
        assert_eq!(json.len(), 4);
        let expected = [
            ("brenn:test", "brenn", None),
            ("mqtt:broker:cam/front", "mqtt", Some("mqtt")),
            ("webhook:my-ep", "webhook", Some("webhook")),
            ("ephemeral:presence", "ephemeral", None),
        ];
        for (element, (channel, envelope_type, transport)) in json.iter().zip(expected) {
            assert_eq!(element["channel"], channel, "{element}");
            assert_eq!(element["envelope_type"], envelope_type, "{element}");
            let keys: Option<Vec<&String>> = element
                .get("transport")
                .map(|t| t.as_object().unwrap().keys().collect());
            match transport {
                Some(kind) => assert_eq!(keys.unwrap(), [kind], "{element}"),
                None => assert!(keys.is_none(), "{element}"),
            }
        }
        assert_eq!(json[0]["body"], "from brenn");
        assert_eq!(
            json[1]["body"],
            serde_json::json!({"binary": true, "content_type": "image/jpeg", "size": 4})
        );
        assert_eq!(json[2]["body"], "from webhook");
        assert_eq!(json[3]["body"], "from ephemeral");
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

    /// An untyped text body is shown exactly as the text shape writes it, alone
    /// and in a batch.
    #[test]
    fn an_untyped_text_body_is_the_text_shape() {
        let e = fixed(MessageBody::text("hi"));
        let json = format!(r#"{FIXED_HEAD}"body":"hi",{FIXED_TAIL}"#);
        assert_eq!(e.to_envelope_json(), json);
        assert_eq!(shown(&e), json);
        assert_eq!(
            conversation_batch_json(std::slice::from_ref(&e)).unwrap(),
            format!("[{json}]")
        );
    }

    #[test]
    fn a_typed_text_body_carries_its_content_type() {
        let body = MessageBody::from_parts(Some("text/markdown"), b"# hi").unwrap();
        let text = shown(&fixed(body));
        assert_eq!(
            text,
            format!(r##"{FIXED_HEAD}"body":"# hi","content_type":"text/markdown",{FIXED_TAIL}"##)
        );
    }

    #[test]
    fn a_non_text_body_is_a_placeholder_without_its_bytes() {
        let body = MessageBody::from_parts(Some("image/jpeg"), &[0xff, 0xd8, b'Z', b'Q']).unwrap();
        let batch = conversation_batch_json(&[fixed(body)]).unwrap();
        assert_eq!(
            batch,
            format!(
                r#"[{FIXED_HEAD}"body":{{"binary":true,"content_type":"image/jpeg","size":4}},{FIXED_TAIL}]"#
            )
        );
        assert!(!batch.contains("ZQ"), "{batch}");
    }

    /// A text body whose text is the placeholder's JSON stays a JSON string.
    #[test]
    fn a_text_body_cannot_forge_the_placeholder() {
        let forged = r#"{"binary":true,"content_type":"image/jpeg","size":4}"#;
        let text = shown(&fixed(MessageBody::text(forged)));
        let json: serde_json::Value = serde_json::from_str(&text).unwrap();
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
            transport: Some(crate::testutils::mqtt_transport("broker", "cam/front")),
            ..fixed(body)
        };
        let text = shown(&e);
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
    /// last, and never the blob's id — alone and in a batch.
    #[test]
    fn attachments_are_shown_by_name_size_and_content_type_without_the_id() {
        let e = with_attachments(MessageBody::text("see attached"));
        let tail = &FIXED_TAIL[..FIXED_TAIL.len() - 1];
        let json = format!(r#"{FIXED_HEAD}"body":"see attached",{tail},{ATTACHMENT_METADATA}}}"#);
        let single = shown(&e);
        assert_eq!(single, json);
        let batch = conversation_batch_json(&[e.clone(), e]).unwrap();
        assert_eq!(batch, format!("[{json},{json}]"));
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
        let text = shown(&fixed(MessageBody::text("hi")));
        assert!(!text.contains("attachments"), "{text}");
    }
}
