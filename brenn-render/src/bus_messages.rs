//! The bus messages of a conversation as its rows keep them: received ones in the
//! cards that [`crate::system_message::render_combined_drain`] writes, sent ones in
//! rows of their own.

use std::collections::BTreeMap;

use brenn_lib::messaging::{Attachments, MessageBody};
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

/// A message that the agent sent and Brenn accepted: the payload of a
/// [`brenn_db::conversation::BUS_SENT`] row.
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
}

/// A message that the conversation was given.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(crate) struct ReceivedMessage {
    pub(crate) message_id: String,
    pub(crate) channel: String,
    pub(crate) sender: String,
    pub(crate) publish_ts: DateTime<Utc>,
    pub(crate) body: BodyShown,
    #[serde(default)]
    pub(crate) attachments: AttachmentsShown,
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
