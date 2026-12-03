//! The foreign-transport ingress seam: what an adaptor received, classified
//! once into a body or a blob, and its publish onto the adaptor's ingress
//! channel with the transport's metadata beside it.

use std::fmt;
use std::sync::Arc;

use chrono::Utc;

use brenn_common::sanitize_untrusted_str;
use brenn_envelope::body::MAX_CONTENT_TYPE_LEN;
use brenn_envelope::{
    BodyError, MessageBody, MqttTransport, OCTET_STREAM, PublishParameters, check_parts,
};
use brenn_messaging_store::blob::{BlobError, BlobHold, HeldAttachments};

use super::payload_blob::{
    BlobRefusal, PAYLOAD_ATTACHMENT, PayloadBytes, payload_attachments, write_payload_blob,
};
use crate::db::{self, MessageRow};
use crate::{ChannelEntry, ChannelScheme, MessageEnvelope, Messenger, TransportMeta, Urgency};

/// The size of each piece a stored payload blob is read in when it is
/// compared with an incoming payload.
const COMPARE_PIECE_BYTES: usize = 64 * 1024;

/// What a transport adaptor received, classified once by
/// [`Messenger::ingress_payload`]: a body, or bytes over the body cap that ride
/// as the one attachment `payload` beside an empty text body.
///
/// One payload may be published on several channels; its blob is written by
/// the first publish that appends it and held by every later one.
pub struct IngressPayload {
    pub(super) kind: Kind,
}

pub(super) enum Kind {
    Body(MessageBody),
    Blob {
        bytes: PayloadBytes,
        content_type: String,
        hold: tokio::sync::OnceCell<BlobHold>,
    },
}

impl fmt::Debug for IngressPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.kind {
            Kind::Body(body) => write!(f, "IngressPayload::Body({})", body.summary()),
            Kind::Blob {
                bytes,
                content_type,
                ..
            } => write!(
                f,
                "IngressPayload::Blob({} bytes, {content_type})",
                (**bytes).as_ref().len()
            ),
        }
    }
}

impl IngressPayload {
    /// The payload's length in bytes.
    pub fn len(&self) -> usize {
        match &self.kind {
            Kind::Body(body) => body.len(),
            Kind::Blob { bytes, .. } => (**bytes).as_ref().len(),
        }
    }

    /// Whether the payload has no bytes.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether the payload rides as a blob rather than as the body.
    pub fn is_blob(&self) -> bool {
        matches!(self.kind, Kind::Blob { .. })
    }
}

/// Why an inbound payload cannot be published under the content type it was
/// typed with. Outside input: the adaptor logs and drops it. The content type
/// is sanitized and truncated for logging.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IngressRefusal {
    /// The content type is not a media type the bus accepts.
    InvalidContentType { content_type: String },
    /// The content type is a text type and the bytes are not UTF-8.
    NotUtf8 { content_type: String },
}

impl fmt::Display for IngressRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IngressRefusal::InvalidContentType { content_type } => write!(
                f,
                "content type \"{content_type}\" is not a media type the bus accepts"
            ),
            IngressRefusal::NotUtf8 { content_type } => write!(
                f,
                "payload typed \"{content_type}\" is a text type and is not UTF-8"
            ),
        }
    }
}

impl IngressRefusal {
    /// The refusal for a [`BodyError`], its content type sanitized and
    /// truncated.
    ///
    /// # Panics
    ///
    /// On an untyped payload that is not UTF-8: classification types it
    /// `application/octet-stream` before any check can refuse it.
    fn from_body_error(error: BodyError) -> Self {
        let logged = |ct: &str| sanitize_untrusted_str(ct, MAX_CONTENT_TYPE_LEN);
        match error {
            BodyError::InvalidContentType { content_type, .. } => {
                IngressRefusal::InvalidContentType {
                    content_type: logged(&content_type),
                }
            }
            BodyError::NotUtf8 {
                content_type: Some(content_type),
            } => IngressRefusal::NotUtf8 {
                content_type: logged(&content_type),
            },
            BodyError::NotUtf8 { content_type: None } => {
                unreachable!("an untyped payload that is not UTF-8 is typed {OCTET_STREAM}")
            }
        }
    }
}

/// What a transport ingress publish did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IngressOutcome {
    /// The message was appended to the channel.
    Appended,
    /// A retained replay that repeats the channel's newest value for its
    /// topic; nothing was written.
    Repeat,
    /// The payload needed a blob and the store refused it; nothing was
    /// written.
    BlobRefused(BlobRefusal),
}

/// Whether a transport ingress publish always appends its row, or skips it when
/// it would repeat the channel's newest row for its MQTT topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngressAppend {
    /// Append the row.
    Always,
    /// Append the row unless, among the channel's newest
    /// `min(retain_depth, RETAINED_REPLAY_SCAN_ROWS)` retained rows, the newest
    /// whose MQTT topic is this message's holds the same value: a row with
    /// MQTT transport metadata whose body is equal (bytes and content type)
    /// and which has no attachments, or, for a payload carried as a blob, a
    /// row with an empty text body whose one attachment `payload` has equal
    /// size, content type and bytes. Only an `mqtt:` channel takes it.
    UnlessRepeatsNewestForTopic,
}

impl Messenger {
    /// Classify an inbound payload of `bytes`, typed `content_type`, the one
    /// rule for every transport adaptor. No I/O.
    ///
    /// - a content type that is not a media type the bus accepts is refused;
    /// - a text content type over bytes that are not UTF-8 is refused;
    /// - untyped bytes that are not UTF-8 are typed
    ///   `application/octet-stream`;
    /// - at most [`max_body_bytes`](Self::max_body_bytes) bytes are the body;
    /// - more ride as a blob of the content type, or
    ///   `application/octet-stream` when there is none.
    pub fn ingress_payload(
        &self,
        content_type: Option<&str>,
        bytes: impl AsRef<[u8]> + Send + Sync + 'static,
    ) -> Result<IngressPayload, IngressRefusal> {
        let raw = bytes.as_ref();
        let content_type = match check_parts(content_type, raw) {
            Ok(()) => content_type,
            Err(BodyError::NotUtf8 { content_type: None }) => Some(OCTET_STREAM),
            Err(error) => return Err(IngressRefusal::from_body_error(error)),
        };
        let kind = if raw.len() <= self.max_body_bytes() {
            Kind::Body(
                MessageBody::from_parts(content_type, raw)
                    .map_err(IngressRefusal::from_body_error)?,
            )
        } else {
            Kind::Blob {
                content_type: content_type.unwrap_or(OCTET_STREAM).to_owned(),
                bytes: Arc::new(bytes),
                hold: tokio::sync::OnceCell::new(),
            }
        };
        Ok(IngressPayload { kind })
    }

    /// Host-originated transport ingress publish.
    ///
    /// Unlike `publish`, this entry point is for host-side transport adaptors
    /// (webhook, mqtt) that have already performed admission (signature
    /// verification, replay protection) and classified the payload with
    /// [`Self::ingress_payload`]. It bypasses all CC-facing gates (sender
    /// lookup, send-budget decrement) and stamps the channel's own
    /// `transport_type` on the stored message row, with `transport` as its
    /// transport metadata.
    ///
    /// A blob payload is written to the blob store on the first publish that
    /// appends it, and held by every later one; a refusal is
    /// [`IngressOutcome::BlobRefused`] and writes no row.
    ///
    /// With [`IngressAppend::UnlessRepeatsNewestForTopic`] a message that
    /// repeats the channel's newest row for its topic is not written:
    /// [`IngressOutcome::Repeat`]. A body payload is compared inside the
    /// insert's transaction; a blob payload's stored bytes are read with the
    /// database lock released, and the newest row re-read under it.
    ///
    /// An appended row is handed to every attached session subscribed to the
    /// channel before this returns, as a publish's committed row is.
    ///
    /// Returns once the durable DB insert of the message commits. Panics on
    /// any DB error (fail-fast; axum's per-task panic handler converts this to
    /// a 500 for the HTTP caller).
    ///
    /// `source` and `sender` are stamped verbatim on the message row (e.g.
    /// `source = "webhook:<slug>"`, `sender = key_id`).
    ///
    /// # Panics
    ///
    /// - the channel's scheme is neither `Webhook` nor `Mqtt`;
    /// - `transport` is of another scheme than the channel's, or is outbound
    ///   MQTT metadata;
    /// - [`IngressAppend::UnlessRepeatsNewestForTopic`] on a channel that is
    ///   not `mqtt:`;
    /// - a blob payload on a messenger with no blob store.
    #[allow(clippy::too_many_arguments)]
    pub async fn publish_transport_ingress(
        &self,
        channel: Arc<ChannelEntry>,
        source: &str,
        sender: &str,
        payload: &IngressPayload,
        transport: TransportMeta,
        urgency: Urgency,
        append: IngressAppend,
    ) -> IngressOutcome {
        let scheme = channel.transport_type;
        if !matches!(scheme, ChannelScheme::Webhook | ChannelScheme::Mqtt) {
            panic!(
                "publish_transport_ingress: called with unexpected transport type {:?} for \
                 channel '{}' — only Webhook and Mqtt are valid for this entry point",
                scheme, channel.address
            );
        }
        assert_eq!(
            transport.scheme(),
            scheme,
            "publish_transport_ingress: host published {:?} transport metadata on channel '{}'",
            transport.scheme(),
            channel.address
        );
        assert!(
            !matches!(
                transport,
                TransportMeta::MqttPublish(_) | TransportMeta::MqttPortPublish(_)
            ),
            "publish_transport_ingress: host published outbound MQTT metadata on ingress \
             channel '{}' — outbound metadata belongs only on an MQTT egress channel or a \
             typed port's port channel",
            channel.address
        );
        let replay = match append {
            IngressAppend::Always => None,
            IngressAppend::UnlessRepeatsNewestForTopic => {
                assert_eq!(
                    scheme,
                    ChannelScheme::Mqtt,
                    "publish_transport_ingress: a conditional append on channel '{}', which is \
                     not an mqtt: channel",
                    channel.address
                );
                match &transport {
                    TransportMeta::Mqtt(meta) => Some(meta),
                    _ => unreachable!("an mqtt: ingress message carries mqtt metadata"),
                }
            }
        };

        let (body, attachments) = match &payload.kind {
            Kind::Body(body) => (body.clone(), HeldAttachments::none()),
            Kind::Blob {
                bytes,
                content_type,
                hold,
            } => {
                if let Some(replay) = replay
                    && self
                        .repeats_newest_blob(&channel, replay, bytes, content_type)
                        .await
                {
                    return IngressOutcome::Repeat;
                }
                let store = self.blob_store.as_ref().unwrap_or_else(|| {
                    panic!(
                        "publish_transport_ingress: a blob payload for channel '{}' on a \
                         messenger with no blob store",
                        channel.address
                    )
                });
                let written = hold
                    .get_or_try_init(|| {
                        write_payload_blob(
                            Arc::clone(store),
                            Arc::clone(bytes),
                            content_type.clone(),
                        )
                    })
                    .await;
                let held = match written {
                    Ok(hold) => payload_attachments(hold.clone()),
                    Err(refusal) => return IngressOutcome::BlobRefused(refusal),
                };
                held.make_durable();
                (MessageBody::text(""), held)
            }
        };

        let publish_ts_ns = db::utc_to_ns(Utc::now());
        let inserted = {
            let conn = self.db.lock().await;
            let tx = conn
                .unchecked_transaction()
                .expect("messaging: begin transport ingress tx");
            if let Some(replay) = replay
                && !payload.is_blob()
                && let Some(newest) = db::newest_retained_for_mqtt_topic(
                    &tx,
                    channel.uuid,
                    channel.resolved_channel.retain_depth,
                    &replay.topic,
                )
                && repeats_newest_body(&body, replay, &newest)
            {
                tx.commit().expect("messaging: commit transport ingress tx");
                return IngressOutcome::Repeat;
            }
            let inserted = self.insert_message(
                &tx,
                &channel,
                &MessageRow {
                    message_id: None,
                    source,
                    sender,
                    body: &body,
                    urgency,
                    envelope_type: scheme,
                    reply_to_uuid: None,
                    delivery_deadline: None,
                    deliver_after: None, // transport ingress is always immediate
                    impetus: None,
                    transport: Some(&transport),
                    attachments: &attachments,
                    parameters: &PublishParameters::new(),
                    publish_ts_ns,
                },
            );
            tx.commit().expect("messaging: commit transport ingress tx");
            inserted
        };
        attachments.confirm_adopted();

        // An attached session holding the channel gets the committed row now,
        // as from every other commit into retention; one attached later reads
        // it from the window at its next subscribe.
        let retained_seq = inserted.retained_seq.unwrap_or_else(|| {
            panic!(
                "publish_transport_ingress: an immediate row on channel '{}' was assigned no \
                 retention position",
                channel.address
            )
        });
        let feed_targets = self.attached_feed_targets(&channel);
        if !feed_targets.is_empty() {
            let envelope = Arc::new(super::surface_feed_envelope(
                inserted.uuid,
                source.to_owned(),
                channel.address.clone(),
                sender.to_owned(),
                inserted.publish_ts_ns,
                body,
                None,
                None,
                None,
                None,
                urgency,
                scheme,
                Some(transport),
                attachments.refs().clone(),
                PublishParameters::new(),
            ));
            self.fan_out_attach_feed(&feed_targets, envelope, retained_seq)
                .await;
        }

        // All dispatch is off-stack.
        self.dispatch_kick();
        IngressOutcome::Appended
    }

    /// Whether a blob payload of `bytes` typed `content_type`, replayed with
    /// the metadata `replay`, repeats the newest row of `channel` for its
    /// topic: that row is a blob-carried MQTT row of equal size, type and
    /// publisher properties, its blob's bytes are equal, and it is still the
    /// newest row for the topic once they have been compared. The blob is read
    /// with the database lock released; a read the store fails answers "not a
    /// repeat", and the payload is appended.
    async fn repeats_newest_blob(
        &self,
        channel: &ChannelEntry,
        replay: &MqttTransport,
        bytes: &PayloadBytes,
        content_type: &str,
    ) -> bool {
        let newest = |conn: &rusqlite::Connection| {
            db::newest_retained_for_mqtt_topic(
                conn,
                channel.uuid,
                channel.resolved_channel.retain_depth,
                &replay.topic,
            )
        };
        let candidate = {
            let conn = self.db.lock().await;
            newest(&conn).and_then(|row| {
                blob_candidate(&row, replay, (**bytes).as_ref().len(), content_type)
                    .map(|id| (row.message_id, id))
            })
        };
        let Some((message_id, blob_id)) = candidate else {
            return false;
        };
        let stored = match self.retain_blob(&blob_id).await {
            Ok(hold) => hold,
            Err(BlobError::NotFound) => return false,
            Err(e) => panic!(
                "holding blob {blob_id} of message {message_id} on channel '{}': {e}",
                channel.address
            ),
        };
        let incoming = Arc::clone(bytes);
        let compared =
            tokio::task::spawn_blocking(move || blob_equals(&stored, (*incoming).as_ref()))
                .await
                .expect("the payload blob comparison panicked");
        match compared {
            Ok(true) => {}
            Ok(false) => return false,
            Err(BlobError::Io(e)) => {
                tracing::error!(
                    channel = %channel.address,
                    topic = %replay.topic,
                    message = %message_id,
                    blob = %blob_id,
                    error = %e,
                    "messaging: reading the newest row's payload blob to compare a retained \
                     replay failed — appending the replay"
                );
                return false;
            }
            Err(e) => panic!(
                "reading held blob {blob_id} of message {message_id} on channel '{}': {e}",
                channel.address
            ),
        }
        let conn = self.db.lock().await;
        newest(&conn).is_some_and(|row| row.message_id == message_id)
    }
}

/// Whether a body payload, replayed with the metadata `replay`, holds the
/// value of `newest`, the channel's newest stored row for its topic: an MQTT
/// row of equal publisher properties, no attachments and an equal body (bytes
/// and content type).
fn repeats_newest_body(
    body: &MessageBody,
    replay: &MqttTransport,
    newest: &MessageEnvelope,
) -> bool {
    same_publisher_properties(newest, replay)
        && newest.attachments.is_empty()
        && newest.body == *body
}

/// Whether `newest` is an MQTT row carrying the publisher properties of
/// `replay`. The members a replay legitimately changes (`retained`, `qos`,
/// `received_at`) are not compared.
fn same_publisher_properties(newest: &MessageEnvelope, replay: &MqttTransport) -> bool {
    matches!(
        &newest.transport,
        Some(TransportMeta::Mqtt(stored))
            if stored.publisher_properties() == replay.publisher_properties()
    )
}

/// The blob of `newest` when it could hold a payload of `len` bytes typed
/// `content_type`, replayed with the metadata `replay`: an MQTT row of equal
/// publisher properties with an empty text body and exactly one attachment,
/// `payload`, of that size and type.
fn blob_candidate(
    newest: &MessageEnvelope,
    replay: &MqttTransport,
    len: usize,
    content_type: &str,
) -> Option<brenn_envelope::BlobId> {
    if !same_publisher_properties(newest, replay)
        || newest.body.as_text() != Some("")
        || newest.attachments.len() != 1
    {
        return None;
    }
    let (name, reference) = newest.attachments.iter().next()?;
    (name.as_str() == PAYLOAD_ATTACHMENT
        && reference.size == len as u64
        && reference.content_type == content_type)
        .then(|| reference.id.clone())
}

/// Whether the blob `stored` holds exactly `bytes`, read in pieces. The
/// caller has checked the sizes are equal, so the store's only refusal is a
/// failed read, `BlobError::Io`.
fn blob_equals(stored: &BlobHold, bytes: &[u8]) -> Result<bool, BlobError> {
    let mut buf = vec![0u8; COMPARE_PIECE_BYTES.min(bytes.len())];
    for (index, piece) in bytes.chunks(COMPARE_PIECE_BYTES).enumerate() {
        let offset = (index * COMPARE_PIECE_BYTES) as u64;
        let buf = &mut buf[..piece.len()];
        stored.read_into(offset, buf)?;
        if buf != piece {
            return Ok(false);
        }
    }
    Ok(true)
}
