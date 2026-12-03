//! Protocol version 7: v6 plus three optional members on each `PublishBatch`
//! entry.
//!
//! v7 is v6 in every frame but one: a `PublishBatch` entry may carry
//!
//! - `parameters`: `{"<name>":"<value>",…}`, the publish's parameters, absent
//!   when it has none;
//! - `mqtt`: `{"qos"?:N,"retain"?:B,"lifetime"?:L}`, the MQTT options the
//!   publisher stated, with `L` either `{"seconds":N}` (`N` not zero) or
//!   `"forever"`, absent when it stated none;
//! - `id_seed`: `"<uuid>"`, the seed the message's id is derived from by
//!   [`publisher_message_id`](crate::publisher_message_id), absent for an id
//!   the server mints.
//!
//! Every other frame, and an entry carrying none of the three, is written and
//! read exactly as v6 writes and reads it. The id itself is never on the
//! wire.
//!
//! **Decoding.** Each new object is strict. A present `parameters` or `mqtt`
//! with no member is the rule `empty publish member`: a publisher that gave
//! nothing sends no key, so each has one spelling of "nothing". A parameter
//! named twice is unparseable, as is a lifetime of zero seconds. The values
//! are not judged here: what a parameter value and a QoS may be is the
//! server's judgement against the port, not the codec's.
//!
//! **The batch law** charges what v6 charges, plus, per parameter, its name's
//! and its value's JSON-escaped length and [`PARAMETER_OVERHEAD_BYTES`]. The
//! options and the seed are bounded and ride the per-operation allowance.
//! **The frame cap** is
//!
//! ```text
//! max(max_body_bytes + MAX_BATCH_OPS × (BATCH_OP_OVERHEAD_BYTES
//!                                       + PUBLISH_MEMBERS_OVERHEAD_BYTES),
//!     BLOB_CHUNK_BYTES)
//!     + PUBLISH_FRAME_OVERHEAD_BYTES
//!     + MAX_ATTACHMENTS_PER_MESSAGE × (MAX_ATTACHMENT_NAME_LEN + ATTACHMENT_OVERHEAD_BYTES)
//! ```
//!
//! 290,816 bytes at a 64 KiB body cap.

use std::borrow::Cow;
use std::fmt;

use brenn_envelope::{MessageBody, MqttLifetime, MqttPortOptions, PublishParameters};
use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use uuid::Uuid;

use super::v5::{
    BodiesIn, BodiesOut, Desc, UNPARSEABLE_CLIENT, binary, borrowed, escaped_len, owned,
    parse_header, split, tag_of,
};
use super::v6::{self, Attachment, CLIENT_TEXT_KINDS, Op};
use super::{DecodeError, WireMessage};
use crate::{
    ATTACHMENT_OVERHEAD_BYTES, BATCH_OP_OVERHEAD_BYTES, BLOB_CHUNK_BYTES, BatchDeferredOp,
    BatchEntry, BatchIllegal, ClientFrame, MAX_ATTACHMENT_NAME_LEN, MAX_ATTACHMENTS_PER_MESSAGE,
    MAX_BATCH_OPS, PARAMETER_OVERHEAD_BYTES, PUBLISH_FRAME_OVERHEAD_BYTES,
    PUBLISH_MEMBERS_OVERHEAD_BYTES, ServerFrame, Urgency,
};

#[cfg(test)]
mod tests;

const EMPTY_PUBLISH_MEMBER: &str = "empty publish member";

/// The one binary client frame whose schema v7 changes.
#[derive(Serialize, Deserialize)]
#[serde(tag = "type", deny_unknown_fields)]
enum ClientBinary<'a> {
    PublishBatch {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        attribution: Option<Cow<'a, str>>,
        correlation: u64,
        publishes: Vec<Entry<'a>>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        deferred_ops: Vec<Op<'a>>,
    },
}

/// A v6 entry with the three members appended, so an entry carrying none of
/// them is written as v6 writes it.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry<'a> {
    channel: Cow<'a, str>,
    body: Desc<'a>,
    urgency: Urgency,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deliver_after: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    attachments: Vec<Attachment<'a>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    parameters: Option<Parameters<'a>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mqtt: Option<Options>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    id_seed: Option<Uuid>,
}

/// An entry's parameters as a JSON object. Read strictly: a name given twice
/// does not decode, where a map would keep the last.
struct Parameters<'a>(Cow<'a, PublishParameters>);

impl Serialize for Parameters<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Parameters<'_> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Strict;

        impl<'de> Visitor<'de> for Strict {
            type Value = PublishParameters;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an object of parameter names to string values")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut parameters = PublishParameters::new();
                while let Some((name, value)) = map.next_entry::<String, String>()? {
                    if parameters.contains_key(&name) {
                        return Err(serde::de::Error::custom("a parameter named twice"));
                    }
                    parameters.insert(name, value);
                }
                Ok(parameters)
            }
        }

        deserializer
            .deserialize_map(Strict)
            .map(|parameters| Parameters(Cow::Owned(parameters)))
    }
}

/// The stated MQTT options, strict.
#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Options {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    qos: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retain: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lifetime: Option<MqttLifetime>,
}

/// v7 writes every body as its bytes.
pub(super) const CARRIES_NON_TEXT_BODIES: bool = true;

/// v7 writes every body.
pub(super) fn carries(_body: &MessageBody) -> bool {
    true
}

fn entry_out<'a>(entry: &'a BatchEntry, bodies: &mut BodiesOut<'a>) -> Entry<'a> {
    if let Some(mqtt) = &entry.mqtt {
        assert!(
            !mqtt.is_empty(),
            "attach v7: an entry's stated MQTT options are never empty"
        );
    }
    Entry {
        channel: borrowed(&entry.channel),
        body: bodies.describe(&entry.body),
        urgency: entry.urgency,
        deliver_after: entry.deliver_after,
        attachments: v6::attachments_out(&entry.attachments),
        parameters: (!entry.parameters.is_empty())
            .then_some(Parameters(Cow::Borrowed(&entry.parameters))),
        mqtt: entry.mqtt.map(|mqtt| Options {
            qos: mqtt.qos,
            retain: mqtt.retain,
            lifetime: mqtt.lifetime,
        }),
        id_seed: entry.id_seed,
    }
}

fn entry_in(entry: Entry<'_>, bodies: &mut BodiesIn<'_>) -> Result<BatchEntry, DecodeError> {
    let parameters = match entry.parameters {
        None => PublishParameters::new(),
        Some(Parameters(parameters)) if parameters.is_empty() => {
            return Err(DecodeError::new(EMPTY_PUBLISH_MEMBER));
        }
        Some(Parameters(parameters)) => parameters.into_owned(),
    };
    let mqtt = match entry.mqtt {
        None => None,
        Some(options) => {
            let mqtt = MqttPortOptions {
                qos: options.qos,
                retain: options.retain,
                lifetime: options.lifetime,
            };
            if mqtt.is_empty() {
                return Err(DecodeError::new(EMPTY_PUBLISH_MEMBER));
            }
            Some(mqtt)
        }
    };
    Ok(BatchEntry {
        channel: owned(entry.channel),
        body: bodies.take(entry.body)?,
        urgency: entry.urgency,
        deliver_after: entry.deliver_after,
        attachments: v6::attachments_in(entry.attachments)?,
        parameters,
        mqtt,
        id_seed: entry.id_seed,
    })
}

fn batch_out<'a>(
    attribution: Option<&'a str>,
    correlation: u64,
    publishes: &'a [BatchEntry],
    deferred_ops: &'a [BatchDeferredOp],
    bodies: &mut BodiesOut<'a>,
) -> ClientBinary<'a> {
    let publishes = publishes
        .iter()
        .map(|entry| entry_out(entry, bodies))
        .collect();
    ClientBinary::PublishBatch {
        attribution: attribution.map(borrowed),
        correlation,
        publishes,
        deferred_ops: v6::ops_out(deferred_ops, bodies),
    }
}

pub(super) fn encode_client(frame: &ClientFrame) -> WireMessage {
    let ClientFrame::PublishBatch {
        attribution,
        correlation,
        publishes,
        deferred_ops,
    } = frame
    else {
        return v6::encode_client(frame);
    };
    let mut bodies = BodiesOut::default();
    let header = batch_out(
        attribution.as_deref(),
        *correlation,
        publishes,
        deferred_ops,
        &mut bodies,
    );
    binary(&header, &bodies)
}

pub(super) fn encode_server(frame: &ServerFrame) -> WireMessage {
    v6::encode_server(frame)
}

/// A binary message tagged `PublishBatch` is read by v7's schema; every other
/// message, text or binary, by v6's.
pub(super) fn decode_client(msg: WireMessage) -> Result<ClientFrame, DecodeError> {
    let bytes = match msg {
        WireMessage::Binary(bytes) => bytes,
        text @ WireMessage::Text(_) => return v6::decode_client(text),
    };
    let (header, section) = split(&bytes)?;
    if tag_of(header).as_deref() != Some("PublishBatch") {
        return v6::decode_client(WireMessage::Binary(bytes));
    }
    let ClientBinary::PublishBatch {
        attribution,
        correlation,
        publishes,
        deferred_ops,
    } = parse_header::<ClientBinary<'_>>(header, &CLIENT_TEXT_KINDS, UNPARSEABLE_CLIENT)?;
    let mut bodies = BodiesIn { rest: section };
    let publishes = publishes
        .into_iter()
        .map(|entry| entry_in(entry, &mut bodies))
        .collect::<Result<_, DecodeError>>()?;
    let deferred_ops = v6::ops_in(deferred_ops, &mut bodies)?;
    bodies.finish()?;
    Ok(ClientFrame::PublishBatch {
        attribution: attribution.map(owned),
        correlation,
        publishes,
        deferred_ops,
    })
}

pub(super) fn decode_server(msg: WireMessage) -> Result<ServerFrame, DecodeError> {
    v6::decode_server(msg)
}

/// v6's charge: the channel and the content type escaped, the body raw.
pub(super) fn op_charge(channel: &str, body: Option<&MessageBody>) -> usize {
    v6::op_charge(channel, body)
}

/// Each parameter's name and value as JSON writes them, plus the fixed
/// allowance for its punctuation.
pub(super) fn parameters_charge(parameters: &PublishParameters) -> usize {
    parameters
        .iter()
        .map(|(name, value)| escaped_len(name) + escaped_len(value) + PARAMETER_OVERHEAD_BYTES)
        .sum()
}

pub(super) fn batch_charged_bytes(
    publishes: &[BatchEntry],
    deferred_ops: &[BatchDeferredOp],
) -> usize {
    super::sum_op_charges(
        publishes,
        deferred_ops,
        op_charge,
        v6::attachments_charge,
        parameters_charge,
    )
}

pub(super) fn check_batch_legality(
    publishes: &[BatchEntry],
    deferred_ops: &[BatchDeferredOp],
    max_body_bytes: usize,
) -> Result<(), BatchIllegal> {
    super::check_law(
        publishes.len() + deferred_ops.len(),
        batch_charged_bytes(publishes, deferred_ops),
        max_body_bytes,
    )
}

/// v6's derivation with the per-operation allowance widened by the bounded
/// publish members.
pub(super) fn max_client_frame_bytes(max_body_bytes: usize) -> usize {
    // Checked, as every version's is: the value gates a violation and must
    // equal what a 32-bit client derives.
    max_body_bytes
        .checked_add(MAX_BATCH_OPS * (BATCH_OP_OVERHEAD_BYTES + PUBLISH_MEMBERS_OVERHEAD_BYTES))
        .map(|batch| batch.max(BLOB_CHUNK_BYTES))
        .and_then(|sum| sum.checked_add(PUBLISH_FRAME_OVERHEAD_BYTES))
        .and_then(|sum| {
            sum.checked_add(
                MAX_ATTACHMENTS_PER_MESSAGE * (MAX_ATTACHMENT_NAME_LEN + ATTACHMENT_OVERHEAD_BYTES),
            )
        })
        .expect("max_body_bytes too large: WS frame-cap derivation overflowed usize")
}

pub(super) fn batch_frame_bytes(
    attribution: Option<&str>,
    publishes: &[BatchEntry],
    deferred_ops: &[BatchDeferredOp],
) -> usize {
    let mut bodies = BodiesOut::default();
    let header = batch_out(attribution, u64::MAX, publishes, deferred_ops, &mut bodies);
    let header_len = serde_json::to_vec(&header)
        .expect("attach v7: a PublishBatch header serializes to JSON")
        .len();
    4 + header_len + bodies.len()
}
