//! Protocol version 8: v7 plus the gap reason `CursorUnusable`.
//!
//! v8 is v7 in every frame but the server's `SubscribeResult`, whose `gap`
//! may carry a third reason:
//!
//! ```text
//! {"type":"SubscribeResult","channel":"…","outcome":{"kind":"Ok"},
//!  "replay_count":N,"gap":{"reason":{"kind":"CursorUnusable"}}}
//! ```
//!
//! — the cursor the subscribe presented is not one the server reads for the
//! channel. A `SubscribeResult` with either earlier reason, or with no gap, is
//! written in v7's bytes, and every other frame in both directions is written
//! and read exactly as v7 writes and reads it. The tagged shapes are
//! field-less struct variants, as in v6, so an extra key beside a tag is
//! refused.
//!
//! The batch law and the frame cap are v7's.

use std::borrow::Cow;

use brenn_envelope::MessageBody;
use serde::{Deserialize, Serialize};

use super::v5::{UNPARSEABLE_SERVER, borrowed, owned, parse_text, tag_of, text};
use super::{DecodeError, WireMessage, v7};
use crate::{
    BatchDeferredOp, BatchEntry, BatchIllegal, ClientFrame, GapInfo, GapReason, ServerFrame,
    SubscribeOutcome,
};

#[cfg(test)]
mod tests;

/// The one server frame whose schema v8 changes.
#[derive(Serialize, Deserialize)]
#[serde(tag = "type", deny_unknown_fields)]
enum ServerText<'a> {
    SubscribeResult {
        channel: Cow<'a, str>,
        outcome: SubscribeKind,
        replay_count: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        gap: Option<Gap>,
    },
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
enum SubscribeKind {
    Ok {},
    Unavailable {},
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Gap {
    reason: GapKind,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
enum GapKind {
    EpochChanged {},
    BeyondRetained {},
    CursorUnusable {},
}

/// v8 writes every body as its bytes.
pub(super) const CARRIES_NON_TEXT_BODIES: bool = v7::CARRIES_NON_TEXT_BODIES;

/// v8 writes every body.
pub(super) fn carries(body: &MessageBody) -> bool {
    v7::carries(body)
}

fn gap_out(gap: GapInfo) -> Gap {
    Gap {
        reason: match gap.reason {
            GapReason::EpochChanged => GapKind::EpochChanged {},
            GapReason::BeyondRetained => GapKind::BeyondRetained {},
            GapReason::CursorUnusable => GapKind::CursorUnusable {},
        },
    }
}

fn gap_in(gap: Gap) -> GapInfo {
    GapInfo {
        reason: match gap.reason {
            GapKind::EpochChanged {} => GapReason::EpochChanged,
            GapKind::BeyondRetained {} => GapReason::BeyondRetained,
            GapKind::CursorUnusable {} => GapReason::CursorUnusable,
        },
    }
}

pub(super) fn encode_client(frame: &ClientFrame) -> WireMessage {
    v7::encode_client(frame)
}

pub(super) fn encode_server(frame: &ServerFrame) -> WireMessage {
    let ServerFrame::SubscribeResult {
        channel,
        outcome,
        replay_count,
        gap,
    } = frame
    else {
        return v7::encode_server(frame);
    };
    text(&ServerText::SubscribeResult {
        channel: borrowed(channel),
        outcome: match outcome {
            SubscribeOutcome::Ok => SubscribeKind::Ok {},
            SubscribeOutcome::Unavailable => SubscribeKind::Unavailable {},
        },
        replay_count: *replay_count,
        gap: gap.map(gap_out),
    })
}

pub(super) fn decode_client(msg: WireMessage) -> Result<ClientFrame, DecodeError> {
    v7::decode_client(msg)
}

/// A text message tagged `SubscribeResult` is read by v8's schema; every other
/// message, text or binary, by v7's.
pub(super) fn decode_server(msg: WireMessage) -> Result<ServerFrame, DecodeError> {
    let text = match msg {
        WireMessage::Text(text) => text,
        binary @ WireMessage::Binary(_) => return v7::decode_server(binary),
    };
    if tag_of(text.as_bytes()).as_deref() != Some("SubscribeResult") {
        return v7::decode_server(WireMessage::Text(text));
    }
    // The tag is a text kind, so no binary kind needs naming on a failure.
    let ServerText::SubscribeResult {
        channel,
        outcome,
        replay_count,
        gap,
    } = parse_text::<ServerText<'_>>(&text, &[], UNPARSEABLE_SERVER)?;
    Ok(ServerFrame::SubscribeResult {
        channel: owned(channel),
        outcome: match outcome {
            SubscribeKind::Ok {} => SubscribeOutcome::Ok,
            SubscribeKind::Unavailable {} => SubscribeOutcome::Unavailable,
        },
        replay_count,
        gap: gap.map(gap_in),
    })
}

pub(super) fn op_charge(channel: &str, body: Option<&MessageBody>) -> usize {
    v7::op_charge(channel, body)
}

pub(super) fn batch_charged_bytes(
    publishes: &[BatchEntry],
    deferred_ops: &[BatchDeferredOp],
) -> usize {
    v7::batch_charged_bytes(publishes, deferred_ops)
}

pub(super) fn check_batch_legality(
    publishes: &[BatchEntry],
    deferred_ops: &[BatchDeferredOp],
    max_body_bytes: usize,
) -> Result<(), BatchIllegal> {
    v7::check_batch_legality(publishes, deferred_ops, max_body_bytes)
}

pub(super) fn max_client_frame_bytes(max_body_bytes: usize) -> usize {
    v7::max_client_frame_bytes(max_body_bytes)
}

pub(super) fn batch_frame_bytes(
    attribution: Option<&str>,
    publishes: &[BatchEntry],
    deferred_ops: &[BatchDeferredOp],
) -> usize {
    v7::batch_frame_bytes(attribution, publishes, deferred_ops)
}
