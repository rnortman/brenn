//! The attachment's publish plane: what an attacher may write, under which
//! sub-identity, and the sender-scoped mirror of what it has parked.
//!
//! Three questions and nothing else reach the profile here — *who is sending*
//! (the attribution, admitted against the route's declared set and minted into
//! the envelope's sender), *may that sender write this channel*, and *which
//! port forms can a publish there have come from*. None names a component or
//! an application concept: an attribution is an opaque string the operator
//! must already have written, a channel is an address, and a form is a set of
//! parameter names and whether stated MQTT options are admitted. Where the
//! message lands is the channel's own business, decided inside the publish
//! pipeline.
//!
//! The parked-set mirror lives here for the same reason: a parked message
//! belongs to the sender that parked it, so a deferred view is cut at
//! `(attribution, channel)` — the publish plane's own grain.

#[cfg(test)]
mod tests;

use std::collections::HashSet;

use brenn_attach_proto::{
    BatchDeferredOp, BatchEntry, DeferredOpKind, DeferredViewEntry, MessageBody, MqttPortOptions,
    PublishAttachment, PublishBatchOutcome, PublishOutcome, PublishParameters, ServerFrame,
    Urgency, publisher_message_id,
};
use brenn_budget::{MAX_PUBLISH_BYTES_PER_ACTIVATION, MAX_PUBLISHES_PER_ACTIVATION};
use brenn_envelope::StatedMqttPortOptions;
use brenn_envelope::port_parameters::{ParametersFault, judge_port_parameters};
use brenn_lib::messaging::gates::attach_publishable_name;
use brenn_lib::messaging::{ChannelScheme, ParticipantId, utc_from_epoch_ms};
use brenn_lib::token_bucket::{TokenBucket, TokenBucketOutcome};
use brenn_messaging::{
    AttachBatchPublish, AttachSendVerdict, MissingChannelPosture, PublishResult,
};
use brenn_messaging_store::blob::HeldAttachments;
use brenn_messaging_store::store::{DeferralOutcome, DeferredMessage};
use chrono::{DateTime, Utc};
use tracing::{error, info, warn};
use uuid::Uuid;

use super::blobs::{BlobTable, check_attachment_shape};
use super::profile::{DeferredTarget, PublishPosture, TextOnlyPosture};
use super::registry::DeferredViewPush;
use super::session::{AttachSessionCtx, FrameOutcome, SessionCounters, sanitize_client_detail};

/// The wire's op cap must admit the widest flush an activation can buffer —
/// `MAX_PUBLISHES_PER_ACTIVATION` publishes and as many control ops. Lower, and
/// a conforming attacher would compose a batch its buffer-time caps allowed and
/// the wire refuses. The two numbers live in crates that cannot see each other,
/// so this is where they are held together.
const _: () = assert!(brenn_attach_proto::MAX_BATCH_OPS >= 2 * MAX_PUBLISHES_PER_ACTIVATION);

/// Transport-level oversized-body rejections one connection may accumulate
/// before the next one is a violation.
///
/// An oversized body is an outcome, not a kill: a correct-but-buggy sender can
/// produce one, and it is answered rather than punished. But no rate token is
/// spent on that path, so without a ceiling an authenticated attacher could
/// sustain an unthrottled parse-and-respond flood in the (body cap, frame cap]
/// window. The Nth reject on one connection escalates to a violation.
pub const BODY_TOO_LARGE_VIOLATION_THRESHOLD: u64 = 8;

/// One inbound [`ClientFrame::Publish`]'s fields, borrowed for the duration of
/// the handler.
///
/// Bundled rather than passed positionally because `channel`, `attribution`,
/// and `body` are all `&str`-ish and a transposition would typecheck —
/// `attribution` especially, where swapping it for anything else would
/// misattribute the publish's identity.
///
/// [`ClientFrame::Publish`]: brenn_attach_proto::ClientFrame::Publish
pub struct PublishRequest<'a> {
    pub channel: &'a str,
    /// The sub-identity sending, or `None` for the attacher itself.
    pub attribution: Option<&'a str>,
    pub body: &'a MessageBody,
    /// Sender intent, concrete on the wire — the client resolved the channel's
    /// configured default before sending, because it needs that default anyway
    /// to stamp the envelopes it routes without a server.
    pub urgency: Urgency,
    pub correlation: Option<u64>,
    /// The blobs the message names, by the session's handles.
    pub attachments: &'a [PublishAttachment],
    /// The session's blob table, which `attachments` names handles in.
    pub blobs: &'a BlobTable,
}

/// Mint the principal a frame's `attribution` names, or the violation an
/// undeclared one is.
///
/// An unknown attribution is a violation and never a silent demotion to the bare
/// identity: demoting would let a non-conforming client launder a sub-identity's
/// traffic onto the attacher's own budget, which is the blast-radius scoping
/// this grain exists to enforce. `frame` names the frame class in the security
/// detail — which, with the sanitization, is what makes the fail2ban signal
/// parseable across every frame family that carries an attribution.
pub(crate) fn admit_attribution_or_violate(
    ctx: &AttachSessionCtx,
    attribution: Option<&str>,
    frame: &str,
) -> Result<ParticipantId, FrameOutcome> {
    ctx.profile.admit_attribution(attribution).ok_or_else(|| {
        ctx.violation(format!(
            "{frame} under undeclared attribution {}",
            sanitize_client_detail(attribution.unwrap_or_default()),
        ))
    })
}

/// Handle a `Publish` frame — one immediate message, addressed by channel.
///
/// Order, and why: the sub-identity is admitted first (a sender must be
/// somebody before it can act), then the channel against that sender's
/// publishable set. Both are violations — an undeclared attribution and an
/// unpublishable channel are alike things a conforming attacher cannot produce,
/// and unknown is indistinguishable from unauthorized on the wire (no existence
/// oracle). Neither spends a rate token: a publish that cannot succeed consumes
/// nothing.
///
/// A publish onto a channel some port of the sender is bound to must fit one
/// of those ports' forms with no parameters, so a single publish onto a
/// channel whose ports all declare parameters is a violation.
///
/// The attachment list's shape follows the channel: a list on an attachment
/// without the blob door, under an attribution the profile does not let attach
/// on the channel, over the per-message bound or naming a name twice is a
/// violation.
///
/// Then the body cap (an outcome, metered and escalating — see
/// [`BODY_TOO_LARGE_VIOLATION_THRESHOLD`]), then the connection's rate bucket
/// (an outcome; a legitimate retry loop reaches it), then the text-only
/// refusal (an outcome behind the bucket, so a client looping on it is metered,
/// or a violation where the route tells its attachers every declaration — see
/// [`TextOnlyPosture`]), then the attachments' handles (`AttachmentNotHeld`
/// when one is not a held blob of this session, behind the bucket for the same
/// reason), then the bus. What each of
/// the bus's own refusals means is the profile's call: on a channel boot proved
/// reachable and policy-covered an invariant-excluded outcome is a broken
/// server, and on a diagnostics channel the same outcome is reported instead —
/// see [`PublishPosture`].
///
/// TODO(surface-single-publish-tightening): a surface's component-origin
/// publishes are all batches now, but its kernel-origin error reports are single
/// `Publish` frames under a component attribution, so this handler cannot tell a
/// laundered component publish from a legitimate report.
pub async fn handle_publish(
    ctx: &AttachSessionCtx,
    publish_bucket: &mut TokenBucket,
    request: PublishRequest<'_>,
    counters: &mut SessionCounters,
) -> FrameOutcome {
    let PublishRequest {
        channel,
        attribution,
        body,
        urgency,
        correlation,
        attachments,
        blobs,
    } = request;

    // 1. Who is sending.
    if let Err(violation) = admit_attribution_or_violate(ctx, attribution, "Publish") {
        return violation;
    }

    // 2. May that sender write here, and is what it names well formed.
    if let Err(violation) = assert_publishable(ctx, attribution, channel, "Publish") {
        return violation;
    }
    if let Err(violation) =
        check_port_members(ctx, attribution, channel, PortMembers::NONE, "Publish")
    {
        return violation;
    }
    if let Err(violation) =
        check_attachment_shape(ctx, attribution, channel, attachments, "Publish")
    {
        return violation;
    }

    // 3. Body size, before the bucket. See the threshold constant for why this
    //    is an outcome that nonetheless escalates.
    if body.len() > ctx.max_body_bytes {
        // First occurrence gates the warn, keyed off the counter itself (no
        // parallel flag to drift): only this arm bumps it.
        if counters.publish_body_too_large == 0 {
            warn!(
                len = body.len(),
                max = ctx.max_body_bytes,
                "attach Publish body exceeds max_body_bytes; rejecting"
            );
        }
        counters.publish_body_too_large += 1;
        if counters.publish_body_too_large >= BODY_TOO_LARGE_VIOLATION_THRESHOLD {
            return ctx.violation(format!(
                "persistent oversized Publish bodies ({} rejects this connection)",
                counters.publish_body_too_large
            ));
        }
        let frame = ServerFrame::PublishResult {
            correlation,
            outcome: PublishOutcome::BodyTooLarge {
                len: body.len() as u64,
                max: ctx.max_body_bytes as u64,
            },
        };
        return super::session::send_frame(&ctx.tx, frame, counters).await;
    }

    // 4. The connection's rate bucket — the first gate, tripping before the
    //    bus-level per-sender gate. Denied is not a kill.
    match publish_bucket.try_consume() {
        TokenBucketOutcome::Granted => {}
        TokenBucketOutcome::GrantedAfterSuppression { suppressed } => {
            warn!(
                suppressed,
                "attach Publish rate limit lifted, publishes were suppressed"
            );
        }
        TokenBucketOutcome::Denied { first } => {
            counters.publish_rate_limited(attribution);
            if first {
                warn!("rate-limiting attach Publish from this connection");
            }
            let frame = ServerFrame::PublishResult {
                correlation,
                outcome: PublishOutcome::RateLimited,
            };
            return super::session::send_frame(&ctx.tx, frame, counters).await;
        }
    }

    // 5. A non-text body bound for a text-only channel. What it is depends on
    //    whether the route tells its attachers the declaration (see
    //    `TextOnlyPosture`): a violation if it does, an outcome if it does not.
    //    Either way nothing is stored and no bus budget is drawn.
    let door = text_only_door(ctx, channel, body);
    if door == TextOnlyDoor::Refuse {
        if let Err(violation) = text_only_refusal_admissible(ctx, "Publish", channel) {
            return violation;
        }
        note_text_only_refusal(ctx, counters, channel, body);
        let frame = ServerFrame::PublishResult {
            correlation,
            outcome: PublishOutcome::TextOnlyChannel,
        };
        return super::session::send_frame(&ctx.tx, frame, counters).await;
    }

    // 6. The attachments' holds. A handle that is not a held blob — absent, or
    //    an upload not sealed — is a refused or failed predecessor of a
    //    pipelined sequence, so it is an answer.
    let Some(held) = blobs.held_attachments(attachments) else {
        counters.blobs.publish_not_held += 1;
        let frame = ServerFrame::PublishResult {
            correlation,
            outcome: PublishOutcome::AttachmentNotHeld,
        };
        return super::session::send_frame(&ctx.tx, frame, counters).await;
    };

    // 7. Publish. The budget bucket is the principal the scope and attribution
    //    name together: a sub-identity's retry loop drains its own allowance and
    //    leaves its siblings and the attacher's own writes able to publish.
    //    A non-text body for a channel the door found absent is answered as the
    //    bus answers an absent channel, without the bus.
    let posture = ctx.profile.publish_posture(channel);
    let scope = ctx.profile.attach_scope();
    let result = match door {
        TextOnlyDoor::Absent => PublishResult::UnknownChannel(channel.to_string()),
        TextOnlyDoor::Admit => {
            ctx.messenger
                .publish_from_attacher(scope, attribution, channel, body.clone(), urgency, held)
                .await
        }
        TextOnlyDoor::Refuse => unreachable!("a refused publish was answered at step 5"),
    };
    let outcome = match result {
        PublishResult::Ok { .. } => {
            counters.publish_ok(attribution);
            if matches!(posture, PublishPosture::Diagnostic) {
                // The auth layer attests account and session; a report body
                // carries neither, because a server-attested fact does not
                // belong in an attacher-authored body. Keyed by this record and
                // the envelope's `publish_ts`, the correlation is restored.
                info!(
                    target: "attach_report",
                    attacher = %ctx.profile.attacher().as_str(),
                    session_id = %ctx.session_id,
                    account = %ctx.account,
                    channel,
                    "attach diagnostic report published"
                );
            }
            PublishOutcome::Ok
        }
        // Reaching this means the transport pre-check (step 3) and the pipeline
        // disagree on body size — a config-wiring bug, since both derive from
        // one `max_body_bytes`. Not panicked (the body is client-controlled
        // input), but it must scream: a bare counter bump would fold silently
        // into the routine transport-rejection count.
        PublishResult::BodyTooLarge { len, max } => {
            error!(
                len,
                max,
                transport_max = ctx.max_body_bytes,
                "attach Publish: transport and messenger body-size caps disagree"
            );
            counters.publish_body_cap_disagreement += 1;
            PublishOutcome::BodyTooLarge {
                len: len as u64,
                max: max as u64,
            }
        }
        // This entry passes a channel destination, whatever address the
        // frame names, and the MQTT admission never decides one.
        PublishResult::MqttRefused(refusal) => unreachable!(
            "attacher publish returned MqttRefused({refusal:?}): this entry passes a channel \
             destination"
        ),
        // The channel's existence, its publish ACL coverage, and this sender's
        // authority over it are all boot-resolved and boot-static, so a denial
        // here is a broken boot invariant — and not attacker-reachable, the one
        // client influence having been killed at step 2. `DeferredQuotaExceeded`
        // joins them: it can only arise from a future release time, which this
        // single-publish path never passes. So does `ImpetusUnauthorized`: the
        // attachment frames carry no impetus.
        other @ (PublishResult::MissingSender
        | PublishResult::AclDenied(_)
        | PublishResult::UnknownChannel(_)
        | PublishResult::MalformedAddress(_)
        | PublishResult::DeferredQuotaExceeded { .. }
        | PublishResult::ImpetusUnauthorized) => match posture {
            PublishPosture::Diagnostic => {
                error!(
                    attacher = %ctx.profile.attacher().as_str(),
                    session_id = %ctx.session_id,
                    account = %ctx.account,
                    channel,
                    outcome = ?other,
                    // Client-composed content: rendered via `Debug` so embedded
                    // newlines and escapes cannot forge or mangle lines in the
                    // operator's primary diagnostic stream.
                    body = ?body,
                    "attach diagnostic report publish failed; the report is preserved in this log \
                     line only"
                );
                PublishOutcome::Failed
            }
            PublishPosture::Invariant => panic!(
                "attach session: publish onto {channel} rejected: {other:?} — the profile admits \
                 only boot-validated channels, so every one of these outcomes is a broken boot \
                 invariant"
            ),
        },
        // The sender's send budget and the per-(sender, channel) send-rate gate
        // can both deny. What they mean to a client is identical — slow down —
        // so both map to one wire outcome; each gate emitted its own first-denial
        // warn.
        PublishResult::BudgetExhausted | PublishResult::RateLimited => {
            counters.publish_rate_limited(attribution);
            PublishOutcome::RateLimited
        }
    };
    let frame = ServerFrame::PublishResult {
        correlation,
        outcome,
    };
    super::session::send_frame(&ctx.tx, frame, counters).await
}

// ---------------------------------------------------------------------------
// The atomic batch flush
// ---------------------------------------------------------------------------

/// One inbound [`ClientFrame::PublishBatch`]'s fields, borrowed for the duration
/// of the handler.
///
/// Bundled because the two lists are both slices of batch members and mean
/// opposite things about ordering — the ops run first, the publishes second — so
/// a transposition would typecheck and silently invert the flush.
///
/// [`ClientFrame::PublishBatch`]: brenn_attach_proto::ClientFrame::PublishBatch
pub struct PublishBatchRequest<'a> {
    /// The sub-identity whose activation produced this flush, or `None` for the
    /// attacher itself.
    pub attribution: Option<&'a str>,
    pub correlation: u64,
    pub publishes: &'a [BatchEntry],
    pub deferred_ops: &'a [BatchDeferredOp],
    /// The session's blob table, which the entries' attachments name handles
    /// in.
    pub blobs: &'a BlobTable,
}

/// One admitted entry of a batch, resolved against the profile and the flush's
/// single clock read before any of the batch is applied.
struct ResolvedBatchEntry<'a> {
    channel: &'a str,
    body: &'a MessageBody,
    urgency: Urgency,
    /// The release time, or `None` for an immediate publish — including a time
    /// the flush's clock read has already passed, which is decided here so every
    /// entry of one flush answers park-vs-immediate at the same instant.
    deliver_after: Option<DateTime<Utc>>,
    /// The text-only door's answer for this entry, read once at resolve.
    door: TextOnlyDoor,
    /// The blobs the entry names, by the session's handles.
    attachments: &'a [PublishAttachment],
    /// Whether every handle `attachments` names is a held blob of this
    /// session. The holds themselves are taken at step 7, once nothing can
    /// refuse the flush; the table is borrowed for the whole handler, so the
    /// answer stands until then.
    attachments_held: bool,
    /// The id derived from the entry's seed and the sender, or `None` when
    /// the entry carries no seed.
    message_id: Option<Uuid>,
    parameters: &'a PublishParameters,
    mqtt: Option<MqttPortOptions>,
}

/// One control op of a batch, resolved before any of it is applied: the batch is
/// atomic, so every check that can kill the connection runs first.
struct ResolvedDeferredOp<'a> {
    channel: &'a str,
    message_id: Uuid,
    /// `None` for a cancel; the edit's two halves otherwise, the release time
    /// already converted from the wire's epoch milliseconds.
    edit: Option<(Option<MessageBody>, Option<DateTime<Utc>>)>,
    /// The text-only door's answer for the edit's body, read once at resolve;
    /// `Admit` for a cancel and for an edit that carries no body.
    door: TextOnlyDoor,
}

/// What one control op left behind.
enum OpEffect {
    /// The sender's parked set changed: the release sweep needs waking and the
    /// view needs restating.
    Applied,
    /// The message released between the snapshot the attacher acted on and this
    /// frame. Nothing changed, but the view is restated anyway so a wrong mirror
    /// converges.
    Raced,
}

/// Handle a `PublishBatch` frame — one activation's flush, applied whole or not
/// at all.
///
/// Every entry in a batch already passed the attacher's own buffer-time gates —
/// publishable channel, body cap, per-activation caps — so an entry arriving
/// broken here means the client is not a conforming attacher. That is fail2ban
/// signal, not a soft outcome, and every per-entry check is therefore
/// violation-grade.
///
/// An entry's parameters, stated options and id seed are held to the forms
/// [`AttachProfile::port_forms`] answers, and its id is derived from its seed
/// and the sender, never taken from the wire; a seed that derives an id the
/// store holds is a violation.
///
/// [`AttachProfile::port_forms`]: crate::profile::AttachProfile::port_forms
///
/// The per-connection publish bucket does not gate this frame: it meters whole
/// publishes and a batch is one frame carrying up to
/// [`MAX_PUBLISHES_PER_ACTIVATION`] of them, so drawing one token would
/// under-count it and drawing N would starve any batch wider than the burst. The
/// pipe is bounded by the frame cap; the *principal* is bounded by the sender's
/// send budget (step 4).
pub async fn handle_publish_batch(
    ctx: &AttachSessionCtx,
    request: PublishBatchRequest<'_>,
    counters: &mut SessionCounters,
) -> FrameOutcome {
    let PublishBatchRequest {
        attribution,
        correlation,
        publishes,
        deferred_ops,
        blobs,
    } = request;

    // 1. Who is sending.
    let sender = match admit_attribution_or_violate(ctx, attribution, "PublishBatch") {
        Ok(sender) => sender,
        Err(violation) => return violation,
    };

    // 2. Batch shape. A conforming attacher never flushes an empty buffer (it
    //    sends no frame at all) and never buffers past a cap (it answers its
    //    caller at the cap instead), so each is non-conforming signal.
    if publishes.is_empty() && deferred_ops.is_empty() {
        return ctx.violation("empty PublishBatch");
    }
    if publishes.len() > MAX_PUBLISHES_PER_ACTIVATION {
        return ctx.violation(format!(
            "PublishBatch carries {} entries, over the {MAX_PUBLISHES_PER_ACTIVATION} \
             per-activation cap",
            publishes.len(),
        ));
    }
    if deferred_ops.len() > MAX_PUBLISHES_PER_ACTIVATION {
        return ctx.violation(format!(
            "PublishBatch carries {} control ops, over the {MAX_PUBLISHES_PER_ACTIVATION} \
             per-activation cap",
            deferred_ops.len(),
        ));
    }
    for entry in publishes {
        if let Err(violation) = check_attachment_shape(
            ctx,
            attribution,
            &entry.channel,
            &entry.attachments,
            "PublishBatch entry",
        ) {
            return violation;
        }
    }
    // Without this arm the entry-count cap alone lets a hostile client hand the
    // server a full batch of max-size bodies — retained rows and their push
    // fan-out — in one frame, on a path whose whole doctrine is that
    // non-conforming input is fail2ban signal. Edit bodies are summed with them:
    // an edit rewrites a parked row, so a frame of max-size edits is the same
    // work behind the same one-token draw.
    let publish_bytes: usize = publishes.iter().map(|entry| entry.body.len()).sum();
    let edit_bytes: usize = deferred_ops
        .iter()
        .map(|op| op.op.body().map_or(0, MessageBody::len))
        .sum();
    let total_bytes = publish_bytes + edit_bytes;
    if total_bytes > MAX_PUBLISH_BYTES_PER_ACTIVATION {
        return ctx.violation(format!(
            "PublishBatch carries {total_bytes} body bytes, over the \
             {MAX_PUBLISH_BYTES_PER_ACTIVATION}-byte per-activation cap",
        ));
    }
    // The wire's own law, which is the tighter of the two and the one the read
    // cap is derived from: a batch inside it is a frame this server will read,
    // and a conforming attacher checks it before composing the frame. So an
    // illegal-but-parseable batch is the same non-conforming signal an oversized
    // frame is — reported here, where the fields can name what was wrong,
    // instead of as a bare read failure.
    if let Err(illegal) =
        ctx.codec()
            .check_batch_legality(publishes, deferred_ops, ctx.max_body_bytes)
    {
        return ctx.violation(format!("illegal PublishBatch: {illegal}"));
    }

    // 3. Resolve everything before applying any of it: the batch is atomic, so a
    //    check that ran per entry as it applied could kill the connection with a
    //    prefix already committed.
    //
    //    One clock read serves the whole batch's park-vs-immediate decisions, so
    //    every entry is judged against the same instant.
    let flush_now = Utc::now();
    let resolved = match resolve_batch_entries(ctx, attribution, publishes, blobs, flush_now) {
        Ok(resolved) => resolved,
        Err(violation) => return violation,
    };
    let resolved_ops = match resolve_deferred_ops(ctx, attribution, deferred_ops) {
        Ok(ops) => ops,
        Err(violation) => return violation,
    };
    // The first entry or edit carrying a non-text body to a text-only channel,
    // on a route where that is an outcome (resolve has already killed the
    // connection where it is a violation). Answered only after the draw below,
    // so a refused flush is metered like any other.
    let text_only_refusal = resolved
        .iter()
        .filter(|entry| entry.door == TextOnlyDoor::Refuse)
        .map(|entry| (entry.channel, entry.body))
        .chain(resolved_ops.iter().filter_map(|op| match &op.edit {
            Some((Some(body), _)) if op.door == TextOnlyDoor::Refuse => Some((op.channel, body)),
            _ => None,
        }))
        .next();
    // A non-text body whose target the door found absent never reaches the
    // bus: under `Race` its entry is dropped at step 7 and its edit is a lost
    // race at step 6, the bus's own answers for a target that is gone.
    let posture = ctx.profile.missing_channel_posture();
    if posture == MissingChannelPosture::Invariant
        && let Some(channel) = resolved
            .iter()
            .filter(|entry| entry.door == TextOnlyDoor::Absent)
            .map(|entry| entry.channel)
            .chain(
                resolved_ops
                    .iter()
                    .filter(|op| op.door == TextOnlyDoor::Absent)
                    .map(|op| op.channel),
            )
            .next()
    {
        absent_bound_output(ctx, channel);
    }

    // 4. The sender's send budget, one all-or-nothing draw. One token per
    //    publish, and one for a batch that publishes nothing: an ops-only flush
    //    is still a frame the principal sent and work the server did, and a path
    //    that draws zero is a path a client can ride for free.
    //
    //    The control ops themselves are unpriced, which is deliberate and not
    //    symmetric: each applied durable op is its own store write, so a flush
    //    carrying the op cap costs far more server work than the one token it
    //    draws.
    //    TODO(surface-op-send-budget): price control ops in the send budget.
    let draw =
        u32::try_from(resolved.len().max(1)).expect("batch length is capped well below u32::MAX");
    if ctx.messenger.draw_attach_send_budget_for_batch(
        ctx.profile.attach_scope(),
        attribution,
        draw,
    ) == AttachSendVerdict::Denied
    {
        // Not a kill: the attacher re-parks the batch and retries on the next
        // refill. Count each entry that did not publish.
        for _ in 0..resolved.len() {
            counters.publish_rate_limited(attribution);
        }
        let frame = ServerFrame::PublishBatchResult {
            correlation,
            outcome: PublishBatchOutcome::RateLimited,
        };
        return super::session::send_frame(&ctx.tx, frame, counters).await;
    }

    // 5. A refused body refuses the whole flush: no control op, no publish, no
    //    view restated. The draw stands — a path that draws nothing is a path a
    //    client rides for free.
    if let Some((channel, body)) = text_only_refusal {
        note_text_only_refusal(ctx, counters, channel, body);
        let frame = ServerFrame::PublishBatchResult {
            correlation,
            outcome: PublishBatchOutcome::TextOnlyChannel,
        };
        return super::session::send_frame(&ctx.tx, frame, counters).await;
    }
    // An entry naming a handle that is not a held blob refuses the whole flush
    // the same way.
    if resolved.iter().any(|entry| !entry.attachments_held) {
        counters.blobs.publish_not_held += 1;
        let frame = ServerFrame::PublishBatchResult {
            correlation,
            outcome: PublishBatchOutcome::AttachmentNotHeld,
        };
        return super::session::send_frame(&ctx.tx, frame, counters).await;
    }

    // 6. The control ops, ahead of the publishes. A violation here can leave
    //    earlier ops of the same batch applied: whether a message is someone
    //    else's is only knowable by asking the store, and each ask is its own
    //    round trip. The ops that landed were legitimate ones; the connection
    //    dies on the one that was not.
    //
    //    Op channels are collected for the one view-emission pass at the end, so a
    //    channel this flush both edited and parked on is restated once, from the
    //    truth after both. A lost race collects its channel too: the restatement
    //    corrects a wrong mirror that could otherwise provoke infinite cancel loops.
    let mut op_channels: Vec<&str> = Vec::with_capacity(resolved_ops.len());
    let mut applied_any = false;
    for op in &resolved_ops {
        match apply_deferred_op(ctx, &sender, attribution, op, flush_now).await {
            Ok(effect) => {
                applied_any |= matches!(effect, OpEffect::Applied);
                op_channels.push(op.channel);
            }
            Err(violation) => {
                // This connection dies, so the end-of-batch emission pass never
                // runs — but the ops that landed before the violating one changed
                // a set every attachment of this attacher mirrors. Restate those
                // here or a sibling attachment keeps a schedule that no longer
                // exists: if the op emptied the set, no release and no later
                // change will ever push a correcting view.
                if applied_any {
                    ctx.messenger.dispatch_kick();
                }
                emit_views(ctx, attribution, op_channels).await;
                return violation;
            }
        }
    }
    // The release sweep sleeps to the earliest deadline it last computed, so an
    // edit that moved a release earlier has to wake it or the message waits out
    // the poll interval. A lost race moved no deadline, so it does not kick.
    if applied_any {
        ctx.messenger.dispatch_kick();
    }

    // 7. Stamp every entry, in call order, in one pass across the whole batch —
    //    before the substrate split, so call order is visible *across* the class
    //    boundary and not merely within each half. Each entry takes
    //    max(prev + 1, now), so the stamps are strictly increasing whatever the
    //    clock does. The delivered envelope's `publish_ts` carries this at ns
    //    precision; it is the ordering contract's only observable.
    //
    //    An entry the door found absent is dropped here, warned about as the
    //    bus warns about a target that is gone, and published nothing.
    for entry in resolved
        .iter()
        .filter(|entry| entry.door == TextOnlyDoor::Absent)
    {
        warn!(
            attacher = %ctx.profile.attacher().as_str(),
            channel = %sanitize_client_detail(entry.channel),
            body = %entry.body.summary(),
            "attach PublishBatch entry dropped — a non-text body for a target the directory does \
             not hold"
        );
    }
    // Each publishing entry's holds are cloned from the table here: every
    // handle was found held at step 3 and the table has not changed since.
    let publishing: Vec<&ResolvedBatchEntry<'_>> = resolved
        .iter()
        .filter(|entry| entry.door != TextOnlyDoor::Absent)
        .collect();
    let holds: Vec<HeldAttachments> = publishing
        .iter()
        .map(|entry| {
            blobs
                .held_attachments(entry.attachments)
                .expect("a flush naming an unheld handle was answered at step 5")
        })
        .collect();
    let mut prev_ts: Option<i64> = None;
    let batch: Vec<AttachBatchPublish<'_>> = publishing
        .iter()
        .zip(&holds)
        .map(|(entry, attachments)| {
            let now_ns = brenn_messaging_store::db::utc_to_ns(Utc::now());
            let ts = match prev_ts {
                None => now_ns,
                Some(prev) => std::cmp::max(prev + 1, now_ns),
            };
            prev_ts = Some(ts);
            AttachBatchPublish {
                channel_address: entry.channel,
                body: entry.body.clone(),
                urgency: entry.urgency,
                publish_ts_ns: ts,
                deliver_after: entry.deliver_after,
                attachments,
                message_id: entry.message_id,
                parameters: entry.parameters.clone(),
                mqtt: entry.mqtt,
            }
        })
        .collect();

    // 8. Apply. Entries that published nothing — a schedule the channel's
    //    deferred cap refused, or a target that vanished under a route whose
    //    targets are provisioned at runtime — reduce the publish count. No wire
    //    error: the activation already returned, so there is nothing left to
    //    answer, and the entries it published unconditionally must not be lost to
    //    one it merely scheduled.
    //
    //    A seed whose id already names a message the store holds is a violation:
    //    a conforming attacher never reuses one. The durable half refuses before
    //    it applies anything; a ring refuses after the durable half committed,
    //    the same partial application a violating control op leaves.
    let applied = ctx
        .messenger
        .publish_batch_from_attacher(ctx.profile.attach_scope(), attribution, &batch, posture)
        .await;

    // Re-state the sender's parked view on every channel this batch scheduled
    // against or aimed a control op at, whichever half carried it and whether or
    // not the park or the op was admitted: the view is recomputed from the store,
    // so a refused schedule and a lost race both land on the truth. Judged at the
    // flush's one clock read, the same instant that decided park-vs-immediate.
    let touched: Vec<&str> = resolved
        .iter()
        .filter(|entry| entry.deliver_after.is_some())
        .map(|entry| entry.channel)
        .chain(op_channels)
        .collect();
    emit_views(ctx, attribution, touched).await;

    let schedules_dropped = match applied {
        Ok(dropped) => dropped,
        Err(duplicate) => {
            return ctx.violation(format!(
                "PublishBatch entry's id seed derives message id {}, which already names a \
                 message",
                duplicate.0,
            ));
        }
    };
    for _ in 0..(batch.len() - schedules_dropped) {
        counters.publish_ok(attribution);
    }

    let frame = ServerFrame::PublishBatchResult {
        correlation,
        outcome: PublishBatchOutcome::Ok,
    };
    super::session::send_frame(&ctx.tx, frame, counters).await
}

/// Resolve every publish entry of a batch, or the violation that kills the
/// connection.
///
/// No body-size check here: the batch's own legality law spends one budget of
/// `max_body_bytes` across every body and channel the frame carries, so a single
/// entry over that cap has already killed the frame.
fn resolve_batch_entries<'a>(
    ctx: &AttachSessionCtx,
    attribution: Option<&str>,
    publishes: &'a [BatchEntry],
    blobs: &BlobTable,
    flush_now: DateTime<Utc>,
) -> Result<Vec<ResolvedBatchEntry<'a>>, FrameOutcome> {
    let mut resolved = Vec::with_capacity(publishes.len());
    let mut seeds: HashSet<Uuid> = HashSet::new();
    for entry in publishes {
        assert_publishable(ctx, attribution, &entry.channel, "PublishBatch entry")?;
        let members = PortMembers {
            parameters: &entry.parameters,
            mqtt: entry.mqtt,
            id_seed: entry.id_seed,
        };
        check_port_members(
            ctx,
            attribution,
            &entry.channel,
            members,
            "PublishBatch entry",
        )?;
        if let Some(seed) = entry.id_seed
            && !seeds.insert(seed)
        {
            return Err(ctx.violation(format!(
                "PublishBatch carries id seed {seed} on two entries, the second on channel {}",
                sanitize_client_detail(&entry.channel),
            )));
        }
        let message_id = entry
            .id_seed
            .map(|seed| publisher_message_id(ctx.profile.attacher().as_str(), attribution, seed));
        // Left unchecked, an unrepresentable release time collapses into an
        // immediate publish, silently turning a schedule into a now.
        let deliver_after = match entry.deliver_after {
            None => None,
            Some(ms) => {
                let Some(at) = utc_from_epoch_ms(ms) else {
                    return Err(ctx.violation(format!(
                        "PublishBatch entry on channel {} carries an unrepresentable deliver_after \
                         of {ms} ms",
                        sanitize_client_detail(&entry.channel),
                    )));
                };
                Some(at).filter(|at| *at > flush_now)
            }
        };
        let door = text_only_door(ctx, &entry.channel, &entry.body);
        if door == TextOnlyDoor::Refuse {
            text_only_refusal_admissible(ctx, "PublishBatch entry", &entry.channel)?;
        }
        resolved.push(ResolvedBatchEntry {
            channel: entry.channel.as_str(),
            body: &entry.body,
            urgency: entry.urgency,
            deliver_after,
            door,
            attachments: &entry.attachments,
            attachments_held: blobs.holds_all(&entry.attachments),
            message_id,
            parameters: &entry.parameters,
            mqtt: entry.mqtt,
        });
    }
    Ok(resolved)
}

/// What a publish gave beyond a channel, a body and its delivery: the members
/// a port's publish may carry.
#[derive(Clone, Copy)]
struct PortMembers<'a> {
    parameters: &'a PublishParameters,
    mqtt: Option<MqttPortOptions>,
    id_seed: Option<Uuid>,
}

/// The parameters no publish gave.
static NO_PARAMETERS: PublishParameters = PublishParameters::new();

impl PortMembers<'_> {
    /// A publish that gave none of the members.
    const NONE: PortMembers<'static> = PortMembers {
        parameters: &NO_PARAMETERS,
        mqtt: None,
        id_seed: None,
    };

    fn any(self) -> bool {
        !self.parameters.is_empty() || self.mqtt.is_some() || self.id_seed.is_some()
    }
}

/// Hold a publish's port members to the ports the profile says it can have
/// come from, or the violation it is.
///
/// A publish that is no port's carries none of them. One that is fits a
/// form; then each parameter value passes the bus's grammar, and a stated
/// QoS is 0, 1 or 2 (a zero lifetime never decodes). `what` names the frame
/// element for the security log.
fn check_port_members(
    ctx: &AttachSessionCtx,
    attribution: Option<&str>,
    channel: &str,
    members: PortMembers<'_>,
    what: &str,
) -> Result<(), FrameOutcome> {
    let Some(forms) = ctx.profile.port_forms(attribution, channel) else {
        if members.any() {
            return Err(ctx.violation(format!(
                "{what} on channel {} carries a port publish member, and no port of the sender \
                 is bound there",
                sanitize_client_detail(channel),
            )));
        }
        return Ok(());
    };
    // The form an entry fits is the first whose names the shared judgement
    // does not find contradicted; stated options also need a typed form.
    let given: Vec<(String, String)> = members
        .parameters
        .iter()
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();
    let judged = forms
        .iter()
        .filter(|form| members.mqtt.is_none() || form.typed)
        .find_map(
            |form| match judge_port_parameters(&form.parameters, Some(given.clone())) {
                Ok(_) => Some(Ok(())),
                Err(ParametersFault::InvalidValue(diagnostic)) => Some(Err(diagnostic)),
                Err(ParametersFault::Contradiction(_)) => None,
            },
        );
    match judged {
        None => {
            return Err(ctx.violation(format!(
                "{what} on channel {} fits no port bound there: {} parameter(s){}",
                sanitize_client_detail(channel),
                members.parameters.len(),
                if members.mqtt.is_some() {
                    ", stated MQTT options"
                } else {
                    ""
                },
            )));
        }
        Some(Err(diagnostic)) => {
            return Err(ctx.violation(format!(
                "{what} on channel {}: {}",
                sanitize_client_detail(channel),
                sanitize_client_detail(&diagnostic),
            )));
        }
        Some(Ok(())) => {}
    }
    if let Some(options) = members.mqtt
        && let Err(diagnostic) = StatedMqttPortOptions::from(options).checked()
    {
        return Err(ctx.violation(format!(
            "{what} on channel {} states {diagnostic}",
            sanitize_client_detail(channel),
        )));
    }
    Ok(())
}

/// Resolve every control op of a batch, or the violation that kills the
/// connection.
///
/// An edit body needs no size check of its own, for the reason
/// [`resolve_batch_entries`] states: the legality law charged it against the
/// frame's one budget before anything got here.
fn resolve_deferred_ops<'a>(
    ctx: &AttachSessionCtx,
    attribution: Option<&str>,
    ops: &'a [BatchDeferredOp],
) -> Result<Vec<ResolvedDeferredOp<'a>>, FrameOutcome> {
    let mut resolved = Vec::with_capacity(ops.len());
    for op in ops {
        // A parked set belongs to a sender on a channel, so the authority to
        // touch one is the authority to write that channel — the same question,
        // asked of the same seam.
        assert_publishable(ctx, attribution, &op.channel, "PublishBatch control op")?;
        let edit = match &op.op {
            DeferredOpKind::Cancel => None,
            DeferredOpKind::Edit {
                body,
                deliver_after,
            } => {
                let release_at = match deliver_after {
                    None => None,
                    Some(ms) => {
                        let Some(at) = utc_from_epoch_ms(*ms) else {
                            return Err(ctx.violation(format!(
                                "PublishBatch control op on channel {} carries an unrepresentable \
                                 deliver_after of {ms} ms",
                                sanitize_client_detail(&op.channel),
                            )));
                        };
                        Some(at)
                    }
                };
                Some((body.clone(), release_at))
            }
        };
        let door = match &edit {
            Some((Some(body), _)) => text_only_door(ctx, &op.channel, body),
            _ => TextOnlyDoor::Admit,
        };
        if door == TextOnlyDoor::Refuse {
            text_only_refusal_admissible(ctx, "PublishBatch control op", &op.channel)?;
        }
        resolved.push(ResolvedDeferredOp {
            channel: op.channel.as_str(),
            message_id: op.message_id,
            edit,
            door,
        });
    }
    Ok(resolved)
}

/// The publishable check every write path runs, with the frame element named
/// for the security log.
///
/// An unpublishable channel is a violation (not an outcome — this path has none to
/// answer with), and a page-local channel — which no profile's publishable set may
/// contain — is an assert.
///
/// Shape is checked here too, after authority. A profile that answers from
/// prefix matchers admits whatever follows the prefix, so authority alone does
/// not bound the bytes: an address carrying a newline is as granted as its
/// well-formed sibling. Refusing it here is what keeps every address the publish
/// plane hands downstream a name the bus could have minted, on the batch path as
/// much as the single one.
fn assert_publishable(
    ctx: &AttachSessionCtx,
    attribution: Option<&str>,
    channel: &str,
    what: &str,
) -> Result<(), FrameOutcome> {
    if !ctx.profile.publishable(attribution, channel) {
        return Err(ctx.violation(format!(
            "{what} names unpublishable channel {}",
            sanitize_client_detail(channel),
        )));
    }
    // Ahead of the shape gate: a page-local address is a broken route whatever
    // its spelling, and `local:` names carry characters the gate refuses.
    assert!(
        !brenn_envelope::is_local_channel(channel),
        "attach session: publishable channel {channel} is page-local — a profile's publishable \
         sets must exclude local addresses, which never cross the wire"
    );
    // A surface's session may also name a port channel one of its own
    // instances owns; the profile has already held the instance to its set.
    let scope = ctx.profile.attach_scope();
    let well_formed = ChannelScheme::of(channel)
        .is_some_and(|scheme| attach_publishable_name(channel, scheme, Some(scope)).is_some());
    if !well_formed {
        return Err(ctx.violation(format!(
            "{what} names malformed channel {}",
            sanitize_client_detail(channel),
        )));
    }
    Ok(())
}

/// What the door makes of one body bound for one channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TextOnlyDoor {
    /// A text body, or a channel declared `non_text`: the bus is asked.
    Admit,
    /// A non-text body for a channel declared text-only: `TextOnlyChannel`,
    /// or a violation, by the route's [`TextOnlyPosture`].
    Refuse,
    /// A non-text body for a channel the directory does not hold. The bus is
    /// never handed it: the bus resolves the address again later, and a reload
    /// that retunes a channel takes it out of the directory and puts it back,
    /// so the second read can find a text-only entry the door never checked.
    /// The caller answers it as the bus answers an absent channel.
    Absent,
}

/// The door's text-only check of `body` against `channel`.
///
/// Reads the same directory, by the same address string, that the messenger
/// resolves the publish against; the bus's own text-only assertion stays behind
/// this as the backstop. A text body never reads the directory: every channel
/// may hold it, and what an absent channel means for it is the bus's call.
fn text_only_door(ctx: &AttachSessionCtx, channel: &str, body: &MessageBody) -> TextOnlyDoor {
    if body.is_text() {
        return TextOnlyDoor::Admit;
    }
    match ctx.messenger.directory().resolve(channel) {
        None => TextOnlyDoor::Absent,
        Some(entry) if entry.may_hold(body) => TextOnlyDoor::Admit,
        Some(_) => TextOnlyDoor::Refuse,
    }
}

/// Whether a door refusal of a non-text body for `channel` may be answered
/// with an outcome, or the violation it is on a route whose attachers are told
/// every declaration. `what` names the frame element for the security log.
fn text_only_refusal_admissible(
    ctx: &AttachSessionCtx,
    what: &str,
    channel: &str,
) -> Result<(), FrameOutcome> {
    match ctx.profile.text_only_posture() {
        TextOnlyPosture::Outcome => Ok(()),
        TextOnlyPosture::Violation => Err(ctx.violation(format!(
            "{what} carries a non-text body to text-only channel {}",
            sanitize_client_detail(channel),
        ))),
    }
}

/// The panic of a batch whose target the directory does not hold on a route
/// whose targets are boot-declared.
fn absent_bound_output(ctx: &AttachSessionCtx, channel: &str) -> ! {
    panic!(
        "attach session: {} names channel {channel} the directory does not hold — the profile \
         admits only boot-validated channels, so this is a broken boot invariant",
        ctx.profile.attacher().as_str(),
    )
}

/// Count one `TextOnlyChannel` answer, logging the connection's first.
///
/// The log names the channel (sanitized: a prefix-granted attacher composes
/// the suffix) and the body's content type and size, never its bytes.
fn note_text_only_refusal(
    ctx: &AttachSessionCtx,
    counters: &mut SessionCounters,
    channel: &str,
    body: &MessageBody,
) {
    if counters.publish_text_only_refused == 0 {
        warn!(
            attacher = %ctx.profile.attacher().as_str(),
            channel = %sanitize_client_detail(channel),
            body = %body.summary(),
            "attach publish of a non-text body to a text-only channel; answering TextOnlyChannel"
        );
    }
    counters.publish_text_only_refused += 1;
}

/// Apply one resolved control op under the batch's sender. The caller restates
/// the view for the channel on either outcome.
///
/// The three outcomes:
///
/// - **Applied** — the parked set changed, so its view owes a restatement.
/// - **`NotDeferred`** — the message is past its release time at flush: it
///   matured between the snapshot the attacher acted on and this frame, or the
///   attacher acted on an entry its mirror already showed as due. Logged with
///   the target's instant, counted, never punished: a conforming attacher can
///   always lose that race, and the log line is where the other case is read.
///   The view is restated regardless: a wrong
///   mirror (dropped emission, say) can provoke ops naming schedules the server
///   does not hold, and without a restatement the phantom entry would be
///   cancelled over and over. A recompute is idempotent, so restating on a
///   genuine race costs one redundant snapshot.
/// - **`WrongSender`** — a violation. The ids a conforming attacher can name come
///   from a sender-scoped view, so this is a client naming a schedule no window
///   ever offered it. Reported rather than panicked precisely because it is
///   client-reachable: a panic here would be a remote kill switch.
///
/// A channel the directory does not hold — at the door, for an edit carrying a
/// non-text body, or at the bus — is a no-op under the `Race` posture: a
/// runtime-provisioned target deprovisions under a conforming attacher, so it
/// is the same lost race, logged and restated. Under `Invariant` it panics.
async fn apply_deferred_op(
    ctx: &AttachSessionCtx,
    sender: &ParticipantId,
    attribution: Option<&str>,
    op: &ResolvedDeferredOp<'_>,
    now: DateTime<Utc>,
) -> Result<OpEffect, FrameOutcome> {
    let outcome = match (&op.edit, op.door) {
        (_, TextOnlyDoor::Absent) => None,
        (None, _) => {
            ctx.messenger
                .cancel_deferred_if_present(op.channel, sender.as_str(), op.message_id, now)
                .await
        }
        (Some((body, release_at)), _) => {
            ctx.messenger
                .edit_deferred_if_present(
                    op.channel,
                    sender.as_str(),
                    op.message_id,
                    body.clone(),
                    *release_at,
                    now,
                )
                .await
        }
    };
    let Some(outcome) = outcome else {
        if ctx.profile.missing_channel_posture() == MissingChannelPosture::Invariant {
            absent_bound_output(ctx, op.channel);
        }
        info!(
            attacher = %ctx.profile.attacher().as_str(),
            attribution = attribution.unwrap_or("<attacher>"),
            channel = %sanitize_client_detail(op.channel),
            "attach deferred control op is a no-op — the directory does not hold its channel"
        );
        return Ok(OpEffect::Raced);
    };
    match outcome {
        DeferralOutcome::Applied => Ok(OpEffect::Applied),
        DeferralOutcome::NotDeferred { deliver_after } => {
            ctx.messenger
                .record_deferred_control_race(sender.as_str(), op.channel);
            info!(
                attacher = %ctx.profile.attacher().as_str(),
                attribution = attribution.unwrap_or("<attacher>"),
                channel = op.channel,
                deliver_after = ?deliver_after,
                now = %now,
                "attach deferred control op is a no-op — the target is past its release time at \
                 flush"
            );
            Ok(OpEffect::Raced)
        }
        DeferralOutcome::WrongSender => Err(ctx.violation(format!(
            "PublishBatch control op names message {} on {}, parked by another sender",
            op.message_id,
            sanitize_client_detail(op.channel),
        ))),
    }
}

/// Restate the sender's parked view on each named channel, once per channel.
///
/// Deduped because one flush can park on and aim an op at the same channel, and
/// the view is recomputed from the store — so the second emission would carry the
/// same snapshot the first did.
async fn emit_views(ctx: &AttachSessionCtx, attribution: Option<&str>, channels: Vec<&str>) {
    let mut channels = channels;
    channels.sort_unstable();
    channels.dedup();
    for channel in channels {
        broadcast_deferred_view(ctx, attribution, channel).await;
    }
}

// ---------------------------------------------------------------------------
// The parked-set mirror
// ---------------------------------------------------------------------------

/// The wire form of one sender's parked messages: the identity both authorities
/// know each message by, its body, and its release time in epoch milliseconds
/// UTC — the units an attacher's own clock reads.
///
/// Every parked entry, whatever its body: what one session's version can carry
/// is cut by [`entries_for_session`] where the frame is built for it.
pub fn deferred_view_entries(parked: &[DeferredMessage]) -> Vec<DeferredViewEntry> {
    parked
        .iter()
        .map(|message| DeferredViewEntry {
            message_id: message.envelope.message_id,
            body: message.envelope.body.clone(),
            deliver_after: u64::try_from(message.release_at.timestamp_millis()).expect(
                "a parked release time was admitted from epoch milliseconds, so it is at or after \
                 the epoch",
            ),
        })
        .collect()
}

/// The entries of one view that this session's version can carry.
///
/// A parked set belongs to the sender, and every session of one attacher
/// mirrors it, so a non-text entry one session parked is part of the set a
/// sibling on a text-only version mirrors. That sibling is sent the set without
/// the entries it cannot represent; typed text stays and is written as its
/// text. The first omission per `(channel, attribution)` on a session is logged.
pub(crate) fn entries_for_session(
    ctx: &AttachSessionCtx,
    channel: &str,
    attribution: Option<&str>,
    entries: Vec<DeferredViewEntry>,
    counters: &mut SessionCounters,
) -> Vec<DeferredViewEntry> {
    if brenn_attach_proto::carries_non_text_bodies(ctx.version()) {
        return entries;
    }
    let before = entries.len();
    let kept: Vec<DeferredViewEntry> = entries
        .into_iter()
        .filter(|entry| entry.body.is_text())
        .collect();
    let omitted = before - kept.len();
    if omitted > 0 {
        counters.deferred_view_entries_omitted += omitted as u64;
        let first = counters
            .deferred_view_omission_logged
            .insert((channel.to_string(), attribution.map(str::to_string)));
        if first {
            info!(
                attacher = %ctx.profile.attacher().as_str(),
                channel,
                attribution = attribution.unwrap_or("<attacher>"),
                omitted,
                version = ctx.version(),
                "attach deferred view: entries with non-text bodies left out for a session whose \
                 version carries only text"
            );
        }
    }
    kept
}

/// The sender one attribution's parked set belongs to.
///
/// Minting is the profile's, so a parked set is only ever read or written under
/// an identity the route's own configuration named.
///
/// # Panics
///
/// If `attribution` is not one the profile declares. Callers must pass
/// server-side data only (an already-admitted attribution, or the profile's own
/// target list), so an undeclared one is a broken invariant, never client input.
fn parked_sender(ctx: &AttachSessionCtx, attribution: Option<&str>) -> ParticipantId {
    ctx.profile
        .admit_attribution(attribution)
        .unwrap_or_else(|| {
            panic!(
                "attach session: parked set for attribution {attribution:?} the profile does not \
                 declare — every caller admits it first, and a seeding target is the profile's own"
            )
        })
}

/// Recompute one sub-identity's parked view on `channel` and push it at every
/// attachment of this attacher.
///
/// Every attachment, not just the one whose action changed the set: the parked
/// set belongs to the sub-identity, which every attachment of the attacher
/// shares, so a view held by only one of them would be a second answer to a
/// question that has one.
///
/// Recompute and push run under the messenger's deferred-view gate, so this
/// emission and the release sweep's reach an attacher in the order they read the
/// store. Without it the two can invert — a snapshot carries no version, so the
/// attacher would keep the older one and mirror a schedule that has already
/// released, with no further emission owed if that release was the set's last
/// change.
///
/// A channel the directory does not hold is not restated under the `Race`
/// posture: a runtime-provisioned target can deprovision under the flush that
/// named it.
///
/// # Panics
///
/// If `attribution` is not one the profile declares. Callers reach here from a
/// frame whose attribution was already admitted, or from the profile's own
/// target list, so an undeclared one is a broken invariant rather than client
/// input. Under the `Invariant` posture, if the directory does not hold
/// `channel`.
pub async fn broadcast_deferred_view(
    ctx: &AttachSessionCtx,
    attribution: Option<&str>,
    channel: &str,
) {
    let sender = parked_sender(ctx, attribution);
    let _order = ctx.messenger.lock_deferred_view_gate().await;
    let Some(parked) = ctx
        .messenger
        .deferred_view_if_present(channel, sender.as_str())
        .await
    else {
        if ctx.profile.missing_channel_posture() == MissingChannelPosture::Invariant {
            absent_bound_output(ctx, channel);
        }
        // Nothing to restate: the channel is gone, and a view of it would be a
        // statement about a set no frame can reach.
        return;
    };
    let entries = deferred_view_entries(&parked);
    // Keyed by the registry key, which is what a session registers under — a
    // surface's is its bare slug, and the participant id the profile states is a
    // different spelling that no registration answers to.
    ctx.registry.push_deferred_view(
        &ctx.profile.attach_scope().registry_key(),
        &DeferredViewPush {
            channel: channel.to_string(),
            attribution: attribution.map(str::to_string),
            entries,
        },
    );
}

/// Seed this connection's parked-set mirrors, immediately behind `Welcome`.
///
/// One frame per `(attribution, channel)` whose parked set holds an entry this
/// session's version can carry ([`entries_for_session`]). The
/// attacher clears every mirror at `Welcome`, so an absent frame means an empty
/// set — which is also what makes a set that emptied while the attacher was away
/// arrive correctly empty.
///
/// This connection only: the frames ride the same FIFO writer queue `Welcome`
/// just entered, which is what puts them behind it. The seeding is deliberately
/// not sequenced behind any application-config delivery: the mirrors are plain
/// data keyed `(channel, attribution)`, so an attacher can absorb them before it
/// has configured itself.
pub async fn seed_deferred_views(
    ctx: &AttachSessionCtx,
    counters: &mut SessionCounters,
) -> FrameOutcome {
    let targets = ctx.profile.deferred_view_targets();
    for target in targets {
        let sender = parked_sender(ctx, target.attribution.as_deref());
        let entries = entries_for_session(
            ctx,
            &target.channel,
            target.attribution.as_deref(),
            deferred_view_entries(
                &ctx.messenger
                    .deferred_view_for_sender(&target.channel, sender.as_str())
                    .await,
            ),
            counters,
        );
        if entries.is_empty() {
            continue;
        }
        let frame = ServerFrame::DeferredView {
            channel: target.channel.clone(),
            attribution: target.attribution.clone(),
            entries,
        };
        if let FrameOutcome::Disconnect = super::session::send_frame(&ctx.tx, frame, counters).await
        {
            return FrameOutcome::Disconnect;
        }
    }
    for orphan in orphaned_parked_sets(ctx, targets, Utc::now()).await {
        warn!(
            attacher = %ctx.profile.attacher().as_str(),
            attribution = orphan.attribution.as_deref().unwrap_or("<attacher>"),
            channel = orphan.channel,
            "parked messages this attachment cannot see: the sender holds a schedule on a channel \
             outside its seeding targets. They release normally; nothing on the attacher can view, \
             edit, or cancel them until the config names that sub-identity and channel again"
        );
    }
    FrameOutcome::Continue
}

/// The parked sets of this attacher that seeding cannot reach — the ones outside
/// `targets`.
///
/// A set goes orphaned when the config that would have named it goes away: a
/// sub-identity the profile no longer declares, or one whose authority over that
/// channel is gone. The entries release on the server regardless — a durable
/// schedule outliving its author's binding is part of what durable parking is
/// for — so nothing is lost and no ladder is charged. What is gone is the
/// attacher's ability to see them, and that is an operator's decision to have
/// made, so it is reported rather than repaired here.
///
/// Sub-identities only: bare-identity sets are outside what this sweep can
/// report. Nothing is lost — those entries release the same way — but an orphaned
/// bare-identity set is silent.
async fn orphaned_parked_sets(
    ctx: &AttachSessionCtx,
    targets: &[DeferredTarget],
    now: DateTime<Utc>,
) -> Vec<DeferredTarget> {
    ctx.messenger
        .parked_attach_sub_identities(ctx.profile.attach_scope(), now)
        .await
        .into_iter()
        .map(|parked| DeferredTarget {
            channel: parked.channel,
            attribution: Some(parked.instance),
        })
        .filter(|parked| !targets.contains(parked))
        .collect()
}
