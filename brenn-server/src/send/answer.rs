//! The one mapping from the publish path's answer to a send's: the answer to
//! a committed send, by destination, and the answer and security signal for
//! each refusal, keyed by the scheme of the address the send named.
//! `BrennSend`, `MqttSend`, `BrennMessageEdit` and the automation tools
//! answer a refusal the path made through [`refused`].

use std::borrow::Cow;

use serde::Serialize;

use brenn_common::{MAX_LOGGED_UNTRUSTED_BYTES, sanitize_untrusted_str};
use brenn_lib::messaging::ChannelScheme;
use brenn_lib::mqtt::address::parse_topic_name;
use brenn_messaging::{MqttRefusal, PublishResult, ReplyToRefusal, StatusToRefusal};
use brenn_mqtt::ConnectorHealthLabel;
use brenn_obs::security::{DenialKind, SecurityEventType, signal_publish_denial};

use super::OutgoingTo;
use crate::active_bridge::{ActiveBridge, ToolOutcome};
use crate::intercept_helpers::{outcome_err, outcome_ok, outcome_rejection};
use crate::messaging_intercept::{
    CHANNEL_NAME_RULE, MISSING_SENDER_ERR, brenn_channel_denied_msg, refusal,
};

/// The answer to a committed send to a channel.
#[derive(Serialize)]
pub(super) struct ChannelSendOk<'a> {
    // alphabetical: address, message_id, ok, remaining_budget
    pub(super) address: &'a str,
    pub(super) message_id: String,
    pub(super) ok: bool,
    pub(super) remaining_budget: u32,
}

/// The answer to a committed send to an MQTT topic.
#[derive(Serialize)]
struct MqttSendOk {
    // alphabetical: client_connected, message_id, note, ok, remaining_budget
    client_connected: bool,
    message_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<String>,
    ok: bool,
    remaining_budget: u32,
}

/// The answer to a committed send, recorded in the conversation's read
/// record under the channel `address` the path committed it to. A channel
/// gets its address; an MQTT topic gets whether its client is connected now,
/// where a client the registry no longer holds reads as not connected.
pub(crate) fn committed(
    bridge: &ActiveBridge,
    messenger: &brenn_messaging::Messenger,
    destination: &OutgoingTo,
    message_id: uuid::Uuid,
    address: &str,
    remaining_budget: Option<u32>,
) -> ToolOutcome {
    messenger.note_conversation_sent(bridge.conversation_id, message_id, address);
    let remaining_budget =
        remaining_budget.expect("a Conversation-origin publish returns Some(remaining_budget)");
    let message_id = message_id.to_string();
    let OutgoingTo::Mqtt { client, .. } = destination else {
        return outcome_ok(&ChannelSendOk {
            address,
            message_id,
            ok: true,
            remaining_budget,
        });
    };
    let health = bridge
        .mqtt_service()
        .get_client(client)
        .map(|handle| handle.health_snapshot().0);
    let client_connected = health == Some(ConnectorHealthLabel::Connected);
    let note = (!client_connected).then(|| {
        let state = health.map_or("no longer registered", ConnectorHealthLabel::wire_str);
        format!(
            "MQTT client `{client}` is {state}; the message is committed and waits for a \
             connection within its lifetime"
        )
    });
    outcome_ok(&MqttSendOk {
        client_connected,
        message_id,
        note,
        ok: true,
        remaining_budget,
    })
}

/// The answer to a send to `to` the path refused, with its security signal.
/// An `mqtt:` address is answered as a topic, any other as a channel. An
/// argument rejection is logged under `rejection_context`, the calling tool
/// family's category.
///
/// # Panics
///
/// On `Ok`; on `ImpetusUnauthorized` (a conversation's or a job's publish
/// claims no impetus); on `MqttRefused` for a channel; on a refusal of an
/// `mqtt:` address the caller could not have parsed as a topic name.
pub(crate) fn refused(
    bridge: &ActiveBridge,
    rejection_context: &str,
    tool_name: &str,
    to: &str,
    refused: PublishResult,
) -> ToolOutcome {
    if ChannelScheme::of(to) == Some(ChannelScheme::Mqtt) {
        mqtt_refused(bridge, rejection_context, tool_name, to, refused)
    } else {
        channel_refused(bridge, to, refused)
    }
}

/// Raise the security signal a refused publish to the channel `to` carries,
/// if it carries one. The log `kind` is derived from the result so it stays
/// in lockstep with the `publish_denied` counter key.
pub(crate) fn signal_channel_denial(bridge: &ActiveBridge, to: &str, refused: &PublishResult) {
    if let Some(kind) = refused.signal_kind() {
        let event = match ChannelScheme::of(to) {
            Some(ChannelScheme::Ephemeral) => SecurityEventType::EphemeralPublishDenied,
            _ => SecurityEventType::BrennPublishDenied,
        };
        signal_publish_denial(
            bridge.alert_dispatcher(),
            event,
            bridge.denial_origin(),
            kind,
            refused.denied_address().unwrap_or(to),
        );
    }
}

/// [`refused`] for a channel.
fn channel_refused(bridge: &ActiveBridge, to: &str, refused: PublishResult) -> ToolOutcome {
    signal_channel_denial(bridge, to, &refused);
    match refused {
        PublishResult::BudgetExhausted => outcome_err(Cow::Borrowed(BUDGET_EXHAUSTED)),
        // One byte-identical message for UnknownChannel and AclDenied — true in
        // both cases, so the LLM-visible string reveals nothing about which gate
        // fired; the real `kind` lives only in the server-side security log.
        PublishResult::UnknownChannel(addr) | PublishResult::AclDenied(addr) => {
            outcome_err(Cow::Owned(brenn_channel_denied_msg(&addr)))
        }
        PublishResult::MalformedAddress(addr) => outcome_err(Cow::Owned(format!(
            "malformed channel address {addr:?}: must be of the form \"brenn:<name>\" \
             (or \"ephemeral:<name>\") with {CHANNEL_NAME_RULE}"
        ))),
        PublishResult::MissingSender => outcome_err(Cow::Borrowed(MISSING_SENDER_ERR)),
        PublishResult::BodyTooLarge { len, max } => body_too_large(len, max),
        PublishResult::RateLimited => outcome_err(Cow::Borrowed(
            "rate limited: too many publishes to this channel; slow down",
        )),
        PublishResult::DeferredQuotaExceeded { cap } => outcome_err(Cow::Owned(format!(
            "deferred-message quota exceeded: this channel already holds its cap of {cap} \
             scheduled messages; retry after some release"
        ))),
        PublishResult::ImpetusUnauthorized => unreachable!(
            "a publish to {to:?} was refused for impetus: neither a conversation nor a job \
             claims it"
        ),
        PublishResult::MqttRefused(refusal) => {
            unreachable!("a publish to the channel {to:?} returned MqttRefused({refusal:?})")
        }
        PublishResult::Ok { .. } => unreachable!("a committed publish is not a refusal"),
    }
}

/// [`refused`] for an MQTT topic.
fn mqtt_refused(
    bridge: &ActiveBridge,
    rejection_context: &str,
    tool_name: &str,
    to: &str,
    refused: PublishResult,
) -> ToolOutcome {
    let reject = |error: &str| outcome_rejection(rejection_context, tool_name, error);
    let address = match parse_topic_name(to) {
        Ok(address) => address,
        Err(e) => match refused {
            PublishResult::MalformedAddress(_) => return reject(&e.to_string()),
            other => unreachable!(
                "the bus answered {other:?} for {to:?}, which the caller parsed as a topic name \
                 before publishing: {e}"
            ),
        },
    };
    let client = &address.client;
    match refused {
        PublishResult::MalformedAddress(_) => unreachable!(
            "the bus refused {to:?} as malformed after the caller parsed it as a topic name"
        ),
        PublishResult::MissingSender => answer_acl_denied(bridge, false, client, &address.topic),
        PublishResult::AclDenied(_) => answer_acl_denied(bridge, true, client, &address.topic),
        PublishResult::UnknownChannel(_) => {
            // The client is not configured, or a reload is adding or removing
            // it at this instant. Not a security event: the app's ACL names it.
            // `client` is CC-supplied, so the log line sanitizes it.
            tracing::warn!(
                app_slug = %bridge.app_slug,
                conversation_id = bridge.conversation_id,
                client = %sanitize_untrusted_str(client, MAX_LOGGED_UNTRUSTED_BYTES),
                tool = tool_name,
                "the MQTT client is not configured on this server"
            );
            outcome_err(Cow::Owned(format!(
                "MQTT client `{client}` is not configured on this server"
            )))
        }
        PublishResult::BodyTooLarge { len, max } => {
            signal_publish_denial(
                bridge.alert_dispatcher(),
                SecurityEventType::MqttPublishDenied,
                bridge.denial_origin(),
                DenialKind::BodyTooLarge,
                to,
            );
            body_too_large(len, max)
        }
        PublishResult::MqttRefused(MqttRefusal::StatusTo { address, why }) => {
            answer_status_to_refused(bridge, rejection_context, tool_name, &address, why)
        }
        PublishResult::MqttRefused(MqttRefusal::ReplyTo { address, why }) => {
            answer_reply_to_refused(bridge, rejection_context, tool_name, &address, client, why)
        }
        PublishResult::MqttRefused(MqttRefusal::InvalidQos { .. }) => {
            reject("invalid `qos`: must be 0, 1, or 2")
        }
        PublishResult::MqttRefused(MqttRefusal::InvalidContentType { reason }) => {
            reject(&format!("invalid `content_type` argument: {reason}"))
        }
        PublishResult::MqttRefused(MqttRefusal::PayloadShape) => {
            reject("the payload must be exactly one of `body`, `body_base64` and `attachment`")
        }
        PublishResult::MqttRefused(MqttRefusal::PayloadOverClientCap { len, cap }) => refusal(
            "payload_too_large",
            format!(
                "payload is {len} bytes; MQTT client `{client}` publishes at most {cap} \
                 (`outbound_payload_cap_bytes`)"
            ),
        ),
        PublishResult::MqttRefused(MqttRefusal::NeedsBlobStore { len, max_body }) => refusal(
            "payload_unstorable",
            format!(
                "payload is {len} bytes, over the bus's {max_body}-byte message body cap, \
                 and this server has no blob store to carry it"
            ),
        ),
        PublishResult::MqttRefused(MqttRefusal::BlobRefused { reason }) => refusal(
            "payload_unstorable",
            format!("the blob store refused the payload: {reason}"),
        ),
        PublishResult::RateLimited => outcome_err(Cow::Borrowed(
            "rate limited: too many publishes to this MQTT client; slow down",
        )),
        PublishResult::BudgetExhausted => outcome_err(Cow::Borrowed(BUDGET_EXHAUSTED)),
        PublishResult::DeferredQuotaExceeded { cap } => outcome_err(Cow::Owned(format!(
            "deferred-message quota exceeded: MQTT client `{client}` already holds its cap of \
             {cap} scheduled messages; retry after some are released, or cancel one"
        ))),
        e @ (PublishResult::Ok { .. } | PublishResult::ImpetusUnauthorized) => unreachable!(
            "a publish to {to:?} states no impetus and is not committed, so the bus cannot \
             answer {e:?}"
        ),
    }
}

/// The answer to a body over the bus's body cap.
fn body_too_large(len: usize, max: usize) -> ToolOutcome {
    outcome_err(Cow::Owned(format!(
        "body too large: {len} bytes (max {max})"
    )))
}

/// The answer to a send at an empty send budget.
const BUDGET_EXHAUSTED: &str =
    "budget exhausted: 0 remaining; ask the user to send a chat message to reset";

/// The answer to a `status_to` the MQTT admission refused. A refusal on the
/// app's `brenn:` publish authority raises the security signal a `BrennSend`
/// denial raises; "not in the ACL" and "does not exist" answer with one
/// string, so the answer is no existence oracle.
fn answer_status_to_refused(
    bridge: &ActiveBridge,
    rejection_context: &str,
    tool_name: &str,
    address: &str,
    why: StatusToRefusal,
) -> ToolOutcome {
    let signalled = match why {
        StatusToRefusal::GrantAbsent => Some(DenialKind::GrantAbsent),
        StatusToRefusal::AclDenied => Some(DenialKind::AclDenied),
        StatusToRefusal::Unknown => Some(DenialKind::UnknownChannel),
        StatusToRefusal::Malformed | StatusToRefusal::StatusOverBodyCap { .. } => None,
    };
    if let Some(kind) = signalled {
        signal_publish_denial(
            bridge.alert_dispatcher(),
            SecurityEventType::BrennPublishDenied,
            bridge.denial_origin(),
            kind,
            address,
        );
    }
    match why {
        StatusToRefusal::Malformed => {
            let shown = sanitize_untrusted_str(address, MAX_LOGGED_UNTRUSTED_BYTES);
            outcome_rejection(
                rejection_context,
                tool_name,
                &format!(
                    "malformed `status_to` {shown:?}: must be of the form \"brenn:<name>\" with \
                     {CHANNEL_NAME_RULE}"
                ),
            )
        }
        StatusToRefusal::GrantAbsent => outcome_err(Cow::Borrowed(
            "`status_to` is refused: this app has no `publish` grant for `brenn:` channels",
        )),
        StatusToRefusal::AclDenied | StatusToRefusal::Unknown => outcome_err(Cow::Owned(format!(
            "`status_to`: {}",
            brenn_channel_denied_msg(address)
        ))),
        StatusToRefusal::StatusOverBodyCap { len, max } => outcome_rejection(
            rejection_context,
            tool_name,
            &format!(
                "the topic is too long for a delivery status about it to be published (a status \
                 can be {len} bytes, over the bus's {max}-byte body cap): drop `status_to` or \
                 shorten the topic"
            ),
        ),
    }
}

/// The answer to a `reply_to` the MQTT admission refused. A reply topic the
/// app's MQTT publish ACL does not cover raises the signal a denied target
/// raises; a malformed address or one on another client is an argument
/// rejection and signals nothing.
fn answer_reply_to_refused(
    bridge: &ActiveBridge,
    rejection_context: &str,
    tool_name: &str,
    address: &str,
    client: &str,
    why: ReplyToRefusal,
) -> ToolOutcome {
    let shown = sanitize_untrusted_str(address, MAX_LOGGED_UNTRUSTED_BYTES);
    match why {
        ReplyToRefusal::Malformed { detail } => outcome_rejection(
            rejection_context,
            tool_name,
            &format!(
                "invalid `reply_to` {shown:?}: {detail}; give a concrete topic as \
                 `mqtt:<client>:<topic>`"
            ),
        ),
        ReplyToRefusal::OtherClient => outcome_rejection(
            rejection_context,
            tool_name,
            &format!(
                "`reply_to` must name a topic on the client the message is published through \
                 (`{client}`)"
            ),
        ),
        ReplyToRefusal::AclDenied => {
            signal_publish_denial(
                bridge.alert_dispatcher(),
                SecurityEventType::MqttPublishDenied,
                bridge.denial_origin(),
                DenialKind::AclDenied,
                address,
            );
            outcome_err(Cow::Owned(format!(
                "`reply_to` {shown:?} is not allowed for this app: no `acl publish` entry admits \
                 that topic on client `{client}`; a reply topic must be one this app may publish \
                 to"
            )))
        }
    }
}

/// The answer to an MQTT publish the app's `mqtt_publish` grant or ACL
/// denies, with its security signal. `has_grant` tells "no grant at all"
/// (`MissingSender`) from "grant held, no `acl publish` entry admits the
/// topic" (`AclDenied`), which picks both the security-signal `kind` and the
/// operator-facing remedy string.
fn answer_acl_denied(
    bridge: &ActiveBridge,
    has_grant: bool,
    client: &str,
    topic: &str,
) -> ToolOutcome {
    let kind = if has_grant {
        DenialKind::AclDenied
    } else {
        DenialKind::GrantAbsent
    };
    // An operator policy actively blocked an LLM MQTT publish — a
    // security-relevant event, not LLM input error. Signal it like
    // the durable/ephemeral publish denials via the shared helper: an
    // app-attributed security-log line per occurrence plus a
    // once-per-process phone alert. Both the acl_denied and
    // grant_absent kinds signal — an absent grant is still an
    // operator-policy denial. The LLM-facing text alone never reaches
    // the logs. `client` and `topic` are CC-supplied — the helper
    // sanitizes and caps the address; the trusted `mqtt:` prefix makes
    // the `address=mqtt:<client>:<topic>` detail self-describing.
    let address = format!("mqtt:{client}:{topic}");
    signal_publish_denial(
        bridge.alert_dispatcher(),
        SecurityEventType::MqttPublishDenied,
        bridge.denial_origin(),
        kind,
        &address,
    );
    // The two remedy strings stay distinct: each reveals only the
    // app's own policy state (grant vs allowlist), and neither names a
    // filter the app holds. A topic may carry control characters, so
    // the echoed address goes through the log sanitizer too.
    let error = if has_grant {
        let shown = sanitize_untrusted_str(&address, MAX_LOGGED_UNTRUSTED_BYTES);
        Cow::Owned(format!(
            "MQTT publish to `{shown}` is not allowed for this app: no `acl publish` entry \
             admits that topic on client `{client}`; the operator adds \
             `topic_filter \"mqtt:{client}:<filter>\"` to the app's `acl publish`"
        ))
    } else {
        Cow::Borrowed(
            "MQTT publish is not enabled for this app: the operator adds an \
             `acl publish` entry `topic_filter \"mqtt:<client>:<filter>\"`, \
             with `publish` in the app's `grants`",
        )
    };
    outcome_err(error)
}
