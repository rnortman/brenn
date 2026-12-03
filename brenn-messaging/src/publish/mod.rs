//! `Messenger::publish` and the dispatch path that fires after commit.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};

use chrono::{DateTime, Utc};
use tracing::{debug, info, warn};
use uuid::Uuid;

use brenn_lib::access::AppPolicy;
use brenn_lib::token_bucket::TokenBucketOutcome;

pub use super::config::{SURFACE_SEND_BURST, SURFACE_SEND_REFILL};

use super::db::{
    self, BudgetDecrement, InsertedMessage, MessageRow, decrement_send_budget,
    insert_ingress_message, insert_message_in_tx, refund_send_budget,
};
use brenn_lib::mqtt::{MqttPublishOptions, parse_topic_name};

use super::gates::{
    attach_publishable_name, check_body_size, publish_acl_allows, reply_to_visible,
    resolve_publish_sender, well_formed_name,
};
use super::mqtt_outbound::mqtt_outbound_participant;
use super::store::AttachFeedTarget;
use super::{
    AttachScope, ChannelEntry, ChannelScheme, Impetus, Messenger, ParticipantId,
    PrepaidDestination, PrepaidEntry, SubscriberEntryKind, Urgency, store,
};
use brenn_common::{MAX_LOGGED_UNTRUSTED_BYTES, sanitize_untrusted_str};
use brenn_envelope::grants::AppCapability;
use brenn_envelope::{Attachments, MqttPortOptions, PublishParameters};
use brenn_messaging_store::blob::{BlobStore, HeldAttachments};
use brenn_messaging_store::store::DuplicateMessageId;

use brenn_obs::security::{DenialKind, SecurityEventType, log_component_security_event};

mod delivery_status;
mod ingress;
mod mqtt;
mod payload_blob;
pub use delivery_status::{DeliveryStatusPublish, DeliveryStatusRefusal};
pub use ingress::{IngressAppend, IngressOutcome, IngressPayload, IngressRefusal};
pub(crate) use mqtt::expiry_from;
pub use mqtt::{
    MqttAdmitted, MqttRefusal, ReplyToRefusal, StatusToRefusal, mqtt_payload_len, mqtt_transport,
};
pub use payload_blob::{BlobRefusal, PAYLOAD_ATTACHMENT};

/// Per-channel memoized resolution for a batch flush: the channel entry and its
/// live attacher-feed targets.
type ResolvedChannelTargets = (Arc<super::ChannelEntry>, Vec<AttachFeedTarget>);

/// What gate 1 of `publish_gated` resolved a publish to: a bus channel, with
/// the bare name the layer-2 ACL is asked about, or an MQTT topic whose
/// admission names the channel at layer 2.
enum PublishTarget<'a> {
    Bus {
        channel_name: &'a str,
        channel: Arc<ChannelEntry>,
    },
    Mqtt(&'a MqttPublishOptions),
}

/// Where a publish goes, with the options that destination has. An option
/// belongs to the destination that can carry it, so a publish to an MQTT
/// topic has no field for an urgency, an envelope reply channel or a
/// delivery deadline.
#[derive(Debug, Clone, Copy)]
pub enum PublishTo<'a> {
    /// A pub/sub channel address, with what a channel's subscribers read
    /// beside the message. An `mqtt:` address here is `MalformedAddress`.
    Channel {
        address: &'a str,
        options: ChannelPublishOptions<'a>,
    },
    /// A topic on a declared client, `mqtt:<client>:<topic>`, with the
    /// options its publisher states. Decided by [`Messenger::admit_mqtt`] and
    /// committed to the client's egress channel.
    Mqtt {
        address: &'a str,
        options: &'a MqttPublishOptions,
    },
}

impl<'a> PublishTo<'a> {
    /// A channel destination at `urgency`, stating no other option.
    #[must_use]
    pub fn channel(address: &'a str, urgency: super::Urgency) -> Self {
        Self::Channel {
            address,
            options: ChannelPublishOptions::at(urgency),
        }
    }

    /// The address as the publisher stated it.
    #[must_use]
    pub fn address(&self) -> &'a str {
        match *self {
            Self::Channel { address, .. } | Self::Mqtt { address, .. } => address,
        }
    }
}

/// The options a publish to a pub/sub channel states, which its subscribers
/// read beside the message.
#[derive(Debug, Clone, Copy)]
pub struct ChannelPublishOptions<'a> {
    pub urgency: super::Urgency,
    /// A `brenn:` channel the reader may reply on.
    pub reply_to: Option<&'a str>,
    pub delivery_deadline: Option<DateTime<Utc>>,
}

impl ChannelPublishOptions<'_> {
    /// `urgency`, with no reply channel and no deadline.
    #[must_use]
    pub fn at(urgency: super::Urgency) -> Self {
        Self {
            urgency,
            reply_to: None,
            delivery_deadline: None,
        }
    }
}

/// What a publish carries in its body.
#[derive(Debug)]
pub enum PublishPayload {
    /// The message body.
    Body(super::MessageBody),
    /// Bytes over the body cap, carried as one blob attachment named `payload`
    /// beside an empty body, typed `content_type` or
    /// `application/octet-stream`. The blob is written after every gate has
    /// passed, so a refused publish writes none. Carries no other attachment.
    ///
    /// Only a [`PublishTo::Mqtt`] destination carries it: its refusals are
    /// [`PublishResult::MqttRefused`] and its content type is checked by the
    /// MQTT admission. A request pairing it with a channel destination panics.
    Oversize {
        bytes: Vec<u8>,
        content_type: Option<String>,
    },
}

impl From<super::MessageBody> for PublishPayload {
    fn from(body: super::MessageBody) -> Self {
        Self::Body(body)
    }
}

/// One publish, described whole: its destination with that destination's
/// options, its payload, its release time and its attachments.
#[derive(Debug)]
pub struct PublishRequest<'a> {
    pub to: PublishTo<'a>,
    pub payload: PublishPayload,
    pub deliver_after: Option<DateTime<Utc>>,
    /// Blobs the message names, beside a [`PublishPayload::Body`].
    pub attachments: HeldAttachments,
}

impl<'a> PublishRequest<'a> {
    /// A publish of `payload` to `to`, released now, naming no attachment.
    pub fn new(to: PublishTo<'a>, payload: impl Into<PublishPayload>) -> Self {
        Self {
            to,
            payload: payload.into(),
            deliver_after: None,
            attachments: HeldAttachments::none(),
        }
    }

    /// A publish of `payload` to the channel `address` at `urgency`, stating
    /// nothing else.
    pub fn channel(
        address: &'a str,
        payload: impl Into<PublishPayload>,
        urgency: super::Urgency,
    ) -> Self {
        Self::new(PublishTo::channel(address, urgency), payload)
    }
}

/// A publish as the gates that decide without spending read it: its
/// destination with that destination's options, its body, the sizes of the
/// blobs it names, and the length of an inline payload over the body cap. No
/// blob needs to exist for it.
#[derive(Debug, Clone, Copy)]
pub struct PublishCheck<'a> {
    pub to: PublishTo<'a>,
    /// The body; empty beside an oversize payload or an attachment payload.
    pub body: &'a super::MessageBody,
    /// The size of each blob the message would name, in any order.
    pub attachment_sizes: &'a [u64],
    /// The length of a [`PublishPayload::Oversize`] payload; `None` for a
    /// body. Only an MQTT destination carries one.
    pub oversize_len: Option<u64>,
}

/// The body stored beside a [`PublishPayload::Oversize`] payload: empty.
static OVERSIZE_BODY: LazyLock<super::MessageBody> = LazyLock::new(|| super::MessageBody::text(""));

impl<'a> PublishCheck<'a> {
    /// The check of a publish to `to` carrying `payload` beside blobs of
    /// `attachment_sizes`, read as the publish's own gates read it: an
    /// oversize payload is an empty body and its length.
    #[must_use]
    pub fn of(to: PublishTo<'a>, payload: &'a PublishPayload, attachment_sizes: &'a [u64]) -> Self {
        let (body, oversize_len) = match payload {
            PublishPayload::Body(body) => (body, None),
            PublishPayload::Oversize { bytes, .. } => (&*OVERSIZE_BODY, Some(bytes.len() as u64)),
        };
        PublishCheck {
            to,
            body,
            attachment_sizes,
            oversize_len,
        }
    }
}

/// What the gates that decide without spending resolved a publish to: what
/// its commit needs.
pub(crate) struct Admission {
    /// The channel the message lands on: the named channel, or an MQTT
    /// client's egress channel.
    pub(crate) channel: Arc<ChannelEntry>,
    /// The scheme the stored message carries: its channel's.
    pub(crate) envelope_type: ChannelScheme,
    /// The admitted MQTT transport, for an MQTT destination.
    pub(crate) mqtt: Option<MqttAdmitted>,
    /// The send budget of an app principal's policy, read by a
    /// `Conversation` origin; `None` for every other principal.
    pub(crate) conversation_send_budget: Option<u32>,
    /// The resolved reply channel of a channel destination.
    pub(crate) reply_to: Option<store::ReplyTarget>,
    /// The blob store an oversize payload is written to.
    pub(crate) blob_store: Option<Arc<BlobStore>>,
}

/// Outcome of a publish, on any pub/sub scheme. Maps directly to the success /
/// failure JSON returned to CC by the `MessageSend` PostToolUse intercept.
///
/// `MalformedAddress` covers shape errors on either `to` or `reply_to` (missing
/// or unrecognized scheme prefix, disallowed characters). `UnknownChannel`
/// covers well-formed addresses that don't resolve to a registered channel, for
/// either `to` or `reply_to`.
#[derive(Debug)]
pub enum PublishResult {
    Ok {
        message_id: Uuid,
        address: String,
        /// `Some` for a `Conversation` origin (remaining per-conversation send
        /// budget after this publish); `None` for every other origin, none of
        /// which has a send budget.
        remaining_budget: Option<u32>,
    },
    /// Budget exhausted; no message was inserted.
    BudgetExhausted,
    /// Channel address didn't resolve to a registered channel. Carries
    /// the address that failed (`to` or `reply_to`).
    UnknownChannel(String),
    /// Address didn't pass shape validation: missing `brenn:` prefix,
    /// disallowed characters, or otherwise malformed. Carries the
    /// offending string.
    MalformedAddress(String),
    /// Sender app holds no `MessagingPublish` grant (publish/subscribe split):
    /// the publish path gates on `MessagingPublish` specifically, not the
    /// participation `OR`. A `messaging_subscribe`-only app is `MissingSender`
    /// here. This is a layer-1 (grant) absence — distinct from `AclDenied`,
    /// which is a layer-2 (ACL scope) denial with the grant held.
    MissingSender,
    /// Sender app holds `MessagingPublish` but the target `brenn:` channel is not
    /// covered by any `brenn_publish` ACL matcher (layer-2 deny).
    /// Distinct from `MissingSender` (layer-1 grant absence) so the LLM-facing
    /// error and automation-outcome class can name the *allowlist*, not the
    /// grant. Carries the offending address (`brenn:<channel>`). Budget is not
    /// consumed.
    AclDenied(String),
    /// Body length > `max_body_bytes`. Budget is not consumed.
    BodyTooLarge { len: usize, max: usize },
    /// The per-`(sender, channel)` send-rate gate refused this publish. No
    /// message was published and no budget was consumed.
    RateLimited,
    /// A deferred (`deliver_after`) publish was refused because the channel's
    /// deferred set is at its channel-wide cap (`retain_depth`). Refusing new
    /// work rather than silently cancelling already-scheduled work; no message
    /// was parked and no budget was consumed.
    DeferredQuotaExceeded { cap: u64 },
    /// The publish carried `impetus` from a principal whose policy lacks
    /// `MintImpetus`. Refused whole — never stripped and accepted: a publish
    /// claiming authority it does not hold is a wrong thing, not a field to
    /// quietly drop. Nothing was stored, no rate token and no budget were
    /// consumed.
    ImpetusUnauthorized,
    /// An `mqtt:` publish the MQTT admission refused on its options or payload
    /// (`Messenger::admit_mqtt`). An argument error, not a policy denial:
    /// nothing was stored, no rate token and no budget were consumed.
    MqttRefused(MqttRefusal),
}

impl PublishResult {
    /// Kind tag for every denial that warrants an intercept-level security
    /// signal, and the key of the per-`(sender, kind)` denied-publish counter.
    /// A caller that signals denials derives the log `kind` field from here.
    ///
    /// `Ok`, `BudgetExhausted`, `RateLimited`, and `DeferredQuotaExceeded`
    /// return `None`: the limit arms are normal operational conditions with
    /// their own counters and LLM-facing recovery paths, not policy denials.
    /// `MqttRefused` returns `None` too: it is an argument error, except a
    /// `status_to` refused on its shape or the publisher's authority, which
    /// carries the kind the same refusal of a `brenn:` `reply_to` carries, and
    /// an MQTT `reply_to` outside the publisher's MQTT publish ACL, which
    /// carries the kind of a denied MQTT target.
    pub fn signal_kind(&self) -> Option<DenialKind> {
        match self {
            Self::MqttRefused(MqttRefusal::StatusTo { why, .. }) => match why {
                StatusToRefusal::Malformed => Some(DenialKind::MalformedAddress),
                StatusToRefusal::GrantAbsent => Some(DenialKind::MissingSender),
                StatusToRefusal::AclDenied => Some(DenialKind::AclDenied),
                StatusToRefusal::Unknown => Some(DenialKind::UnknownChannel),
                StatusToRefusal::StatusOverBodyCap { .. } => None,
            },
            Self::MqttRefused(MqttRefusal::ReplyTo {
                why: ReplyToRefusal::AclDenied,
                ..
            }) => Some(DenialKind::AclDenied),
            Self::MalformedAddress(_) => Some(DenialKind::MalformedAddress),
            Self::UnknownChannel(_) => Some(DenialKind::UnknownChannel),
            Self::MissingSender => Some(DenialKind::MissingSender),
            Self::AclDenied(_) => Some(DenialKind::AclDenied),
            Self::BodyTooLarge { .. } => Some(DenialKind::BodyTooLarge),
            Self::ImpetusUnauthorized => Some(DenialKind::ImpetusUnauthorized),
            Self::Ok { .. }
            | Self::BudgetExhausted
            | Self::RateLimited
            | Self::DeferredQuotaExceeded { .. }
            | Self::MqttRefused(_) => None,
        }
    }

    /// The echoed target address an address-bearing denial arm carries.
    /// `MissingSender` and `BodyTooLarge` carry none; a caller substitutes the
    /// original publish target.
    pub fn denied_address(&self) -> Option<&str> {
        match self {
            Self::MalformedAddress(addr) | Self::UnknownChannel(addr) | Self::AclDenied(addr) => {
                Some(addr)
            }
            _ => None,
        }
    }
}

/// One draw against an attach principal's send budget.
///
/// The bucket is keyed by principal, so the principal is all the draw needs; the
/// `channel` rides along for the transition warns, because a warn with no target
/// on it is unactionable — the operator's next question after "which principal"
/// is always "writing where".
pub struct AttachSendDraw<'a> {
    /// The stamped principal string: both the bucket key and the warns' subject.
    pub principal: &'a str,
    /// The target address, when the draw has exactly one. A batch spans channels
    /// and passes `None` rather than naming an arbitrary member.
    pub channel: Option<&'a str>,
    /// Tokens this draw consumes, all or nothing: admission is sufficiency, so a
    /// draw the balance does not cover whole is refused and costs nothing — see
    /// [`brenn_lib::token_bucket`]. Boot's sizing invariant is what keeps a maximal
    /// conforming flush from ever being wider than the burst.
    pub tokens: u32,
}

/// Verdict of an [`AttachSendDraw`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttachSendVerdict {
    /// Tokens were drawn; the caller proceeds.
    Admitted,
    /// The budget refused the draw. The caller answers its client a rate limit —
    /// never a violation and never a kill.
    Denied,
}

/// What a batch entry naming a channel the server cannot publish onto means.
///
/// The two attach routes answer differently and both answers are correct. A
/// surface's outputs are boot-declared and boot-validated, so a missing channel
/// or an uncovered ACL is the server disagreeing with itself. A remote's targets
/// are matcher-granted and provisioned at runtime, so the same reading is an
/// ordinary deprovision race — the entry publishes nothing and the flush carries
/// on, exactly as a deferred schedule the channel's cap refuses already does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissingChannelPosture {
    /// A broken boot invariant: panic rather than route traffic no operator
    /// authorized.
    Invariant,
    /// An ordinary race: drop the entry, warn, and count it as unpublished.
    Race,
}

/// Identifies the publisher for the send-budget gate.
#[derive(Debug, Clone, Copy)]
pub enum PublishOrigin {
    /// An LLM tool publish attributed to a conversation; the per-conversation
    /// send budget applies (decrement_send_budget).
    Conversation { id: i64 },
    /// A recurring automation job's fire, published under the owner app as
    /// principal. No send budget: the tick reacts to nothing, and the choice of
    /// what it publishes was priced against the writing conversation's send
    /// budget when the job was written. It is bounded instead by the
    /// automation engine's caps, which the caller must have applied before
    /// publishing; every other gate (grant, ACL, body cap, MQTT admission,
    /// send rate) applies unchanged. `BudgetExhausted` is unrepresentable for
    /// this origin.
    AutomationFire,
    /// Every publisher the per-conversation send budget does not price: the
    /// in-process system publishers, surfaces, and a conversation publishing its
    /// own chat record. No send budget — flood protection is the per-channel
    /// send rate plus whatever bounds the caller applies. `BudgetExhausted` is
    /// unrepresentable for this origin.
    System,
}

/// Sender-authority source for the shared `publish_core` gate sequence.
///
/// Selects where layer-1 (existence + `MessagingPublish` grant) resolves, which
/// principal the stored message carries, and — for a `Conversation` origin —
/// which per-conversation send budget applies. Every downstream gate (layer-2
/// ACL, body cap, reply_to resolution, insert, dispatch) is identical across
/// arms; only this resolution differs, so the app and surface publish entries
/// share one gate order rather than duplicating it.
#[derive(Clone, Copy)]
pub(crate) enum PublishPrincipal<'a> {
    /// App/automation publisher: layer-1 resolves against `self.apps`; principal
    /// is `for_app(slug)`; the `Conversation`-origin budget is the app's
    /// configured send budget.
    App { slug: &'a str },
    /// Attach publisher — a browser surface or an authenticated remote: layer-1
    /// resolves against the unified subscriber registry (neither is in
    /// `self.apps`), through the registration key its
    /// [`AttachScope`](crate::AttachScope) names. Always paired with
    /// a `System` origin, so it reads no per-conversation budget; its durable
    /// flood bound is the attach send budget consulted in `publish_core`
    /// (`attach_send_budgets`), keyed by principal so it is reconnect-resistant.
    /// The per-connection publish bucket at the session gates first.
    ///
    /// `attribution` picks the identity grain, and is the **server's** answer, never
    /// the client's: `Some(instance)` — an instance the boot-resolved declaration
    /// set admits — stamps the sub-identity `surface:<slug>#<instance>` and draws
    /// that instance's bucket; `None` stamps the bare attacher identity and draws
    /// the attacher's own bucket. A remote declares no sub-identities, so `Some`
    /// under a `Remote` scope is a caller that skipped its profile's admission
    /// step and panics. Layer-1 and layer-2 read the attacher's policy in both
    /// cases: a component's grants *are* its config-declared bindings, which boot
    /// validation already proved are covered by the surface's ACLs, so there is
    /// no separate per-component policy to consult.
    ///
    /// `platform` distinguishes application publishes (`false` — bound content
    /// outputs and error reports, which draw the send budget) from
    /// platform-originated telemetry (`true` — server-constructed geometry/status
    /// documents and the boot/terminal status stamps, which skip *only* the
    /// send-budget step). A `true` publish passes every other gate — shape,
    /// directory, grant, ACL, body cap — unchanged; the exemption exists because a
    /// heartbeat-forever cadence would drain the budget by design and starve the
    /// surface's own error reports, the silent telemetry death the feature exists
    /// to eliminate. The bodies are server-constructed and size-bounded and the
    /// cadence is bounded elsewhere (shell debounce, the per-connection publish
    /// bucket, the fixed status interval, once-per-boot/close stamps).
    ///
    /// The exemption tracks *what is published*, not which grain published it:
    /// telemetry is exempt, and a kernel error report — bare identity, `platform:
    /// false` — is not, because its cadence is driven by whatever went wrong
    /// rather than by a server-side timer.
    Attach {
        scope: AttachScope<'a>,
        attribution: Option<&'a str>,
        platform: bool,
    },
    /// System-substrate publisher (e.g. the tool executor delivering results):
    /// layer-1 resolves against `self.system_policies` (system components are
    /// not in `self.apps`); principal is `for_system(component)`. Always paired
    /// with a `System` origin — no send budget; the substrate self-limits at
    /// its admission point.
    System { component: &'a str },
    /// A conversation speaking for itself on its own chat channels — the record
    /// it writes and the token batches it streams. `app_slug` selects the owning
    /// app's **harness** policy (`AppConfig::chat_harness_policy`, derived and
    /// never authored); layer-1 and layer-2 both resolve against it. The app's
    /// authored policy is not consulted and does not widen or narrow this arm:
    /// the harness is a separate principal from the app's LLM.
    ///
    /// The stored principal is `for_conversation(id)`, distinct from the app's
    /// own `app:<slug>@<server>`, so the record shows which of the two spoke.
    /// Bus identity and authority are separate concepts here: the envelope says
    /// the conversation spoke, the gates read the harness policy.
    ///
    /// Always paired with a `System` origin: the per-conversation send budget
    /// prices an LLM's *tool* publishes, and chat output volume is not that —
    /// it is governed by the chat channels' own `send_rate`, which this arm
    /// draws like every other principal.
    Conversation { id: i64, app_slug: &'a str },
    /// The host reporting what became of a message to the `status_to` its
    /// sender named. `sender` is that message's stored sender. Layer-1 finds
    /// the app in the current app table whose own identity is `sender`, by
    /// constructing each app's identity and never by parsing `sender` (an
    /// app's identity carries a server segment a restart can change), or else
    /// the live WASM consumer keyed by the slug of a `wasm:<slug>` sender,
    /// which names exactly one consumer; layer-1 and layer-2 both read that
    /// sender's policy as it stands now (an app's authored policy, a
    /// consumer's registered one), so a status lands only where its sender may
    /// publish at report time.
    ///
    /// The stored principal is [`DELIVERY_STATUS_SENDER`], one host identity
    /// for every status, registered nowhere: its authority is borrowed, never
    /// its own. Always paired with a `System` origin; the per-(sender,
    /// channel) send rate is drawn under the stored principal.
    ///
    /// [`DELIVERY_STATUS_SENDER`]: brenn_envelope::delivery::DELIVERY_STATUS_SENDER
    DeliveryStatus { sender: &'a str },
}

impl Messenger {
    /// Publish a message on behalf of a CC subprocess, on any pub/sub scheme.
    ///
    /// The `origin` and `sender_app_slug` identify the publisher (used for
    /// budget bookkeeping and sender-config lookup). A `Conversation` origin
    /// consumes the per-conversation send budget; an `AutomationFire` origin
    /// (an automation job's fire, under the owner app) and a `System` origin
    /// have no budget, and `System` is refused here. The message body, channel
    /// address, and option fields come from the LLM tool call or the job.
    ///
    /// [`Messenger::publish_with_attachments`] with no attachments;
    /// `publish_from_attacher` is the sibling entry for attach publishers.
    #[allow(clippy::too_many_arguments)]
    pub async fn publish(
        &self,
        origin: PublishOrigin,
        sender_app_slug: &str,
        addr: &str,
        body: super::MessageBody,
        urgency: super::Urgency,
        reply_to: Option<&str>,
        deliver_after: Option<DateTime<Utc>>,
        delivery_deadline: Option<DateTime<Utc>>,
    ) -> PublishResult {
        self.publish_with_attachments(
            origin,
            sender_app_slug,
            addr,
            body,
            urgency,
            reply_to,
            deliver_after,
            delivery_deadline,
            HeldAttachments::none(),
        )
        .await
    }

    /// [`Messenger::publish`] for a message naming the blobs `attachments`
    /// holds. Thin constructor over [`Messenger::publish_request`] for a
    /// channel destination: every gate, the send budget included, applies
    /// unchanged, and a parked message carries its attachments into the
    /// deferred set.
    #[allow(clippy::too_many_arguments)]
    pub async fn publish_with_attachments(
        &self,
        origin: PublishOrigin,
        sender_app_slug: &str,
        addr: &str,
        body: super::MessageBody,
        urgency: super::Urgency,
        reply_to: Option<&str>,
        deliver_after: Option<DateTime<Utc>>,
        delivery_deadline: Option<DateTime<Utc>>,
        attachments: HeldAttachments,
    ) -> PublishResult {
        self.publish_request(
            origin,
            sender_app_slug,
            PublishRequest {
                deliver_after,
                attachments,
                ..PublishRequest::new(
                    PublishTo::Channel {
                        address: addr,
                        options: ChannelPublishOptions {
                            urgency,
                            reply_to,
                            delivery_deadline,
                        },
                    },
                    body,
                )
            },
        )
        .await
    }

    /// The app entry: publish `request` on behalf of an app's conversation or
    /// automation job, under the app-sender authority source.
    ///
    /// A channel destination runs the ladder as every scheme does. An MQTT
    /// destination is decided by [`Messenger::admit_mqtt`] at layer 2 and
    /// committed to its client's egress channel with the stated options as
    /// `MqttPublish` transport metadata; its lifetime counts from when it may
    /// first be sent, its `deliver_after` when parked and its commit
    /// otherwise. A commit or park that finds no egress reader's position on
    /// that channel — the client's channel was closed by a reload — writes
    /// nothing, refunds the send budget and is answered `UnknownChannel`, as
    /// for an unknown client. Its row carries `Urgency::Normal`, no envelope
    /// reply channel and no delivery deadline: the destination has no field
    /// for any of them.
    ///
    /// # Panics
    ///
    /// On a `System` origin: a system publish goes through
    /// `publish_from_system` under a code-built policy.
    pub async fn publish_request(
        &self,
        origin: PublishOrigin,
        sender_app_slug: &str,
        request: PublishRequest<'_>,
    ) -> PublishResult {
        assert!(
            !matches!(origin, PublishOrigin::System),
            "Messenger::publish_request called with PublishOrigin::System — a system publish \
             must go through publish_from_system under a code-built policy, not the App arm. \
             The reserved-app pattern is deleted; this guards against its silent return."
        );
        self.publish_core(
            origin,
            PublishPrincipal::App {
                slug: sender_app_slug,
            },
            request,
            None,
        )
        .await
    }

    /// Whether `sender_app_slug` would be admitted to publish this now: every
    /// gate of a publish that decides without spending, in the publish's order.
    /// Spends no rate token and no budget, and writes nothing.
    ///
    /// A refusal is the `PublishResult` [`Messenger::publish_request`] would
    /// answer for the same publish, and is counted in the denied-publish
    /// counter as that publish's would be. A pass promises nothing about a
    /// later publish: the spending gates and the commit follow it there, and
    /// the policy may have changed meanwhile.
    pub fn check_publish(
        &self,
        sender_app_slug: &str,
        check: &PublishCheck<'_>,
    ) -> Result<(), PublishResult> {
        self.admit_app(sender_app_slug, check).map(|_| ())
    }

    /// [`Self::admit`] for an app principal claiming no impetus, with a
    /// refusal counted in the denied-publish counter as `publish_core`
    /// counts one.
    pub(crate) fn admit_app(
        &self,
        sender_app_slug: &str,
        check: &PublishCheck<'_>,
    ) -> Result<Admission, PublishResult> {
        let principal = PublishPrincipal::App {
            slug: sender_app_slug,
        };
        let sender = self.principal_identity(principal);
        self.admit(principal, &sender, check, false)
            .inspect_err(|refused| self.record_publish_denial(&sender, refused))
    }

    /// `bytes` as a payload stated to be of `content_type`: within the body
    /// cap, a body typed `content_type` when the bytes are valid for it and
    /// `application/octet-stream` otherwise, so text reads as text to an
    /// observer and other bytes are still carried exactly; over the body cap,
    /// [`PublishPayload::Oversize`].
    #[must_use]
    pub fn payload_of_bytes(&self, bytes: Vec<u8>, content_type: Option<&str>) -> PublishPayload {
        if bytes.len() > self.max_body_bytes() {
            PublishPayload::Oversize {
                bytes,
                content_type: content_type.map(str::to_owned),
            }
        } else {
            PublishPayload::Body(super::MessageBody::carrying(content_type, &bytes))
        }
    }

    /// Publish a message on behalf of an attacher — a browser surface's component
    /// or an authenticated remote.
    ///
    /// Runs the identical gate sequence as `publish` (`publish_core`) — the same
    /// address-shape, directory, publish grant, per-scheme ACL, and body-cap
    /// gates — differing only in the layer-1 authority source (the unified
    /// subscriber registry, keyed by the scope's registration key) and the stored
    /// principal. `System` origin: no per-conversation send budget, but the
    /// durable attach send budget (`attach_send_budgets`) bounds it in
    /// `publish_core`, so `BudgetExhausted` is a client-reachable outcome here.
    /// No `reply_to`/`delivery_deadline` — not exposed to attachers. No
    /// `deliver_after` either: an attacher's deferred publish is always a
    /// *buffered* one, and buffered publishes flush as batches, so deferral rides
    /// [`Messenger::publish_batch_from_attacher`] and never this single-frame
    /// path.
    ///
    /// `attribution` is the identity grain, and both halves are backend-validated,
    /// never client-trusted fields: `Some(instance)` stamps
    /// `surface:<slug>#<instance>` and draws that instance's budget — the caller
    /// admitted `instance` against its own declaration set before naming it here;
    /// `None` stamps the bare attacher identity and draws the attacher's own
    /// budget, for a publish the kernel or daemon itself made with no sub-identity
    /// subject.
    ///
    /// Which denials are reachable is the *route's* answer, not this function's.
    /// A surface reaches only an operator allowlist (a `[[surface.output]]`
    /// binding plus a covering `publish_acl`, both boot-validated), so
    /// `MissingSender`, `AclDenied`, `UnknownChannel` and `MalformedAddress` are
    /// broken boot invariants there and the session caller panics on them. A
    /// remote's targets are matcher-granted and runtime-provisioned, so the same
    /// outcomes are ordinary races it reports. See
    /// `AttachProfile::publish_posture`.
    pub async fn publish_from_attacher(
        &self,
        scope: AttachScope<'_>,
        attribution: Option<&str>,
        addr: &str,
        body: super::MessageBody,
        urgency: super::Urgency,
        attachments: HeldAttachments,
    ) -> PublishResult {
        self.publish_core(
            PublishOrigin::System,
            PublishPrincipal::Attach {
                scope,
                attribution,
                platform: false,
            },
            PublishRequest {
                attachments,
                ..PublishRequest::channel(addr, body, urgency)
            },
            None,
        )
        .await
    }

    /// Publish a durable (`brenn:`) platform-telemetry document on behalf of a
    /// surface: the server-constructed geometry/status snapshots and the
    /// boot/terminal status stamps.
    ///
    /// Identical to [`publish_from_attacher`] except that it is **exempt from the
    /// per-surface send budget** — every other gate (address shape, directory,
    /// `MessagingPublish` grant, `brenn_publish` ACL, body cap) applies unchanged.
    /// The exemption keeps a heartbeat-forever cadence from draining the budget
    /// that carries the surface's own error reports; it is safe because the bodies
    /// are server-constructed and size-bounded and the cadence is bounded
    /// elsewhere. With the exemption `BudgetExhausted` is unreachable here, so the
    /// caller panics on it as a broken invariant.
    ///
    /// Always the bare `surface:<slug>` kernel identity: the kernel is the party
    /// that observes the viewport and owns the mount/pump state these documents
    /// report, so there is no component whose behalf it could be acting on.
    pub async fn publish_from_surface_platform(
        &self,
        slug: &str,
        addr: &str,
        body: super::MessageBody,
        urgency: super::Urgency,
    ) -> PublishResult {
        self.publish_core(
            PublishOrigin::System,
            PublishPrincipal::Attach {
                scope: AttachScope::surface(slug),
                attribution: None,
                platform: true,
            },
            PublishRequest::channel(addr, body, urgency),
            // Server-constructed telemetry: no user gesture behind it.
            None,
        )
        .await
    }

    /// Publish a message on a `brenn:` or `ephemeral:` channel on behalf of an
    /// in-process system-substrate component (e.g. the tool executor
    /// publishing a result to a caller's `brenn:tool-results/<slug>` inbox).
    ///
    /// Runs the identical `publish_core` gate sequence as `publish` — same
    /// address-shape, directory, publish-grant, ACL and body-cap gates, the
    /// grant and ACL family being the ones for the channel's scheme
    /// (`MessagingPublish` and `brenn_publish`, or `EphemeralPublish` and
    /// `ephemeral_publish`) — differing only in the layer-1 authority source
    /// (`system_policies`, keyed by component name) and the stored principal
    /// (`for_system(component)`). `System` origin: no send budget. There is no
    /// ACL bypass — a system component publishes only where its code-built
    /// policy authorizes, exactly like every other principal.
    pub async fn publish_from_system(
        &self,
        component: &str,
        addr: &str,
        body: super::MessageBody,
        urgency: super::Urgency,
        reply_to: Option<&str>,
    ) -> PublishResult {
        self.publish_core(
            PublishOrigin::System,
            PublishPrincipal::System { component },
            PublishRequest::new(
                PublishTo::Channel {
                    address: addr,
                    options: ChannelPublishOptions {
                        reply_to,
                        ..ChannelPublishOptions::at(urgency)
                    },
                },
                body,
            ),
            // In-process substrate output; nothing here descends from a gesture.
            None,
        )
        .await
    }

    /// [`Messenger::publish_from_system`] with attachments and an optional
    /// release time.
    ///
    /// `attachments` holds every blob it names, so the publish cannot fail on
    /// them. The channel's store keeps its own holder — a ring entry's holds,
    /// or a durable row's reference — and `attachments`' holds are released
    /// when the publish returns, whatever its outcome.
    #[allow(clippy::too_many_arguments)]
    pub async fn publish_from_system_with_attachments(
        &self,
        component: &str,
        addr: &str,
        body: super::MessageBody,
        urgency: super::Urgency,
        reply_to: Option<&str>,
        deliver_after: Option<DateTime<Utc>>,
        attachments: HeldAttachments,
    ) -> PublishResult {
        self.publish_core(
            PublishOrigin::System,
            PublishPrincipal::System { component },
            PublishRequest {
                deliver_after,
                attachments,
                ..PublishRequest::new(
                    PublishTo::Channel {
                        address: addr,
                        options: ChannelPublishOptions {
                            reply_to,
                            ..ChannelPublishOptions::at(urgency)
                        },
                    },
                    body,
                )
            },
            None,
        )
        .await
    }

    /// Publish on behalf of a conversation, on any pub/sub scheme — writing its
    /// conversation record (`brenn:`) and token stream (`ephemeral:`).
    ///
    /// No bypass: runs the identical gate sequence as every other entry
    /// (`publish_core`), reaching only what the owning app's derived harness
    /// policy authorizes — its own chat subtree and nothing else.
    ///
    /// `app_slug` selects the owning app's harness policy
    /// (`AppConfig::chat_harness_policy`); the app's authored policy plays no
    /// part. `conversation_id` is stamped as the sender (`conversation:<id>`).
    ///
    /// `System` origin: no per-conversation send budget, so `BudgetExhausted` is
    /// unreachable here. No `reply_to`/`deliver_after`/`delivery_deadline` — a
    /// conversation's own output is neither a reply nor scheduled.
    pub async fn publish_from_conversation(
        &self,
        conversation_id: i64,
        app_slug: &str,
        addr: &str,
        body: super::MessageBody,
        urgency: super::Urgency,
    ) -> PublishResult {
        self.publish_core(
            PublishOrigin::System,
            PublishPrincipal::Conversation {
                id: conversation_id,
                app_slug,
            },
            PublishRequest::channel(addr, body, urgency),
            // The conversation's own record and stream. Impetus does not
            // propagate outward through the machinery's republish legs: an
            // attended turn's record must not re-arm every observer downstream.
            None,
        )
        .await
    }

    /// Draw against one attach principal's send budget — the defense-in-depth
    /// backstop on everything an attacher republishes into the server's
    /// substrate.
    ///
    /// Keyed by principal, not connection: a component's retry loop drains its own
    /// instance's bucket and leaves its siblings and the kernel's own reports
    /// able to publish, and a reconnecting session inherits the drained bucket
    /// rather than refreshing it. The bucket's admission rule is sufficiency
    /// (`brenn_lib::token_bucket`): a draw the balance does not cover whole is
    /// refused and deducts nothing, and the balance never goes negative.
    ///
    /// `unit` names what the draw is buying, for the transition warns ("durable
    /// publishes", "activation batches") — the operator reads them to tell an
    /// erroring component from a flooding one.
    ///
    /// Panics if the principal has no bucket: boot installs one per attacher and
    /// one per declared instance, so a miss is a broken boot invariant, and
    /// admitting an unbudgeted principal would be a silent hole in exactly the
    /// backstop this is.
    fn draw_attach_send_budget(&self, draw: AttachSendDraw<'_>, unit: &str) -> AttachSendVerdict {
        let AttachSendDraw {
            principal,
            channel,
            tokens,
        } = draw;
        let budgets = self
            .attach_send_budgets
            .read()
            .expect("attach_send_budgets poisoned");
        let bucket = budgets.get(principal).unwrap_or_else(|| {
            panic!(
                "draw_attach_send_budget: attach principal {principal:?} has no send budget — \
                 one is installed per attacher and per declared component instance whenever that \
                 attacher is wired, so a miss is a broken wiring invariant"
            )
        });
        match bucket
            .lock()
            .expect("attach send budget mutex poisoned")
            .try_consume_n(tokens)
        {
            TokenBucketOutcome::Granted => AttachSendVerdict::Admitted,
            TokenBucketOutcome::GrantedAfterSuppression { suppressed } => {
                warn!(
                    principal = %principal,
                    channel = channel.unwrap_or("<batch>"),
                    suppressed,
                    "attach send budget recovered; {unit} were suppressed"
                );
                AttachSendVerdict::Admitted
            }
            TokenBucketOutcome::Denied { first } => {
                if first {
                    warn!(
                        principal = %principal,
                        channel = channel.unwrap_or("<batch>"),
                        tokens,
                        "attach send budget exhausted; suppressing {unit}"
                    );
                }
                AttachSendVerdict::Denied
            }
        }
    }

    /// Draw `tokens` against an attach principal's send budget as one
    /// all-or-nothing unit — the entry point for an activation flush, which is
    /// admitted or refused whole because the batch is atomic.
    ///
    /// The caller draws once for the whole batch and then applies its entries
    /// through [`Messenger::publish_batch_from_attacher`], which does not draw
    /// again. That split is deliberate: a per-entry draw could admit a prefix of
    /// an atomic flush and refuse the rest, which is the one thing the batch
    /// contract forbids.
    ///
    /// `attribution` is the sub-identity whose activation produced the flush, or
    /// `None` for the attacher's own bare grain.
    pub fn draw_attach_send_budget_for_batch(
        &self,
        scope: AttachScope<'_>,
        attribution: Option<&str>,
        tokens: u32,
    ) -> AttachSendVerdict {
        let principal = scope.principal(attribution);
        self.draw_attach_send_budget(
            AttachSendDraw {
                principal: principal.as_str(),
                channel: None,
                tokens,
            },
            "activation batches",
        )
    }

    /// The one publish gate sequence, behind `publish`, `publish_from_attacher`,
    /// and `publish_from_system`, for every pub/sub scheme.
    ///
    /// The `principal` selects the layer-1 authority source (app vs attach vs
    /// system); every other gate is identical across arms. Where behavior
    /// differs by class it is driven by the resolved channel's
    /// [`ChannelCapabilities`](brenn_envelope::ChannelCapabilities), never by
    /// matching on the scheme at a call site: `durable` picks the commit (DB
    /// rows vs the in-memory ring) and gates the attach send budget;
    /// `transportable` decides whether a commit also fans out to attached wire
    /// receivers. Every option field a publish can carry is carried on both
    /// classes.
    ///
    /// Records the per-`(sender, kind)` denied-publish counter for every denial
    /// arm that carries a [`DenialKind`], so the counter cannot drift from the
    /// outcome. It does not log denials: it lacks the boundary context to tell
    /// an attack from a server bug, and the same arms are "impossible, panic"
    /// for the attach caller. A caller passing an attacker-influenceable
    /// address owns boundary-appropriate security signaling.
    async fn publish_core(
        &self,
        origin: PublishOrigin,
        principal: PublishPrincipal<'_>,
        request: PublishRequest<'_>,
        impetus: Option<Impetus>,
    ) -> PublishResult {
        let sender = self.principal_identity(principal);
        let result = self
            .publish_gated(origin, principal, &sender, request, impetus)
            .await;
        self.record_publish_denial(&sender, &result);
        result
    }

    /// The stored principal string for a publish, derivable before any policy
    /// lookup so a denial as early as the address gate is still attributable.
    fn principal_identity(&self, principal: PublishPrincipal<'_>) -> String {
        match principal {
            PublishPrincipal::App { slug } => ParticipantId::for_app(slug, &self.source),
            PublishPrincipal::Attach {
                scope, attribution, ..
            } => scope.principal(attribution),
            PublishPrincipal::System { component } => ParticipantId::for_system(component),
            PublishPrincipal::Conversation { id, .. } => ParticipantId::for_conversation(id),
            PublishPrincipal::DeliveryStatus { .. } => {
                return brenn_envelope::delivery::DELIVERY_STATUS_SENDER.to_owned();
            }
        }
        .as_str()
        .to_owned()
    }

    /// Draw one token from the per-(sender, channel) send-rate bucket, creating
    /// it on first use at the channel's resolved rate. Returns `true` when the
    /// publish is admitted, `false` when the rate limit refused it.
    ///
    /// The grain is deliberate: a sender's aggregate allowance is this rate
    /// times the channels its ACLs cover, and that channel set is bounded
    /// because no publisher can mint a channel to widen its own budget. Channels
    /// that are not operator-declared config are created by the server on its
    /// own initiative — a conversation's chat family at conversation creation —
    /// with no path from a publish to a creation. If peer-initiated creation is
    /// ever added, a bus-wide per-sender backstop bucket must land with it.
    ///
    /// This gate is not attach-specific — it runs on every scheme — so it
    /// reports a plain admit/deny rather than a [`AttachSendVerdict`].
    fn draw_send_rate(&self, sender: &str, channel: &super::ChannelEntry) -> bool {
        let outcome = {
            let mut buckets = self
                .send_rate_buckets
                .lock()
                .expect("messaging: send_rate_buckets lock poisoned");
            buckets
                .entry((sender.to_owned(), channel.uuid))
                .or_insert_with(|| channel.resolved_channel.send_rate.bucket())
                .try_consume()
        };
        match outcome {
            TokenBucketOutcome::Granted => true,
            TokenBucketOutcome::GrantedAfterSuppression { suppressed } => {
                warn!(
                    sender,
                    channel = %channel.address,
                    suppressed,
                    "send rate limit lifted"
                );
                true
            }
            TokenBucketOutcome::Denied { first } => {
                *self
                    .publish_rate_limited
                    .lock()
                    .expect("messaging: publish_rate_limited lock poisoned")
                    .entry(sender.to_owned())
                    .or_insert(0) += 1;
                if first {
                    warn!(sender, channel = %channel.address, "rate-limiting sender");
                }
                false
            }
        }
    }

    /// Count a denied publish under `(sender, kind)`. A no-op for results that
    /// carry no [`DenialKind`].
    fn record_publish_denial(&self, sender: &str, result: &PublishResult) {
        if let Some(kind) = result.signal_kind() {
            *self
                .publish_denied
                .lock()
                .expect("messaging: publish_denied lock poisoned")
                .entry((sender.to_owned(), kind.as_str().to_owned()))
                .or_insert(0) += 1;
        }
    }

    /// Gates 1 to 3a of a publish: every gate that decides without spending,
    /// in the publish's order. Answers what the commit needs, or the
    /// `PublishResult` that refuses. Spends nothing, writes nothing and
    /// records no denial; the caller counts a refusal. `impetus` is whether
    /// the publish claims impetus.
    ///
    /// # Panics
    ///
    /// On an oversize payload to a channel destination, or beside an
    /// attachment.
    pub(crate) fn admit(
        &self,
        principal: PublishPrincipal<'_>,
        sender: &str,
        check: &PublishCheck<'_>,
        impetus: bool,
    ) -> Result<Admission, PublishResult> {
        let PublishCheck {
            to,
            body,
            attachment_sizes,
            oversize_len,
        } = *check;
        let addr = to.address();
        if oversize_len.is_some() {
            assert!(
                matches!(to, PublishTo::Mqtt { .. }),
                "an oversize payload to {addr} names a channel destination; only an MQTT \
                 destination carries one (its refusals are MQTT refusals and its content \
                 type is checked by the MQTT admission)"
            );
            assert!(
                attachment_sizes.is_empty(),
                "an oversize payload to {addr} rides as the one attachment; the request \
                 carries others"
            );
        }
        // 1. Validate address shape, then resolve. Shape errors return
        //    `MalformedAddress`; well-formed
        //    addresses that don't resolve return `UnknownChannel`. The bare
        //    channel name (prefix stripped) is captured here for the layer-2
        //    ACL check below.
        //    An `App` principal's `to` is attacker-influenceable, so it passes the
        //    unreserved-char shape gate. A `System`-substrate publish targeting a
        //    reserved `/`-namespaced channel (`brenn:tools/*`, `brenn:tool-results/*`)
        //    legitimately needs to skip the charset shape gate, because those
        //    addresses the gate rejects — so the exemption is scoped to exactly
        //    (System principal ∧ reserved namespace): a plain prefix-strip there,
        //    the full charset gate everywhere else. System publishes to ordinary
        //    operator channels (catalog, error relay) get the same shape gate as
        //    every other principal. `directory.resolve` stays the authoritative
        //    existence check and the layer-2 ACL still gates below.
        //
        //    The scheme comes from the address itself: one ladder serves every
        //    pub/sub scheme, and the scheme is what the shape gate and the
        //    layer-2 ACL are asked about.
        //
        //    The destination's kind selects the MQTT admission, not the
        //    address's scheme. A channel destination naming `mqtt:` is refused
        //    at the shape gate, as every general entry refuses it. An MQTT
        //    destination must be an `mqtt:` topic name, refused here so a
        //    malformed address is `MalformedAddress` ahead of the layer-1
        //    grant, in the admission's order; the channel it commits to is the
        //    client's egress channel, which the admission names at layer 2.
        let (mqtt, reply_to) = match to {
            PublishTo::Mqtt { options, .. } => (Some(options), None),
            PublishTo::Channel { options, .. } => (None, options.reply_to),
        };
        let scheme = if mqtt.is_some() {
            ChannelScheme::Mqtt
        } else {
            match ChannelScheme::of(addr) {
                Some(s) => s,
                None => return Err(PublishResult::MalformedAddress(addr.to_string())),
            }
        };
        let target = if let Some(options) = mqtt {
            if parse_topic_name(addr).is_err() {
                return Err(PublishResult::MalformedAddress(addr.to_string()));
            }
            PublishTarget::Mqtt(options)
        } else {
            let reserved_system_target = matches!(principal, PublishPrincipal::System { .. })
                && addr
                    .strip_prefix(ChannelScheme::Brenn.prefix())
                    .is_some_and(brenn_lib::messaging::is_reserved_channel);
            let channel_name = if reserved_system_target {
                match addr.strip_prefix(ChannelScheme::Brenn.prefix()) {
                    Some(name) if !name.is_empty() => name,
                    _ => return Err(PublishResult::MalformedAddress(addr.to_string())),
                }
            } else {
                // A surface's session may also name a port channel one of its
                // own instances owns; every other attacher, and every other
                // name with a `/`, is held to the plain shape.
                let attacher = match principal {
                    PublishPrincipal::Attach { scope, .. } => Some(scope),
                    _ => None,
                };
                match attach_publishable_name(addr, scheme, attacher) {
                    Some(name) => name,
                    None => return Err(PublishResult::MalformedAddress(addr.to_string())),
                }
            };
            let channel = match self.directory.resolve(addr) {
                Some(c) => c,
                None => return Err(PublishResult::UnknownChannel(addr.to_string())),
            };
            PublishTarget::Bus {
                channel_name,
                channel,
            }
        };

        // AUTHZ WARNING (security-5): the per-channel sender authorization
        // (allowlist) below is live. Automation jobs store their target at
        // create time and fire later, so a policy tightened after job creation
        // must be honoured at fire time: the automation fire (`fire_one`)
        // checks the owner's grant itself, ahead of its fire cap, and this
        // ladder is the re-check of the ACL and the directory for every fire.

        // 2. Sender authority + publish authorization, resolved per principal
        //    source. Layer-1: gate on the `MessagingPublish` grant
        //    specifically — NOT `messaging_enabled()` (the participation `OR`).
        //    This is the publish/subscribe split: a
        //    `messaging_subscribe`-only sender is `MissingSender`
        //    here. Yields the policy (for the layer-2 ACL), the stored principal
        //    string, and the optional `Conversation`-origin send budget:
        //    `Some(budget)` for an app (read in the `Conversation` arm of step 5;
        //    falls back to the global default for an app with no `[app.messaging]`
        //    block), `None` for the always-`System` attach arm.
        //
        //    The grant the layer-1 gate demands follows the target's scheme:
        //    `ephemeral:` traffic is authorized by `EphemeralPublish`, `local:`
        //    by `LocalPublish`, an `mqtt:` topic by `MqttPublish`, every other
        //    pub/sub scheme by `MessagingPublish`.
        let grant = match scheme {
            ChannelScheme::Ephemeral => AppCapability::EphemeralPublish,
            ChannelScheme::Local => AppCapability::LocalPublish,
            ChannelScheme::Mqtt => AppCapability::MqttPublish,
            _ => AppCapability::MessagingPublish,
        };
        let apps = self.apps.load();
        let (policy_ref, conversation_send_budget) = match principal {
            PublishPrincipal::App { slug } => {
                let app = match resolve_publish_sender(&apps, slug, grant) {
                    Some(a) => a,
                    None => return Err(PublishResult::MissingSender),
                };
                (Arc::clone(&app.policy), Some(app.messaging_send_budget()))
            }
            PublishPrincipal::Attach { scope, .. } => {
                // Attachers are not in `self.apps`; their boot-resolved policy
                // lives in the unified `subscribers` registry, the same
                // authority the delivery-time gate reads via `subscriber_policy`.
                //
                // Keyed at the attacher grain for a component publish too: a
                // component's grants are its config-declared bindings, and boot
                // validation already proved each one is covered by the surface's
                // own ACLs. The sub-identity finer-grains attribution and budget,
                // not authority — there is no per-instance policy blob to
                // hand-maintain.
                let policy = match self
                    .targets
                    .registration(&SubscriberEntryKind::for_attach(scope))
                    .map(|r| r.policy)
                    .filter(|p| p.has_grant(grant))
                {
                    Some(p) => p,
                    None => return Err(PublishResult::MissingSender),
                };
                (
                    policy,
                    // Attach is always paired with a `System` origin (see
                    // `publish_from_attacher`), which never reads the budget below.
                    // `None` makes that pairing structural: a future `Attach` +
                    // `Conversation` misuse panics loudly at the `.expect()` in
                    // step 5 rather than silently seeding a `remaining = 0` row.
                    None,
                )
            }
            PublishPrincipal::System { component } => {
                // System components are not in `self.apps`; their code-built
                // policy lives in the unified `subscribers` registry, the same
                // authority the delivery-time gate reads via `subscriber_policy`.
                let policy = match self
                    .targets
                    .registration(&SubscriberEntryKind::System(component.to_string()))
                    .map(|r| r.policy)
                    .filter(|p| p.has_grant(grant))
                {
                    Some(p) => p,
                    None => return Err(PublishResult::MissingSender),
                };
                (
                    policy,
                    // System is always paired with a `System` origin, which never
                    // reads the budget below — same structural `None` as Attach.
                    None,
                )
            }
            PublishPrincipal::Conversation { app_slug, .. } => {
                // Authority is the app's derived harness policy, not its
                // authored one: the app's LLM holds no chat-tree grant unless an
                // operator wrote one, and this arm must not lend it any. A
                // missing app is `MissingSender`; the grant check against the
                // harness policy is defensive — the four transport grants are
                // there by construction — and a failure is a resolution bug, not
                // a quiet bypass.
                let policy = match apps
                    .get(app_slug)
                    .map(|app| Arc::clone(&app.chat_harness_policy))
                    .filter(|p| p.has_grant(grant))
                {
                    Some(p) => p,
                    None => return Err(PublishResult::MissingSender),
                };
                (
                    policy,
                    // Paired with a `System` origin (see
                    // `publish_from_conversation`), which never reads the budget
                    // below — same structural `None` as Surface and System.
                    None,
                )
            }
            PublishPrincipal::DeliveryStatus { sender: concerning } => {
                let policy = match apps
                    .iter()
                    .find(|(slug, _)| {
                        ParticipantId::for_app(slug, &self.source).as_str() == concerning
                    })
                    .map(|(_, app)| Arc::clone(&app.policy))
                    .or_else(|| {
                        let sender = ParticipantId::from_stored(concerning.to_owned());
                        if sender.is_wasm() {
                            return self.targets.policy(&SubscriberEntryKind::Wasm(
                                sender.as_wasm_slug().to_owned(),
                            ));
                        }
                        // A page's message names its instance; the authority is
                        // the surface's, at the grain every surface publish is
                        // judged.
                        if sender.is_surface() {
                            return self.targets.policy(&SubscriberEntryKind::Surface(
                                sender.as_surface_slug().to_owned(),
                            ));
                        }
                        None
                    })
                    .filter(|p| p.has_grant(grant))
                {
                    Some(p) => p,
                    // TODO(mqtt-outcome-lost-across-consumer-restart): a
                    // component a reload is restarting has no live registration
                    // here until its successor starts, so a status reported
                    // about its messages meanwhile is refused.
                    None => return Err(PublishResult::MissingSender),
                };
                (
                    policy,
                    // Paired with a `System` origin (see
                    // `publish_delivery_status`), which never reads the budget.
                    None,
                )
            }
        };
        let policy: &AppPolicy = &policy_ref;
        // Layer-2: the target scheme's per-channel publish ACL against the bare
        // channel name captured at gate 1. This is a pure in-memory policy read
        // against the already-resolved channel and runs BEFORE the budget
        // decrement / DB work, so an out-of-scope publish consumes no budget and
        // takes no lock.
        //
        // An `mqtt:` publish is decided by the MQTT admission instead: the topic
        // ACL, the client, the options and the payload, yielding the client's
        // egress channel and the transport metadata to store. `publish_acl_allows` is
        // not asked; it refuses every `mqtt:` name.
        let (channel, mqtt_admitted) = match target {
            PublishTarget::Bus {
                channel_name,
                channel,
            } => {
                if !publish_acl_allows(policy, scheme, channel_name) {
                    return Err(PublishResult::AclDenied(addr.to_string()));
                }
                (channel, None)
            }
            PublishTarget::Mqtt(options) => {
                let payload_len = match oversize_len {
                    Some(len) => Some(len),
                    None => mqtt::payload_len_of_sizes(body, attachment_sizes),
                };
                let admitted = self.admit_mqtt(policy, addr, options, payload_len)?;
                (Arc::clone(&admitted.channel), Some(admitted))
            }
        };
        // The scheme the stored message carries is its channel's: an MQTT
        // publish is a `brenn:` row on its client's egress channel.
        let envelope_type = if mqtt_admitted.is_some() {
            channel.transport_type
        } else {
            scheme
        };

        // 2a. Impetus is capability-gated, not capability-scoped: it
        //     is carried authority, meaningful on every scheme, so no channel
        //     class refuses it. What refuses it is a policy without
        //     `MintImpetus` — and the refusal is of the whole publish, never of
        //     the field alone. Stripping and accepting would turn an
        //     unauthorized claim into a silently-downgraded success, and the
        //     redemption side reads the stored field as proof the claim was
        //     authorized when it was made.
        //
        //     Placed after layer-1 and layer-2, so an unauthorized sender
        //     attaching impetus hears about its own missing grant or ACL rather
        //     than learning the channel exists. Validate-only, so it precedes
        //     both spending gates.
        //
        //     Logged here: no caller boundary reports this denial.
        if impetus && !policy.has_grant(AppCapability::MintImpetus) {
            log_component_security_event(
                SecurityEventType::ImpetusMintDenied,
                &sanitize_untrusted_str(sender, MAX_LOGGED_UNTRUSTED_BYTES),
                &format!(
                    "impetus claimed without the mint grant; publish refused whole; address={}",
                    sanitize_untrusted_str(addr, MAX_LOGGED_UNTRUSTED_BYTES)
                ),
            );
            return Err(PublishResult::ImpetusUnauthorized);
        }

        // 3. Body length.
        if let Err(e) = check_body_size(body, self.defaults.max_body_bytes) {
            return Err(PublishResult::BodyTooLarge {
                len: e.len,
                max: e.max,
            });
        }

        //    An oversize payload rides as a blob, so a messenger with no blob
        //    store cannot carry it. Validate-only: refused here, ahead of both
        //    spending gates.
        let blob_store = match oversize_len {
            Some(len) => match self.blob_store() {
                Some(store) => Some(Arc::clone(store)),
                None => {
                    return Err(PublishResult::MqttRefused(MqttRefusal::NeedsBlobStore {
                        len,
                        max_body: self.defaults.max_body_bytes,
                    }));
                }
            },
            None => None,
        };

        // 3a. Resolve reply_to (if any): shape → visibility → resolve. Shape
        //    errors return `MalformedAddress`. The visibility gate runs BEFORE
        //    resolution so an out-of-visibility reply_to fails identically
        //    whether or not the channel exists — closing the success/failure
        //    existence oracle a plain resolve would open. Visibility is the
        //    union of the sender's publish allowlist and its delivery scope:
        //    channels it could name in `to`, plus channels it could legitimately
        //    learn about as a subscriber (a reply target is a channel the sender
        //    expects to hear replies on). Out-of-scope → `AclDenied`;
        //    in-scope-but-unresolved → `UnknownChannel`.
        //
        //    Validate-only (spends no token), so it runs ahead of both spending
        //    gates below: a publish doomed by a malformed or out-of-scope
        //    reply_to costs no surface-budget and no rate token.
        //
        //    Runs after the layer-1 grant gate and the layer-2 publish ACL, and
        //    that order is load-bearing: these arms name the *reply* address, so
        //    a sender unauthorized on the publish target must meet
        //    `MissingSender`/`AclDenied` for the target first rather than an
        //    outcome that turns on whether some other channel exists.
        //
        //    Every scheme runs it. A reply address is metadata the consumer reads
        //    back — the bus routes nothing with it — so what the carrying channel
        //    is made of decides nothing here; only the target's own `brenn:`
        //    shape does.
        let reply_to_target = if let Some(rt_addr) = reply_to {
            let rt_name = match well_formed_name(rt_addr, ChannelScheme::Brenn) {
                Some(name) => name,
                None => return Err(PublishResult::MalformedAddress(rt_addr.to_string())),
            };
            let visible = reply_to_visible(policy, ChannelScheme::Brenn, rt_name, rt_addr);
            if !visible {
                return Err(PublishResult::AclDenied(rt_addr.to_string()));
            }
            match self.directory.resolve(rt_addr) {
                Some(c) => Some(store::ReplyTarget {
                    uuid: c.uuid,
                    address: c.address.clone(),
                }),
                None => return Err(PublishResult::UnknownChannel(rt_addr.to_string())),
            }
        } else {
            None
        };

        Ok(Admission {
            channel,
            envelope_type,
            mqtt: mqtt_admitted,
            conversation_send_budget,
            reply_to: reply_to_target,
            blob_store,
        })
    }

    async fn publish_gated(
        &self,
        origin: PublishOrigin,
        principal: PublishPrincipal<'_>,
        sender: &str,
        request: PublishRequest<'_>,
        impetus: Option<Impetus>,
    ) -> PublishResult {
        let PublishRequest {
            to,
            payload,
            deliver_after,
            attachments,
        } = request;
        let addr = to.address();
        // What the stored row and the feed carry beside the body. An MQTT
        // destination has none of these options; its row is stored at
        // `Normal` urgency, with no envelope reply channel and no deadline.
        let (urgency, reply_to, delivery_deadline) = match to {
            PublishTo::Channel { options, .. } => {
                (options.urgency, options.reply_to, options.delivery_deadline)
            }
            PublishTo::Mqtt { .. } => (super::Urgency::Normal, None, None),
        };

        // 1–3a. Every gate that decides without spending.
        let attachment_sizes: Vec<u64> = attachments.refs().iter().map(|(_, b)| b.size).collect();
        let Admission {
            channel,
            envelope_type,
            mqtt: mqtt_admitted,
            conversation_send_budget,
            reply_to: reply_to_target,
            blob_store,
        } = match self.admit(
            principal,
            sender,
            &PublishCheck::of(to, &payload, &attachment_sizes),
            impetus.is_some(),
        ) {
            Ok(admission) => admission,
            Err(refused) => return refused,
        };
        let (body, oversize) = match payload {
            PublishPayload::Body(body) => (body, None),
            PublishPayload::Oversize {
                bytes,
                content_type,
            } => (OVERSIZE_BODY.clone(), Some((bytes, content_type))),
        };
        let capabilities = channel.capabilities();
        let oversize = oversize.map(|(bytes, content_type)| {
            let store = blob_store.expect("admission answers a blob store for an oversize payload");
            (bytes, content_type, store)
        });

        // 3b. Attach send budget, keyed by principal — the attacher's own bare
        //     identity or one component kind on it. Every durable publish an
        //     attacher makes under its own identity (bound outputs and error
        //     reports alike) draws from the process-lifetime bucket of whichever
        //     principal made it. That keying *is* the blast-radius scoping: a
        //     component's retry loop drains its own kind's bucket, leaving its
        //     siblings and the kernel's own reports able to publish.
        //
        //     Consulted only after the ACL/scope gates *and* the body-size check,
        //     so a rejected publish (out-of-scope or oversized) costs no budget —
        //     the same rule as the conversation budget step below, which the
        //     process-lifetime, reconnect-resistant bucket makes load-bearing: an
        //     oversized-publish loop must not silently drain the budget that
        //     carries the surface's own error reports. Keyed by principal, not
        //     connection, so a reconnecting session inherits the drained bucket.
        //     The bucket emits its own first-denial / recovery transition warns,
        //     attributed to the principal.
        // Platform-origin surface telemetry (geometry/status/stamps) is exempt:
        // it skips only this step and passes every other gate. See
        // `PublishPrincipal::Attach`.
        //
        // Scoped to durable channels by capability: this bucket bounds what an
        // attacher writes into the server's *persistent* substrate, and its
        // sustained rate is sized for that (single-digit publishes per minute).
        // A non-durable channel writes nothing to disk and carries traffic
        // orders of magnitude faster; it is bounded by the per-(sender, channel)
        // send-rate gate below, which every scheme runs.
        if capabilities.durable
            && let PublishPrincipal::Attach {
                platform: false, ..
            } = principal
            && matches!(
                self.draw_attach_send_budget(
                    AttachSendDraw {
                        principal: sender,
                        channel: Some(addr),
                        tokens: 1,
                    },
                    "durable publishes"
                ),
                AttachSendVerdict::Denied
            )
        {
            return PublishResult::BudgetExhausted;
        }

        // 3c. Per-(sender, channel) send-rate gate — the one unified rate limit,
        //     on every scheme. Every validate-only gate (shape, authorization,
        //     size, reply_to) runs ahead of it, so a publish doomed by any of
        //     those costs no token. Of the two spending gates, the attach send
        //     budget (3b) is drawn first: a durable attach publish that is then
        //     rate-limited here has already spent one attach-budget token. That
        //     ordering is deliberate — the attach budget only gates durable
        //     attach writes, the common case is a publish that passes both, and
        //     a rate token refills far faster than the scarce attach budget.
        if !self.draw_send_rate(sender, &channel) {
            return PublishResult::RateLimited;
        }

        // 4a. A release time at or before now schedules nothing: the message
        //     enters retention immediately. Deciding that once, here, is what
        //     keeps the park decision single — every commit path below reads
        //     this value, so a row carries a release time iff it holds no
        //     retention position. Deciding it twice against two clock reads is
        //     how a message ends up visible on one test and parked on the other.
        let deliver_after = deliver_after.filter(|da| *da > Utc::now());

        // 5. Per-conversation send budget. It bounds what a conversation sends,
        //    not where the bytes land, so every scheme draws on it. The
        //    `UPDATE ... WHERE remaining > 0` row count is the authoritative
        //    gate; an `AutomationFire` or `System` origin has no budget and
        //    touches no row at all (no INSERT, no FK exposure).
        let remaining_budget = match origin {
            PublishOrigin::Conversation { id } => {
                let budget = conversation_send_budget.expect(
                    "Conversation origin requires a send budget — only App principals \
                     produce Conversation-origin publishes",
                );
                let conn = self.db.lock().await;
                match decrement_send_budget(&conn, id, budget) {
                    BudgetDecrement::Ok { remaining } => Some(remaining),
                    BudgetDecrement::Exhausted => return PublishResult::BudgetExhausted,
                }
            }
            PublishOrigin::AutomationFire | PublishOrigin::System => None,
        };

        // 5a. An oversize payload is written to the blob store here, after
        //     every gate that can refuse the publish, so a refused publish
        //     writes nothing. A blob the store refuses lands no message, so the
        //     budget drawn in step 5 is refunded.
        let attachments = match oversize {
            Some((bytes, content_type, store)) => {
                let content_type =
                    content_type.unwrap_or_else(|| brenn_envelope::OCTET_STREAM.to_owned());
                match payload_blob::write_payload_blob(store, Arc::new(bytes), content_type).await {
                    Ok(hold) => payload_blob::payload_attachments(hold),
                    Err(refused) => {
                        if let payload_blob::BlobRefusal::Io { reason } = &refused {
                            tracing::warn!(
                                error = %reason,
                                "blob store write failed for an MQTT payload"
                            );
                        }
                        self.refund_draw(origin, conversation_send_budget).await;
                        return PublishResult::MqttRefused(MqttRefusal::BlobRefused {
                            reason: refused.to_string(),
                        });
                    }
                }
            }
            None => attachments,
        };

        let publish_ts_ns = db::utc_to_ns(Utc::now());
        let is_mqtt = mqtt_admitted.is_some();
        // An attacher's publish into the egress namespace is a page's into a
        // port channel its own instance owns (the shape gate admits no other),
        // and lands only while the egress reader holds its position there,
        // checked with the write: a page publishing into a port channel is
        // retired before its reader gives the position up, so a missing one
        // is a host bug.
        let attach_into_port_channel = matches!(principal, PublishPrincipal::Attach { .. })
            && matches!(
                ChannelScheme::split(addr),
                Some((ChannelScheme::Brenn, name)) if super::in_the_egress_namespace(name)
            );
        // An MQTT publish's lifetime counts from when it may first be sent: its
        // release time when parked, its commit otherwise. Final here, so a
        // release rewrites nothing.
        let transport = mqtt_admitted.map(|admitted| {
            let good_from = deliver_after.unwrap_or_else(|| db::ns_to_utc(publish_ts_ns));
            super::TransportMeta::MqttPublish(admitted.transport(good_from))
        });

        // 6. Commit into the channel's retention through its store. One fork for
        //    every scheme — whether the bytes land in a table or a ring, and
        //    whether the deferred set is rows or a map, is the store's business
        //    and no caller's. The deferred cap is the store's too, so a durable
        //    schedule is refused at the same channel-wide bound a ring one is.
        channel.assert_may_hold(&body);
        let store = self.store_for(&channel);
        let attachment_refs = attachments.refs().clone();
        let message = store::NewMessage {
            source: self.source.as_ref().to_owned(),
            sender: sender.to_owned(),
            body: body.clone(),
            urgency,
            envelope_type,
            transport: transport.clone(),
            reply_to: reply_to_target,
            delivery_deadline,
            impetus,
            publish_ts_ns,
            parameters: Default::default(),
            message_id: None,
            attachments,
        };
        let (message_id, retained_seq) = match deliver_after {
            Some(release_at) => {
                // An MQTT park, like an MQTT commit, lands only while the egress
                // reader holds its position on the channel, checked with the
                // write; without one it is answered as for an unknown client.
                let parked = if is_mqtt {
                    let reader = mqtt_outbound_participant();
                    match store
                        .park_while_attached(message, release_at, &reader)
                        .await
                    {
                        Some(parked) => parked,
                        None => {
                            self.refund_draw(origin, conversation_send_budget).await;
                            return PublishResult::UnknownChannel(addr.to_string());
                        }
                    }
                } else if attach_into_port_channel {
                    let reader = mqtt_outbound_participant();
                    store
                        .park_while_attached(message, release_at, &reader)
                        .await
                        .unwrap_or_else(|| {
                            panic!(
                                "publish_core: an attacher's park into {addr:?}, whose egress \
                                 reader holds no position on it — host bug"
                            )
                        })
                } else {
                    store.park(message, release_at).await
                };
                match parked {
                    Ok(parked) => (parked.message_uuid, None),
                    Err(brenn_queue::QuotaExceeded { cap }) => {
                        // The cap is only knowable at the park, after the budget
                        // draw: a sender retrying against a full deferred set
                        // must not drain its budget without landing a message.
                        self.refund_draw(origin, conversation_send_budget).await;
                        return PublishResult::DeferredQuotaExceeded { cap };
                    }
                }
            }
            None => {
                // An MQTT commit lands only while the egress reader holds its
                // position on the channel, checked with the write: a client
                // whose channel was closed takes no row nobody would read or
                // report. The publish is then answered as for an unknown client,
                // and the budget drawn in step 5 is refunded.
                let outcome = if is_mqtt {
                    let reader = mqtt_outbound_participant();
                    match store.append_while_attached(message, &reader).await {
                        Some(outcome) => outcome,
                        None => {
                            self.refund_draw(origin, conversation_send_budget).await;
                            return PublishResult::UnknownChannel(addr.to_string());
                        }
                    }
                } else if attach_into_port_channel {
                    let reader = mqtt_outbound_participant();
                    store
                        .append_while_attached(message, &reader)
                        .await
                        .unwrap_or_else(|| {
                            panic!(
                                "publish_core: an attacher's commit into {addr:?}, whose egress \
                                 reader holds no position on it — host bug"
                            )
                        })
                } else {
                    store.append(message).await
                };
                self.enact_overflow_events(&channel, &outcome.overflow);
                (
                    outcome.committed.message_uuid,
                    Some(outcome.committed.seq.0),
                )
            }
        };

        // 7. Surface feed: hand the committed envelope to attached surface
        //    subscriptions as a row-less live delivery. After the commit —
        //    nothing is owed to a disconnected session.
        //
        //    A parked message is not fed: the feed is the wire analogue of
        //    publish-time delivery for a message that entered retention, and a
        //    parked message is not observable to any subscriber, replay, query, or
        //    feed before its release. Holding no retention position is exactly
        //    that state, so the assigned position is the condition — and it is
        //    what the fed row's wire cursor is minted from. The release sweep
        //    fans out what it moves into retention.
        //
        //    The targets are resolved here, under that condition, rather than
        //    before the commit: a parked publish would only walk the subscriber
        //    list to discard the answer. Transportability is the whole condition
        //    on the class side: a confined channel has no wire and reaches no
        //    session, and every channel that does have one is fed the same way
        //    whether its retention is a table or a ring.
        if let Some(retained_seq) = retained_seq
            && capabilities.transportable
        {
            let feed_targets = self.attached_feed_targets(&channel);
            if !feed_targets.is_empty() {
                let envelope = Arc::new(surface_feed_envelope(
                    message_id,
                    self.source.as_ref().to_owned(),
                    channel.address.clone(),
                    sender.to_owned(),
                    publish_ts_ns,
                    body,
                    reply_to.map(|s| s.to_owned()),
                    delivery_deadline,
                    deliver_after,
                    impetus,
                    urgency,
                    envelope_type,
                    transport,
                    attachment_refs,
                    PublishParameters::new(),
                ));
                self.fan_out_attach_feed(
                    &feed_targets,
                    envelope,
                    i64::try_from(retained_seq)
                        .expect("messaging: retention position out of range"),
                )
                .await;
            }
        }

        // 8. Signal the background dispatcher. All dispatch is off-stack (R1) —
        //    a parked message's release, a deadline sweep, and an immediate
        //    delivery all wake the same loop.
        self.dispatch_kick();

        PublishResult::Ok {
            message_id,
            address: channel.address.clone(),
            remaining_budget,
        }
    }

    /// The attach-shaped subscribers on a channel that a retained message is
    /// fanned out to live, resolved through the same registry and the same
    /// delivery-time ACL gate as the push targets.
    pub(crate) fn resolve_attach_feed_targets(
        &self,
        channel_address: &str,
        subscribers: &[crate::SubscriberEntry],
    ) -> Vec<AttachFeedTarget> {
        self.targets
            .attach_feed_targets(channel_address, subscribers)
    }

    /// `entry`'s attacher feed targets, or empty when no attached session holds
    /// a subscription for any of them.
    ///
    /// The empty answer is the caller's licence to skip building the
    /// owned feed envelope at all, so the two questions are asked
    /// together: a fan-out with no attached holder does nothing but allocate.
    ///
    /// The subscriber list is read from the directory here rather than taken from
    /// `entry`, and callers must ask **after** their commit. The directory is
    /// copy-on-write, so an entry resolved before a commit is a snapshot, and an
    /// attach-shaped subscriber minted between the two — a remote's first
    /// subscribe on a prefix-granted channel — is absent from it. Reading after
    /// the commit pairs with the subscribe path's mint-then-replay order and
    /// leaves no hole in either direction: an entry minted before this read is
    /// fed here, and one minted after it reads the committed row out of retention
    /// in its own replay. `entry` still answers for a channel that deprovisioned
    /// in the meantime — nothing is owed on one, and its snapshot names the
    /// subscribers the caller committed under.
    pub(crate) fn attached_feed_targets(&self, entry: &ChannelEntry) -> Vec<AttachFeedTarget> {
        let current = self.directory.resolve(&entry.address);
        let subscribers = current.as_deref().unwrap_or(entry).subscribers.as_slice();
        let targets = self.resolve_attach_feed_targets(&entry.address, subscribers);
        if targets.is_empty()
            || !self
                .router
                .any_attach_session_subscribed(&entry.address, &targets)
        {
            return Vec::new();
        }
        targets
    }

    /// Give back the send-budget unit a Conversation-origin publish drew, for
    /// a publish refused after the draw. Other origins drew nothing.
    async fn refund_draw(&self, origin: PublishOrigin, conversation_send_budget: Option<u32>) {
        if let PublishOrigin::Conversation { id } = origin {
            let budget =
                conversation_send_budget.expect("Conversation origin requires a send budget");
            let conn = self.db.lock().await;
            refund_send_budget(&conn, id, budget);
        }
    }

    /// Hand a message that has just entered retention to every attached,
    /// subscribed attacher session, as a row-less live fan-out.
    ///
    /// This is the whole of an attacher's delivery trigger. An attacher holds no
    /// position, so nothing that walks positions can name it; what reaches an
    /// attached session reaches it here, and what a detached (or queue-full)
    /// session missed it recovers from its own wire cursor at the next resume.
    ///
    /// Runs after the commit transaction's lock is released: the router touches
    /// no DB and only enqueues onto attached sessions.
    pub(crate) async fn fan_out_attach_feed(
        &self,
        targets: &[AttachFeedTarget],
        envelope: Arc<super::MessageEnvelope>,
        retained_seq: i64,
    ) {
        for target in targets {
            if !target.push_enabled {
                self.router
                    .deliver_context(&target.kind, &envelope, retained_seq)
                    .await;
                continue;
            }
            match self
                .router
                .deliver(&target.kind, &envelope, retained_seq)
                .await
            {
                // Delivered, or nothing attached and subscribed. An attacher is
                // owed nothing while away; the suffix above its cursor is what
                // it resumes to.
                Ok(_) => {}
                Err(e) => {
                    let subscriber = target.subscriber();
                    warn!(
                        subscriber = %subscriber.as_str(),
                        channel = %envelope.channel,
                        retained_seq,
                        error = %e,
                        "attacher live fan-out failed; sessions recover at their next resume"
                    );
                }
            }
        }
    }
}

/// Build the row-less envelope a just-committed message is fanned out to
/// surface sessions as. Single definition of the envelope shape shared by the
/// ad-hoc publish and both batch flush paths, so a new envelope field is wired
/// in one place rather than three.
///
/// `scheme` is the channel's own, carried verbatim: a fed envelope is
/// indistinguishable from the one a subscriber reads back out of retention, and
/// retention stamps the channel's scheme. `transport` is the metadata the
/// committed row stores, for the same reason.
#[allow(clippy::too_many_arguments)]
fn surface_feed_envelope(
    message_id: Uuid,
    source: String,
    channel: String,
    sender: String,
    publish_ts_ns: i64,
    body: super::MessageBody,
    reply_to: Option<String>,
    delivery_deadline: Option<DateTime<Utc>>,
    deliver_after: Option<DateTime<Utc>>,
    impetus: Option<Impetus>,
    urgency: Urgency,
    scheme: ChannelScheme,
    transport: Option<super::TransportMeta>,
    attachments: Attachments,
    parameters: PublishParameters,
) -> super::MessageEnvelope {
    super::MessageEnvelope {
        message_id,
        source,
        channel,
        sender,
        publish_ts: db::ns_to_utc(publish_ts_ns),
        body,
        reply_to,
        delivery_deadline,
        deliver_after,
        deferred_until: None,
        impetus,
        urgency,
        envelope_type: scheme,
        transport,
        attachments,
        parameters,
    }
}

impl Messenger {
    /// Insert one message row under a caller-owned transaction.
    ///
    /// Target-blind, like the durable store's own `append`: the row is written
    /// once and nothing per-subscriber is, because who reads it is decided by
    /// each subscriber's own position at its own read.
    ///
    /// The caller holds the DB lock (`conn` / the transaction) and commits it
    /// after all `insert_message` calls for the batch.
    ///
    /// `row.transport` is the transport metadata of a message a transport
    /// adaptor published with the payload as the body, `None` from every other
    /// path.
    ///
    /// `row.attachments` are adopted in `tx`: the caller has called
    /// [`HeldAttachments::make_durable`] on them before taking the lock, and
    /// calls [`HeldAttachments::confirm_adopted`] once `tx` commits.
    fn insert_message(
        &self,
        tx: &rusqlite::Transaction<'_>,
        channel: &Arc<super::ChannelEntry>,
        row: &MessageRow<'_>,
    ) -> InsertedMessage {
        channel.assert_may_hold(row.body);
        insert_message_in_tx(tx, channel.uuid, row)
    }
}

impl Messenger {
    /// Unified ingress entry point. Replaces `AppState::submit_event` for
    /// mqtt, webhook, and automation error-report callers.
    ///
    /// Inserts durably then signals the background dispatcher (R1). All
    /// delivery is off-stack; the dispatcher decides whether to inject into
    /// a live bridge or eager-wake a sleeping one.
    ///
    /// **No budget, no channel resolve, no sender gate** — ingress bypasses
    /// all of `publish`'s gates.
    pub async fn submit_ingress(
        &self,
        conversation_id: i64,
        app_slug: &str,
        source: &str,
        summary: &str,
        payload: &str,
        urgency: Urgency,
    ) {
        let publish_ts_ns = db::utc_to_ns(Utc::now());
        let subscriber = ParticipantId::for_conversation(conversation_id);

        // 1. Durably insert message + push (at-least-once: before any signal).
        // TODO(ingress-retirement): publish onto a real bus channel instead of
        // writing channel-less ingress rows.
        let _push_id = {
            let conn = self.db.lock().await;
            let (_message_id, push_id) = insert_ingress_message(
                &conn,
                &subscriber,
                app_slug,
                source,
                summary,
                payload,
                urgency,
                publish_ts_ns,
            );
            push_id
        };

        // 2. Signal the background dispatcher. All dispatch is off-stack (R1).
        self.dispatch_kick();
    }
}

/// One buffered publish from a WASM activation. `channel_address` is the
/// resolved bus channel (attenuation already enforced at the ports import);
/// `body` is the message payload.
pub struct WasmPublish<'a> {
    pub channel_address: &'a str,
    pub body: super::MessageBody,
    /// Sender urgency intent for this publish.
    pub urgency: super::Urgency,
    /// Reply channel address, set only for async tool-call requests (the caller's
    /// result inbox `brenn:tool-results/<slug>`). `None` for ordinary port
    /// publishes. Host-resolved to a channel reference at flush; the address must
    /// resolve in the directory (a miss is a host-wiring bug, not attacker input).
    pub reply_to: Option<&'a str>,
    /// Requested release time for a deferred publish (`ports.publish-deferred`),
    /// or `None` for an immediate one. A value in the future parks the message
    /// until it; a past/absent value commits immediately. Mutually exclusive with
    /// `reply_to` in practice (tool requests never defer).
    pub deliver_after: Option<DateTime<Utc>>,
    /// The blobs the message names, held by the caller for the whole flush.
    /// The channel's store takes its own holder: a durable row adopts them, a
    /// ring entry keeps a clone of the holds.
    pub attachments: &'a HeldAttachments,
    /// The id to commit the message under, minted at the call where the
    /// component was answered one; `None` lets the store mint it.
    pub message_id: Option<Uuid>,
    /// The per-publish parameters, carried on the envelope; empty for a
    /// publish that gave none.
    pub parameters: PublishParameters,
    /// `Some` for an MQTT publish, and for a publish on a port typed to MQTT
    /// that stated an option; `None` for every other publish.
    pub mqtt: Option<WasmMqtt<'a>>,
}

/// What a component's publish states about MQTT.
pub enum WasmMqtt<'a> {
    /// An MQTT publish: `channel_address` is the client's egress channel, and
    /// the committed row carries this as its `MqttPublish` transport.
    Publish(WasmMqttPublish<'a>),
    /// The options a publisher on a port typed to MQTT stated, at least one:
    /// `channel_address` is a port channel, and the committed row carries
    /// these as its `MqttPortPublish` transport.
    Port(MqttPortOptions),
}

/// Where a component's MQTT publish goes and how, as admitted at the call by
/// [`Messenger::admit_mqtt`].
pub struct WasmMqttPublish<'a> {
    pub client: &'a str,
    pub topic: &'a str,
    pub options: MqttPublishOptions,
    /// The bare reply topic the admission answered for `options.reply_to`.
    pub response_topic: Option<&'a str>,
}

/// Panic unless `publish` is a well-formed entry for the egress namespace: an
/// MQTT entry is aimed at its own client's egress channel, names the message
/// id the component was answered, carries no envelope `reply_to`, release
/// time or attachment, states a response topic exactly when it states an MQTT
/// `reply_to`, and names a `brenn:` channel as any `status_to`; an entry
/// stating port options states at least one and aims at a port channel; an
/// entry with no MQTT member aims at no egress channel but a port channel.
fn assert_wasm_egress_entry(consumer_slug: &str, publish: &WasmPublish<'_>) {
    let addr = publish.channel_address;
    let on_port_channel = || {
        matches!(
            ChannelScheme::split(addr),
            Some((ChannelScheme::Brenn, name)) if super::mqtt_port_channel(name).is_some()
        )
    };
    match &publish.mqtt {
        Some(WasmMqtt::Publish(mqtt)) => {
            let expected = super::mqtt_egress_address(mqtt.client);
            assert!(
                addr == expected,
                "publish_from_wasm: MQTT entry for client {:?} aimed at {addr:?}, not \
                 {expected:?} (slug={consumer_slug})",
                mqtt.client
            );
            assert!(
                publish.message_id.is_some(),
                "publish_from_wasm: MQTT entry for {addr:?} carries no message id; the \
                 component was answered one at the call (slug={consumer_slug})"
            );
            assert!(
                publish.reply_to.is_none()
                    && publish.deliver_after.is_none()
                    && publish.attachments.is_empty(),
                "publish_from_wasm: MQTT entry for {addr:?} carries a reply_to, a release \
                 time or an attachment (slug={consumer_slug})"
            );
            assert!(
                mqtt.options.reply_to.is_some() == mqtt.response_topic.is_some(),
                "publish_from_wasm: MQTT entry for {addr:?} states reply_to {:?} with response \
                 topic {:?} (slug={consumer_slug})",
                mqtt.options.reply_to,
                mqtt.response_topic
            );
            if let Some(status_to) = mqtt.options.status_to.as_deref() {
                assert!(
                    ChannelScheme::of(status_to) == Some(ChannelScheme::Brenn),
                    "publish_from_wasm: MQTT entry for {addr:?} names status_to {status_to:?}, \
                     not a `brenn:` channel (slug={consumer_slug})"
                );
            }
        }
        Some(WasmMqtt::Port(options)) => {
            assert!(
                !options.is_empty(),
                "publish_from_wasm: an entry for {addr:?} states port options and none is \
                 stated (slug={consumer_slug})"
            );
            assert!(
                on_port_channel(),
                "publish_from_wasm: an entry stating port options {options:?} aimed at \
                 {addr:?}, which is no port channel (slug={consumer_slug})"
            );
        }
        None => {
            let off_limits = matches!(
                ChannelScheme::split(addr),
                Some((ChannelScheme::Brenn, name)) if super::in_the_egress_namespace(name)
            ) && !on_port_channel();
            assert!(
                !off_limits,
                "publish_from_wasm: a non-MQTT entry aimed at the egress channel {addr:?}, \
                 which is no port channel (slug={consumer_slug})"
            );
        }
    }
}

impl Messenger {
    /// Flush a WASM activation's buffered publishes atomically.
    ///
    /// Host-originated: no budget gate, no sender gate, no body-size gate
    /// (all enforced at the WASM ports import). Panics on any DB error or
    /// unresolvable channel address (boot-validated; a miss is a host-internal bug).
    ///
    /// All messages in the batch are inserted in one transaction and committed
    /// together. A panic mid-flush unwinds through the `Transaction` Drop
    /// guard, rolling back — none of the batch is visible: a flush lands
    /// whole or not at all.
    ///
    /// Each publish carries its own urgency: port-configured default (for `publish`)
    /// or guest-supplied (for `publish-with-urgency`).
    ///
    /// An entry naming a `message_id` commits under it, on either substrate;
    /// its `parameters` ride on the committed envelope.
    ///
    /// An MQTT entry (`mqtt` is `WasmMqtt::Publish`) was admitted at the call and draws no send
    /// rate here: it commits to its client's egress channel with `MqttPublish`
    /// transport metadata whose expiry counts from the row's own timestamp,
    /// carrying its `status_to` and its response topic, under the id minted at
    /// the call, in the same transaction and timestamp sequence as the batch's
    /// other durable entries. Panics on an MQTT entry not aimed at its
    /// client's egress channel, carrying an envelope `reply_to`, a release
    /// time or an attachment, stating a response topic without an MQTT
    /// `reply_to` or the reverse, or naming a `status_to` outside `brenn:`, on
    /// a non-MQTT entry aimed at an egress channel that is no port channel,
    /// and on any entry committed to an egress channel whose reader holds no
    /// position on it.
    ///
    /// Attachments of a durable entry are synced before the database lock is
    /// taken, adopted with the entry's row, and confirmed after the commit; an
    /// entry the deferred cap refuses adopts nothing, and a blob only it named
    /// is deleted when the caller drops its holds. A ring entry's attachments
    /// are neither synced nor adopted: the ring keeps the holds. A panic
    /// mid-flush leaves the blobs adopted in the rolled-back transaction to the
    /// next reap.
    // TODO(tool-request-body-not-held-to-max-body-bytes): a tool request's
    // body is held only to the guest import's arguments cap, not to
    // `max_body_bytes`.
    pub async fn publish_from_wasm(&self, consumer_slug: &str, publishes: &[WasmPublish<'_>]) {
        if publishes.is_empty() {
            return;
        }

        info!(
            consumer_slug = consumer_slug,
            publish_count = publishes.len(),
            "publish_from_wasm: flushing WASM activation publishes"
        );

        let sender = super::ParticipantId::for_wasm(consumer_slug)
            .as_str()
            .to_owned();
        let source = self.source.as_ref();
        // One clock read for the whole flush's park-vs-immediate decisions, so
        // every entry in the batch is judged against the same instant.
        let flush_now = Utc::now();

        // Deferred durable attacher feeds: built under the lock, fanned out
        // after it is released.
        let mut surface_feeds: Vec<(Arc<super::MessageEnvelope>, i64, Vec<AttachFeedTarget>)> =
            Vec::new();
        // Non-durable outputs: recorded in call order, committed to their stores
        // after the durable transaction commits and its lock is released. The
        // third element is the release time for a deferred entry (`Some` parks,
        // `None` enters retention immediately).
        let mut nondurable_pending: Vec<(
            Arc<super::ChannelEntry>,
            store::NewMessage,
            Option<DateTime<Utc>>,
        )> = Vec::new();
        // Schedules the deferred cap refused, on either substrate. Reported
        // after the lock is released so the durable transaction is not held
        // across the logging.
        let mut refused: Vec<(String, u64)> = Vec::new();
        // The attachments of every durable entry inserted, confirmed once the
        // transaction has committed. An entry the deferred cap refused is not
        // here: nothing adopted its blobs.
        let mut adopted: Vec<&HeldAttachments> = Vec::new();

        for publish in publishes {
            assert_wasm_egress_entry(consumer_slug, publish);
        }

        // Sync the blobs a durable row will name before the lock. A ring entry's blobs stay unsynced.
        for publish in publishes {
            if publish.attachments.is_empty() {
                continue;
            }
            let channel_addr = publish.channel_address;
            let entry = self.directory.resolve(channel_addr).unwrap_or_else(|| {
                panic!(
                    "publish_from_wasm: channel {channel_addr:?} not in directory — \
                     boot validation should have caught this (slug={consumer_slug})"
                )
            });
            if entry.capabilities().durable {
                publish.attachments.make_durable();
            }
        }

        {
            let conn = self.db.lock().await;
            let tx = conn
                .unchecked_transaction()
                .expect("publish_from_wasm: begin tx");

            // Per-flush memoization of the attacher-feed resolution, resolved and
            // committed under one held DB lock. That is what makes a snapshot safe
            // here where it is not on the single-publish path: a durable replay
            // read takes the same lock, so a subscriber minting its directory
            // entry either finishes its replay before this lock is taken — and is
            // in the resolution below — or starts it after the commit, and reads
            // the committed rows itself. The dominant case is all publishes
            // targeting one channel.
            let mut targets_cache: HashMap<&str, ResolvedChannelTargets> = HashMap::new();
            // Egress channels this flush has found the egress reader's position
            // on, under the held transaction.
            let mut egress_in_service: HashSet<&str> = HashSet::new();

            // Monotonic publish_ts_ns assignment: each message gets
            // max(prev_ts + 1, now) to guarantee strictly increasing timestamps
            // within the activation (call-order visibility contract).
            let mut prev_ts: Option<i64> = None;

            for publish in publishes {
                let channel_addr = publish.channel_address;
                let entry = self.directory.resolve(channel_addr).unwrap_or_else(|| {
                    panic!(
                        "publish_from_wasm: channel {channel_addr:?} not in directory — \
                         boot validation should have caught this (slug={consumer_slug})"
                    )
                });

                // Resolve the optional reply_to address to the target it names.
                // Host-resolved (the guest never named it — `queue_async` derived
                // the caller's own inbox), so an unresolvable address is a
                // host-wiring bug, not attacker input: fail fast. Resolved for
                // both substrates here: a reply address is metadata either
                // retention carries.
                let reply_to_target = publish.reply_to.map(|addr| {
                    let target = self.directory.resolve(addr).unwrap_or_else(|| {
                        panic!(
                            "publish_from_wasm: reply_to channel {addr:?} not in directory \
                             — boot validation should have caught this (slug={consumer_slug})"
                        )
                    });
                    store::ReplyTarget {
                        uuid: target.uuid,
                        address: target.address.clone(),
                    }
                });

                // Non-durable: skip the durable transaction machinery; ring
                // append is deferred to after the lock.
                if !entry.capabilities().durable {
                    // Unreachable while `assert_wasm_egress_entry` holds: an
                    // MQTT entry targets its client's `brenn:` egress address
                    // and an entry stating port options a port channel, both
                    // durable channels.
                    assert!(
                        publish.mqtt.is_none(),
                        "publish_from_wasm: MQTT entry for {channel_addr:?} on a non-durable \
                         channel (slug={consumer_slug})"
                    );
                    entry.assert_may_hold(&publish.body);
                    let scheme = ChannelScheme::of(channel_addr).unwrap_or_else(|| {
                        panic!(
                            "publish_from_wasm: channel {channel_addr:?} carries no scheme prefix \
                             (slug={consumer_slug})"
                        )
                    });
                    let release = publish.deliver_after.filter(|da| *da > flush_now);
                    let message = store::NewMessage {
                        source: source.to_owned(),
                        sender: sender.clone(),
                        body: publish.body.clone(),
                        urgency: publish.urgency,
                        envelope_type: scheme,
                        transport: None,
                        reply_to: reply_to_target,
                        delivery_deadline: None,
                        impetus: None,
                        publish_ts_ns: db::utc_to_ns(Utc::now()),
                        parameters: publish.parameters.clone(),
                        message_id: publish.message_id,
                        attachments: publish.attachments.clone(),
                    };
                    nondurable_pending.push((entry, message, release));
                    continue;
                }

                let (channel, feed_targets) =
                    targets_cache.entry(channel_addr).or_insert_with(|| {
                        let feed = self.resolve_attach_feed_targets(
                            &entry.address,
                            entry.subscribers.as_slice(),
                        );
                        (entry.clone(), feed)
                    });

                // An egress row is read and reported only from the reader's
                // position; one written with no position on the channel would
                // be answered committed and never handed or reported. A
                // consumer publishing into an egress channel is retired before
                // that channel's reader gives up its position, so reaching this
                // without one is a host bug.
                let into_egress = matches!(
                    ChannelScheme::split(channel_addr),
                    Some((ChannelScheme::Brenn, name)) if super::in_the_egress_namespace(name)
                );
                if into_egress && egress_in_service.insert(channel_addr) {
                    let reader = mqtt_outbound_participant();
                    assert!(
                        db::load_subscriber_cursor(&tx, channel.uuid, &reader).is_some(),
                        "publish_from_wasm: entry for {channel_addr:?}, whose egress reader \
                         holds no position on it; a consumer publishing into an egress channel \
                         is retired before its reader gives the position up \
                         (slug={consumer_slug})"
                    );
                }

                let now_ns = db::utc_to_ns(Utc::now());
                let publish_ts_ns = match prev_ts {
                    None => now_ns,
                    Some(prev) => std::cmp::max(prev + 1, now_ns),
                };
                prev_ts = Some(publish_ts_ns);

                let release = publish.deliver_after.filter(|da| *da > flush_now);
                // Refused → the schedule is dropped and the flush carries on, the
                // same answer the non-durable arm below gives.
                if release.is_some()
                    && let Some(cap) = db::deferred_cap_refusal(
                        &tx,
                        channel.uuid,
                        channel.resolved_channel.retain_depth,
                    )
                {
                    refused.push((channel.address.clone(), cap));
                    continue;
                }
                let transport = publish.mqtt.as_ref().map(|stated| match stated {
                    WasmMqtt::Publish(m) => {
                        super::TransportMeta::MqttPublish(mqtt::mqtt_transport(
                            m.client,
                            m.topic,
                            &m.options,
                            m.response_topic,
                            db::ns_to_utc(publish_ts_ns),
                        ))
                    }
                    WasmMqtt::Port(options) => super::TransportMeta::MqttPortPublish(*options),
                });
                let inserted = self.insert_message(
                    &tx,
                    channel,
                    &MessageRow {
                        message_id: publish.message_id,
                        source,
                        sender: &sender,
                        body: &publish.body,
                        urgency: publish.urgency,
                        envelope_type: ChannelScheme::Brenn,
                        reply_to_uuid: reply_to_target.as_ref().map(|target| target.uuid),
                        delivery_deadline: None,
                        deliver_after: release,
                        impetus: None,
                        transport: transport.as_ref(),
                        attachments: publish.attachments,
                        parameters: &publish.parameters,
                        publish_ts_ns,
                    },
                );
                adopted.push(publish.attachments);
                // A parked message is not observable before release, so it must
                // not be fed now.
                if release.is_none()
                    && !feed_targets.is_empty()
                    && self
                        .router
                        .any_attach_session_subscribed(&channel.address, feed_targets)
                {
                    surface_feeds.push((
                        Arc::new(surface_feed_envelope(
                            inserted.uuid,
                            source.to_owned(),
                            channel.address.clone(),
                            sender.clone(),
                            publish_ts_ns,
                            publish.body.clone(),
                            publish.reply_to.map(|s| s.to_owned()),
                            None,
                            None,
                            None,
                            publish.urgency,
                            ChannelScheme::Brenn,
                            transport,
                            publish.attachments.refs().clone(),
                            publish.parameters.clone(),
                        )),
                        inserted.retained_seq.expect(
                            "publish: an unparked durable message holds a retention position",
                        ),
                        feed_targets.clone(),
                    ));
                }
            }

            tx.commit().expect("publish_from_wasm: commit tx");
            for attachments in adopted {
                attachments.confirm_adopted();
            }
            debug!(
                consumer_slug = consumer_slug,
                publish_count = publishes.len(),
                "publish_from_wasm: batch committed"
            );
        }

        // Durable attacher feeds, fanned out after the lock is released.
        for (envelope, seq, targets) in surface_feeds {
            self.fan_out_attach_feed(&targets, envelope, seq).await;
        }

        // No memoized targets on this half, unlike the durable one above: the
        // ring append holds no DB lock, so a resolution taken before it can miss
        // a directory entry minted in between and owe the row to nobody. Targets
        // are asked after each append instead, which is the ordering
        // `attached_feed_targets` documents — at the price of copying the fed
        // fields before the append whether or not anyone turns out to hold the
        // channel, since the append consumes the message.
        for (entry, message, release) in nondurable_pending {
            let store = self.store_for(&entry);
            match release {
                Some(release_at) => {
                    if let Err(brenn_queue::QuotaExceeded { cap }) =
                        store.park(message, release_at).await
                    {
                        refused.push((entry.address.clone(), cap));
                    }
                }
                None => {
                    // A fed envelope is indistinguishable from the one a
                    // subscriber reads back out of retention, so it carries the
                    // reply address the ring is about to retain.
                    let body = message.body.clone();
                    let sender = message.sender.clone();
                    let publish_ts_ns = message.publish_ts_ns;
                    let urgency = message.urgency;
                    let scheme = message.envelope_type;
                    let reply_to = message
                        .reply_to
                        .as_ref()
                        .map(|target| target.address.clone());
                    let attachment_refs = message.attachments.refs().clone();
                    let parameters = message.parameters.clone();
                    let outcome = store.append(message).await;
                    self.enact_overflow_events(&entry, &outcome.overflow);
                    let feed_targets = self.attached_feed_targets(&entry);
                    if !feed_targets.is_empty() {
                        let envelope = Arc::new(surface_feed_envelope(
                            outcome.committed.message_uuid,
                            source.to_owned(),
                            entry.address.clone(),
                            sender,
                            publish_ts_ns,
                            body,
                            reply_to,
                            None,
                            None,
                            None,
                            urgency,
                            scheme,
                            None,
                            attachment_refs,
                            parameters,
                        ));
                        self.fan_out_attach_feed(
                            &feed_targets,
                            envelope,
                            i64::try_from(outcome.committed.seq.0)
                                .expect("messaging: retention position out of range"),
                        )
                        .await;
                    }
                }
            }
        }

        // Deferred-cap refusals from both substrates, reported once the durable
        // lock is released. A flush has no error channel back to the guest, so a
        // refused schedule is logged and counted (a dropped schedule is a
        // component that never wakes again — a health check can read the
        // counter) and the schedule is gone.
        //
        // TODO(deferred-flush-drop-signal): surface the drop on the consumer's
        // error-report path rather than only the host log. The surface batch
        // flush ends in the twin of this loop, reporting its own refusals under
        // its own identity fields; one signal path serves both, so the two loops
        // move together.
        for (channel, cap) in refused {
            self.record_dropped_deferred(consumer_slug, &channel);
            warn!(
                consumer_slug = consumer_slug,
                channel = channel.as_str(),
                cap,
                "publish_from_wasm: deferred publish dropped — channel deferred set at its \
                 retain_depth cap"
            );
        }

        self.dispatch_kick();
    }
}

/// One entry of an attacher's flush. `channel_address` is the address the
/// caller already admitted against its own authority (a surface's boot-resolved
/// bound output, a remote's matcher-granted target); `urgency` is already the
/// per-call override or the port's configured default, resolved by the caller
/// from the *server's* output map.
pub struct AttachBatchPublish<'a> {
    pub channel_address: &'a str,
    pub body: super::MessageBody,
    pub urgency: super::Urgency,
    /// This entry's publish timestamp, assigned by the caller in call order
    /// across the whole flush — so call order is visible across the class
    /// boundary and not merely within each substrate. Nanosecond precision; the
    /// durable row persists it verbatim as `publish_ts_ns`.
    pub publish_ts_ns: i64,
    /// When set, park this entry until then instead of committing it into
    /// retention.
    ///
    /// **Already judged against the flush's single clock read**: the caller reads
    /// the clock once for the whole flush and passes `None` for a time that has
    /// already passed, so every entry of one flush — both substrates — decides
    /// park-vs-immediate against the same instant. This entry point re-reads no
    /// clock and re-compares nothing.
    pub deliver_after: Option<DateTime<Utc>>,
    /// The blobs this entry's message names, held by the caller until the
    /// batch returns.
    pub attachments: &'a HeldAttachments,
    /// The id the message commits under, or `None` for one minted here. A
    /// supplied id that already names a message refuses the batch.
    pub message_id: Option<Uuid>,
    /// The publisher's port parameters, carried on the row and the envelope.
    pub parameters: PublishParameters,
    /// The options a publisher on a port typed to MQTT stated, at least one,
    /// committed as the row's `MqttPortPublish` transport; the entry is then
    /// aimed at a port channel.
    pub mqtt: Option<MqttPortOptions>,
}

impl Messenger {
    /// Apply one attacher's flush, whatever mix of channels it names — in call
    /// order, each entry at its own urgency and its caller-assigned timestamp.
    ///
    /// **Where a message lands is decided here, not by the caller.** The batch
    /// arrives as one list; the channel's own capabilities put each entry in a
    /// table or a ring, exactly as they do for a single publish. The durable
    /// entries commit first, as one transaction, then the non-durable ones; call
    /// order holds within each, and nothing is promised between them beyond the
    /// stamps below — a shared commit instant was never the guarantee.
    ///
    /// **Stamps arrive assigned, not minted here.** The caller stamps the whole
    /// flush monotonically in call order in one pass, so the ordering contract
    /// holds across the class boundary; a stamp minted inside this transaction
    /// could only order the durable half against itself.
    ///
    /// The all-or-nothing guarantee is the point: an activation's publishes were
    /// buffered and released together by the kernel's flush-on-ok rule, so a
    /// partially-applied batch would publish a state no component ever asked to
    /// exist. A panic mid-batch unwinds through the `Transaction` drop guard and
    /// rolls the whole thing back.
    ///
    /// **The send budget is not drawn here** — the caller draws once for the whole
    /// batch via [`Messenger::draw_attach_send_budget_for_batch`] before calling,
    /// because a per-entry draw could refuse the tail of an atomic flush.
    ///
    /// **`posture` decides what an entry the server cannot publish means.** Under
    /// [`MissingChannelPosture::Invariant`] — a surface, whose outputs are
    /// boot-declared — directory existence and ACL coverage are boot-static, so a
    /// miss is the server disagreeing with itself and panics. Under
    /// [`MissingChannelPosture::Race`] — a remote, whose targets are
    /// matcher-granted and provisioned at runtime — the entry is dropped, warned
    /// about, and counted in the return value, and the rest of the flush carries
    /// on. Every other gate panics under both: address shape and the body cap are
    /// caller-validated, and the caller has already answered its client a
    /// violation for every client-reachable way to name something else.
    ///
    /// **Caller precondition, unchecked here: `attribution`, when set, must be a
    /// declared instance's name.** It is interpolated straight into the sender
    /// identity (`surface:<slug>#<attribution>`), and nothing below re-derives or
    /// re-admits it — this entry point deliberately draws no budget (see above),
    /// so there is no lookup left to catch a fabricated name. A caller that skips
    /// the declaration check commits durable rows under a sub-identity no operator
    /// declared, which is the one attribution the surface identity model exists to
    /// make impossible. `None` is the attacher's own bare identity and needs no
    /// admission — it is the identity a caller already has. Any caller owes the
    /// admission check against the boot-resolved declaration set.
    ///
    /// **Deferral is per-entry and its refusal is not an error.** An entry
    /// carrying a release time is parked against the channel's own
    /// `retain_depth` cap — inside the same transaction for a durable channel,
    /// at the store for a ring one — and until it releases it holds no retention
    /// position, so nothing observes it. An entry the cap refuses has its
    /// *schedule* dropped: nothing stored, a warn naming the channel and the cap,
    /// a counter, and the rest of the batch carries on. Aborting instead would
    /// discard entries the component published unconditionally over one it merely
    /// scheduled, and a post-activation flush has no error channel back to the
    /// guest to carry either outcome.
    ///
    /// **Attachments are stored with their entry.** A durable entry's blobs are
    /// synced before the database lock is taken, adopted with the entry's row,
    /// and confirmed after the commit. A ring entry's blobs are neither synced
    /// nor adopted: the ring keeps the holds. An entry that publishes nothing
    /// adopts nothing, and a blob only it named is deleted when the caller drops
    /// its holds. A panic mid-batch leaves the blobs adopted in the rolled-back
    /// transaction to the next reap.
    ///
    /// **A supplied `message_id` must name no message the store holds.** The
    /// durable half looks every supplied id of its entries up inside its
    /// transaction, before its first insert; one that exists rolls the
    /// transaction back and the batch answers `Err` with nothing applied. A
    /// ring refuses a supplied id its window or parked set holds, under its own
    /// lock; that refusal comes after the durable half committed, so the
    /// batch answers `Err` with the durable entries and the ring entries before
    /// it applied, and the ring entries after it not attempted. The caller
    /// owes distinct ids within the batch.
    ///
    /// Panics on an entry stating MQTT options that is not aimed at a port
    /// channel, or that states none.
    ///
    /// Returns the number of entries that published nothing — a schedule the
    /// deferred cap refused, or (under [`MissingChannelPosture::Race`]) a target
    /// that was gone — so the caller counts as published only what published.
    pub async fn publish_batch_from_attacher(
        &self,
        scope: AttachScope<'_>,
        attribution: Option<&str>,
        publishes: &[AttachBatchPublish<'_>],
        posture: MissingChannelPosture,
    ) -> Result<usize, DuplicateMessageId> {
        if publishes.is_empty() {
            return Ok(0);
        }
        let slug = scope.slug;
        let route = scope.kind.as_str();

        // Layer-1, once per batch: the attacher's boot-resolved policy, keyed at
        // the attacher grain for a component publish exactly as `publish_core`
        // does — a component's grants *are* its config-declared bindings, which
        // boot proved covered by the surface's own ACLs. Which grant each entry
        // needs is its channel's scheme's business, checked per entry below.
        let policy_arc = self
            .targets
            .registration(&SubscriberEntryKind::for_attach(scope))
            .map(|r| r.policy)
            .unwrap_or_else(|| {
                panic!(
                    "publish_batch_from_attacher: {route} {slug:?} has no registered policy — an \
                     admitted publish target implies one, so this is a broken boot invariant"
                )
            });
        let policy: &brenn_lib::access::AppPolicy = &policy_arc;

        let sender_id = scope.principal(attribution);
        let sender = sender_id.as_str().to_owned();
        let source = self.source.as_ref();

        info!(
            route,
            attacher = %slug,
            principal = %sender,
            publish_count = publishes.len(),
            "publish_batch_from_attacher: applying flush"
        );

        // Targets that vanished between the caller's admission and this call.
        // Only reachable under `Race`; the `Invariant` arm panics in the loop.
        //
        // Sanitized on the way in, not at the warn below: under `Race` the
        // caller admitted the address against a *matcher*, and a prefix matcher
        // admits whatever follows the prefix — including bytes that would forge
        // lines in the operator's log. An address that never resolved is client
        // input and nothing else.
        let mut vanished: Vec<String> = Vec::new();
        // The split is the channel's, not the caller's: the target's
        // capabilities decide whether its entry belongs in the transaction
        // below or on a ring.
        let mut durable: Vec<(&AttachBatchPublish<'_>, Arc<ChannelEntry>)> = Vec::new();
        let mut nondurable: Vec<(&AttachBatchPublish<'_>, Arc<ChannelEntry>)> = Vec::new();
        for publish in publishes {
            let addr = publish.channel_address;
            if let Some(options) = &publish.mqtt {
                assert!(
                    !options.is_empty(),
                    "publish_batch_from_attacher: an entry for {addr:?} of {route} {slug:?} \
                     states port options and none is stated"
                );
                let on_port_channel = matches!(
                    ChannelScheme::split(addr),
                    Some((ChannelScheme::Brenn, name)) if super::mqtt_port_channel(name).is_some()
                );
                assert!(
                    on_port_channel,
                    "publish_batch_from_attacher: an entry of {route} {slug:?} stating port \
                     options {options:?} aimed at {addr:?}, which is no port channel — the \
                     caller admits options only on a typed port, and boot binds every typed \
                     port to MQTT"
                );
            }
            let Some(channel) = self.directory.resolve(addr) else {
                match posture {
                    MissingChannelPosture::Race => {
                        vanished.push(sanitize_untrusted_str(addr, MAX_LOGGED_UNTRUSTED_BYTES));
                        continue;
                    }
                    MissingChannelPosture::Invariant => panic!(
                        "publish_batch_from_attacher: bound output {addr:?} of {route} {slug:?} is \
                         not in the directory — boot validation proves every bound output exists, \
                         so this is a broken boot invariant"
                    ),
                }
            };
            // Under `Race` the ACL is re-read here, ahead of both halves, so the
            // asserts below stay the boot-invariant statements they are for a
            // surface: a runtime-provisioned target can lose coverage the same
            // way it can vanish, and an atomic flush must not die on either.
            if posture == MissingChannelPosture::Race {
                let (scheme, name) = ChannelScheme::split(&channel.address)
                    .expect("a directory entry's address always carries its scheme");
                if !publish_acl_allows(policy, scheme, name) {
                    vanished.push(sanitize_untrusted_str(addr, MAX_LOGGED_UNTRUSTED_BYTES));
                    continue;
                }
            }
            if channel.capabilities().durable {
                durable.push((publish, channel));
            } else {
                nondurable.push((publish, channel));
            }
        }

        // Deferred durable attacher feeds: built under the lock, fanned out
        // after release. See `publish_from_wasm`.
        let mut surface_feeds: Vec<(Arc<super::MessageEnvelope>, i64, Vec<AttachFeedTarget>)> =
            Vec::new();
        // Schedules the deferred cap refused, warned about after the lock is
        // released so the transaction is not held across the logging.
        let mut refused: Vec<(String, u64)> = Vec::new();
        // The attachments of every durable entry inserted, confirmed once the
        // transaction has committed.
        let mut adopted: Vec<&HeldAttachments> = Vec::new();

        // Sync the blobs a durable row will name before the lock.
        for (publish, _) in &durable {
            if !publish.attachments.is_empty() {
                publish.attachments.make_durable();
            }
        }

        {
            let conn = self.db.lock().await;
            let tx = conn
                .unchecked_transaction()
                .expect("publish_batch_from_attacher: begin tx");

            // Per-batch memoization of the surface-feed resolution, as in
            // `publish_from_wasm` and safe for the reason stated there: resolution
            // and commit share one held DB lock, which a durable replay read also
            // takes. The dominant case is a batch fanning one port.
            //
            // `None` memoizes a target that left the directory while this flush
            // waited on the DB lock — deprovisioning runs under that same lock, so
            // the gap between the pre-pass above and this transaction is as wide as
            // the wait. Under `Race` those entries join `vanished`; under
            // `Invariant` the resolve panics as it always did. The entry the row is
            // written against is the pre-pass's, so a target's identity and caps
            // cannot change under a half-applied batch.
            let mut targets_cache: HashMap<&str, Option<Vec<AttachFeedTarget>>> = HashMap::new();

            // Every supplied id, looked up before the first insert under the
            // lock the inserts hold, so two batches racing one id cannot both
            // pass. Returning drops `tx`, which rolls back.
            for (publish, _) in &durable {
                if let Some(id) = publish.message_id
                    && db::message_uuid_exists(&tx, id)
                {
                    return Err(DuplicateMessageId(id));
                }
            }

            for (publish, channel) in &durable {
                let addr = publish.channel_address;
                let cached = targets_cache.entry(addr).or_insert_with(|| {
                    let name = attach_publishable_name(addr, ChannelScheme::Brenn, Some(scope))
                        .unwrap_or_else(|| {
                            panic!(
                                "publish_batch_from_attacher: bound output {addr:?} of {route} \
                                 {slug:?} is not a well-formed brenn: address — the caller \
                                 admitted it, so this is a broken boot invariant"
                            )
                        });
                    assert!(
                        publish_acl_allows(policy, ChannelScheme::Brenn, name),
                        "publish_batch_from_attacher: {route} {slug:?} has no brenn_publish ACL \
                             covering bound output {addr:?} — boot validation proves every bound \
                             output is policy-covered, so this is a broken boot invariant"
                    );
                    let Some(ch) = self.directory.resolve(addr) else {
                        match posture {
                            MissingChannelPosture::Race => return None,
                            MissingChannelPosture::Invariant => panic!(
                                "publish_batch_from_attacher: bound output {addr:?} of {route} \
                                 {slug:?} is not in the directory — boot validation proves every \
                                 bound output exists, so this is a broken boot invariant"
                            ),
                        }
                    };
                    // A port channel's row is read and reported only from the
                    // egress reader's position, which it holds from before a
                    // page can publish until after the page has stopped.
                    if super::in_the_egress_namespace(name) {
                        assert!(
                            db::load_subscriber_cursor(&tx, ch.uuid, &mqtt_outbound_participant())
                                .is_some(),
                            "publish_batch_from_attacher: entry for {addr:?} of {route} {slug:?}, \
                             whose egress reader holds no position on it; a surface publishing \
                             into a port channel is retired before its reader gives the position \
                             up"
                        );
                    }
                    Some(self.resolve_attach_feed_targets(&ch.address, ch.subscribers.as_slice()))
                });
                let Some(feed_targets) = cached else {
                    vanished.push(sanitize_untrusted_str(addr, MAX_LOGGED_UNTRUSTED_BYTES));
                    continue;
                };

                // The caller answered the client a violation for an over-cap body
                // before reaching here (the kernel's own buffer-time gate already
                // returned the component `invalid-payload`), so a breach at this
                // point is the transport and bus caps disagreeing — the same
                // config-wiring bug the single-publish path screams about, except
                // that here there is no per-entry outcome to carry it back and an
                // oversized row would already be committed with its siblings.
                if let Err(e) = check_body_size(&publish.body, self.defaults.max_body_bytes) {
                    panic!(
                        "publish_batch_from_attacher: entry body is {} bytes over the {} cap for \
                         {route} {slug:?} — the session handler rejects an over-cap entry as a \
                         violation before this point, so the two caps disagree",
                        e.len, e.max
                    );
                }

                let transport = publish.mqtt.map(super::TransportMeta::MqttPortPublish);
                // Refused → the schedule is dropped and the batch carries on.
                if let Some(release_at) = publish.deliver_after {
                    if let Some(cap) = db::deferred_cap_refusal(
                        &tx,
                        channel.uuid,
                        channel.resolved_channel.retain_depth,
                    ) {
                        refused.push((channel.address.clone(), cap));
                        continue;
                    }
                    self.insert_message(
                        &tx,
                        channel,
                        &MessageRow {
                            message_id: publish.message_id,
                            source,
                            sender: &sender,
                            body: &publish.body,
                            urgency: publish.urgency,
                            envelope_type: ChannelScheme::Brenn,
                            reply_to_uuid: None, // not exposed to attachers
                            delivery_deadline: None,
                            deliver_after: Some(release_at),
                            impetus: None,
                            transport: transport.as_ref(),
                            attachments: publish.attachments,
                            parameters: &publish.parameters,
                            publish_ts_ns: publish.publish_ts_ns,
                        },
                    );
                    adopted.push(publish.attachments);
                    // Not fed now: a parked message is not observable before
                    // release, and the release sweep does its own fan-out.
                    continue;
                }

                let inserted = self.insert_message(
                    &tx,
                    channel,
                    &MessageRow {
                        message_id: publish.message_id,
                        source,
                        sender: &sender,
                        body: &publish.body,
                        urgency: publish.urgency,
                        envelope_type: ChannelScheme::Brenn,
                        reply_to_uuid: None, // not exposed to attachers
                        delivery_deadline: None,
                        deliver_after: None,
                        impetus: None,
                        transport: transport.as_ref(),
                        attachments: publish.attachments,
                        parameters: &publish.parameters,
                        publish_ts_ns: publish.publish_ts_ns,
                    },
                );
                adopted.push(publish.attachments);
                if !feed_targets.is_empty()
                    && self
                        .router
                        .any_attach_session_subscribed(&channel.address, feed_targets)
                {
                    surface_feeds.push((
                        Arc::new(surface_feed_envelope(
                            inserted.uuid,
                            source.to_owned(),
                            channel.address.clone(),
                            sender.clone(),
                            publish.publish_ts_ns,
                            publish.body.clone(),
                            None,
                            None,
                            None,
                            None,
                            publish.urgency,
                            ChannelScheme::Brenn,
                            transport,
                            publish.attachments.refs().clone(),
                            publish.parameters.clone(),
                        )),
                        inserted.retained_seq.expect(
                            "publish: an unparked durable message holds a retention position",
                        ),
                        feed_targets.clone(),
                    ));
                }
            }

            tx.commit().expect("publish_batch_from_attacher: commit tx");
            for attachments in adopted {
                attachments.confirm_adopted();
            }
        }

        // Durable attacher feeds, fanned out after the lock is released.
        for (envelope, seq, targets) in surface_feeds {
            self.fan_out_attach_feed(&targets, envelope, seq).await;
        }

        // The ring half, after the durable lock is gone. Each entry takes the
        // prepaid entry points — same gates, same envelope mint, same live
        // feed — because the batch was already paid for as a whole and nothing
        // downstream may refuse it. Its destination is memoized per address, as
        // the durable half above memoizes its targets and for the same reason:
        // the dominant case is a batch fanning one port.
        let mut destinations: HashMap<&str, PrepaidDestination> = HashMap::new();
        let mut duplicate: Option<DuplicateMessageId> = None;
        for (publish, channel) in &nondurable {
            // Unreachable while the pre-pass assert holds: a port channel is
            // a durable `brenn:` channel.
            assert!(
                publish.mqtt.is_none(),
                "publish_batch_from_attacher: an entry stating port options on the non-durable \
                 channel {:?} of {route} {slug:?}",
                publish.channel_address
            );
            let destination = destinations
                .entry(publish.channel_address)
                .or_insert_with(|| {
                    self.resolve_prepaid(&sender_id, policy, publish.channel_address)
                });
            let prepaid = PrepaidEntry {
                body: publish.body.clone(),
                urgency: publish.urgency,
                publish_ts: db::ns_to_utc(publish.publish_ts_ns),
                attachments: publish.attachments.clone(),
                message_id: publish.message_id,
                parameters: publish.parameters.clone(),
            };
            match publish.deliver_after {
                Some(release_at) => match self.park_prepaid(destination, prepaid, release_at) {
                    Ok(Ok(_)) => {}
                    Ok(Err(brenn_queue::QuotaExceeded { cap })) => {
                        refused.push((channel.address.clone(), cap));
                    }
                    Err(refusal) => {
                        duplicate = Some(refusal);
                        break;
                    }
                },
                None => match self.publish_prepaid(destination, prepaid).await {
                    Ok(appended) => self.enact_overflow_events(channel, &appended.overflow),
                    Err(refusal) => {
                        duplicate = Some(refusal);
                        break;
                    }
                },
            }
        }

        // A dropped schedule is a component that never wakes when it meant to, so
        // it is loud and counted even though it is not an error — a health check
        // reads the counter, an operator reads the line.
        //
        // TODO(deferred-flush-drop-signal): the WASM flush ends in the twin of
        // this loop; the consumer-visible drop signal that TODO adds serves both,
        // so the two move together.
        for (channel, cap) in &refused {
            self.record_dropped_deferred(&sender, channel);
            warn!(
                route,
                attacher = %slug,
                principal = %sender,
                channel = %channel,
                cap,
                "publish_batch_from_attacher: deferred publish dropped — channel deferred set at \
                 its retain_depth cap"
            );
        }

        // A target that went away between admission and application. Warned at
        // the same volume as a dropped schedule and for the same reason: the
        // attacher was answered a count it must be able to reconcile against.
        // The channel was sanitized where it was collected: matcher-granted
        // addresses are client bytes, and an address that resolved nowhere never
        // passed a shape gate.
        for channel in &vanished {
            warn!(
                route,
                attacher = %slug,
                principal = %sender,
                channel = %channel,
                "publish_batch_from_attacher: entry dropped — the target is gone or no longer \
                 policy-covered"
            );
        }

        self.dispatch_kick();
        match duplicate {
            Some(refusal) => Err(refusal),
            None => Ok(refused.len() + vanished.len()),
        }
    }
}

/// Validate the shape of a `brenn:` channel address: the prefix must be
/// present, the remainder non-empty and drawn from the URL-safe
/// unreserved-character class. Thin wrapper over `well_formed_name` for the
/// external callers that only need the yes/no shape verdict.
pub fn is_well_formed_address(addr: &str) -> bool {
    well_formed_name(addr, ChannelScheme::Brenn).is_some()
}

/// Outcome of a single `dispatch_row` call. Successful delivery
/// returns the `push_id` so the caller can batch mark-delivered writes;
/// `Parked` covers all three "leave undelivered" cases (no active
/// bridge, no-wake subscription, bridge-died-mid-send).
#[derive(Debug, PartialEq, Eq)]
pub enum DispatchOutcome {
    /// The bridge accepted the send. Caller must mark this push delivered.
    Delivered(i64),
    /// The push remains undelivered. Drain-on-wake (or the deadline /
    /// deliver-after scanners) will pick it up. `woke` reports whether this
    /// dispatch actually fired an eager wake, for the dispatcher's own
    /// debug log.
    Parked { woke: bool },
}

#[cfg(test)]
mod tests;
