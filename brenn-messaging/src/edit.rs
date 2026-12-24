//! `Messenger::cancel`, `Messenger::edit`, and `Messenger::list_pending`.
//!
//! Authorship is keyed on `messaging_messages.sender` (the derived
//! `ParticipantId::for_app` identity).

use std::num::NonZeroU32;

use brenn_envelope::grants::AppCapability;
use brenn_lib::mqtt::config::parsed_address_canonical;
use brenn_lib::mqtt::{MqttLifetime, MqttPublishOptions};
use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::db::{self, EditFieldsApplied};
use super::identity::ParticipantId;
use super::publish::{ChannelPublishOptions, MqttRefusal, PublishCheck, PublishResult, PublishTo};
use super::{MessageEnvelope, Messenger, MqttExpiry, MqttPublishTransport, TransportMeta, Urgency};

// ---------------------------------------------------------------------------
// Public result types
// ---------------------------------------------------------------------------

/// Outcome of `Messenger::cancel`.
#[derive(Debug)]
pub enum CancelResult {
    /// The parked message was withdrawn; returns it as it stood.
    Ok { envelope: Box<MessageEnvelope> },
    /// No `messaging_messages` row with that UUID.
    UnknownMessage,
    /// Message exists but the `sender` string does not match the caller.
    NotAuthorized,
    /// The message has entered retention and is past recall: every subscriber
    /// reads it from its own position, and the server keeps no per-subscriber
    /// record of the delivery to revoke.
    AlreadyDelivered,
    /// The calling app holds none of the grants `resolve_sender` requires.
    MissingSender,
}

/// Fields that may be changed by `Messenger::edit`. `None` means "leave
/// column unchanged". For nullable columns, `Some(None)` means "clear to NULL".
#[derive(Debug, Default)]
pub struct EditFields {
    /// The new body. It replaces the stored body and its content type
    /// together: an untyped body leaves the message untyped.
    pub body: Option<super::MessageBody>,
    /// `None` = leave; `Some(None)` = clear reply_to to NULL.
    pub reply_to: Option<Option<String>>,
    /// `None` = leave; `Some(None)` = deliver immediately (clear schedule).
    pub deliver_after: Option<Option<DateTime<Utc>>>,
    /// `None` = leave; `Some(None)` = clear deadline.
    pub delivery_deadline: Option<Option<DateTime<Utc>>>,
    pub urgency: Option<Urgency>,
}

/// Outcome of `Messenger::edit`.
#[derive(Debug)]
pub enum EditResult {
    /// Edit applied; returns the updated envelope.
    Ok { envelope: Box<MessageEnvelope> },
    /// No `messaging_messages` row with that UUID.
    UnknownMessage,
    /// Message exists but the `sender` string does not match the caller.
    NotAuthorized,
    /// The message has entered retention and is past editing, on the same rule
    /// [`CancelResult::AlreadyDelivered`] states.
    AlreadyDelivered,
    /// No mutable fields were specified.
    NoFieldsProvided,
    /// The message is a parked MQTT publish and the edit states `field`, an
    /// option a publish to an MQTT topic does not have (`urgency`,
    /// `delivery_deadline`).
    NotOnMqtt { field: &'static str },
    /// A publish by the sender to the message's destination `to`, carrying
    /// the payload as it stands after the edit and the reply address the edit
    /// states, would be refused now with `refused`. `to` is the channel
    /// address, or `mqtt:<client>:<topic>` for an MQTT publish.
    Refused { to: String, refused: PublishResult },
    /// The calling app holds none of the grants `resolve_sender` requires.
    MissingSender,
}

// ---------------------------------------------------------------------------
// Messenger impl
// ---------------------------------------------------------------------------

impl Messenger {
    /// Withdraw a message the sender has not yet let into retention.
    ///
    /// A parked message is the only thing there is to cancel: once a message
    /// enters retention every subscriber reads it from its own position, and no
    /// server-side record of who has read it exists to revoke.
    ///
    /// TODO(ring-deferred-recall): this reaches durable parked messages only. A
    /// deferred publish to a non-durable channel parks in that channel's ring
    /// and returns a message id to its publisher, but there is no
    /// `messaging_messages` row to look up, so it answers `UnknownMessage`.
    /// `edit` and `list_pending` have the same scope.
    pub async fn cancel(&self, sender_app_slug: &str, message_uuid: Uuid) -> CancelResult {
        let sender = match self.resolve_sender(sender_app_slug) {
            Some(s) => s,
            None => return CancelResult::MissingSender,
        };

        // One lock acquisition covers the lookup, the read and the DELETE, so no
        // delivery task can slip between them.
        let envelope = {
            let conn = self.db.lock().await;
            let lk = match db::lookup_message_for_authorship(&conn, message_uuid) {
                None => return CancelResult::UnknownMessage,
                Some(lk) => lk,
            };
            if lk.sender != sender {
                return CancelResult::NotAuthorized;
            }
            if !lk.parked {
                return CancelResult::AlreadyDelivered;
            }
            let envelope = db::load_envelope_by_uuid(&conn, message_uuid).unwrap_or_else(|| {
                panic!("messaging: message {message_uuid} vanished under one lock acquisition")
            });
            // Withdrawing the row is the whole of the cancel: its `deliver_after`
            // is the only thing keeping it out of retention, so a row left behind
            // would enter retention at its release time and deliver exactly what
            // the sender cancelled.
            //
            // The lookup that reported the message parked and this withdrawal
            // share one lock acquisition, and every release pass takes the same
            // lock, so the row cannot have moved between them.
            assert!(
                db::withdraw_parked_message(&conn, lk.message_id, &sender),
                "messaging: parked message {message_uuid} vanished between the lookup and the \
                 withdrawal under one lock acquisition"
            );
            envelope
        };

        // The delete released the row's blob references. The reap takes the lock
        // released above.
        self.reap_blobs().await;

        // The cancelled message may have been the earliest parked one in the
        // release timer.
        self.dispatch_kick();

        CancelResult::Ok {
            envelope: Box::new(envelope),
        }
    }

    /// Edit a still-parked message in-place.
    ///
    /// Admitted when, now and under the sender's policy as it stands, a new
    /// publish by the same sender to the row's destination would be admitted
    /// that carries the payload as it stands after the edit and the reply
    /// address the edit states, if it states one. An address the row already
    /// holds and the edit does not state — a stored reply address, an MQTT
    /// publish's stored `status_to` — is not judged again: it was admitted at
    /// the park and the edit does not change it. Spends nothing.
    ///
    /// Fails with `AlreadyDelivered` once the message has entered retention.
    /// Releases immediately if `deliver_after` is cleared.
    /// Kicks background timers for touched scheduling fields.
    pub async fn edit(
        &self,
        sender_app_slug: &str,
        message_uuid: Uuid,
        fields: EditFields,
    ) -> EditResult {
        // 1. At least one field must be provided.
        if fields.body.is_none()
            && fields.reply_to.is_none()
            && fields.deliver_after.is_none()
            && fields.delivery_deadline.is_none()
            && fields.urgency.is_none()
        {
            return EditResult::NoFieldsProvided;
        }

        // 2. Sender string.
        let sender = match self.resolve_sender(sender_app_slug) {
            Some(s) => s,
            None => return EditResult::MissingSender,
        };

        // 3. Auth + status check — before field validation so unauthorized callers
        //    receive NotAuthorized rather than field-specific errors that could
        //    leak server state. Everything from this lookup to the write and the
        //    read-back runs under this one lock acquisition, so the row the edit
        //    judges and rewrites is the row as it stands at the write. Anything
        //    that releases, cancels or withdraws a parked row must hold the same
        //    lock for this to hold.
        let conn = self.db.lock().await;
        let Some(lookup) = db::lookup_message_for_authorship(&conn, message_uuid) else {
            return EditResult::UnknownMessage;
        };
        if lookup.sender != sender {
            return EditResult::NotAuthorized;
        }
        let row = db::load_envelope_by_uuid(&conn, message_uuid).unwrap_or_else(|| {
            panic!("messaging: message {message_uuid} vanished under one lock acquisition")
        });
        // A parked message is the only editable one: a retained message is past
        // recall, on the same rule cancel applies.
        let Some(release_at) = row.deliver_after else {
            return EditResult::AlreadyDelivered;
        };

        // 4. The row's destination, with the edit's fields laid over it. An
        //    MQTT publish is asked with the options read back from its stored
        //    transport, stating no `status_to` and only a reply topic the edit
        //    states.
        let stated_reply_to = match &fields.reply_to {
            Some(Some(addr)) => Some(addr.as_str()),
            _ => None,
        };
        let mqtt = match &row.transport {
            Some(TransportMeta::MqttPublish(stored)) => {
                if fields.urgency.is_some() {
                    return EditResult::NotOnMqtt { field: "urgency" };
                }
                if fields.delivery_deadline.is_some() {
                    return EditResult::NotOnMqtt {
                        field: "delivery_deadline",
                    };
                }
                let address = parsed_address_canonical(&stored.client_slug, &stored.topic);
                // A payload carried as an attachment is not replaceable, and any
                // stated body, the empty one included, would replace the
                // Content Type it is published under.
                if fields.body.is_some() && !row.attachments.is_empty() {
                    return EditResult::Refused {
                        to: address,
                        refused: PublishResult::MqttRefused(MqttRefusal::PayloadShape),
                    };
                }
                let options = MqttPublishOptions {
                    qos: stored.qos,
                    retain: stored.retain,
                    lifetime: stored_lifetime(stored, release_at, message_uuid),
                    content_type: match &fields.body {
                        Some(body) => body.content_type().map(str::to_owned),
                        None => stored.content_type.clone(),
                    },
                    status_to: None,
                    reply_to: stated_reply_to.map(str::to_owned),
                };
                Some((stored, address, options))
            }
            _ => None,
        };
        let to = match &mqtt {
            Some((_, address, options)) => PublishTo::Mqtt { address, options },
            None => PublishTo::Channel {
                address: &row.channel,
                options: ChannelPublishOptions {
                    urgency: fields.urgency.unwrap_or(row.urgency),
                    reply_to: stated_reply_to,
                    delivery_deadline: fields.delivery_deadline.unwrap_or(row.delivery_deadline),
                },
            },
        };

        // 5. The admission a publish of the edited message would pass now.
        let attachment_sizes: Vec<u64> = row.attachments.iter().map(|(_, b)| b.size).collect();
        let check = PublishCheck {
            to,
            body: fields.body.as_ref().unwrap_or(&row.body),
            attachment_sizes: &attachment_sizes,
            oversize_len: None,
        };
        let admission = match self.admit_app(sender_app_slug, &check) {
            Ok(admission) => admission,
            Err(refused) => {
                return EditResult::Refused {
                    to: to.address().to_owned(),
                    refused,
                };
            }
        };

        // 6. Normalize deliver_after: a past timestamp is the same request as
        //    clearing the schedule. Also determine whether we need to release
        //    immediately after the edit.
        let normalized_deliver_after: Option<Option<DateTime<Utc>>> = match fields.deliver_after {
            Some(Some(da)) if da <= Utc::now() => Some(None), // past → treat as null
            other => other,
        };
        // Dispatch immediately when deliver_after is being cleared (explicit null or past).
        let deliver_after_cleared = matches!(normalized_deliver_after, Some(None));
        // Unscheduling a parked message means releasing it now, not blanking its
        // column: only the release path assigns a retention position. Writing NULL
        // here would strand the row outside retention forever — invisible to
        // replay, history, the pending list, and cancel alike. Leaving it due
        // instead hands it to the next release pass, which the kick below wakes at
        // once.
        let applied_deliver_after = if deliver_after_cleared {
            Some(Some(Utc::now()))
        } else {
            normalized_deliver_after
        };

        // 7. What the write changes. A channel row's reply channel is the
        //    admitted one. An MQTT row's transport is the stored one with the
        //    Content Type of a new body, the admitted Response Topic of a stated
        //    reply address (none when cleared), and the expiry counted from a
        //    new release time; everything else, `status_to` included, as stored.
        let (reply_to_uuid, transport) = match &mqtt {
            None => {
                let reply_to_uuid = fields.reply_to.as_ref().map(|reply| {
                    reply.as_ref().map(|_| {
                        admission
                            .reply_to
                            .as_ref()
                            .expect("an admitted reply_to resolves")
                            .uuid
                    })
                });
                (reply_to_uuid, None)
            }
            Some((stored, _, options)) => {
                let mut transport = (*stored).clone();
                if fields.body.is_some() {
                    transport.content_type = options.content_type.clone();
                }
                match &fields.reply_to {
                    None => {}
                    Some(None) => transport.response_topic = None,
                    Some(Some(_)) => {
                        transport.response_topic = admission
                            .mqtt
                            .as_ref()
                            .and_then(|admitted| admitted.response_topic())
                            .map(str::to_owned);
                        assert!(
                            transport.response_topic.is_some(),
                            "an admitted MQTT reply_to has a response topic"
                        );
                    }
                }
                if let Some(Some(good_from)) = applied_deliver_after {
                    transport.expires = super::publish::expiry_from(options.lifetime, good_from);
                }
                (None, Some(TransportMeta::MqttPublish(transport)))
            }
        };

        // 8. Apply to DB, and read back the updated envelope.
        let applied = EditFieldsApplied {
            body: fields.body.as_ref(),
            reply_to_uuid,
            deliver_after: applied_deliver_after,
            delivery_deadline: fields.delivery_deadline,
            urgency: fields.urgency,
            transport: transport.as_ref(),
        };
        // The lookup above found the row parked under this lock acquisition,
        // so the scoped write finds it.
        assert!(
            db::update_parked_message(&conn, lookup.message_id, &sender, &applied),
            "messaging: parked message {message_uuid} left its park under one lock acquisition"
        );
        let envelope = db::load_envelope_by_uuid(&conn, message_uuid)
            .unwrap_or_else(|| panic!("messaging: edited message {message_uuid} vanished"));
        drop(conn);

        // 9. Nothing per-subscriber to recompute: the wake decision is made at
        //    wake time, from the message row this edit just rewrote.

        // 10. Kick the dispatcher for touched scheduling fields: a release time
        //     moved forward or cleared, or a deadline changed.
        if applied.deliver_after.is_some() || applied.delivery_deadline.is_some() {
            self.dispatch_kick();
        }

        EditResult::Ok {
            envelope: Box::new(envelope),
        }
    }

    /// List the still-parked messages authored by this app's sender. Optionally
    /// filtered to a single channel.
    ///
    /// An unresolvable or malformed channel address returns
    /// an empty list (not an error); the intercept logs malformed cases.
    pub async fn list_pending(
        &self,
        sender_app_slug: &str,
        channel: Option<&str>,
    ) -> Vec<MessageEnvelope> {
        let sender = match self.resolve_sender(sender_app_slug) {
            Some(s) => s,
            None => return vec![],
        };

        let channel_uuid_filter = if let Some(addr) = channel {
            match self.directory.resolve(addr) {
                Some(ch) => Some(ch.uuid),
                None => return vec![], // unknown or malformed address → empty
            }
        } else {
            None
        };

        let conn = self.db.lock().await;
        db::list_pending_messages_for_sender(&conn, &sender, channel_uuid_filter)
    }

    // ---------------------------------------------------------------------------
    // Private helpers
    // ---------------------------------------------------------------------------

    /// Resolve the sender identity string for an app slug. Returns `None` when
    /// the app holds none of `MessagingPublish`, `MessagingSubscribe` and
    /// `MqttPublish` — the participation OR of `messaging_enabled()`, or the
    /// MQTT publish grant, whose holder may have parked an `MqttSend`.
    /// Host-derived from app slug + server origin.
    pub(crate) fn resolve_sender(&self, app_slug: &str) -> Option<String> {
        let apps = self.apps.load();
        let app = apps.get(app_slug)?;
        if !(app.messaging_enabled() || app.policy.has_grant(AppCapability::MqttPublish)) {
            return None;
        }
        Some(
            ParticipantId::for_app(app_slug, &self.source)
                .as_str()
                .to_owned(),
        )
    }
}

/// The lifetime a parked MQTT publish was admitted with, read back from its
/// stored transport: the whole seconds from its stored release time to its
/// stored expiry. The expiry was counted from the release time as stated, and
/// the row keeps that time cut to the second, so the difference is the
/// lifetime plus less than a second.
///
/// # Panics
///
/// On a difference under one second or past `u32`: no admitted lifetime gives
/// either, so the row is corrupt.
fn stored_lifetime(
    stored: &MqttPublishTransport,
    release_at: DateTime<Utc>,
    message_uuid: Uuid,
) -> MqttLifetime {
    match stored.expires {
        MqttExpiry::Never => MqttLifetime::Forever,
        MqttExpiry::At(expires) => {
            let secs = (expires - release_at).num_seconds();
            let secs = u32::try_from(secs)
                .ok()
                .and_then(NonZeroU32::new)
                .unwrap_or_else(|| {
                    panic!(
                        "messaging: parked MQTT publish {message_uuid} expires at {expires}, \
                         {secs}s from its release time {release_at}; no admitted lifetime \
                         gives that"
                    )
                });
            MqttLifetime::Seconds(secs)
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{MessagingGlobalConfig, ResolvedMessagingConfig, ResolvedSubscription};
    use crate::db::init_db_memory;
    use crate::db::upsert_channels;
    use crate::{
        ChannelEntry, ChannelScheme, MessagingDirectory, WakeMin, WakeRouter, canonical_address,
    };
    use indexmap::IndexMap;
    use rusqlite::OptionalExtension;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    // -----------------------------------------------------------------------
    // Test doubles
    // -----------------------------------------------------------------------

    #[derive(Default)]
    struct CountingRouter {
        // Stores ParticipantId directly so the mock stays opaque — assertions that
        // need a concrete conversation id call as_conversation_id() in the test, not
        // in shared mock infrastructure.
        deliveries: tokio::sync::Mutex<Vec<crate::ParticipantId>>,
        deliver_returns: AtomicU64,
        eager_wakes: AtomicU64,
    }

    #[async_trait::async_trait]
    impl WakeRouter for CountingRouter {
        async fn deliver(
            &self,
            _key: &crate::SubscriberEntryKind,
            _envelope: &std::sync::Arc<crate::MessageEnvelope>,
            _retained_seq: i64,
        ) -> Result<bool, String> {
            self.deliveries
                .lock()
                .await
                .push(ParticipantId::for_surface(_key.slug()));
            match self.deliver_returns.load(Ordering::SeqCst) {
                0 => Ok(false),
                1 => Ok(true),
                _ => Err("simulated error".to_string()),
            }
        }
        async fn deliver_ingress(
            &self,
            _key: &crate::SubscriberEntryKind,
            subscriber: &crate::ParticipantId,
            _event: &crate::ingress::Event,
        ) -> Result<bool, String> {
            self.deliveries.lock().await.push(subscriber.clone());
            match self.deliver_returns.load(Ordering::SeqCst) {
                0 => Ok(false),
                1 => Ok(true),
                _ => Err("simulated error".to_string()),
            }
        }
        fn spawn_eager_wake(&self, _key: &crate::SubscriberEntryKind, _: &crate::ParticipantId) {
            self.eager_wakes.fetch_add(1, Ordering::SeqCst);
        }
        fn delivery_shape(&self, key: &crate::SubscriberEntryKind) -> crate::DeliveryShape {
            crate::default_delivery_shape(key)
        }
        fn alarm(&self, _channel: &str, _subscriber: &crate::ParticipantId, _count: u64) {}
    }

    // -----------------------------------------------------------------------
    // Fixture builder
    // -----------------------------------------------------------------------

    /// Builds a standard two-app messenger fixture:
    ///  - `pa-bob` (host-derived sender `app:pa-bob@<origin>`, conversation 1,
    ///    user 1) — the publisher
    ///  - `pa-alice` (host-derived sender `app:pa-alice@<origin>`, conversation
    ///    2, user 2) — the subscriber with `Immediate` subscription to
    ///    `brenn:pa-alice`.
    ///
    /// Returns `(messenger, channel_uuid, pa_bob_conv_id, pa_alice_conv_id, router)`.
    async fn build_messenger(
        deliver_returns: u64,
    ) -> (Arc<Messenger>, Uuid, i64, i64, Arc<CountingRouter>) {
        let db = init_db_memory();
        {
            let conn = db.lock().await;
            conn.execute(
                "INSERT INTO users (id, username, password_hash, created_at) \
                 VALUES (1, 'bob', 'h', '2024-01-01')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO users (id, username, password_hash, created_at) \
                 VALUES (2, 'alice', 'h', '2024-01-01')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO conversations (id, user_id, status, app_slug, created_at, updated_at) \
                 VALUES (1, 1, 'active', 'pa-bob', '2024-01-01', '2024-01-01')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO conversations (id, user_id, status, app_slug, created_at, updated_at) \
                 VALUES (2, 2, 'active', 'pa-alice', '2024-01-01', '2024-01-01')",
                [],
            )
            .unwrap();
        }

        let channel_uuid = Uuid::new_v4();
        let entry = ChannelEntry {
            uuid: channel_uuid,
            address: canonical_address("pa-alice"),
            description: None,
            resolved_channel: crate::config::ResolvedChannel {
                send_rate: Default::default(),
                push_depth: crate::config::Depth::Unbounded,
                retain_depth: crate::config::Depth::Unbounded,
                standing_retain_depth: crate::config::Depth::Unbounded,
                noise: crate::config::NoiseLevel::Silent,
                sink: crate::config::Sink::Drop,
                wake_min: WakeMin::Normal,
                non_text: false,
                untyped_content_type: None,
            },
            subscribers: vec![crate::SubscriberEntry {
                kind: crate::SubscriberEntryKind::App("pa-alice".to_string()),
                push_depth: crate::config::Depth::Unbounded,
                retain_depth: crate::config::Depth::Unbounded,
                noise: crate::config::NoiseLevel::Silent,
                wake_min: Some(WakeMin::Normal),
            }],
            transport_type: ChannelScheme::Brenn,
            mount: None,
        };
        {
            let conn = db.lock().await;
            upsert_channels(&conn, std::slice::from_ref(&entry));
        }

        let directory = Arc::new(MessagingDirectory::with_entries(vec![entry]));
        let mut apps: IndexMap<String, brenn_lib::config::AppConfig> = IndexMap::new();
        apps.insert(
            "pa-bob".to_string(),
            make_app_config(
                "pa-bob",
                Some(ResolvedMessagingConfig {
                    send_budget: 100,
                    subscriptions: vec![],
                }),
                vec!["bob".to_string()],
            ),
        );
        apps.insert(
            "pa-alice".to_string(),
            make_app_config(
                "pa-alice",
                Some(ResolvedMessagingConfig {
                    send_budget: 100,
                    subscriptions: vec![ResolvedSubscription {
                        channel_uuid,
                        channel_address: canonical_address("pa-alice"),
                        push_depth: crate::config::Depth::Unbounded,
                        retain_depth: crate::config::Depth::Unbounded,
                        noise: crate::config::NoiseLevel::Silent,
                        wake_min: WakeMin::Normal,
                    }],
                }),
                vec!["alice".to_string()],
            ),
        );

        let router = Arc::new(CountingRouter::default());
        router
            .deliver_returns
            .store(deliver_returns, Ordering::SeqCst);
        let messenger = Messenger::new(
            db,
            directory,
            Arc::from("test-source"),
            Arc::new(apps),
            router.clone() as Arc<dyn WakeRouter>,
            MessagingGlobalConfig::default(),
        );
        (messenger, channel_uuid, 1, 2, router)
    }

    fn make_app_config(
        slug: &str,
        messaging: Option<ResolvedMessagingConfig>,
        allowed_users: Vec<String>,
    ) -> brenn_lib::config::AppConfig {
        crate::test_support::test_app_config(slug, messaging, allowed_users)
    }

    /// Publish a test message from pa-bob to brenn:pa-alice.
    async fn publish_one(
        m: &Arc<Messenger>,
        body: &str,
        deliver_after: Option<DateTime<Utc>>,
    ) -> Uuid {
        match m
            .publish(
                crate::PublishOrigin::Conversation { id: 1 },
                "pa-bob",
                &canonical_address("pa-alice"),
                body.into(),
                crate::Urgency::Normal,
                None,
                deliver_after,
                None,
            )
            .await
        {
            crate::PublishResult::Ok { message_id, .. } => message_id,
            other => panic!("publish failed: {other:?}"),
        }
    }

    // -----------------------------------------------------------------------
    // Cancel tests
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn cancel_unknown_message_returns_unknown_message() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let result = m.cancel("pa-bob", Uuid::new_v4()).await;
        assert!(matches!(result, CancelResult::UnknownMessage));
    }

    #[tokio::test]
    async fn cancel_wrong_sender_returns_not_authorized() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let mid = publish_one(&m, "hello", Some(future)).await;
        // pa-alice tries to cancel pa-bob's message.
        let result = m.cancel("pa-alice", mid).await;
        assert!(matches!(result, CancelResult::NotAuthorized));
    }

    /// An unparked publish is in retention, where every subscriber reads it from
    /// its own position — nothing to withdraw and no per-subscriber record to
    /// revoke.
    #[tokio::test]
    async fn cancel_a_published_message_returns_already_delivered() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let mid = publish_one(&m, "hello", None).await;
        let result = m.cancel("pa-bob", mid).await;
        assert!(matches!(result, CancelResult::AlreadyDelivered));
    }

    #[tokio::test]
    async fn cancel_succeeds_and_kicks_both_timers() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let mid = publish_one(&m, "hello", Some(future)).await;

        let kick = m.dispatch_kick_notify.clone();

        // notified() future must be set up BEFORE cancel triggers it.
        let kick_notified = kick.notified();

        let result = m.cancel("pa-bob", mid).await;
        assert!(
            matches!(result, CancelResult::Ok { .. }),
            "expected Ok, got {result:?}"
        );

        tokio::time::timeout(std::time::Duration::from_millis(100), kick_notified)
            .await
            .expect("dispatch_kick not fired");
    }

    #[tokio::test]
    async fn cancel_returns_the_message_as_it_stood() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let release_at = whole_seconds_from_now(3600);
        let mid = publish_one(&m, "first", Some(release_at)).await;
        let edited = m
            .edit(
                "pa-bob",
                mid,
                EditFields {
                    body: Some(crate::MessageBody::text("second")),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(edited, EditResult::Ok { .. }), "{edited:?}");

        match m.cancel("pa-bob", mid).await {
            CancelResult::Ok { envelope } => {
                assert_eq!(envelope.message_id, mid);
                assert_eq!(envelope.channel, canonical_address("pa-alice"));
                assert_eq!(envelope.body.as_text(), Some("second"));
                assert_eq!(envelope.deliver_after, Some(release_at));
            }
            other => panic!("expected Ok, got {other:?}"),
        }
    }

    /// The withdrawal releases the parked row's blob references and the cancel
    /// reaps them: a blob only the withdrawn message named is gone when the
    /// cancel returns.
    #[tokio::test]
    async fn cancel_deletes_the_blob_only_the_withdrawn_message_named() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let (m, blobs) = crate::testutils::install_blob_store(m).await;
        let photo = crate::testutils::seal_blob(&m, b"withdrawn");
        let id = photo.id().clone();
        let entry = m
            .directory()
            .resolve(&canonical_address("pa-alice"))
            .unwrap();
        let parked = m
            .store_for(&entry)
            .park(
                crate::store::NewMessage {
                    source: "test-source".to_string(),
                    sender: "app:pa-bob@test-source".to_string(),
                    body: "with a photo".into(),
                    urgency: crate::Urgency::Normal,
                    envelope_type: ChannelScheme::Brenn,
                    transport: None,
                    reply_to: None,
                    delivery_deadline: None,
                    impetus: None,
                    publish_ts_ns: db::utc_to_ns(Utc::now()),
                    parameters: Default::default(),
                    message_id: None,
                    attachments: brenn_messaging_store::blob::HeldAttachments::new([(
                        crate::AttachmentName::new("photo").unwrap(),
                        photo,
                    )])
                    .unwrap(),
                },
                Utc::now() + chrono::Duration::seconds(3600),
            )
            .await
            .expect("park");
        assert!(blobs.holds_file(&id));

        let result = m.cancel("pa-bob", parked.message_uuid).await;
        assert!(
            matches!(result, CancelResult::Ok { .. }),
            "expected Ok, got {result:?}"
        );
        assert!(!blobs.holds_file(&id));
        assert!(matches!(
            m.retain_blob(&id).await,
            Err(brenn_messaging_store::blob::BlobError::NotFound)
        ));
    }

    /// A refused cancel changes nothing: the message it named is in retention and
    /// stays queryable.
    #[tokio::test]
    async fn a_refused_cancel_leaves_the_message_in_history() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let mid = publish_one(&m, "cancel-then-read", None).await;
        assert!(matches!(
            m.cancel("pa-bob", mid).await,
            CancelResult::AlreadyDelivered
        ));

        let results = m.query(&history_query()).await.expect("query");
        assert!(results.iter().any(|e| e.message_id == mid));
    }

    /// A parked message holds no retention position, so no read observes it —
    /// history included — until a release pass moves it into the window.
    #[tokio::test]
    async fn parked_message_is_absent_from_channel_history_until_release() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let mid = publish_one(&m, "parked-then-read", Some(future)).await;

        let parked = m.query(&history_query()).await.expect("query");
        assert!(
            !parked.iter().any(|e| e.message_id == mid),
            "a parked message must not appear in channel history"
        );

        m.store_for_address(&canonical_address("pa-alice"))
            .release_due(future + chrono::Duration::seconds(1))
            .await;

        let released = m.query(&history_query()).await.expect("query");
        assert!(
            released.iter().any(|e| e.message_id == mid),
            "the message joins history when it releases"
        );
    }

    fn history_query() -> crate::MessageQuery {
        crate::MessageQuery {
            channel: canonical_address("pa-alice"),
            limit: 10,
            before: None,
            after: None,
            sender: None,
            search: None,
            calling_app_slug: "pa-bob".to_string(),
        }
    }

    #[tokio::test]
    async fn cancel_same_sender_two_conversations_both_can_cancel() {
        // Two conversations of the same app (same sender string) can cancel
        // each other's messages — accepted A1 contract.
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);

        // Publish from conversation 1 (pa-bob).
        let mid = publish_one(&m, "shared-sender", Some(future)).await;

        // Add a second conversation for the same pa-bob sender.
        {
            let conn = m.db.lock().await;
            conn.execute(
                "INSERT OR IGNORE INTO users (id, username, password_hash, created_at) \
                 VALUES (3, 'bob2', 'h', '2024-01-01')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO conversations (id, user_id, status, app_slug, created_at, updated_at) \
                 VALUES (3, 3, 'active', 'pa-bob', '2024-01-01', '2024-01-01')",
                [],
            )
            .unwrap();
        }

        // Same sender string — cancel succeeds from the "second conversation".
        // (Both conversations share pa-bob's host-derived sender identity,
        // `app:pa-bob@<origin>`.)
        let result = m.cancel("pa-bob", mid).await;
        assert!(
            matches!(result, CancelResult::Ok { .. }),
            "expected Ok, got {result:?}"
        );
    }

    /// Cancelling a parked message withdraws the row, so a second cancel has
    /// nothing left to name.
    #[tokio::test]
    async fn cancel_twice_is_not_found_the_second_time() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let parked = publish_one(&m, "cancel-twice", Some(future)).await;
        assert!(matches!(
            m.cancel("pa-bob", parked).await,
            CancelResult::Ok { .. }
        ));
        assert!(matches!(
            m.cancel("pa-bob", parked).await,
            CancelResult::UnknownMessage
        ));
    }

    // -----------------------------------------------------------------------
    // Edit tests
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn edit_unknown_message_returns_unknown_message() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let result = m
            .edit(
                "pa-bob",
                Uuid::new_v4(),
                EditFields {
                    body: Some(crate::MessageBody::text("x")),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(result, EditResult::UnknownMessage));
    }

    #[tokio::test]
    async fn edit_wrong_sender_returns_not_authorized() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let mid = publish_one(&m, "orig", Some(future)).await;
        let result = m
            .edit(
                "pa-alice",
                mid,
                EditFields {
                    body: Some(crate::MessageBody::text("hacked")),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(result, EditResult::NotAuthorized));
    }

    #[tokio::test]
    async fn edit_with_no_fields_returns_no_fields_provided() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let mid = publish_one(&m, "hello", Some(future)).await;
        let result = m.edit("pa-bob", mid, EditFields::default()).await;
        assert!(matches!(result, EditResult::NoFieldsProvided));
    }

    #[tokio::test]
    async fn edit_body_too_large_returns_body_too_large() {
        let (mut m, _, _, _, _) = build_messenger(0).await;
        Arc::get_mut(&mut m).unwrap().defaults = MessagingGlobalConfig {
            default_send_budget: 100,
            max_body_bytes: 5,
            ..MessagingGlobalConfig::default()
        };
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let mid = publish_one(&m, "hi", Some(future)).await;
        let result = m
            .edit(
                "pa-bob",
                mid,
                EditFields {
                    body: Some(crate::MessageBody::text("toolong")),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            matches!(
                result,
                EditResult::Refused {
                    refused: PublishResult::BodyTooLarge { len: 7, max: 5 },
                    ..
                }
            ),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn edit_reply_to_malformed_returns_malformed_address() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let mid = publish_one(&m, "hello", Some(future)).await;
        let result = m
            .edit(
                "pa-bob",
                mid,
                EditFields {
                    reply_to: Some(Some("not-a-brenn-address".to_string())),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            matches!(
                &result,
                EditResult::Refused {
                    refused: PublishResult::MalformedAddress(a),
                    ..
                } if a == "not-a-brenn-address"
            ),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn edit_reply_to_unknown_channel_returns_unknown_channel() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let mid = publish_one(&m, "hello", Some(future)).await;
        let result = m
            .edit(
                "pa-bob",
                mid,
                EditFields {
                    reply_to: Some(Some(canonical_address("no-such-channel"))),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            matches!(
                result,
                EditResult::Refused {
                    refused: PublishResult::UnknownChannel(_),
                    ..
                }
            ),
            "{result:?}"
        );
    }

    /// Build a messenger whose publisher `pa-bob` has a NARROW visibility scope
    /// (`brenn_publish`/`brenn_subscribe` = exactly `pa-alice`) and a directory
    /// carrying a second channel `secret` that `pa-bob` can neither publish to
    /// nor receive deliveries from. Returns the messenger and a still-pending
    /// message id authored by `pa-bob` on `brenn:pa-alice`.
    async fn build_narrow_messenger() -> (Arc<Messenger>, Uuid) {
        use brenn_envelope::grants::AppCapability;
        use brenn_lib::access::AppPolicy;
        use brenn_lib::access::acl::ChannelMatcher;

        let db = init_db_memory();
        {
            let conn = db.lock().await;
            conn.execute(
                "INSERT INTO users (id, username, password_hash, created_at) \
                 VALUES (1, 'bob', 'h', '2024-01-01')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO users (id, username, password_hash, created_at) \
                 VALUES (2, 'alice', 'h', '2024-01-01')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO conversations (id, user_id, status, app_slug, created_at, updated_at) \
                 VALUES (1, 1, 'active', 'pa-bob', '2024-01-01', '2024-01-01')",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO conversations (id, user_id, status, app_slug, created_at, updated_at) \
                 VALUES (2, 2, 'active', 'pa-alice', '2024-01-01', '2024-01-01')",
                [],
            )
            .unwrap();
        }

        let mk_entry = |name: &str, with_subscriber: bool| {
            let subscribers = if with_subscriber {
                vec![crate::SubscriberEntry {
                    kind: crate::SubscriberEntryKind::App("pa-alice".to_string()),
                    push_depth: crate::config::Depth::Unbounded,
                    retain_depth: crate::config::Depth::Unbounded,
                    noise: crate::config::NoiseLevel::Silent,
                    wake_min: Some(WakeMin::Normal),
                }]
            } else {
                vec![]
            };
            crate::testutils::test_channel_entry(name, subscribers)
        };
        let alice_entry = mk_entry("pa-alice", true);
        let secret_entry = mk_entry("secret", false);
        {
            let conn = db.lock().await;
            upsert_channels(&conn, &[alice_entry.clone(), secret_entry.clone()]);
        }

        let directory = Arc::new(MessagingDirectory::with_entries(vec![
            alice_entry,
            secret_entry,
        ]));

        let mut bob = make_app_config(
            "pa-bob",
            Some(ResolvedMessagingConfig {
                send_budget: 100,
                subscriptions: vec![],
            }),
            vec!["bob".to_string()],
        );
        bob.policy = std::sync::Arc::new({
            let mut p = AppPolicy::default();
            p.grants.insert(AppCapability::MessagingPublish);
            p.grants.insert(AppCapability::MessagingSubscribe);
            p.acls
                .brenn_publish
                .push(ChannelMatcher::Exact("pa-alice".to_string()));
            p.acls
                .brenn_subscribe
                .push(ChannelMatcher::Exact("pa-alice".to_string()));
            p
        });
        let mut apps: IndexMap<String, brenn_lib::config::AppConfig> = IndexMap::new();
        apps.insert("pa-bob".to_string(), bob);
        apps.insert(
            "pa-alice".to_string(),
            make_app_config(
                "pa-alice",
                Some(ResolvedMessagingConfig {
                    send_budget: 100,
                    subscriptions: vec![],
                }),
                vec!["alice".to_string()],
            ),
        );

        let router = Arc::new(CountingRouter::default());
        let messenger = Messenger::new(
            db,
            directory,
            Arc::from("test-source"),
            Arc::new(apps),
            router as Arc<dyn WakeRouter>,
            MessagingGlobalConfig::default(),
        );
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let mid = publish_one(&messenger, "orig", Some(future)).await;
        (messenger, mid)
    }

    /// An out-of-visibility `reply_to` fails with `AclDenied` whether or not the
    /// channel exists — closing the success/failure existence oracle. An
    /// in-visibility target still resolves normally.
    #[tokio::test]
    async fn edit_reply_to_out_of_visibility_is_acl_denied_regardless_of_existence() {
        let (m, mid) = build_narrow_messenger().await;

        // `secret` exists in the directory but is outside pa-bob's scope.
        let existing = m
            .edit(
                "pa-bob",
                mid,
                EditFields {
                    reply_to: Some(Some(canonical_address("secret"))),
                    ..Default::default()
                },
            )
            .await;
        // A well-formed address that does not exist at all, also out of scope.
        let absent = m
            .edit(
                "pa-bob",
                mid,
                EditFields {
                    reply_to: Some(Some(canonical_address("ghost"))),
                    ..Default::default()
                },
            )
            .await;
        // Both are the SAME variant — the existence bit does not leak.
        for result in [&existing, &absent] {
            assert!(
                matches!(
                    result,
                    EditResult::Refused {
                        refused: PublishResult::AclDenied(_),
                        ..
                    }
                ),
                "an out-of-scope reply_to must be AclDenied, got {result:?}"
            );
        }

        // In-visibility, existing channel still resolves.
        let ok = m
            .edit(
                "pa-bob",
                mid,
                EditFields {
                    reply_to: Some(Some(canonical_address("pa-alice"))),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            matches!(ok, EditResult::Ok { .. }),
            "in-visibility reply_to must succeed, got {ok:?}"
        );
    }

    #[tokio::test]
    async fn edit_reply_to_clear_writes_null_reply_to() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let mid = publish_one(&m, "hello", Some(future)).await;
        let result = m
            .edit(
                "pa-bob",
                mid,
                EditFields {
                    reply_to: Some(None),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(result, EditResult::Ok { ref envelope } if envelope.reply_to.is_none()));
    }

    /// An unparked publish is already in retention, where each subscriber reads it
    /// from its own position — past editing.
    #[tokio::test]
    async fn edit_a_published_message_returns_already_delivered() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let mid = publish_one(&m, "hello", None).await;
        let result = m
            .edit(
                "pa-bob",
                mid,
                EditFields {
                    body: Some(crate::MessageBody::text("new")),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(result, EditResult::AlreadyDelivered));
    }

    #[tokio::test]
    async fn edit_body_only_no_kicks() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let mid = publish_one(&m, "orig", Some(future)).await;

        // Drain the existing kick from publish (deliver_after was set).
        let kick = m.dispatch_kick_notify.clone();
        // Absorb the publish kick.
        let _ = tokio::time::timeout(std::time::Duration::from_millis(10), kick.notified()).await;

        // Body-only edit: no kicks expected.
        let result = m
            .edit(
                "pa-bob",
                mid,
                EditFields {
                    body: Some(crate::MessageBody::text("updated")),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(result, EditResult::Ok { .. }));

        // No kick fired within 20ms.
        let no_kick =
            tokio::time::timeout(std::time::Duration::from_millis(20), kick.notified()).await;
        assert!(
            no_kick.is_err(),
            "dispatch_kick should not fire for body-only edit"
        );
    }

    #[tokio::test]
    async fn edit_clearing_deliver_after_signals_the_dispatcher() {
        let (m, _, _, _, _router) = build_messenger(0).await; // sleeping bridge
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let mid = publish_one(&m, "scheduled", Some(future)).await;

        // Drain any kick from publish so we start fresh.
        let notify = m.dispatch_kick_notify();

        // Edit: clear deliver_after → should signal dispatcher (off-stack dispatch, R1).
        let result = m
            .edit(
                "pa-bob",
                mid,
                EditFields {
                    deliver_after: Some(None),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(result, EditResult::Ok { .. }));
        // Dispatcher kick fired (notify has a pending permit).
        tokio::time::timeout(std::time::Duration::from_millis(10), notify.notified())
            .await
            .expect("dispatch_kick must be signaled after clearing deliver_after");
    }

    #[tokio::test]
    async fn edit_deliver_after_to_future_kicks_deliver_after() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let mid = publish_one(&m, "hello", Some(future)).await;

        // Absorb the publish kick.
        let kick = m.dispatch_kick_notify.clone();
        let _ = tokio::time::timeout(std::time::Duration::from_millis(10), kick.notified()).await;

        let kick_notified = kick.notified();
        let new_future = Utc::now() + chrono::Duration::seconds(7200);
        let result = m
            .edit(
                "pa-bob",
                mid,
                EditFields {
                    deliver_after: Some(Some(new_future)),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(result, EditResult::Ok { .. }));
        tokio::time::timeout(std::time::Duration::from_millis(100), kick_notified)
            .await
            .expect("dispatch_kick not fired after deliver_after edit");
    }

    #[tokio::test]
    async fn edit_delivery_deadline_kicks_deadline() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let mid = publish_one(&m, "hello", Some(future)).await;

        let kick = m.dispatch_kick_notify.clone();
        // Absorb any publish kick.
        let _ = tokio::time::timeout(std::time::Duration::from_millis(10), kick.notified()).await;

        let kick_notified = kick.notified();
        let deadline = Utc::now() + chrono::Duration::seconds(7200);
        let result = m
            .edit(
                "pa-bob",
                mid,
                EditFields {
                    delivery_deadline: Some(Some(deadline)),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(result, EditResult::Ok { .. }));
        tokio::time::timeout(std::time::Duration::from_millis(100), kick_notified)
            .await
            .expect("dispatch_kick not fired");
    }

    #[tokio::test]
    async fn edit_preserves_message_id_uuid() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let mid = publish_one(&m, "orig", Some(future)).await;
        let result = m
            .edit(
                "pa-bob",
                mid,
                EditFields {
                    body: Some(crate::MessageBody::text("new body")),
                    ..Default::default()
                },
            )
            .await;
        match result {
            EditResult::Ok { envelope } => assert_eq!(envelope.message_id, mid),
            other => panic!("expected Ok, got {other:?}"),
        }
    }

    /// The body and its content type are replaced together: a typed body is
    /// stored with its type, and a later untyped body leaves the message
    /// untyped.
    #[tokio::test]
    async fn edit_replaces_the_content_type_with_the_body() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let mid = publish_one(&m, "orig", Some(future)).await;
        let edit_to = |body: crate::MessageBody| {
            let m = &m;
            async move {
                match m
                    .edit(
                        "pa-bob",
                        mid,
                        EditFields {
                            body: Some(body),
                            ..Default::default()
                        },
                    )
                    .await
                {
                    EditResult::Ok { envelope } => envelope,
                    other => panic!("expected Ok, got {other:?}"),
                }
            }
        };

        let typed =
            crate::MessageBody::from_parts(Some("application/json"), br#"{"a":1}"#).unwrap();
        let envelope = edit_to(typed).await;
        assert_eq!(envelope.body.content_type(), Some("application/json"));
        assert_eq!(envelope.body.as_text(), Some(r#"{"a":1}"#));

        let envelope = edit_to(crate::MessageBody::text("plain")).await;
        assert_eq!(envelope.body.content_type(), None);
        assert_eq!(envelope.body.as_text(), Some("plain"));
    }

    /// The `pa-bob` policy of [`build_messenger`] after `f`, stored live.
    fn change_bob_policy(m: &Messenger, f: impl FnOnce(&mut brenn_lib::access::AppPolicy)) {
        let mut apps = (*m.apps.load()).clone();
        f(apps.get_mut("pa-bob").unwrap().policy_mut());
        m.apps.store(Arc::new(apps));
    }

    /// An edit of each kind a channel row takes.
    fn every_channel_edit() -> [EditFields; 4] {
        [
            EditFields {
                body: Some(crate::MessageBody::text("rewritten")),
                ..Default::default()
            },
            EditFields {
                deliver_after: Some(None),
                ..Default::default()
            },
            EditFields {
                urgency: Some(Urgency::High),
                ..Default::default()
            },
            EditFields {
                reply_to: Some(None),
                ..Default::default()
            },
        ]
    }

    /// Every edit of a parked message answers `Refused` with `expected`, and
    /// the row is as it was parked.
    async fn assert_every_edit_refused(
        m: &Messenger,
        mid: Uuid,
        release_at: DateTime<Utc>,
        expected: fn(&PublishResult) -> bool,
    ) {
        for fields in every_channel_edit() {
            let result = m.edit("pa-bob", mid, fields).await;
            assert!(
                matches!(&result, EditResult::Refused { to, refused }
                    if to == &canonical_address("pa-alice") && expected(refused)),
                "{result:?}"
            );
        }
        let listed = m.list_pending("pa-bob", None).await;
        let [envelope] = listed.as_slice() else {
            panic!("one pending message, got {}", listed.len());
        };
        assert_eq!(envelope.body.as_text(), Some("orig"), "body unchanged");
        assert_eq!(
            envelope.deliver_after,
            Some(release_at),
            "schedule unchanged"
        );
        assert_eq!(envelope.urgency, Urgency::Normal, "urgency unchanged");
    }

    fn whole_seconds_from_now(secs: i64) -> DateTime<Utc> {
        let at = Utc::now() + chrono::Duration::seconds(secs);
        DateTime::from_timestamp(at.timestamp(), 0).expect("representable")
    }

    /// A sender whose publish grant was revoked since the park, keeping its
    /// subscribe grant, can no longer rewrite what it parked; it can still
    /// cancel it.
    #[tokio::test]
    async fn an_edit_after_the_publish_grant_was_revoked_is_refused() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let release_at = whole_seconds_from_now(3600);
        let mid = publish_one(&m, "orig", Some(release_at)).await;
        change_bob_policy(&m, |p| {
            p.grants = brenn_lib::access::GrantSet::default();
            p.grants.insert(AppCapability::MessagingSubscribe);
        });
        assert_every_edit_refused(&m, mid, release_at, |r| {
            matches!(r, PublishResult::MissingSender)
        })
        .await;
        assert!(matches!(
            m.cancel("pa-bob", mid).await,
            CancelResult::Ok { .. }
        ));
    }

    /// A sender whose publish ACL was narrowed to exclude the row's channel
    /// since the park can no longer rewrite what it parked.
    #[tokio::test]
    async fn an_edit_after_the_publish_acl_was_narrowed_is_refused() {
        use brenn_lib::access::acl::ChannelMatcher;
        let (m, _, _, _, _) = build_messenger(0).await;
        let release_at = whole_seconds_from_now(3600);
        let mid = publish_one(&m, "orig", Some(release_at)).await;
        change_bob_policy(&m, |p| {
            p.acls.brenn_publish = vec![ChannelMatcher::Exact("elsewhere".to_string())];
        });
        assert_every_edit_refused(&m, mid, release_at, |r| {
            matches!(r, PublishResult::AclDenied(_))
        })
        .await;
    }

    /// A refused edit counts in the denied-publish counter as the publish it
    /// stands for would.
    #[tokio::test]
    async fn a_refused_edit_counts_a_denied_publish() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let mid = publish_one(&m, "orig", Some(whole_seconds_from_now(3600))).await;
        change_bob_policy(&m, |p| {
            p.grants = brenn_lib::access::GrantSet::default();
            p.grants.insert(AppCapability::MessagingSubscribe);
        });
        let result = m
            .edit(
                "pa-bob",
                mid,
                EditFields {
                    deliver_after: Some(None),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(result, EditResult::Refused { .. }), "{result:?}");
        assert_eq!(
            m.publish_denied_count(
                "app:pa-bob@test-source",
                brenn_obs::security::DenialKind::MissingSender.as_str()
            ),
            1
        );
    }

    /// A stored reply channel that has since left the directory is not judged
    /// again by an edit that does not state it: the edit succeeds and the row
    /// keeps the address. An edit that states it anew is refused.
    #[tokio::test]
    async fn a_stored_reply_channel_that_is_gone_does_not_refuse_an_edit() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let replies = crate::testutils::test_channel_entry("replies", vec![]);
        {
            let conn = m.db.lock().await;
            upsert_channels(&conn, std::slice::from_ref(&replies));
        }
        m.directory.add_channel(replies.clone());
        let release_at = whole_seconds_from_now(3600);
        let mid = match m
            .publish(
                crate::PublishOrigin::Conversation { id: 1 },
                "pa-bob",
                &canonical_address("pa-alice"),
                "orig".into(),
                Urgency::Normal,
                Some(&canonical_address("replies")),
                Some(release_at),
                None,
            )
            .await
        {
            crate::PublishResult::Ok { message_id, .. } => message_id,
            other => panic!("publish failed: {other:?}"),
        };
        assert!(m.directory.remove_channel(&replies.uuid));

        for fields in [
            EditFields {
                body: Some(crate::MessageBody::text("rewritten")),
                ..Default::default()
            },
            EditFields {
                deliver_after: Some(Some(release_at + chrono::Duration::seconds(60))),
                ..Default::default()
            },
        ] {
            let result = m.edit("pa-bob", mid, fields).await;
            match result {
                EditResult::Ok { envelope } => assert_eq!(
                    envelope.reply_to.as_deref(),
                    Some(canonical_address("replies").as_str()),
                    "the stored reply channel is kept"
                ),
                other => panic!("expected Ok, got {other:?}"),
            }
        }
        let restated = m
            .edit(
                "pa-bob",
                mid,
                EditFields {
                    reply_to: Some(Some(canonical_address("replies"))),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            matches!(
                restated,
                EditResult::Refused {
                    refused: PublishResult::UnknownChannel(_),
                    ..
                }
            ),
            "{restated:?}"
        );
    }

    // -----------------------------------------------------------------------
    // list_pending tests
    // -----------------------------------------------------------------------

    /// An unparked publish is in retention from the moment it commits, so it is
    /// never pending.
    #[tokio::test]
    async fn list_pending_returns_empty_for_sender_with_no_parked_messages() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let _ = publish_one(&m, "published", None).await;
        let list = m.list_pending("pa-bob", None).await;
        assert!(list.is_empty());
    }

    #[tokio::test]
    async fn list_pending_returns_only_callers_messages() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let _ = publish_one(&m, "from-bob", Some(future)).await;
        // pa-alice's pending list should be empty (she hasn't sent anything).
        let list = m.list_pending("pa-alice", None).await;
        assert!(list.is_empty());
        // pa-bob's list has 1.
        let list = m.list_pending("pa-bob", None).await;
        assert_eq!(list.len(), 1);
    }

    #[tokio::test]
    async fn list_pending_filters_by_channel_when_provided() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let _ = publish_one(&m, "hello", Some(future)).await;

        // Known channel → 1 result.
        let list = m
            .list_pending("pa-bob", Some(&canonical_address("pa-alice")))
            .await;
        assert_eq!(list.len(), 1);

        // Unknown channel → empty.
        let list = m
            .list_pending("pa-bob", Some("brenn:unknown-channel"))
            .await;
        assert!(list.is_empty());
    }

    #[tokio::test]
    async fn list_pending_orders_by_deliver_after_asc() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let t1 = Utc::now() + chrono::Duration::seconds(100);
        let t2 = Utc::now() + chrono::Duration::seconds(200);
        let _ = publish_one(&m, "later", Some(t2)).await;
        let _ = publish_one(&m, "sooner", Some(t1)).await;
        let list = m.list_pending("pa-bob", None).await;
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].body.as_text(), Some("sooner"));
        assert_eq!(list[1].body.as_text(), Some("later"));
    }

    #[tokio::test]
    async fn list_pending_missing_sender_returns_empty() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let list = m.list_pending("no-such-app", None).await;
        assert!(list.is_empty());
    }

    // -----------------------------------------------------------------------
    // Tests from review findings
    // -----------------------------------------------------------------------

    /// The message row's `(deliver_after, retained_seq)` pair, or `None` if the
    /// row is gone.
    async fn schedule_and_position(
        m: &Messenger,
        message_uuid: Uuid,
    ) -> Option<(Option<String>, Option<i64>)> {
        let conn = m.db.lock().await;
        conn.query_row(
            "SELECT deliver_after, retained_seq FROM messaging_messages WHERE uuid = ?1",
            rusqlite::params![message_uuid.as_bytes().to_vec()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .expect("query message schedule")
    }

    /// test-3: clearing `deliver_after` on a parked message releases it — the
    /// operation the edit tool advertises as "send it now".
    ///
    /// A parked message holds no retention position; only the release path assigns
    /// one. Blanking the column instead would leave the row outside retention with
    /// no schedule to bring it back: invisible to replay, history, the pending
    /// list, and cancel alike, and readable by nobody.
    #[tokio::test]
    async fn edit_clearing_deliver_after_releases_a_parked_message() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let future = Utc::now() + chrono::Duration::seconds(3600);
        let mid = publish_one(&m, "scheduled2", Some(future)).await;
        assert!(
            schedule_and_position(&m, mid)
                .await
                .expect("the parked message row")
                .1
                .is_none(),
            "a parked message holds no retention position"
        );

        let result = m
            .edit(
                "pa-bob",
                mid,
                EditFields {
                    deliver_after: Some(None),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(result, EditResult::Ok { .. }), "{result:?}");

        // The edit leaves the message due; the release pass the kick wakes is
        // what moves it into retention.
        m.release_due_messages(Utc::now()).await;

        let (deliver_after, retained_seq) = schedule_and_position(&m, mid)
            .await
            .expect("the unscheduled message survives the edit");
        assert!(
            deliver_after.is_none(),
            "a released message carries no schedule, got {deliver_after:?}"
        );
        assert!(
            retained_seq.is_some(),
            "release assigns the retention position every read keys on"
        );
    }

    /// test-4: cancel with unknown app slug returns MissingSender.
    #[tokio::test]
    async fn cancel_missing_sender_returns_missing_sender() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let mid = publish_one(&m, "body", None).await;
        let result = m.cancel("no-such-app", mid).await;
        assert!(
            matches!(result, CancelResult::MissingSender),
            "expected MissingSender, got {result:?}"
        );
    }

    /// test-4 (edit): edit with unknown app slug returns MissingSender.
    #[tokio::test]
    async fn edit_missing_sender_returns_missing_sender() {
        let (m, _, _, _, _) = build_messenger(0).await;
        let mid = publish_one(&m, "body", None).await;
        let result = m
            .edit(
                "no-such-app",
                mid,
                EditFields {
                    body: Some(crate::MessageBody::text("changed")),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            matches!(result, EditResult::MissingSender),
            "expected MissingSender, got {result:?}"
        );
    }

    /// Authz coherence: `resolve_sender` must return the exact
    /// `app:<slug>@<server>` string. Any drift from this format (e.g. dropping `@server`,
    /// or using a different source than the messenger's `source` field) would make all
    /// owning-app cancel/edit calls silently return `NotAuthorized` after migration.
    #[tokio::test]
    async fn resolve_sender_returns_structured_identity() {
        let (m, _, _, _, _) = build_messenger(0).await;
        // messenger is built with source = "test-source" (build_messenger default).
        let sender = m.resolve_sender("pa-bob");
        assert_eq!(
            sender.as_deref(),
            Some("app:pa-bob@test-source"),
            "resolve_sender must return app:<slug>@<source> exactly"
        );
        // No messaging config → None.
        let none_sender = m.resolve_sender("no-such-app");
        assert!(none_sender.is_none(), "missing app must return None");
    }
}
