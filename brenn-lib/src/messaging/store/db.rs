//! `DbStore` — the durable retention store, one per `brenn:` / `mqtt:` /
//! `webhook:` channel.
//!
//! Channel-scoped face of the SQLite message tables, so a caller can hold
//! `Arc<dyn RetentionStore>` and not know which side of the durability line
//! it is on.
//!
//! Contents survive a restart, which is the only behavioural difference from
//! [`RingStore`](super::RingStore) that the contract admits.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use brenn_envelope::{ChannelCapabilities, MessageEnvelope};
use brenn_queue::QuotaExceeded;

use crate::db::Db;
use crate::messaging::config::Depth;
use crate::messaging::db::{self, PendingPushInsert};

use super::{
    Committed, DeferralOutcome, DeferredMessage, DeliveryTarget, MessageSeq, NewMessage, Parked,
    Released, RetentionStore, TargetRecord,
};

/// The durable retention store for one channel.
#[derive(Debug)]
pub struct DbStore {
    db: Db,
    channel_uuid: Uuid,
    /// Canonical `brenn:<name>` / `webhook:<slug>` / `mqtt:<topic>` form.
    address: String,
    /// The channel's `retain_depth`, which also caps its deferred set: a channel
    /// may hold at most as much parked future as it holds retained past.
    /// `Unbounded` is a legitimate durable choice and lifts the deferred cap
    /// with it.
    deferred_cap: Depth,
}

impl DbStore {
    pub fn new(
        db: Db,
        channel_uuid: Uuid,
        address: impl Into<String>,
        retain_depth: Depth,
    ) -> Self {
        Self {
            db,
            channel_uuid,
            address: address.into(),
            deferred_cap: retain_depth,
        }
    }

    fn push_inserts(
        targets: &[DeliveryTarget],
        release_after: Option<DateTime<Utc>>,
    ) -> Vec<PendingPushInsert> {
        targets
            .iter()
            .map(|t| PendingPushInsert {
                target_subscriber: t.subscriber.clone(),
                target_app_slug: t.app_slug.clone(),
                eager_wake: t.eager_wake,
                release_after,
                delivery_deadline: t.delivery_deadline,
            })
            .collect()
    }

    fn committed(inserted: db::InsertedMessage) -> Committed {
        Committed {
            message_uuid: inserted.uuid,
            seq: MessageSeq(u64::try_from(inserted.id).expect("messaging: negative message rowid")),
            target_records: inserted.push_ids.into_iter().map(TargetRecord).collect(),
        }
    }

    fn assert_owner(&self, lookup: &db::DeferredLookup, sender: &str) {
        assert!(
            lookup.sender == sender,
            "messaging store: {} message {} belongs to {}, not {sender} — a sender-scoped view \
             was bypassed",
            self.address,
            lookup.message_id,
            lookup.sender
        );
    }
}

#[async_trait]
impl RetentionStore for DbStore {
    fn channel_uuid(&self) -> Uuid {
        self.channel_uuid
    }

    fn address(&self) -> &str {
        &self.address
    }

    fn capabilities(&self) -> ChannelCapabilities {
        ChannelCapabilities::DURABLE_TRANSPORTABLE
    }

    async fn append(&self, msg: NewMessage, targets: &[DeliveryTarget]) -> Committed {
        let conn = self.db.lock().await;
        Self::committed(db::insert_message_with_pushes(
            &conn,
            self.channel_uuid,
            &msg.source,
            &msg.sender,
            &msg.body,
            msg.urgency,
            msg.envelope_type,
            msg.reply_to_uuid,
            msg.delivery_deadline,
            None,
            msg.publish_ts_ns,
            &Self::push_inserts(targets, None),
        ))
    }

    async fn park(
        &self,
        msg: NewMessage,
        release_at: DateTime<Utc>,
        targets: &[DeliveryTarget],
    ) -> Result<Parked, QuotaExceeded> {
        let conn = self.db.lock().await;
        if let Depth::Bounded(cap) = self.deferred_cap {
            // Cap check and insert share the connection guard, so the count a
            // publish is admitted against is the count it is added to.
            if db::count_deferred(&conn, self.channel_uuid) >= cap {
                return Err(QuotaExceeded { cap });
            }
        }
        let inserted = db::insert_message_with_pushes(
            &conn,
            self.channel_uuid,
            &msg.source,
            &msg.sender,
            &msg.body,
            msg.urgency,
            msg.envelope_type,
            msg.reply_to_uuid,
            msg.delivery_deadline,
            Some(release_at),
            msg.publish_ts_ns,
            &Self::push_inserts(targets, Some(release_at)),
        );
        Ok(Parked {
            message_uuid: inserted.uuid,
            target_records: inserted.push_ids.into_iter().map(TargetRecord).collect(),
        })
    }

    async fn retained_tail(&self, limit: Depth) -> Vec<Arc<MessageEnvelope>> {
        let conn = self.db.lock().await;
        db::load_channel_retained_tail(&conn, self.channel_uuid, limit)
            .into_iter()
            .map(|(_, envelope)| Arc::new(envelope))
            .collect()
    }

    async fn next_release(&self) -> Option<DateTime<Utc>> {
        let conn = self.db.lock().await;
        db::earliest_channel_release(&conn, self.channel_uuid)
    }

    async fn release_due(&self, now: DateTime<Utc>) -> Vec<Released> {
        let conn = self.db.lock().await;
        // Every due message, whether or not it had anywhere to go: release moves
        // it into retention either way, so reporting only the ones with push
        // rows would hide it from the caller that accounts for the batch.
        db::release_due_for_channel(&conn, self.channel_uuid, now)
            .into_iter()
            .map(|row| Released {
                seq: MessageSeq(
                    u64::try_from(row.message_id).expect("messaging: negative message rowid"),
                ),
                envelope: Arc::new(row.envelope),
                target_records: row.push_ids.into_iter().map(TargetRecord).collect(),
            })
            .collect()
    }

    async fn deferred_for_sender(&self, sender: &str, now: DateTime<Utc>) -> Vec<DeferredMessage> {
        let conn = self.db.lock().await;
        db::list_deferred_for_sender(&conn, self.channel_uuid, sender, now)
            .into_iter()
            .map(|row| DeferredMessage {
                release_at: row.release_at,
                envelope: Arc::new(row.envelope),
            })
            .collect()
    }

    async fn deferred_len(&self) -> u64 {
        let conn = self.db.lock().await;
        db::count_deferred(&conn, self.channel_uuid)
    }

    async fn cancel_deferred(
        &self,
        sender: &str,
        message_uuid: Uuid,
        now: DateTime<Utc>,
    ) -> DeferralOutcome {
        let conn = self.db.lock().await;
        let Some(lookup) = db::lookup_deferred(&conn, self.channel_uuid, message_uuid, now) else {
            return DeferralOutcome::NotDeferred;
        };
        self.assert_owner(&lookup, sender);
        match db::delete_deferred(&conn, self.channel_uuid, lookup.message_id, now) {
            true => DeferralOutcome::Applied,
            false => DeferralOutcome::NotDeferred,
        }
    }

    async fn edit_deferred(
        &self,
        sender: &str,
        message_uuid: Uuid,
        body: Option<String>,
        release_at: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> DeferralOutcome {
        let conn = self.db.lock().await;
        let Some(lookup) = db::lookup_deferred(&conn, self.channel_uuid, message_uuid, now) else {
            return DeferralOutcome::NotDeferred;
        };
        self.assert_owner(&lookup, sender);
        let applied = db::edit_deferred(
            &conn,
            self.channel_uuid,
            lookup.message_id,
            body.as_deref(),
            release_at,
            now,
        );
        match applied {
            true => DeferralOutcome::Applied,
            false => DeferralOutcome::NotDeferred,
        }
    }
}
