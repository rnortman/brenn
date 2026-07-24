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
use brenn_queue::{GapReason, QuotaExceeded, ReplayDecision};

use crate::db::Db;
use crate::messaging::ParticipantId;
use crate::messaging::config::Depth;
use crate::messaging::db::{self, PendingPushInsert};

use super::{
    Attached, Committed, DeferralOutcome, DeferredMessage, DeliveryTarget, MessageSeq, NewMessage,
    Parked, Priming, Released, ResumeCursor, RetentionStore, StoreReplay, TargetRecord,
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

    async fn deliverable_subscribers(&self) -> Vec<ParticipantId> {
        let conn = self.db.lock().await;
        db::channel_deliverable_subscribers(&conn, self.channel_uuid)
    }

    async fn has_deliverable(&self, subscriber: &ParticipantId) -> bool {
        let conn = self.db.lock().await;
        db::channel_has_deliverable_for(&conn, self.channel_uuid, subscriber)
    }

    async fn attach(
        &self,
        subscriber: &ParticipantId,
        app_slug: &str,
        push_depth: u64,
        priming: Priming,
        fresh_queue: bool,
    ) -> Attached {
        // A surviving queue keeps its pending rows across the restart — no
        // re-prime. A fresh queue with retained priming seeds the tail as NEW
        // so the consumer wakes on existing messages, not only the next publish.
        if !fresh_queue {
            return Attached::Existing;
        }
        if let Priming::Retained = priming {
            let conn = self.db.lock().await;
            let tail = db::load_channel_retained_tail(
                &conn,
                self.channel_uuid,
                Depth::Bounded(push_depth),
            );
            if !tail.is_empty() {
                let ids: Vec<i64> = tail.iter().map(|(id, _)| *id).collect();
                db::seed_pending_pushes_for_messages(&conn, &ids, subscriber, app_slug);
            }
        }
        Attached::Created
    }

    async fn detach(&self, subscriber: &ParticipantId) {
        let conn = self.db.lock().await;
        db::delete_pushes_for_subscriber(&conn, self.channel_uuid, subscriber);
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

    async fn replay_from(&self, cursor: Option<ResumeCursor>) -> StoreReplay {
        let conn = self.db.lock().await;

        let into_arcs = |rows: Vec<(i64, MessageEnvelope)>| -> Vec<Arc<MessageEnvelope>> {
            rows.into_iter().map(|(_, e)| Arc::new(e)).collect()
        };

        let high_water = match cursor {
            None => {
                let window =
                    db::load_channel_retained_tail(&conn, self.channel_uuid, self.deferred_cap);
                return StoreReplay {
                    messages: into_arcs(window),
                    decision: ReplayDecision::Fresh,
                };
            }
            Some(ResumeCursor::Durable { high_water }) => high_water,
            Some(ResumeCursor::Ring { .. }) => panic!(
                "messaging store: {} is durable but was resumed with a ring cursor — a \
                 resume-style consumer was wired to the wrong store",
                self.address
            ),
        };

        // The newest retained id is the resume anchor. A parked (unreleased) row
        // carries no retained id, so it is absent here exactly as it is absent
        // from the ring, keeping the two classes' resume answers aligned. Read
        // it directly instead of materializing the whole tail: an up-to-date
        // resume — the steady-state case — then touches no message bodies at all.
        // TODO(substrate-durable-replay-empty-channel-gap): an empty retained
        // window answers `UpToDate` to *any* cursor, including one whose
        // high_water proves the client once saw messages this store no longer
        // holds (all rows parked, or fully evicted). Discriminating `UpToDate`
        // (cursor at the newest-ever id) from a gap here needs a persisted
        // high-water / eviction watermark the durable resume model does not yet
        // carry; that lands with the resume-consumer wiring.
        let Some(newest_id) = db::channel_newest_retained_id(&conn, self.channel_uuid) else {
            return StoreReplay {
                messages: Vec::new(),
                decision: ReplayDecision::UpToDate,
            };
        };
        if high_water == newest_id {
            return StoreReplay {
                messages: Vec::new(),
                decision: ReplayDecision::UpToDate,
            };
        }
        if high_water > newest_id {
            let window =
                db::load_channel_retained_tail(&conn, self.channel_uuid, self.deferred_cap);
            return StoreReplay {
                messages: into_arcs(window),
                decision: ReplayDecision::Gap(GapReason::ResumeAhead),
            };
        }

        // The cursor trails the newest retained message. It is an exact suffix
        // iff its next-expected id is still inside the retained window; otherwise
        // the window dropped out from under it (a hole).
        //
        // TODO(substrate-durable-replay-sparse-rowid-gap): `oldest_id <=
        // high_water + 1` assumes `messaging_messages.id` is dense per channel.
        // It is not — the table is shared across channels (and parked rows
        // consume ids), so a trailing cursor with every owed row still retained
        // can read as a hole when another channel's ids fall between it and the
        // window edge. Deciding exact-vs-hole precisely needs per-channel dense
        // sequence numbers or an eviction watermark (the ring already has dense
        // seqs); the current check errs toward a spurious hole (duplicate replay
        // + gap signal), never toward silent loss. Lands with the resume model.
        //
        // TODO(substrate-durable-release-resume-ordering): a parked message
        // released after newer messages were retained keeps its original (old)
        // id, so it sorts below a resume cursor that advanced past those newer
        // ids and is never re-sent here — where the ring appends a released
        // message at a fresh seq above every trailing cursor. Aligning the two
        // needs durable release to move the row to a fresh id (or a
        // release-ordered anchor); this is the silent-loss direction and must be
        // closed before a resume-style durable consumer is wired.
        let oldest_id =
            db::channel_retained_window_min_id(&conn, self.channel_uuid, self.deferred_cap)
                .expect("a channel with a newest retained id has a window edge");
        if oldest_id <= high_water + 1 {
            // Strictly released rows only: the anchors above count the released
            // set, so the served suffix must match it and never leak a
            // due-but-unswept parked row.
            let owed = db::load_channel_messages_after_released(
                &conn,
                self.channel_uuid,
                high_water,
                self.deferred_cap,
            );
            StoreReplay {
                messages: into_arcs(owed),
                decision: ReplayDecision::Exact,
            }
        } else {
            let window =
                db::load_channel_retained_tail(&conn, self.channel_uuid, self.deferred_cap);
            StoreReplay {
                messages: into_arcs(window),
                decision: ReplayDecision::Gap(GapReason::HoleExceedsRing),
            }
        }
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
