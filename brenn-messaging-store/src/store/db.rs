//! `DbStore` — the durable retention store, one per `brenn:` / `mqtt:` /
//! `webhook:` channel.
//!
//! Channel-scoped face of the SQLite message tables, so a caller can hold
//! `Arc<dyn RetentionStore>` and not know which side of the durability line
//! it is on.
//!
//! Contents survive a restart, which is the only behavioural difference from
//! [`RingStore`](super::RingStore) that the contract admits.

use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use brenn_envelope::{ChannelCapabilities, MessageBody, MessageEnvelope};
use brenn_queue::{GapReason, QuotaExceeded, ReplayDecision};

use crate::db;
use brenn_db::Db;
use brenn_lib::messaging::ParticipantId;
use brenn_lib::messaging::config::Depth;

use super::{
    AdvanceOutcome, AppendOutcome, Attached, Committed, DeferralOutcome, DeferredMessage,
    DeliverableSubscriber, MessageSeq, NewMessage, Parked, ReleaseOutcome, Released, Relinquished,
    ResumeCursor, RetentionStore, StoreReplay, StoreRetained, SubscriberWindow,
    assert_sampled_detach_unasked, assert_sampled_head_unasked, compose_window, depth_bound,
};

fn store_retained((seq, envelope): (i64, MessageEnvelope)) -> StoreRetained {
    StoreRetained {
        seq: u64::try_from(seq).expect("messaging: negative retained_seq"),
        message: Arc::new(envelope),
    }
}

/// A `retained_seq` column value as a store position.
fn retained_seq(seq: i64) -> MessageSeq {
    MessageSeq(u64::try_from(seq).expect("messaging: negative retained_seq"))
}

/// A store position as a `retained_seq` column value.
fn seq_column(seq: MessageSeq) -> i64 {
    i64::try_from(seq.0).expect("messaging: retained_seq out of range")
}

/// The durable retention store for one channel.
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
    /// The channel's resume epoch, read from its row on first use. Immutable for
    /// the row's lifetime — it is minted with the row and dies with it, and no
    /// runtime path deletes a channel row — so one read serves every resume.
    resume_epoch: OnceLock<Uuid>,
}

impl std::fmt::Debug for DbStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DbStore")
            .field("channel_uuid", &self.channel_uuid)
            .field("address", &self.address)
            .field("deferred_cap", &self.deferred_cap)
            .finish_non_exhaustive()
    }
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
            resume_epoch: OnceLock::new(),
        }
    }

    /// The channel's resume epoch, cached after the first read.
    fn resume_epoch(&self, conn: &rusqlite::Connection) -> Uuid {
        *self
            .resume_epoch
            .get_or_init(|| db::channel_resume_epoch(conn, self.channel_uuid))
    }

    fn committed(inserted: db::InsertedMessage) -> Committed {
        let seq = inserted
            .retained_seq
            .expect("messaging: an appended message is assigned a retained_seq");
        Committed {
            message_uuid: inserted.uuid,
            seq: MessageSeq(u64::try_from(seq).expect("messaging: negative retained_seq")),
        }
    }

    /// Insert `msg` as one transaction, adopting its attachments, and confirm
    /// the adoption once it has committed. The caller has synced the
    /// attachments' bytes before taking the connection.
    fn insert(
        &self,
        conn: &rusqlite::Connection,
        msg: &NewMessage,
        deliver_after: Option<DateTime<Utc>>,
    ) -> db::InsertedMessage {
        let tx = conn.unchecked_transaction().expect("messaging: begin tx");
        let inserted = db::insert_message_in_tx(
            &tx,
            self.channel_uuid,
            &db::MessageRow {
                message_id: msg.message_id,
                source: &msg.source,
                sender: &msg.sender,
                body: &msg.body,
                urgency: msg.urgency,
                envelope_type: msg.envelope_type,
                reply_to_uuid: msg.reply_to.as_ref().map(|r| r.uuid),
                delivery_deadline: msg.delivery_deadline,
                deliver_after,
                impetus: msg.impetus,
                transport: msg.transport.as_ref(),
                attachments: &msg.attachments,
                parameters: &msg.parameters,
                publish_ts_ns: msg.publish_ts_ns,
            },
        );
        tx.commit().expect("messaging: commit tx");
        msg.attachments.confirm_adopted();
        inserted
    }

    /// Where this channel's retained set begins, or the seq it will assign next
    /// when it holds nothing — the boundary below which every message is gone.
    fn frontier(&self, conn: &rusqlite::Connection) -> u64 {
        db::channel_retention_frontier(conn, self.channel_uuid)
            .map(|seq| retained_seq(seq).0)
            .unwrap_or_else(|| {
                retained_seq(db::channel_last_retained_seq(conn, self.channel_uuid)).0 + 1
            })
    }

    /// Bring `subscriber`'s cursor row into line with this attach: a
    /// push-enabled subscriber gets one at its primed position (or keeps the
    /// position it already holds, with the caches retuned), a sampled one loses
    /// whatever it held.
    ///
    /// The primed position is the channel's retained-tail floor for
    /// `push_depth`, raised to `floor` when one is given and later — the
    /// inherited position of an [`RetentionStore::attach_from`]. A `floor` is
    /// checked against the next seq this channel would assign, and panics above
    /// it.
    ///
    /// The sampled branch is the demotion rule: a subscription that lands at
    /// depth 0 is never delivered to again, and a position left behind would be
    /// reported against by every eviction pass forever.
    ///
    /// Returns the store's own Created/Existing determination — row presence,
    /// and nothing else. A sampled attach creates no queue and so is always
    /// `Existing`.
    fn maintain_cursor(
        &self,
        conn: &rusqlite::Connection,
        subscriber: &ParticipantId,
        app_slug: &str,
        push_depth: Depth,
        floor: Option<MessageSeq>,
    ) -> Attached {
        if !push_depth.is_push_enabled() {
            db::delete_subscriber_cursor(conn, self.channel_uuid, subscriber);
            return Attached::Existing;
        }
        let tail = db::primed_position(conn, self.channel_uuid, push_depth);
        let primed = match floor {
            Some(floor) => {
                let head = db::channel_last_retained_seq(conn, self.channel_uuid);
                assert!(
                    seq_column(floor) <= head + 1,
                    "messaging store: {} inherited floor {} is above the next seq {} this \
                     channel would assign",
                    self.address,
                    floor.0,
                    head + 1
                );
                tail.max(seq_column(floor))
            }
            None => tail,
        };
        let created = db::ensure_subscriber_cursor(
            conn,
            self.channel_uuid,
            subscriber,
            app_slug,
            push_depth,
            primed,
        );
        if created {
            Attached::Created
        } else {
            Attached::Existing
        }
    }

    /// What an advance from a position at `next_owed` over a window whose oldest
    /// entry is `seen_floor` passes without having served: both figures
    /// subtractions between seqs.
    fn passed_over(
        &self,
        conn: &rusqlite::Connection,
        next_owed: u64,
        seen_floor: MessageSeq,
    ) -> AdvanceOutcome {
        let dropped = seen_floor.0.saturating_sub(next_owed);
        AdvanceOutcome {
            dropped,
            // Losses below the frontier were already charged by eviction; only
            // the still-retained part is charged here. A consumer that lost
            // nothing is charged nothing whatever the frontier is, so the read
            // that finds it stays off the keeping-up path.
            noise_charge: if dropped == 0 {
                0
            } else {
                seen_floor
                    .0
                    .saturating_sub(next_owed.max(self.frontier(conn)))
            },
        }
    }

    fn deferred_messages(rows: Vec<db::DeferredRow>) -> Vec<DeferredMessage> {
        rows.into_iter()
            .map(|row| DeferredMessage {
                release_at: row.release_at,
                envelope: Arc::new(row.envelope),
            })
            .collect()
    }

    /// Whether a parked row is `sender`'s to cancel or edit.
    fn owned_by(lookup: &db::DeferredLookup, sender: &str) -> bool {
        lookup.sender == sender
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

    async fn deliverable_subscribers(&self) -> Vec<DeliverableSubscriber> {
        let conn = self.db.lock().await;
        db::deliverable_cursor_subscribers(&conn, self.channel_uuid)
    }

    async fn has_deliverable(&self, subscriber: &ParticipantId) -> bool {
        let conn = self.db.lock().await;
        db::cursor_has_deliverable(&conn, self.channel_uuid, subscriber)
    }

    /// The retained span this subscriber's cursor sits in, with the new boundary
    /// cut from the position the cursor row holds.
    ///
    /// Both reads happen under one connection hold, so the boundary cannot name
    /// a message the window does not carry. A push-enabled `push_limit` retunes
    /// the row's depth cache, the caller staying its single authority; a sampled
    /// one is a read the row does not record.
    ///
    /// A sampled subscriber holds no cursor and is never delivered to: its
    /// window is all context, cut at a position above everything the channel
    /// ever assigned. A push-enabled read finds no cursor and answers `None`
    /// for the caller to judge.
    async fn window(
        &self,
        subscriber: &ParticipantId,
        push_limit: Depth,
        retain_limit: Depth,
    ) -> Option<SubscriberWindow> {
        let conn = self.db.lock().await;
        let next_owed = match db::load_subscriber_cursor(&conn, self.channel_uuid, subscriber) {
            Some(cursor) => {
                // A sampled read is a pure channel read: it delivers nothing, so
                // it does not touch the position it borrowed. Writing its zero
                // into the row would leave a depth the row's own contract says
                // cannot exist there, on a subscriber still listed as
                // deliverable.
                if push_limit.is_push_enabled() && cursor.push_depth != push_limit {
                    db::retune_subscriber_cursor_depth(
                        &conn,
                        self.channel_uuid,
                        subscriber,
                        push_limit,
                    );
                }
                retained_seq(cursor.next_owed_seq)
            }
            None => {
                if push_limit.is_push_enabled() {
                    return None;
                }
                MessageSeq(
                    retained_seq(db::channel_last_retained_seq(&conn, self.channel_uuid)).0 + 1,
                )
            }
        };
        let span = match (push_limit, retain_limit) {
            (Depth::Unbounded, _) | (_, Depth::Unbounded) => Depth::Unbounded,
            (p, r) => Depth::Bounded(depth_bound(p).max(depth_bound(r))),
        };
        let entries = db::load_channel_retained_window_seq(&conn, self.channel_uuid, span)
            .into_iter()
            .map(|(seq, envelope)| (retained_seq(seq), Arc::new(envelope)))
            .collect();
        Some(compose_window(entries, next_owed, push_limit))
    }

    /// One query from the later of the cursor and the push tail's floor,
    /// ascending, capped at `limit`; the cursor read and the select share one
    /// connection hold.
    async fn unseen_head(
        &self,
        subscriber: &ParticipantId,
        push_limit: Depth,
        limit: usize,
    ) -> Option<Vec<(MessageSeq, Arc<MessageEnvelope>)>> {
        assert_sampled_head_unasked(&self.address, push_limit);
        let conn = self.db.lock().await;
        let cursor = db::load_subscriber_cursor(&conn, self.channel_uuid, subscriber)?;
        let Some(tail_floor) = db::retained_tail_floor_seq(&conn, self.channel_uuid, push_limit)
        else {
            return Some(Vec::new());
        };
        let from = cursor.next_owed_seq.max(tail_floor);
        Some(
            db::load_channel_retained_from_seq(&conn, self.channel_uuid, from, limit)
                .into_iter()
                .map(|(seq, envelope)| (retained_seq(seq), Arc::new(envelope)))
                .collect(),
        )
    }

    /// Move the cursor to `through + 1` and report the unseen seqs no window
    /// served, both figures subtractions between seqs.
    ///
    /// `None` for a subscriber holding no cursor: there is no position to move
    /// and nothing to report, and nothing is written on that path.
    async fn advance(
        &self,
        subscriber: &ParticipantId,
        through: MessageSeq,
        seen_floor: MessageSeq,
    ) -> Option<AdvanceOutcome> {
        assert!(
            seen_floor.0 <= through.0.saturating_add(1),
            "messaging store: {} seen_floor {} is above the window it came from (through {})",
            self.address,
            seen_floor.0,
            through.0
        );
        let conn = self.db.lock().await;
        let cursor = db::load_subscriber_cursor(&conn, self.channel_uuid, subscriber)?;
        let next_owed = retained_seq(cursor.next_owed_seq).0;
        let outcome = self.passed_over(&conn, next_owed, seen_floor);
        if through.0 >= next_owed {
            db::set_subscriber_cursor_position(
                &conn,
                self.channel_uuid,
                subscriber,
                seq_column(MessageSeq(through.0 + 1)),
            );
        }
        Some(outcome)
    }

    /// The cursor row is the whole of the determination: it exists, or this
    /// attach creates it at the primed position. Nothing outside the store gets
    /// a say, so a queue that survived a restart cannot be re-primed by a caller
    /// that mis-remembers it, and one that never existed cannot be skipped.
    async fn attach(
        &self,
        subscriber: &ParticipantId,
        app_slug: &str,
        push_depth: Depth,
    ) -> Attached {
        let conn = self.db.lock().await;
        self.maintain_cursor(&conn, subscriber, app_slug, push_depth, None)
    }

    async fn attach_from(
        &self,
        subscriber: &ParticipantId,
        app_slug: &str,
        push_depth: Depth,
        floor: MessageSeq,
    ) -> Attached {
        assert!(
            push_depth.is_push_enabled(),
            "messaging store: {} attach_from for {} at a sampled push depth, which holds no \
             position to inherit into",
            self.address,
            subscriber.as_str()
        );
        let conn = self.db.lock().await;
        self.maintain_cursor(&conn, subscriber, app_slug, push_depth, Some(floor))
    }

    /// The cursor row is read and deleted under one connection hold, so the
    /// position reported is the one removed.
    async fn detach(&self, subscriber: &ParticipantId) -> Option<MessageSeq> {
        let conn = self.db.lock().await;
        let dropped = db::load_subscriber_cursor(&conn, self.channel_uuid, subscriber)
            .map(|row| retained_seq(row.next_owed_seq));
        db::delete_subscriber_cursor(&conn, self.channel_uuid, subscriber);
        dropped
    }

    /// The cursor is read, the window cut from it, the parked rows taken and
    /// the cursor row deleted under one connection hold; the cursor's depth
    /// cache is not retuned, since the row is about to go.
    async fn detach_taking_all(
        &self,
        subscriber: &ParticipantId,
        push_limit: Depth,
    ) -> Option<Relinquished> {
        assert_sampled_detach_unasked(&self.address, push_limit);
        let conn = self.db.lock().await;
        let cursor = db::load_subscriber_cursor(&conn, self.channel_uuid, subscriber)?;
        let next_owed = retained_seq(cursor.next_owed_seq);
        let entries = db::load_channel_retained_window_seq(&conn, self.channel_uuid, push_limit)
            .into_iter()
            .map(|(seq, envelope)| (retained_seq(seq), Arc::new(envelope)))
            .collect();
        let window = compose_window(entries, next_owed, push_limit);
        let unseen = window.new_entries().to_vec();
        let outrun = match unseen.first() {
            Some((floor, _)) => self.passed_over(&conn, next_owed.0, *floor),
            None => AdvanceOutcome::default(),
        };
        let parked =
            Self::deferred_messages(db::take_deferred_for_channel(&conn, self.channel_uuid));
        db::delete_subscriber_cursor(&conn, self.channel_uuid, subscriber);
        Some(Relinquished {
            unseen,
            outrun,
            parked,
        })
    }

    async fn take_deferred(&self) -> Vec<DeferredMessage> {
        let conn = self.db.lock().await;
        Self::deferred_messages(db::take_deferred_for_channel(&conn, self.channel_uuid))
    }

    /// Writes the message row, and nothing per subscriber.
    ///
    /// Reports no overflow: a commit charges nothing. What a subscriber lost is
    /// the distance between its position and the window its next read serves,
    /// reported at that read (or by the eviction pass that outran it), so a
    /// third figure taken here would double-count the same loss.
    async fn append(&self, msg: NewMessage) -> AppendOutcome {
        msg.attachments.make_durable();
        let conn = self.db.lock().await;
        AppendOutcome {
            committed: Self::committed(self.insert(&conn, &msg, None)),
            overflow: Vec::new(),
        }
    }

    /// The cursor lookup and the insert share one connection hold.
    async fn append_while_attached(
        &self,
        msg: NewMessage,
        subscriber: &ParticipantId,
    ) -> Option<AppendOutcome> {
        msg.attachments.make_durable();
        let conn = self.db.lock().await;
        db::load_subscriber_cursor(&conn, self.channel_uuid, subscriber)?;
        Some(AppendOutcome {
            committed: Self::committed(self.insert(&conn, &msg, None)),
            overflow: Vec::new(),
        })
    }

    /// Writes the message row without a retention position, which is the whole of
    /// what parks it: every read that could observe it is a retention read.
    async fn park(
        &self,
        msg: NewMessage,
        release_at: DateTime<Utc>,
    ) -> Result<Parked, QuotaExceeded> {
        msg.attachments.make_durable();
        let conn = self.db.lock().await;
        // Cap check and insert share the connection guard, so the count a publish
        // is admitted against is the count it is added to.
        if let Some(cap) = db::deferred_cap_refusal(&conn, self.channel_uuid, self.deferred_cap) {
            return Err(QuotaExceeded { cap });
        }
        // A parked message keeps its impetus and redeems on release: the
        // interaction happened, and when the message is processed is the usual
        // bus question, not an authority one.
        let inserted = self.insert(&conn, &msg, Some(release_at));
        Ok(Parked {
            message_uuid: inserted.uuid,
        })
    }

    /// The cursor lookup, the cap check and the insert share one connection
    /// hold, in that order.
    async fn park_while_attached(
        &self,
        msg: NewMessage,
        release_at: DateTime<Utc>,
        subscriber: &ParticipantId,
    ) -> Option<Result<Parked, QuotaExceeded>> {
        msg.attachments.make_durable();
        let conn = self.db.lock().await;
        db::load_subscriber_cursor(&conn, self.channel_uuid, subscriber)?;
        if let Some(cap) = db::deferred_cap_refusal(&conn, self.channel_uuid, self.deferred_cap) {
            return Some(Err(QuotaExceeded { cap }));
        }
        let inserted = self.insert(&conn, &msg, Some(release_at));
        Some(Ok(Parked {
            message_uuid: inserted.uuid,
        }))
    }

    async fn retained_tail(&self, limit: Depth) -> Vec<Arc<MessageEnvelope>> {
        let conn = self.db.lock().await;
        db::load_channel_retained_tail(&conn, self.channel_uuid, limit)
            .into_iter()
            .map(|(_, envelope)| Arc::new(envelope))
            .collect()
    }

    async fn replay_from(&self, cursor: Option<ResumeCursor>, limit: Depth) -> StoreReplay {
        let conn = self.db.lock().await;
        let epoch = self.resume_epoch(&conn);
        let cap = self.deferred_cap.narrowed_by(limit);

        let window = || -> Vec<StoreRetained> {
            db::load_channel_retained_window_seq(&conn, self.channel_uuid, cap)
                .into_iter()
                .map(store_retained)
                .collect()
        };
        let gap = |reason: GapReason| StoreReplay {
            epoch,
            messages: window(),
            decision: ReplayDecision::Gap(reason),
        };

        let Some(cursor) = cursor else {
            return StoreReplay {
                epoch,
                messages: window(),
                decision: ReplayDecision::Fresh,
            };
        };

        // A cursor from a different numbering domain — a wiped/recreated channel
        // row, or another store entirely — names seqs this epoch never assigned.
        if cursor.epoch != epoch {
            return gap(GapReason::EpochChanged);
        }

        // The persisted high-water decides the empty window: a cursor at it is up
        // to date even with no rows retained, one below it proves lost history,
        // one above it a store rolled backwards.
        let last_seq = u64::try_from(db::channel_last_retained_seq(&conn, self.channel_uuid))
            .expect("messaging: negative last_retained_seq");
        if cursor.seq == last_seq {
            return StoreReplay {
                epoch,
                messages: Vec::new(),
                decision: ReplayDecision::UpToDate,
            };
        }
        if cursor.seq > last_seq {
            return gap(GapReason::ResumeAhead);
        }

        // A trailing cursor is an exact suffix iff every sequence assigned above
        // it is still retained and the whole run fits the window cap. Counting
        // rather than testing the window's oldest edge is what keeps this exact
        // whatever eviction leaves behind: an edge test would read a window with
        // an interior hole as a contiguous suffix and serve it as `Exact`.
        let after = i64::try_from(cursor.seq).expect("messaging: resume seq out of range");
        let owed = last_seq - cursor.seq;
        let present = u64::try_from(db::channel_retained_count_after_seq(
            &conn,
            self.channel_uuid,
            after,
        ))
        .expect("messaging: negative retained-row count");
        let fits = match cap {
            Depth::Unbounded => true,
            Depth::Bounded(cap) => owed <= cap,
        };
        if present == owed && fits {
            let messages =
                db::load_channel_messages_after_seq(&conn, self.channel_uuid, after, cap)
                    .into_iter()
                    .map(store_retained)
                    .collect();
            StoreReplay {
                epoch,
                messages,
                decision: ReplayDecision::Exact,
            }
        } else {
            gap(GapReason::BeyondRetained)
        }
    }

    async fn next_release(&self) -> Option<DateTime<Utc>> {
        let conn = self.db.lock().await;
        db::earliest_channel_release(&conn, self.channel_uuid)
    }

    /// Moves each due message into retention with a fresh position, and writes
    /// nothing per subscriber: release is what puts the message where the
    /// positions can see it, and each subscriber reads it from its own.
    ///
    /// Reports no overflow, for the same reason [`RetentionStore::append`] does:
    /// entering retention charges nobody. A release that pushes a lagging
    /// subscriber's unseen messages out of the window is reported by the
    /// eviction pass and by that subscriber's next read.
    async fn release_due(&self, now: DateTime<Utc>) -> ReleaseOutcome {
        let conn = self.db.lock().await;
        let released = db::release_due_for_channel(&conn, self.channel_uuid, now)
            .into_iter()
            .map(|row| Released {
                seq: MessageSeq(
                    u64::try_from(row.retained_seq).expect("messaging: negative retained_seq"),
                ),
                envelope: Arc::new(row.envelope),
            })
            .collect();
        ReleaseOutcome {
            released,
            overflow: Vec::new(),
        }
    }

    async fn deferred_for_sender(&self, sender: &str) -> Vec<DeferredMessage> {
        let conn = self.db.lock().await;
        Self::deferred_messages(db::list_deferred_for_sender(
            &conn,
            self.channel_uuid,
            sender,
        ))
    }

    async fn deferred_senders(&self, now: DateTime<Utc>) -> Vec<String> {
        let conn = self.db.lock().await;
        db::list_deferred_senders(&conn, self.channel_uuid, now)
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
        let Some(lookup) = db::lookup_deferred(&conn, self.channel_uuid, message_uuid) else {
            return DeferralOutcome::NotDeferred {
                deliver_after: None,
            };
        };
        if !Self::owned_by(&lookup, sender) {
            return DeferralOutcome::WrongSender;
        }
        if lookup.release_at <= now {
            return DeferralOutcome::NotDeferred {
                deliver_after: Some(lookup.release_at),
            };
        }
        match db::delete_deferred(&conn, self.channel_uuid, lookup.message_id, now) {
            true => DeferralOutcome::Applied,
            false => DeferralOutcome::NotDeferred {
                deliver_after: None,
            },
        }
    }

    async fn edit_deferred(
        &self,
        sender: &str,
        message_uuid: Uuid,
        body: Option<MessageBody>,
        release_at: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> DeferralOutcome {
        let conn = self.db.lock().await;
        let Some(lookup) = db::lookup_deferred(&conn, self.channel_uuid, message_uuid) else {
            return DeferralOutcome::NotDeferred {
                deliver_after: None,
            };
        };
        if !Self::owned_by(&lookup, sender) {
            return DeferralOutcome::WrongSender;
        }
        if lookup.release_at <= now {
            return DeferralOutcome::NotDeferred {
                deliver_after: Some(lookup.release_at),
            };
        }
        let applied = db::edit_deferred(
            &conn,
            self.channel_uuid,
            lookup.message_id,
            body.as_ref(),
            release_at,
            now,
        );
        match applied {
            true => DeferralOutcome::Applied,
            false => DeferralOutcome::NotDeferred {
                deliver_after: None,
            },
        }
    }
}
