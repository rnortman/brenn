//! The wire subscription plane of an attachment: which channels this attacher
//! is subscribed to, at what depths, and where each one's stream stands.
//!
//! Sans-I/O and channel-keyed. [`Subscriptions`] owns exactly what the *wire*
//! says about a channel — the refcount of local subscribers holding it open, the
//! `Subscribe`/`Unsubscribe` handshake state, the opaque resume cursor, and the
//! per-span continuity check — and nothing about what the attacher does with the
//! messages. What it keeps of a channel (retention windows, activation) is the
//! embedder's store, above this layer.
//!
//! One subscription per channel per attachment: the wire delivers each message
//! once and fan-out to whatever the attacher binds to the channel is the
//! attacher's own business. That is the whole de-instancing — N local
//! subscribers on one channel are one wire subscription, refcounted here.
//!
//! Cursors are server-minted, opaque, and client-held: this layer stores the
//! latest one a channel accepted and echoes it verbatim on the next subscribe.
//! It never interprets one and persists nothing. Within one attachment plane a
//! cursor lives while at least one local subscriber holds its channel. An
//! embedder that kept a cursor beyond that — across its own restart, or past a
//! release — hands it back as the seed of an acquisition
//! ([`acquire_from`](Subscriptions::acquire_from)), and the plane presents it
//! exactly as it would one it had accepted itself.

use std::collections::BTreeMap;

use brenn_attach_proto::{ClientFrame, Cursor, DeliverRow, GapInfo, SubscribeOutcome};
use brenn_envelope::is_local_channel;

/// The two independent knobs a subscription is defined by.
///
/// Stated on the wire because they are core bus vocabulary, not a server-side
/// implementation detail: `push_depth` is what wakes the attacher, `retain_depth`
/// is what it may see. The server clamps both to whatever its own configuration
/// resolved for the channel, so an attacher that overstates them sees no
/// difference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubscriptionDepths {
    pub push_depth: u64,
    pub retain_depth: u64,
}

/// Whether a channel's subscription carries a resume claim across a reconnect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumePolicy {
    /// Ordinary: hold the latest accepted cursor and present it on the next
    /// subscribe, so an in-window transport blip is lossless.
    Resume,
    /// Never present a resume claim — every subscribe on this channel is a fresh
    /// attach that receives the retained window again.
    ///
    /// For a channel carrying retained state the attacher must re-apply on every
    /// attachment: a resumed cursor would be answered with zero deliveries on a
    /// same-epoch reconnect, and the state would never be re-applied. The
    /// attacher pays one redelivery per connect for that guarantee.
    Cursorless,
}

/// Where one channel's subscription stands on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WireState {
    /// No `Subscribe` is outstanding for this channel.
    Unsubscribed,
    /// A `Subscribe` was sent; awaiting its `SubscribeResult`.
    Pending,
    /// `SubscribeResult::Ok` arrived; the subscription is live.
    Active,
}

/// What one `SubscribeResult` settled.
///
/// Two shapes because the peer's two outcomes settle different things: an opened
/// subscription has a span, a replay and possibly a gap to describe, while an
/// unavailable channel has only its name — nothing opened, so there is nothing
/// about it to report but that it did not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubscribeSettlement {
    /// The peer acknowledged the subscription.
    Opened(SubscribeAck),
    /// The peer answered `Unavailable`: the channel is inside this attacher's
    /// grants but is not there right now.
    ///
    /// The plane has returned the channel to unsubscribed and dropped every
    /// local hold on it, exactly as the last release would have — so the
    /// embedder's own bookkeeping must forget it too, and a reattach never
    /// resubscribes it. The cursor is kept: a later acquisition of the same
    /// address presents it, and a cursor minted under a dead incarnation of the
    /// channel is the peer's incarnation guard to answer, not this layer's.
    ///
    /// Nothing is retried here. When to ask again is the embedder's policy —
    /// whatever told it the channel exists is what tells it to try — and an
    /// embedder whose peer cannot legally produce this treats it as fatal.
    Unavailable,
}

/// What an acknowledged `SubscribeResult` settled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribeAck {
    /// Frames the embedder must send — the deferred `Unsubscribe` of a channel
    /// whose last local subscriber detached while the `Subscribe` was in flight,
    /// and the `Unsubscribe`/`Subscribe` pair that enacts a statement replaced
    /// while it was in flight.
    pub frames: Vec<ClientFrame>,
    /// Whether the subscription is live now. False means the frames above closed
    /// the acknowledged subscription: nobody holds the channel any more, or a new
    /// statement is on its way in its place.
    pub live: bool,
    /// How many retained messages the server is about to replay. Informational
    /// here: what an empty replay *means* is the embedder's policy, and for a
    /// cursorless state channel it is a broken peer invariant.
    pub replay_count: u32,
    /// Present when replay could not cover the resume claim. Reported, never
    /// interpreted: this layer's answer to a gap is the resubscribe it already
    /// performed, and what staleness costs is the application's question.
    pub gap: Option<GapInfo>,
}

/// What to do with the rows of an accepted `Deliver`.
///
/// Per frame, not per row: a frame names one channel and the disposition is a
/// per-channel question, so a pass is taken whole or discarded whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliverDisposition {
    /// Route every row, in frame order. The subscription advanced its span
    /// across them and took the last row's cursor.
    ///
    /// `dropped` is the pass's loss, carried on its first row — the server's
    /// count of messages this channel lost since the previous delivery, which the
    /// channel's window rolled past this attacher's position. It is charged once
    /// per channel, and every local subscriber on the channel missed exactly
    /// those messages.
    Accept { dropped: u64 },
    /// Discard the whole frame: a pass from a span this attacher has already
    /// left, in flight when its `Unsubscribe` crossed the wire. It advances
    /// nothing — not the span, not the cursor — because a discarded delivery must
    /// not resume past a retained message the next fresh attach is owed.
    ///
    /// `first` marks the first discard of the current post-`Active` window, so a
    /// diagnostic can be raised once per span rather than once per straggler.
    /// Batching widens the race — a whole multi-row drain can be in flight across
    /// an `Unsubscribe` — so a straggling pass discards quietly rather than
    /// killing the attachment.
    ///
    /// `dropped` is the pass's loss, as `Accept` carries it, for the diagnostic
    /// to name. Nothing is charged with it: a discarded pass advances no position,
    /// so there is no position for the loss to land on.
    Discard { first: bool, dropped: u64 },
}

/// Per-channel wire bookkeeping.
struct ChannelSubscription {
    /// How many local subscribers hold this channel open. N on one channel is
    /// one wire subscription.
    refcount: u32,
    depths: SubscriptionDepths,
    resume_policy: ResumePolicy,
    wire: WireState,
    /// The opaque cursor of the last delivery accepted while `Active`, presented
    /// as `Subscribe.resume` on the next subscribe. Discarded the moment the
    /// refcount reaches zero: no local subscriber is owed replay, so a later
    /// fresh attach takes the retained tail rather than resuming past it.
    /// Survives a detach — the subscribers stay attached across a transport blip.
    token: Option<Cursor>,
    /// The largest `seq` accepted on the current span. The server assigns `seq`
    /// strictly increasing per span, so a delivery that does not exceed this is a
    /// peer bug. Reset at each subscribe: a span starts at its `SubscribeResult`
    /// with the counter back at 1.
    span_hw: Option<u64>,
    /// Whether this channel reached `Active` at some point on the current
    /// attachment. A delivery while this is set but the channel is not currently
    /// `Active` is a tolerated straggler; a delivery while it is unset is
    /// inexplicable — the peer's writer orders the `SubscribeResult` ahead of any
    /// replay — and is fatal.
    has_been_active: bool,
    /// Whether a straggler has already been reported in the current post-`Active`
    /// window. Caps the diagnostic at one per span: stragglers are peer-paced, so
    /// nothing may ride an unbounded diagnostic channel on them.
    straggler_reported: bool,
    /// The subscription the outstanding `Subscribe` states, resume claim
    /// included, while one is in flight. Compared against the entry's current
    /// statement when the result lands: an entry restated while nobody held it
    /// describes a subscription the peer has not been told about, and that is
    /// where it is told. The claim is part of the statement because the peer
    /// answers a `Subscribe` from the position it names: an acknowledgement of
    /// a released holder's cursor is not an answer to a new holder that starts
    /// elsewhere.
    stated: Option<Statement>,
}

/// What one `Subscribe` states: its depths, its policy, and the resume claim it
/// carried.
type Statement = (SubscriptionDepths, ResumePolicy, Option<Cursor>);

impl ChannelSubscription {
    /// The resume claim a `Subscribe` sent now would carry.
    fn claim(&self) -> Option<Cursor> {
        match self.resume_policy {
            ResumePolicy::Resume => self.token.clone(),
            ResumePolicy::Cursorless => None,
        }
    }

    /// The statement a `Subscribe` sent now would make.
    fn statement(&self) -> Statement {
        (self.depths, self.resume_policy, self.claim())
    }

    /// Move to `Pending` for a fresh `Subscribe`, reset the span, and answer with
    /// the resume claim to put on it. Class-blind: the peer decides what a cursor
    /// means, including a stale one.
    fn prepare_subscribe(&mut self) -> Option<Cursor> {
        self.wire = WireState::Pending;
        self.span_hw = None;
        let statement = self.statement();
        let claim = statement.2.clone();
        self.stated = Some(statement);
        claim
    }

    fn subscribe_frame(&mut self, channel: &str) -> ClientFrame {
        let resume = self.prepare_subscribe();
        ClientFrame::Subscribe {
            channel: channel.to_string(),
            push_depth: self.depths.push_depth,
            retain_depth: self.depths.retain_depth,
            resume,
        }
    }
}

fn unsubscribe_frame(channel: &str) -> ClientFrame {
    ClientFrame::Unsubscribe {
        channel: channel.to_string(),
    }
}

/// The attachment's wire subscriptions, keyed by channel address.
///
/// The embedder drives it: [`acquire`](Subscriptions::acquire) and
/// [`release`](Subscriptions::release) as its local subscribers come and go,
/// [`on_attached`](Subscriptions::on_attached) and
/// [`on_detached`](Subscriptions::on_detached) as the connection under it comes
/// and goes, and the two intake methods as the peer answers. Frames come back to
/// be sent; a `Result::Err` is a peer contract the layer cannot reconcile, which
/// the embedder turns into a fatal on its connection.
#[derive(Default)]
pub struct Subscriptions {
    channels: BTreeMap<String, ChannelSubscription>,
    /// Whether an attachment is live. Off it there is no wire to carry a
    /// `Subscribe`, so acquisitions are recorded and subscribed at the next
    /// attach.
    live: bool,
}

impl Subscriptions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Take a reference on `channel`, subscribing it if this is the first.
    ///
    /// `depths` is the channel's whole subscription, not one local subscriber's
    /// share: the wire has one subscription per channel, so an embedder holding
    /// several local subscribers on one channel folds their depths itself — it is
    /// the layer with the binding table — and states the fold identically at every
    /// acquisition of a channel it already holds. Two different statements for one
    /// channel mean the embedder holds two ideas about a single wire subscription,
    /// which is not representable; it panics rather than silently honouring one of
    /// them. So does a `local:` address (a confined channel never crosses the
    /// wire), a changed [`ResumePolicy`], and depths of `0/0` (a subscription that
    /// neither wakes nor shows anything, which the peer refuses as a violation).
    ///
    /// A channel nobody holds is owed no subscription — its entry survives only to
    /// tell stragglers from inexplicable deliveries — so the first acquisition
    /// after the last release states the subscription afresh and may state it
    /// differently. That holds while a `Subscribe` is still in flight too: the
    /// statement recorded here replaces what that frame said, and the replacement
    /// is enacted when its `SubscribeResult` lands
    /// ([`on_subscribe_result`](Subscriptions::on_subscribe_result) closes the
    /// acknowledged subscription and opens the restated one). An embedder whose
    /// fold is itself state that the peer delivers — a new configuration can arrive
    /// before the previous one's subscribes are answered — needs that to be a
    /// reconcile rather than a panic.
    pub fn acquire(
        &mut self,
        channel: &str,
        depths: SubscriptionDepths,
        resume_policy: ResumePolicy,
    ) -> Vec<ClientFrame> {
        self.acquire_seeded(channel, depths, resume_policy, None)
    }

    /// Take the first reference on `channel` under [`ResumePolicy::Resume`],
    /// starting it at `seed`: the `Subscribe` this acquisition sends presents
    /// `seed` as its resume claim.
    ///
    /// For an embedder that kept a cursor this plane no longer holds — across a
    /// restart of its own process, typically. The seed replaces whatever cursor
    /// the entry kept, including one kept across an `Unavailable`. It is neither
    /// interpreted nor checked against `channel`: the peer answers a cursor
    /// presented on a channel other than its own as a protocol violation, and
    /// keying seeds by channel is the embedder's responsibility.
    ///
    /// Panics on a channel somebody already holds — a seed for an open
    /// subscription is a second idea about it, which is not representable — and
    /// on everything [`acquire`](Subscriptions::acquire) panics on. A channel
    /// nobody holds whose `Subscribe` is still in flight may be seeded: as with a
    /// restated depth, the acknowledgement of the old claim is closed and the
    /// seeded subscription opened when it lands.
    pub fn acquire_from(
        &mut self,
        channel: &str,
        depths: SubscriptionDepths,
        seed: Cursor,
    ) -> Vec<ClientFrame> {
        assert!(
            self.refcount(channel) == 0,
            "attach client: {channel:?} seeded while already held"
        );
        self.acquire_seeded(channel, depths, ResumePolicy::Resume, Some(seed))
    }

    /// Take the first reference on `channel` under [`ResumePolicy::Resume`]
    /// with no starting position: the `Subscribe` this acquisition sends
    /// presents no resume claim, and the peer answers with its retained window.
    ///
    /// For an embedder that keeps its own record of where each channel stands
    /// and has none for this one: whatever cursor the entry kept — across an
    /// `Unavailable`, typically — is discarded, so the wire does not resume
    /// from a position the embedder has given up. Panics as
    /// [`acquire_from`](Subscriptions::acquire_from) does.
    pub fn acquire_fresh(&mut self, channel: &str, depths: SubscriptionDepths) -> Vec<ClientFrame> {
        assert!(
            self.refcount(channel) == 0,
            "attach client: {channel:?} started fresh while already held"
        );
        if let Some(entry) = self.channels.get_mut(channel) {
            entry.token = None;
        }
        self.acquire_seeded(channel, depths, ResumePolicy::Resume, None)
    }

    /// [`acquire`](Subscriptions::acquire), and with a seed, the entry's cursor
    /// replaced by it before anything is sent.
    fn acquire_seeded(
        &mut self,
        channel: &str,
        depths: SubscriptionDepths,
        resume_policy: ResumePolicy,
        seed: Option<Cursor>,
    ) -> Vec<ClientFrame> {
        assert!(
            !is_local_channel(channel),
            "attach client: {channel:?} is confined and never crosses the wire"
        );
        assert!(
            depths.push_depth > 0 || depths.retain_depth > 0,
            "attach client: subscription on {channel:?} states no depth on either knob"
        );
        let live = self.live;
        let entry = self
            .channels
            .entry(channel.to_string())
            .or_insert(ChannelSubscription {
                refcount: 0,
                depths,
                resume_policy,
                wire: WireState::Unsubscribed,
                token: None,
                span_hw: None,
                has_been_active: false,
                straggler_reported: false,
                stated: None,
            });
        // Nothing holds this channel: what the entry carries is straggler
        // tolerance and, while a `Subscribe` is in flight, a statement nobody is
        // owed any more — so this acquisition is the one that says what to
        // subscribe.
        if entry.refcount == 0 {
            entry.depths = depths;
            entry.resume_policy = resume_policy;
        }
        assert!(
            entry.depths == depths && entry.resume_policy == resume_policy,
            "attach client: {channel:?} re-acquired with a different subscription \
             ({depths:?}, {resume_policy:?} against {:?}, {:?})",
            entry.depths,
            entry.resume_policy
        );
        if seed.is_some() {
            entry.token = seed;
        }
        entry.refcount = entry.refcount.saturating_add(1);
        match entry.wire {
            WireState::Unsubscribed if live => vec![entry.subscribe_frame(channel)],
            WireState::Unsubscribed | WireState::Pending | WireState::Active => Vec::new(),
        }
    }

    /// Release one reference, unsubscribing `channel` when the last goes.
    ///
    /// Releasing a channel with no reference is an embedder bug and panics: a
    /// detach without a matching attach means the caller's own bookkeeping is
    /// wrong, and carrying on would leave a subscription nobody can ever close.
    pub fn release(&mut self, channel: &str) -> Vec<ClientFrame> {
        let entry = self.channels.get_mut(channel).unwrap_or_else(|| {
            panic!("attach client: release of unsubscribed channel {channel:?}")
        });
        entry.refcount = entry
            .refcount
            .checked_sub(1)
            .unwrap_or_else(|| panic!("attach client: refcount underflow on {channel:?}"));
        if entry.refcount > 0 {
            return Vec::new();
        }
        // Nobody is owed replay any more, so the cursor goes: a later fresh
        // attach takes the retained tail rather than resuming past it.
        entry.token = None;
        let frames = match entry.wire {
            WireState::Active => {
                entry.wire = WireState::Unsubscribed;
                vec![unsubscribe_frame(channel)]
            }
            // Pending: the `Unsubscribe` waits for the `SubscribeResult` — the
            // peer will not accept one for a subscription it has not yet
            // acknowledged. Unsubscribed: nothing was ever open.
            WireState::Pending | WireState::Unsubscribed => Vec::new(),
        };
        self.forget_if_spent(channel);
        frames
    }

    /// The attachment came up: subscribe every channel that still has a local
    /// subscriber, presenting each one's retained cursor.
    ///
    /// The composition of [`go_live`](Subscriptions::go_live) and
    /// [`resubscribe_survivors`](Subscriptions::resubscribe_survivors), for an
    /// embedder whose subscribable set does not depend on anything the
    /// attachment is about to deliver.
    pub fn on_attached(&mut self) -> Vec<ClientFrame> {
        self.go_live();
        self.resubscribe_survivors()
    }

    /// Mark the attachment live, subscribing nothing.
    ///
    /// For the embedder that cannot resubscribe at attach time because the set
    /// it may subscribe is itself state the attachment delivers: a channel the
    /// peer's current configuration no longer admits is a protocol violation to
    /// subscribe, so an embedder that resubscribed its previous set first would
    /// be killed for it on exactly the reconnect that carries the new set. Such
    /// an embedder goes live, takes its configuration, reconciles its references
    /// against it, and only then calls
    /// [`resubscribe_survivors`](Subscriptions::resubscribe_survivors) —
    /// meanwhile the acquisition of the configuration channel itself emits its
    /// own `Subscribe`, because the attachment is already live.
    pub fn go_live(&mut self) {
        self.live = true;
    }

    /// Subscribe every channel that has a local subscriber and no open
    /// subscription, presenting each one's retained cursor.
    ///
    /// A channel at refcount zero is left alone — it holds no cursor and no
    /// subscriber, so no `Subscribe` is ever emitted for it.
    pub fn resubscribe_survivors(&mut self) -> Vec<ClientFrame> {
        let mut frames = Vec::new();
        for (channel, entry) in self.channels.iter_mut() {
            if entry.refcount > 0 && entry.wire == WireState::Unsubscribed {
                frames.push(entry.subscribe_frame(channel));
            }
        }
        frames
    }

    /// The attachment went away. Every wire subscription died with it, so each
    /// channel drops back to `Unsubscribed` and its span state clears — a span
    /// cannot outlive the connection that opened it. Cursors survive: their
    /// owners are still attached, and echoing one is what makes a transport blip
    /// lossless.
    pub fn on_detached(&mut self) {
        self.live = false;
        self.channels.retain(|_, entry| entry.refcount > 0);
        for entry in self.channels.values_mut() {
            entry.wire = WireState::Unsubscribed;
            entry.span_hw = None;
            entry.has_been_active = false;
            entry.straggler_reported = false;
        }
    }

    /// Intake one `SubscribeResult`.
    ///
    /// It must answer a `Pending` channel: the peer's writer orders the result
    /// ahead of any replay, so a result for a channel this attacher is not
    /// waiting on is unreconcilable. An `Unavailable` answer settles to
    /// [`SubscribeSettlement::Unavailable`], whose doc states what the plane did
    /// with the channel.
    ///
    /// This is also where a subscription restated while its `Subscribe` was in
    /// flight is enacted — the acknowledged subscription is closed and the current
    /// statement subscribed in its place.
    pub fn on_subscribe_result(
        &mut self,
        channel: &str,
        outcome: SubscribeOutcome,
        replay_count: u32,
        gap: Option<GapInfo>,
    ) -> Result<SubscribeSettlement, String> {
        let entry = match self.channels.get_mut(channel) {
            Some(entry) if entry.wire == WireState::Pending => entry,
            _ => {
                return Err(format!(
                    "SubscribeResult for a channel not pending: {channel}"
                ));
            }
        };
        match outcome {
            SubscribeOutcome::Ok => {}
            SubscribeOutcome::Unavailable => {
                // Nothing opened, so nothing is owed the peer: no `Unsubscribe`
                // closes a subscription that never existed, and no span means no
                // straggler to tolerate. The holds go because the alternative is
                // a channel the plane would resubscribe at every attach and the
                // peer would refuse at every attach. The cursor stays: it costs
                // one entry and it is what makes a re-acquisition after the
                // channel comes back lossless.
                entry.wire = WireState::Unsubscribed;
                entry.refcount = 0;
                entry.span_hw = None;
                entry.stated = None;
                return Ok(SubscribeSettlement::Unavailable);
            }
        }
        // The channel has now been acknowledged on this attachment, even if the
        // next line immediately closes it again: that is what makes a delivery
        // crossing the `Unsubscribe` a straggler rather than an inexplicable one.
        entry.has_been_active = true;
        entry.straggler_reported = false;
        let restated = entry.stated.as_ref() != Some(&entry.statement());
        let (frames, live) = if entry.refcount == 0 {
            entry.wire = WireState::Unsubscribed;
            (vec![unsubscribe_frame(channel)], false)
        } else if restated {
            // Every holder released and a new one acquired while this `Subscribe`
            // was unanswered, stating the channel differently — other depths, or
            // another resume claim (the released holder's cursor went with it, or
            // the new holder brought a seed). What the peer has
            // just acknowledged is the old statement — one open subscription has
            // one statement, so it is closed and the restated one sent in its
            // place. Deliveries from the acknowledged span cross as stragglers and
            // are replayed under the new subscription.
            let close = unsubscribe_frame(channel);
            (vec![close, entry.subscribe_frame(channel)], false)
        } else {
            entry.wire = WireState::Active;
            (Vec::new(), true)
        };
        // No pruning here even when the deferred `Unsubscribe` just closed it:
        // the channel has been active, so a straggler is still possible and its
        // entry is what tells one from an inexplicable delivery.
        Ok(SubscribeSettlement::Opened(SubscribeAck {
            frames,
            live,
            replay_count,
            gap,
        }))
    }

    /// Intake one `Deliver`'s wire half — a whole delivery pass on one channel —
    /// answering what to do with its rows.
    ///
    /// The channel is settled once for the frame, then each row's `seq` is taken
    /// in frame order against the span high-water, so a pass whose interior
    /// regresses is refused as a whole. The resume token comes from the last row:
    /// it is the newest position the pass carried.
    ///
    /// Fatal, rather than tolerated, for a pass with no rows, for a loss reported
    /// anywhere but on the pass's first row, for a delivery on a channel this
    /// attachment never had open, and for a `seq` that does not exceed the span's
    /// high-water. All four say the peer is not keeping the contract this attacher
    /// takes everything else on faith from. The two frame-shape refusals come
    /// first, before the channel is settled, so no disposition ever describes a
    /// frame the peer should not have written — a straggling pass is tolerated for
    /// racing an `Unsubscribe`, not for being malformed.
    ///
    /// Nothing is half-taken: the span and the cursor move only once every row
    /// has passed its check, so a refused pass leaves the subscription exactly
    /// where it stood.
    pub fn on_deliver(
        &mut self,
        channel: &str,
        rows: &[DeliverRow],
    ) -> Result<DeliverDisposition, String> {
        let Some((head, rest)) = rows.split_first() else {
            return Err(format!("Deliver with no rows on {channel}"));
        };
        if let Some(row) = rest.iter().find(|row| row.dropped != 0) {
            return Err(format!(
                "Deliver on {channel} reports {} dropped past its first row: a pass's loss \
                 belongs to the subscription and rides the row that follows it",
                row.dropped
            ));
        }
        let dropped = head.dropped;
        let last = rest.last().unwrap_or(head);
        let entry = match self.channels.get_mut(channel) {
            Some(entry) if entry.has_been_active => entry,
            _ => {
                return Err(format!(
                    "Deliver on a channel never active on this attachment: {channel}"
                ));
            }
        };
        if entry.wire != WireState::Active {
            let first = !entry.straggler_reported;
            entry.straggler_reported = true;
            return Ok(DeliverDisposition::Discard { first, dropped });
        }
        let mut hw = entry.span_hw;
        for row in rows {
            if let Some(seen) = hw
                && row.seq <= seen
            {
                return Err(format!(
                    "Deliver seq regression on {channel}: {} not greater than {seen}",
                    row.seq
                ));
            }
            hw = Some(row.seq);
        }
        entry.span_hw = hw;
        if entry.resume_policy == ResumePolicy::Resume {
            entry.token = Some(last.cursor.clone());
        }
        Ok(DeliverDisposition::Accept { dropped })
    }

    /// Whether `channel` has a live wire subscription right now.
    pub fn is_active(&self, channel: &str) -> bool {
        self.channels
            .get(channel)
            .is_some_and(|entry| entry.wire == WireState::Active)
    }

    /// Whether a `Subscribe` of `channel` is on the wire unanswered right now.
    ///
    /// Read straight after [`Self::on_subscribe_result`], it is `true` exactly
    /// when that settlement restated the channel: the new `Subscribe` it handed
    /// out is unanswered in its turn.
    pub fn is_pending(&self, channel: &str) -> bool {
        self.channels
            .get(channel)
            .is_some_and(|entry| entry.wire == WireState::Pending)
    }

    /// How many local subscribers hold `channel` open.
    pub fn refcount(&self, channel: &str) -> u32 {
        self.channels.get(channel).map_or(0, |entry| entry.refcount)
    }

    /// The depths currently stated for `channel`, or `None` for a channel this
    /// attacher holds no entry for.
    ///
    /// The statement an embedder must match at every further acquisition. An
    /// embedder whose fold can change — its configuration is itself state the
    /// peer delivers — reads it to tell a fold that still agrees with the open
    /// subscription from one that requires closing and reopening it.
    pub fn depths(&self, channel: &str) -> Option<SubscriptionDepths> {
        self.channels.get(channel).map(|entry| entry.depths)
    }

    /// Every channel with at least one local subscriber, in address order.
    pub fn held_channels(&self) -> Vec<&str> {
        self.channels
            .iter()
            .filter(|(_, entry)| entry.refcount > 0)
            .map(|(channel, _)| channel.as_str())
            .collect()
    }

    /// Drop a channel's entry once it can no longer answer for anything: no
    /// subscriber, nothing open, and no span whose stragglers are still owed
    /// tolerance. An entry that *has* been active is kept until the attachment
    /// ends, which is when its stragglers stop being possible.
    fn forget_if_spent(&mut self, channel: &str) {
        let spent = self.channels.get(channel).is_some_and(|entry| {
            entry.refcount == 0 && entry.wire == WireState::Unsubscribed && !entry.has_been_active
        });
        if spent {
            self.channels.remove(channel);
        }
    }
}

#[cfg(test)]
mod tests;
