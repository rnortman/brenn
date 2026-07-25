//! `EphemeralBus` — the in-memory, best-effort, non-persistent bus for
//! `ephemeral:` channels.
//!
//! Unlike the durable publish pipeline (`publish/mod.rs`), ephemeral messages
//! have no DB row: each channel's retention is a [`RingStore`] plus a
//! `tokio::sync::broadcast` fan-out to currently-attached subscribers. Loss is
//! detectable via `(epoch, seq)` — a per-boot `epoch` and a dense per-channel
//! `seq`. Delivery is best-effort: a publish with no attached subscribers still
//! assigns a seq and retains in the store, so a later fresh subscribe sees it.
//!
//! This module holds construction, the publish pipeline, and the
//! subscribe/attach/detach API (store replay + live broadcast fan-out).
//! The two pipelines share only the building-block gate helpers in `gates.rs`;
//! orchestration is separate.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Utc};
use tokio::sync::broadcast;
use tracing::{debug, warn};
use uuid::Uuid;

use brenn_envelope::{ChannelScheme, MessageEnvelope, Urgency};
use brenn_queue::{ReplayDecision, Resume};

use crate::access::AppPolicy;
use crate::messaging::gates::{check_body_size, publish_acl_allows, well_formed_name};
use crate::messaging::store::ring::{Appended, ReleasedBatch, RetainedMessage};
use crate::messaging::store::{RingStore, RingStores};
use crate::messaging::{EPHEMERAL_ADDRESS_PREFIX, ParticipantId};

// ---------------------------------------------------------------------------
// Sanity caps (memory) and rate-gate tuning
// ---------------------------------------------------------------------------

/// Per-channel broadcast-ring capacity.
///
/// `tokio::sync::broadcast::channel` pre-allocates its ring, so this is an
/// allocation: ≈ `capacity × size_of::<slot>` per channel. It bounds how far a
/// slow attached receiver may lag before it is charged a typed gap; it is not
/// an operator knob.
pub const EPHEMERAL_BROADCAST_CAPACITY: u32 = 256;

// ---------------------------------------------------------------------------
// Core types
// ---------------------------------------------------------------------------

/// A single ephemeral message plus its per-channel sequence number. Shared by
/// the channel's retention store and the broadcast fan-out as one `Arc` — one
/// allocation per message regardless of subscriber count.
pub type EphemeralDelivery = RetainedMessage;

/// One ephemeral channel: its retention store, precomputed address, broadcast
/// sender, and successful-publish counter.
struct EphemeralChannel {
    /// Per-channel retention and seq assignment.
    store: Arc<RingStore>,
    /// `"ephemeral:<name>"`, precomputed at construction.
    address: String,
    tx: broadcast::Sender<Arc<EphemeralDelivery>>,
    /// Held across store-append + broadcast-send on publish, and across
    /// `tx.subscribe()` + replay on attach.
    ///
    /// The store has its own lock, but it cannot cover the broadcast handle, and
    /// the attach boundary needs both under one critical section: with this gate
    /// a message is either entirely in an attaching subscriber's replay or
    /// entirely on its receiver — never lost, never delivered twice.
    fan_out_gate: Mutex<()>,
    /// Successful-publish count; lock-free increment on the already-resolved
    /// channel (no parallel map to keep in sync).
    publishes: AtomicU64,
}

/// Component-owned observability counters, shared via `Arc`.
struct EphemeralMetrics {
    /// Per-`(channel, participant)` overflow-dropped message count, summed from
    /// broadcast `Lagged` events.
    drops: Mutex<HashMap<(String, String), u64>>,
    /// Per-`(channel, participant)` delivery-time ACL denials. Expected to stay
    /// zero (policies are boot-static); nonzero signals a wiring bug.
    delivery_denied: Mutex<HashMap<(String, String), u64>>,
}

impl EphemeralMetrics {
    /// Increment a `(channel, participant)`-keyed counter by `n`. Shared by the
    /// structurally-identical `drops` and `delivery_denied` maps so the
    /// lock/entry/increment discipline lives in one place.
    fn bump_pair(
        map: &Mutex<HashMap<(String, String), u64>>,
        channel: &str,
        participant: &str,
        n: u64,
    ) {
        *map.lock()
            .expect("ephemeral: metrics lock poisoned")
            .entry((channel.to_owned(), participant.to_owned()))
            .or_insert(0) += n;
    }

    /// Read a `(channel, participant)`-keyed counter (0 if absent).
    fn get_pair(
        map: &Mutex<HashMap<(String, String), u64>>,
        channel: &str,
        participant: &str,
    ) -> u64 {
        *map.lock()
            .expect("ephemeral: metrics lock poisoned")
            .get(&(channel.to_owned(), participant.to_owned()))
            .unwrap_or(&0)
    }
}

/// In-memory best-effort bus for `ephemeral:` channels.
pub struct EphemeralBus {
    /// Per-boot epoch (`Uuid::new_v4()` at construction). A resume across a
    /// different epoch is a guaranteed gap.
    epoch: Uuid,
    /// Instance source, written into each envelope's `source`.
    source: Arc<str>,
    /// Body-size cap (same constant as durable).
    max_body_bytes: usize,
    /// Channels keyed by bare name; immutable after boot.
    channels: HashMap<String, EphemeralChannel>,
    metrics: Arc<EphemeralMetrics>,
}

// ---------------------------------------------------------------------------
// Publish
// ---------------------------------------------------------------------------

impl EphemeralBus {
    /// Construct the bus over the process's non-durable stores, one fan-out per
    /// transportable (`ephemeral:`) channel. `local:` stores are skipped: a
    /// confined channel never crosses the process boundary.
    pub fn new(stores: &RingStores, source: Arc<str>, max_body_bytes: usize) -> Arc<Self> {
        Self::with_broadcast_capacity(stores, source, max_body_bytes, EPHEMERAL_BROADCAST_CAPACITY)
    }

    /// The same bus with a chosen fan-out ring size.
    ///
    /// The size is not an operator knob — production always takes
    /// [`EPHEMERAL_BROADCAST_CAPACITY`]. It is settable so that a test of
    /// lag-and-drop behaviour can overrun a small ring instead of publishing
    /// hundreds of real messages through the rate gate to overrun the real one.
    pub fn with_broadcast_capacity(
        stores: &RingStores,
        source: Arc<str>,
        max_body_bytes: usize,
        broadcast_capacity: u32,
    ) -> Arc<Self> {
        let mut channels = HashMap::with_capacity(stores.len());
        // One epoch across every channel of the bus: they are all lost together
        // on restart, so the registry stamps them all alike.
        let epoch = stores.epoch();

        for store in stores.iter() {
            if !store.capabilities().transportable {
                continue; // confined (`local:`) — no wire to fan out to
            }
            let name = store
                .address()
                .strip_prefix(EPHEMERAL_ADDRESS_PREFIX)
                .expect("transportable ring store must carry the ephemeral: prefix")
                .to_owned();
            let address = store.address().to_owned();
            // The initial receiver is dropped: a publish with zero attached
            // subscribers is contract-conformant (best-effort), so `tx.send`
            // erroring on no-receivers is expected and ignored at publish time.
            let (tx, _rx) = broadcast::channel(broadcast_capacity as usize);
            let displaced = channels.insert(
                name.clone(),
                EphemeralChannel {
                    store: Arc::clone(store),
                    address,
                    tx,
                    fan_out_gate: Mutex::new(()),
                    publishes: AtomicU64::new(0),
                },
            );
            assert!(
                displaced.is_none(),
                "ephemeral channel {name:?} declared twice",
            );
        }

        Arc::new(Self {
            epoch,
            source,
            max_body_bytes,
            channels,
            metrics: Arc::new(EphemeralMetrics {
                drops: Mutex::new(HashMap::new()),
                delivery_denied: Mutex::new(HashMap::new()),
            }),
        })
    }

    /// The per-boot epoch.
    pub fn epoch(&self) -> Uuid {
        self.epoch
    }

    /// The retention store backing a channel, by bare name (`None` for an
    /// unknown name).
    pub fn store(&self, name: &str) -> Option<&Arc<RingStore>> {
        self.channels.get(name).map(|c| &c.store)
    }

    /// Successful-publish count for a channel (0 for an unknown name).
    pub fn publish_count(&self, name: &str) -> u64 {
        self.channels
            .get(name)
            .map(|c| c.publishes.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    /// Overflow-dropped message count for a `(channel, participant)` pair.
    /// `name` is the bare channel name (matching `publish_count`).
    pub fn drop_count(&self, name: &str, participant: &str) -> u64 {
        EphemeralMetrics::get_pair(&self.metrics.drops, name, participant)
    }

    /// Delivery-time ACL-denial count for a `(channel, participant)` pair.
    pub fn delivery_denied_count(&self, name: &str, participant: &str) -> u64 {
        EphemeralMetrics::get_pair(&self.metrics.delivery_denied, name, participant)
    }

    /// Apply one entry of an activation flush that is **already paid for**.
    ///
    /// Runs the validate-only gates and performs seq assignment, ring append,
    /// and broadcast send exactly as [`EphemeralBus::publish`] does, with two
    /// differences:
    ///
    /// - **The per-sender rate gate is never consulted.** This is the backend's
    ///   own tiering, not a bypass: a flush is metered per call at buffer time by
    ///   the host that mints the activation, and its wire rate is metered by the
    ///   caller's one all-or-nothing draw against the per-instance backstop
    ///   before any entry is applied. The wall-clock per-sender bucket meters
    ///   *ad-hoc* sends — the single-`Publish` path still routes through
    ///   `publish` and its gate. Nothing downstream of an admitted flush's buffer
    ///   is permitted to refuse, because refusing would lose entries of a batch
    ///   the client was already answered `Ok`.
    /// - **`publish_ts` is the caller's**, not minted here: the caller stamps the
    ///   whole batch in call order in one pass before splitting it by substrate,
    ///   so call order is visible across the class boundary at ns precision.
    ///
    /// The gates **panic rather than return**: every client-reachable failure was
    /// already answered as a violation by the caller's per-entry resolve against
    /// its boot-resolved output map, so a failure here means the caller's map
    /// disagrees with this bus's channels or the principal's policy — publishing
    /// anyway would route traffic no operator authorized.
    ///
    /// Caller invariant, as for `publish`: `sender` and `policy` MUST both be
    /// derived from the same config-resolved principal, never from client input.
    ///
    /// Returns the append's outcome, whose `overflow` names every attached
    /// subscriber whose owed messages this entry evicted. The caller must route
    /// it to the noise ladder: the eviction charge is booked as reported the
    /// moment it happens, so a discarded event is a drop no later take will ever
    /// surface.
    #[must_use]
    pub fn publish_prepaid(
        &self,
        sender: &ParticipantId,
        policy: &AppPolicy,
        addr: &str,
        body: &str,
        urgency: Urgency,
        publish_ts: DateTime<Utc>,
    ) -> Appended {
        let name = well_formed_name(addr, ChannelScheme::Ephemeral).unwrap_or_else(|| {
            panic!(
                "publish_prepaid: bound output {addr:?} is not a well-formed ephemeral: address \
                 — boot resolved it, so this is a broken boot invariant"
            )
        });
        let channel = self.channels.get(name).unwrap_or_else(|| {
            panic!(
                "publish_prepaid: bound output {addr:?} is not a channel of this bus — boot \
                 validation proves every bound output exists, so this is a broken boot invariant"
            )
        });
        assert!(
            publish_acl_allows(policy, ChannelScheme::Ephemeral, name),
            "publish_prepaid: sender {sender:?} has no ephemeral_publish ACL covering bound \
             output {addr:?} — boot validation proves every bound output is policy-covered, so \
             this is a broken boot invariant",
            sender = sender.as_str(),
        );
        if let Err(e) = check_body_size(body, self.max_body_bytes) {
            panic!(
                "publish_prepaid: bound output {addr:?} carries a {len}-byte body over this \
                 bus's {max}-byte cap — the caller rejects an over-cap entry as a violation \
                 before drawing, so the two caps disagree",
                len = e.len,
                max = e.max,
            );
        }

        self.commit(
            channel,
            MessageEnvelope {
                message_id: Uuid::new_v4(),
                source: self.source.as_ref().into(),
                channel: channel.address.clone(),
                sender: sender.as_str().into(),
                publish_ts,
                body: body.to_string(),
                reply_to: None,
                delivery_deadline: None,
                deliver_after: None,
                urgency,
                envelope_type: ChannelScheme::Ephemeral,
            },
        )
    }

    /// Commit an already-gated message into a channel's retention and fan it out
    /// to attached receivers, atomically.
    ///
    /// `name` is the bare channel name; the caller resolved it through the
    /// directory, so an unknown one is the directory and this bus disagreeing
    /// about which channels exist.
    pub fn append_and_fan_out(&self, name: &str, envelope: MessageEnvelope) -> Appended {
        let channel = self.channels.get(name).unwrap_or_else(|| {
            panic!(
                "ephemeral: channel {name:?} resolved in the directory but is not a channel of \
                 this bus"
            )
        });
        self.commit(channel, envelope)
    }

    /// Release every message on `name` whose `deliver_after` is due at or before
    /// `now` into retention, and fan each out to attached receivers — release and
    /// broadcast held under the same fan-out gate as [`EphemeralBus::commit`], so
    /// an attaching subscriber sees each released message either entirely in its
    /// replay or entirely on its receiver. Returns the released messages and the
    /// overflow the batch caused, for the caller to enact noise over.
    ///
    /// `name` is the bare channel name; an unknown one is the dispatcher and this
    /// bus disagreeing about which channels exist.
    pub fn release_due_and_fan_out(&self, name: &str, now: DateTime<Utc>) -> ReleasedBatch {
        let channel = self.channels.get(name).unwrap_or_else(|| {
            panic!(
                "ephemeral: channel {name:?} resolved for release but is not a channel of this bus"
            )
        });
        let _gate = channel
            .fan_out_gate
            .lock()
            .expect("ephemeral: channel fan-out gate poisoned");
        let batch = channel.store.release_due(now);
        for retained in &batch.messages {
            // A released message becomes observable here, so this is where it
            // counts as a publish — keeping `publish_count` reconcilable with
            // what subscribers actually receive.
            channel.publishes.fetch_add(1, Ordering::Relaxed);
            debug!(
                channel = %channel.address,
                sender = %retained.envelope.sender,
                seq = retained.seq,
                message_id = %retained.envelope.message_id,
                "ephemeral deferred release"
            );
            // `send` errs only when no receiver is attached; the message is
            // already retained for a later fresh subscribe.
            let _ = channel.tx.send(Arc::new(retained.clone()));
        }
        batch
    }

    /// Append to the channel's store (which assigns the seq) and broadcast, both
    /// under the channel's fan-out gate, so a concurrent subscribe sees a message
    /// either entirely in its replay or entirely on its receiver.
    fn commit(&self, channel: &EphemeralChannel, envelope: MessageEnvelope) -> Appended {
        let message_id = envelope.message_id;
        let (retained, overflow) = {
            let _gate = channel
                .fan_out_gate
                .lock()
                .expect("ephemeral: channel fan-out gate poisoned");
            let appended = channel.store.append(envelope);
            let retained = Arc::new(appended.retained);
            // Best-effort fan-out: `send` errs exactly when no receiver is
            // attached, which for a best-effort bus is contract-conformant. The
            // store still retains, so a later fresh subscribe sees this message.
            let _ = channel.tx.send(Arc::clone(&retained));
            (retained, appended.overflow)
        };

        channel.publishes.fetch_add(1, Ordering::Relaxed);
        debug!(
            channel = %channel.address,
            sender = %retained.envelope.sender,
            seq = retained.seq,
            %message_id,
            "ephemeral publish"
        );

        Appended {
            retained: RetainedMessage {
                seq: retained.seq,
                envelope: Arc::clone(&retained.envelope),
            },
            overflow,
        }
    }

    /// Attach a subscriber to an `ephemeral:` channel. Returns the retained-ring
    /// replay (computed per the resume rules), the replay decision, and a live
    /// receiver for messages published after the attach.
    ///
    /// The subscriber arrives already resolved (identity + policy). The ACL is
    /// checked once here via `allows_channel_access`; the receiver re-checks it on each
    /// live delivery (belt-and-suspenders symmetry with the durable path).
    ///
    /// Attach atomicity: `tx.subscribe()` and the store replay happen under the
    /// same fan-out gate that publish holds, so every message is either
    /// entirely in the replay or entirely on the receiver — no loss, no
    /// duplication at the boundary.
    ///
    /// Denial observability: unlike `publish`, the subscribe denial arms
    /// (`MalformedAddress`/`UnknownChannel`/`AclDenied`) are silent — no counter,
    /// no log. They are currently unreachable with caller-controlled input (the
    /// only production caller, the surface transport, proves the channel bound
    /// before calling and treats an `Err` as impossible). A new caller passing
    /// an attacker-influenceable address must bring its own denial observability,
    /// mirroring `publish`'s contract.
    pub fn subscribe(
        &self,
        subscriber: ParticipantId,
        policy: Arc<AppPolicy>,
        addr: &str,
        resume: Option<EphemeralResume>,
    ) -> Result<EphemeralSubscription, EphemeralSubscribeError> {
        // Validate address shape → bare channel name.
        let name = match well_formed_name(addr, ChannelScheme::Ephemeral) {
            Some(name) => name,
            None => return Err(EphemeralSubscribeError::MalformedAddress(addr.to_string())),
        };

        // Resolve channel.
        let channel = match self.channels.get(name) {
            Some(c) => c,
            None => return Err(EphemeralSubscribeError::UnknownChannel(addr.to_string())),
        };

        // Delivery-time ACL (grant + covering matcher, deny-by-default) against
        // the full stored address, matching the durable delivery gate.
        if !policy.allows_channel_access(&channel.address) {
            return Err(EphemeralSubscribeError::AclDenied(addr.to_string()));
        }

        // Under the fan-out gate: subscribe + replay the store, so the split
        // between replay and live stream is exact.
        let (rx, replay, decision) = {
            let _gate = channel
                .fan_out_gate
                .lock()
                .expect("ephemeral: channel fan-out gate poisoned");
            let rx = channel.tx.subscribe();
            let replay = channel.store.replay(resume);
            let messages = replay
                .messages
                .into_iter()
                .map(|m| {
                    Arc::new(EphemeralDelivery {
                        seq: m.seq,
                        envelope: m.message,
                    })
                })
                .collect::<Vec<_>>();
            (rx, messages, replay.decision)
        };

        if let Replay::Gap(GapReason::ResumeAhead) = decision {
            // Matching epoch but a seq this epoch never assigned: impossible for
            // an honest client. The bus only warns (fail closed, never panic);
            // the distinguishable reason lets a transport fronting the bus
            // escalate this as a protocol violation.
            warn!(
                channel = %channel.address,
                subscriber = subscriber.as_str(),
                "ephemeral subscribe: resume seq ahead of assigned range"
            );
        }

        debug!(
            channel = %channel.address,
            subscriber = subscriber.as_str(),
            ?decision,
            replay_len = replay.len(),
            "ephemeral attach"
        );

        let receiver = EphemeralReceiver {
            rx,
            subscriber,
            policy,
            address: channel.address.clone(),
            metrics: Arc::clone(&self.metrics),
        };

        Ok(EphemeralSubscription {
            replay,
            decision,
            receiver,
        })
    }
}

// ---------------------------------------------------------------------------
// Subscribe / attach / detach
// ---------------------------------------------------------------------------

/// A client's resume position: the epoch and last seq it has already seen on a
/// channel.
pub type EphemeralResume = Resume<Uuid>;

/// Why an `EphemeralBus::subscribe` was rejected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EphemeralSubscribeError {
    /// Address failed shape validation (missing/other prefix, empty name, or
    /// disallowed characters).
    MalformedAddress(String),
    /// Well-formed `ephemeral:` address that names no declared channel.
    UnknownChannel(String),
    /// Subscriber holds no covering `EphemeralSubscribe` grant + ACL matcher.
    AclDenied(String),
}

/// Why a replay carries a gap (a discontinuity the client must be told about).
///
/// `ResumeAhead` is not reachable for an honest client; the bus warns on it and
/// a transport fronting the bus can escalate it as a protocol violation.
pub use brenn_queue::GapReason;

/// The replay decision for an attach, alongside the replayed messages.
pub type Replay = ReplayDecision;

/// The result of a successful attach: the replay set (oldest-first, seq
/// ascending), the replay decision, and the live receiver.
pub struct EphemeralSubscription {
    pub replay: Vec<Arc<EphemeralDelivery>>,
    pub decision: Replay,
    pub receiver: EphemeralReceiver,
}

/// An event from the live stream after attach.
#[derive(Debug, Clone)]
pub enum EphemeralEvent {
    /// A message delivered on the channel.
    Delivery(Arc<EphemeralDelivery>),
    /// `n` messages were lost to broadcast overflow (this subscriber lagged).
    Dropped(u64),
}

/// The live half of a subscription. Wraps the broadcast receiver plus the
/// context needed for delivery-time ACL re-checks and per-`(channel,
/// participant)` counters. Dropping it detaches the subscriber (broadcast
/// receiver drop is the whole mechanism).
pub struct EphemeralReceiver {
    rx: broadcast::Receiver<Arc<EphemeralDelivery>>,
    subscriber: ParticipantId,
    policy: Arc<AppPolicy>,
    /// Full `"ephemeral:<name>"` address, for the ACL re-check and logs. The
    /// bare channel name (counter key, matching `publish_count`) is derived from
    /// this at the cold deny/lag bump sites — one source of truth, no pair to
    /// keep in sync.
    address: String,
    metrics: Arc<EphemeralMetrics>,
}

impl EphemeralReceiver {
    /// Bare channel name for counter keys, derived from the stored address.
    fn channel_name(&self) -> &str {
        self.address
            .strip_prefix(EPHEMERAL_ADDRESS_PREFIX)
            .expect("ephemeral receiver address is always ephemeral-prefixed")
    }
}

impl EphemeralReceiver {
    /// Block until the next event, or `None` when the bus is dropped (process
    /// shutdown). Delivery-time ACL denials and lagged-message notifications are
    /// handled internally: a denied delivery is skipped (loop continues), a lag
    /// surfaces as `Dropped(n)`.
    pub async fn recv(&mut self) -> Option<EphemeralEvent> {
        loop {
            match self.rx.recv().await {
                Ok(delivery) => {
                    // Belt-and-suspenders re-check, mirroring durable Enforcement
                    // point A: on deny, warn + count + skip, never panic. Policies
                    // are boot-static, so this cannot fire differently than the
                    // attach check — it is symmetry, not revocation.
                    if !self.policy.allows_channel_access(&self.address) {
                        warn!(
                            channel = %self.address,
                            subscriber = self.subscriber.as_str(),
                            "ephemeral delivery denied — ACL not satisfied"
                        );
                        EphemeralMetrics::bump_pair(
                            &self.metrics.delivery_denied,
                            self.channel_name(),
                            self.subscriber.as_str(),
                            1,
                        );
                        continue;
                    }
                    return Some(EphemeralEvent::Delivery(delivery));
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    EphemeralMetrics::bump_pair(
                        &self.metrics.drops,
                        self.channel_name(),
                        self.subscriber.as_str(),
                        n,
                    );
                    warn!(
                        channel = %self.address,
                        subscriber = self.subscriber.as_str(),
                        dropped = n,
                        "ephemeral subscriber lagged — messages dropped"
                    );
                    return Some(EphemeralEvent::Dropped(n));
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    }
}

impl Drop for EphemeralReceiver {
    fn drop(&mut self) {
        debug!(
            channel = %self.address,
            subscriber = self.subscriber.as_str(),
            "ephemeral detach"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access::AppCapability;
    use crate::access::acl::ChannelMatcher;
    use crate::messaging::ChannelEntry;
    use crate::messaging::store::ring::MAX_RING_RETAIN_DEPTH;
    use crate::messaging::testutils::ephemeral_channel_entry;

    const SOURCE: &str = "test-source";

    fn entry(name: &str, retain_depth: u64) -> ChannelEntry {
        ephemeral_channel_entry(name, retain_depth)
    }

    fn bus_with(entries: Vec<ChannelEntry>, max_body_bytes: usize) -> Arc<EphemeralBus> {
        EphemeralBus::new(
            &RingStores::build(&entries),
            Arc::from(SOURCE),
            max_body_bytes,
        )
    }

    fn one_channel_bus(max_body_bytes: usize) -> Arc<EphemeralBus> {
        bus_with(vec![entry("protobar", 8)], max_body_bytes)
    }

    fn pid(slug: &str) -> ParticipantId {
        ParticipantId::for_app(slug, SOURCE)
    }

    /// Commit one message on a channel, bypassing the publish gates.
    fn commit_one(bus: &EphemeralBus, name: &str, sender: &ParticipantId, body: &str) -> u64 {
        bus.append_and_fan_out(
            name,
            MessageEnvelope {
                message_id: Uuid::new_v4(),
                source: SOURCE.into(),
                channel: format!("{EPHEMERAL_ADDRESS_PREFIX}{name}"),
                sender: sender.as_str().into(),
                publish_ts: Utc::now(),
                body: body.to_string(),
                reply_to: None,
                delivery_deadline: None,
                deliver_after: None,
                urgency: Urgency::Normal,
                envelope_type: ChannelScheme::Ephemeral,
            },
        )
        .retained
        .seq
    }

    #[test]
    fn new_prebuilds_counters_and_epoch() {
        let bus = one_channel_bus(1024);
        assert_ne!(bus.epoch(), Uuid::nil());
        assert_eq!(bus.publish_count("protobar"), 0);
        assert_eq!(bus.publish_count("nonexistent"), 0);
    }

    /// Every channel of one bus shares the bus epoch.
    #[test]
    fn every_channel_store_carries_the_bus_epoch() {
        let bus = bus_with(vec![entry("a", 4), entry("b", 4)], 1024);
        assert_eq!(bus.store("a").unwrap().epoch(), bus.epoch());
        assert_eq!(bus.store("b").unwrap().epoch(), bus.epoch());
        assert!(bus.store("nonexistent").is_none());
    }

    /// The bus has no retention of its own — a committed message is retained in
    /// the channel's store, under the seq the store assigned.
    #[test]
    fn commit_retains_in_the_channel_store() {
        let bus = one_channel_bus(1024);
        let sender = pid("pub");
        let seq = commit_one(&bus, "protobar", &sender, "hi");

        let store = bus.store("protobar").unwrap();
        let retained = store.retained_tail(10);
        assert_eq!(retained.len(), 1);
        assert_eq!(retained[0].seq, seq);
        assert_eq!(retained[0].envelope.body, "hi");
        assert_eq!(store.newest_seq(), seq);
        assert_eq!(bus.publish_count("protobar"), 1);
    }

    /// A prepaid publish hands its overflow back to the caller. The ring charges
    /// an eviction as *reported* the moment it overwrites an unread position, so
    /// a caller that drops this outcome drops the only report there will ever be:
    /// no later take carries it.
    #[test]
    fn publish_prepaid_reports_the_overflow_its_append_caused() {
        let bus = bus_with(vec![entry("protobar", 2)], 1024);
        let sender = pid("pub");
        let mut policy = AppPolicy::with_grants(&[AppCapability::EphemeralPublish]);
        policy.acls.ephemeral_publish = vec![ChannelMatcher::Exact("protobar".to_string())];
        let absent = ParticipantId::for_wasm("absent");
        bus.store("protobar")
            .unwrap()
            .attach(&absent, 4, crate::messaging::store::Priming::Head);

        let publish = |body: &str| {
            bus.publish_prepaid(
                &sender,
                &policy,
                "ephemeral:protobar",
                body,
                Urgency::Normal,
                Utc::now(),
            )
        };

        // The depth-2 ring holds both; nothing is owed to anyone else yet.
        assert!(publish("a").overflow.is_empty());
        assert!(publish("b").overflow.is_empty());

        // The third overwrites the oldest message the consumer still owes.
        assert_eq!(
            publish("c").overflow,
            vec![crate::messaging::store::OverflowEvent {
                subscriber: absent.clone(),
                dropped: 1,
            }]
        );
        assert_eq!(bus.store("protobar").unwrap().dropped_total(&absent), 1);
    }

    #[test]
    #[should_panic(expected = "exceeds the sanity cap")]
    fn retain_depth_over_sanity_cap_panics() {
        bus_with(vec![entry("x", MAX_RING_RETAIN_DEPTH + 1)], 1024);
    }

    #[test]
    fn retain_depth_at_sanity_cap_accepted() {
        // The boundary value (`<=` in the assert) must be accepted: construct at
        // the cap and confirm a commit succeeds.
        let bus = bus_with(vec![entry("x", MAX_RING_RETAIN_DEPTH)], 1024);
        assert_eq!(commit_one(&bus, "x", &pid("pub"), "hi"), 1);
        assert_eq!(bus.publish_count("x"), 1);
    }

    #[test]
    #[should_panic(expected = "declared twice")]
    fn duplicate_channel_name_panics() {
        bus_with(vec![entry("x", 8), entry("x", 4)], 1024);
    }

    #[test]
    fn concurrent_committers_get_dense_unique_seqs() {
        // Real OS-thread contention on one channel: the seq-assignment /
        // ring-append / broadcast-send critical section must stay atomic, so the
        // union of all assigned seqs is exactly `1..=N` with no gaps or dupes.
        const THREADS: u64 = 4;
        const PER_THREAD: u64 = 200;
        let bus = bus_with(vec![entry("protobar", 8)], 1024);

        let handles: Vec<_> = (0..THREADS)
            .map(|t| {
                let bus = Arc::clone(&bus);
                std::thread::spawn(move || {
                    let sender = pid(&format!("pub{t}"));
                    (0..PER_THREAD)
                        .map(|_| commit_one(&bus, "protobar", &sender, "x"))
                        .collect::<Vec<_>>()
                })
            })
            .collect();

        let mut all: Vec<u64> = handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect();
        all.sort_unstable();
        let expected: Vec<u64> = (1..=THREADS * PER_THREAD).collect();
        assert_eq!(all, expected);
        assert_eq!(bus.publish_count("protobar"), THREADS * PER_THREAD);
    }

    #[test]
    #[should_panic(expected = "is not a channel of this bus")]
    fn committing_to_an_unknown_channel_panics() {
        let bus = one_channel_bus(1024);
        commit_one(&bus, "nonexistent", &pid("pub"), "x");
    }

    // --- Subscribe / attach / detach ---

    fn subscriber_policy(channel: &str) -> Arc<AppPolicy> {
        let mut p = AppPolicy::with_grants(&[AppCapability::EphemeralSubscribe]);
        p.acls.ephemeral_subscribe = vec![ChannelMatcher::Exact(channel.to_string())];
        Arc::new(p)
    }

    /// Commit `n` messages on `protobar`.
    fn publish_n(bus: &EphemeralBus, sender: &ParticipantId, n: usize) {
        for _ in 0..n {
            commit_one(bus, "protobar", sender, "x");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn subscribe_malformed_and_unknown_and_denied() {
        let bus = one_channel_bus(1024);

        assert_eq!(
            bus.subscribe(pid("s"), subscriber_policy("protobar"), "protobar", None)
                .err(),
            Some(EphemeralSubscribeError::MalformedAddress(
                "protobar".to_string()
            )),
        );
        assert_eq!(
            bus.subscribe(
                pid("s"),
                subscriber_policy("other"),
                "ephemeral:other",
                None
            )
            .err(),
            Some(EphemeralSubscribeError::UnknownChannel(
                "ephemeral:other".to_string()
            )),
        );
        // Grant but no matcher → deny-by-default.
        let no_matcher = Arc::new(AppPolicy::with_grants(&[AppCapability::EphemeralSubscribe]));
        assert_eq!(
            bus.subscribe(pid("s"), no_matcher, "ephemeral:protobar", None)
                .err(),
            Some(EphemeralSubscribeError::AclDenied(
                "ephemeral:protobar".to_string()
            )),
        );
        // Matcher but no grant → deny-by-default.
        let mut p = AppPolicy::with_grants(&[]);
        p.acls.ephemeral_subscribe = vec![ChannelMatcher::Exact("protobar".to_string())];
        assert_eq!(
            bus.subscribe(pid("s"), Arc::new(p), "ephemeral:protobar", None)
                .err(),
            Some(EphemeralSubscribeError::AclDenied(
                "ephemeral:protobar".to_string()
            )),
        );
    }

    #[tokio::test(start_paused = true)]
    async fn fresh_replays_full_ring_oldest_first() {
        // retain_depth 8 ≥ 5 published: the whole history replays, seq ascending.
        let bus = one_channel_bus(1024);
        let sender = pid("pub");
        publish_n(&bus, &sender, 5);

        let sub = bus
            .subscribe(
                pid("s"),
                subscriber_policy("protobar"),
                "ephemeral:protobar",
                None,
            )
            .expect("subscribe");
        assert_eq!(sub.decision, Replay::Fresh);
        let seqs: Vec<u64> = sub.replay.iter().map(|d| d.seq).collect();
        assert_eq!(seqs, vec![1, 2, 3, 4, 5]);
    }

    #[tokio::test(start_paused = true)]
    async fn fresh_retain_depth_zero_replays_nothing() {
        let bus = bus_with(vec![entry("protobar", 0)], 1024);
        let sender = pid("pub");
        publish_n(&bus, &sender, 3);

        let sub = bus
            .subscribe(
                pid("s"),
                subscriber_policy("protobar"),
                "ephemeral:protobar",
                None,
            )
            .expect("subscribe");
        assert_eq!(sub.decision, Replay::Fresh);
        assert!(sub.replay.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn fresh_retain_depth_one_replays_only_newest() {
        let bus = bus_with(vec![entry("protobar", 1)], 1024);
        let sender = pid("pub");
        publish_n(&bus, &sender, 4);

        let sub = bus
            .subscribe(
                pid("s"),
                subscriber_policy("protobar"),
                "ephemeral:protobar",
                None,
            )
            .expect("subscribe");
        let seqs: Vec<u64> = sub.replay.iter().map(|d| d.seq).collect();
        assert_eq!(seqs, vec![4]);
    }

    #[tokio::test(start_paused = true)]
    async fn resume_exact_replays_only_after_last_seen() {
        let bus = one_channel_bus(1024);
        let sender = pid("pub");
        publish_n(&bus, &sender, 5);

        let resume = Some(EphemeralResume {
            epoch: bus.epoch(),
            seq: 3,
        });
        let sub = bus
            .subscribe(
                pid("s"),
                subscriber_policy("protobar"),
                "ephemeral:protobar",
                resume,
            )
            .expect("subscribe");
        assert_eq!(sub.decision, Replay::Exact);
        let seqs: Vec<u64> = sub.replay.iter().map(|d| d.seq).collect();
        assert_eq!(seqs, vec![4, 5]);
    }

    #[tokio::test(start_paused = true)]
    async fn resume_up_to_date_replays_nothing() {
        let bus = one_channel_bus(1024);
        let sender = pid("pub");
        publish_n(&bus, &sender, 5);

        let resume = Some(EphemeralResume {
            epoch: bus.epoch(),
            seq: 5,
        });
        let sub = bus
            .subscribe(
                pid("s"),
                subscriber_policy("protobar"),
                "ephemeral:protobar",
                resume,
            )
            .expect("subscribe");
        assert_eq!(sub.decision, Replay::UpToDate);
        assert!(sub.replay.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn resume_hole_exceeds_ring_gaps_and_replays_full_ring() {
        // retain_depth 2 but resume from seq 1 with newest 5: the hole
        // (2..=3) predates the ring (holds 4,5) → gap + full ring.
        let bus = bus_with(vec![entry("protobar", 2)], 1024);
        let sender = pid("pub");
        publish_n(&bus, &sender, 5);

        let resume = Some(EphemeralResume {
            epoch: bus.epoch(),
            seq: 1,
        });
        let sub = bus
            .subscribe(
                pid("s"),
                subscriber_policy("protobar"),
                "ephemeral:protobar",
                resume,
            )
            .expect("subscribe");
        assert_eq!(sub.decision, Replay::Gap(GapReason::BeyondRetained));
        let seqs: Vec<u64> = sub.replay.iter().map(|d| d.seq).collect();
        assert_eq!(seqs, vec![4, 5]);
    }

    #[tokio::test(start_paused = true)]
    async fn resume_epoch_changed_gaps() {
        let bus = one_channel_bus(1024);
        let sender = pid("pub");
        publish_n(&bus, &sender, 3);

        // A different epoch (as if from a prior boot / other instance).
        let resume = Some(EphemeralResume {
            epoch: Uuid::new_v4(),
            seq: 2,
        });
        let sub = bus
            .subscribe(
                pid("s"),
                subscriber_policy("protobar"),
                "ephemeral:protobar",
                resume,
            )
            .expect("subscribe");
        assert_eq!(sub.decision, Replay::Gap(GapReason::EpochChanged));
        let seqs: Vec<u64> = sub.replay.iter().map(|d| d.seq).collect();
        assert_eq!(seqs, vec![1, 2, 3]);
    }

    #[tokio::test(start_paused = true)]
    async fn resume_ahead_gaps() {
        let bus = one_channel_bus(1024);
        let sender = pid("pub");
        publish_n(&bus, &sender, 3);

        let resume = Some(EphemeralResume {
            epoch: bus.epoch(),
            seq: 99,
        });
        let sub = bus
            .subscribe(
                pid("s"),
                subscriber_policy("protobar"),
                "ephemeral:protobar",
                resume,
            )
            .expect("subscribe");
        assert_eq!(sub.decision, Replay::Gap(GapReason::ResumeAhead));
        let seqs: Vec<u64> = sub.replay.iter().map(|d| d.seq).collect();
        assert_eq!(seqs, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn live_delivery_carries_ephemeral_envelope() {
        let bus = one_channel_bus(1024);
        let sub = bus
            .subscribe(
                pid("s"),
                subscriber_policy("protobar"),
                "ephemeral:protobar",
                None,
            )
            .expect("subscribe");
        assert_eq!(sub.decision, Replay::Fresh);
        assert!(sub.replay.is_empty());
        let mut receiver = sub.receiver;

        let sender = pid("pub");
        assert_eq!(commit_one(&bus, "protobar", &sender, "hello"), 1);

        match receiver.recv().await {
            Some(EphemeralEvent::Delivery(d)) => {
                assert_eq!(d.seq, 1);
                assert_eq!(d.envelope.envelope_type, ChannelScheme::Ephemeral);
                assert_eq!(d.envelope.channel, "ephemeral:protobar");
                assert_eq!(d.envelope.sender, sender.as_str());
                assert_eq!(d.envelope.body, "hello");
                assert!(d.envelope.reply_to.is_none());
                assert!(d.envelope.deliver_after.is_none());
                assert!(d.envelope.delivery_deadline.is_none());
            }
            other => panic!("expected Delivery, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn fan_out_all_subscribers_receive_all_in_order() {
        const SUBS: usize = 3;
        const MSGS: u64 = 10;
        let bus = bus_with(vec![entry("protobar", 4)], 1024);

        let mut receivers = Vec::new();
        for _ in 0..SUBS {
            receivers.push(
                bus.subscribe(
                    pid("s"),
                    subscriber_policy("protobar"),
                    "ephemeral:protobar",
                    None,
                )
                .expect("subscribe")
                .receiver,
            );
        }

        let sender = pid("pub");
        publish_n(&bus, &sender, MSGS as usize);

        for mut receiver in receivers {
            let mut seqs = Vec::new();
            for _ in 0..MSGS {
                match receiver.recv().await {
                    Some(EphemeralEvent::Delivery(d)) => seqs.push(d.seq),
                    other => panic!("expected Delivery, got {other:?}"),
                }
            }
            assert_eq!(seqs, (1..=MSGS).collect::<Vec<_>>());
        }
    }

    #[tokio::test]
    async fn overflow_reports_exact_drop_count_then_resumes() {
        // Flood the broadcast ring by 3 with no interleaved recv: the receiver
        // lags by 3 (the 3 oldest seqs overwritten), retaining the newest
        // `CAPACITY`.
        const CAPACITY: u32 = 4;
        const OVERSHOOT: u64 = 3;
        let flood = CAPACITY as u64 + OVERSHOOT;
        let bus = EphemeralBus::with_broadcast_capacity(
            &RingStores::build(&[entry("protobar", 0)]),
            Arc::from(SOURCE),
            1024,
            CAPACITY,
        );
        let subscriber = pid("s");
        let mut receiver = bus
            .subscribe(
                subscriber.clone(),
                subscriber_policy("protobar"),
                "ephemeral:protobar",
                None,
            )
            .expect("subscribe")
            .receiver;

        publish_n(&bus, &pid("pub"), flood as usize);

        // First recv surfaces the lag as an exact drop count.
        match receiver.recv().await {
            Some(EphemeralEvent::Dropped(n)) => assert_eq!(n, OVERSHOOT),
            other => panic!("expected Dropped({OVERSHOOT}), got {other:?}"),
        }
        assert_eq!(bus.drop_count("protobar", subscriber.as_str()), OVERSHOOT,);

        // Delivery resumes with the retained newest messages: the oldest
        // surviving seq is the one right after the dropped run.
        let mut resumed = Vec::new();
        for _ in 0..CAPACITY {
            match receiver.recv().await {
                Some(EphemeralEvent::Delivery(d)) => resumed.push(d.seq),
                other => panic!("expected Delivery, got {other:?}"),
            }
        }
        assert_eq!(resumed, (OVERSHOOT + 1..=flood).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn delivery_time_acl_deny_skips_and_counts() {
        // Construct a receiver directly with a policy that denies delivery, to
        // exercise the belt-and-suspenders re-check branch that boot-static
        // policies cannot reach through `subscribe`.
        let metrics = Arc::new(EphemeralMetrics {
            drops: Mutex::new(HashMap::new()),
            delivery_denied: Mutex::new(HashMap::new()),
        });
        let (tx, rx) = broadcast::channel(4);
        let subscriber = pid("s");
        let mut receiver = EphemeralReceiver {
            rx,
            subscriber: subscriber.clone(),
            // No grant → allows_channel_access is false for any address.
            policy: Arc::new(AppPolicy::with_grants(&[])),
            address: "ephemeral:protobar".to_string(),
            metrics: Arc::clone(&metrics),
        };

        tx.send(make_delivery(1)).expect("send");
        drop(tx); // close after the one message

        // The denied delivery is skipped; the loop then sees Closed → None.
        assert!(receiver.recv().await.is_none());
        assert_eq!(
            *metrics
                .delivery_denied
                .lock()
                .unwrap()
                .get(&("protobar".to_string(), subscriber.as_str().to_string()))
                .unwrap(),
            1,
        );
    }

    fn make_delivery(seq: u64) -> Arc<EphemeralDelivery> {
        Arc::new(EphemeralDelivery {
            seq,
            envelope: Arc::new(MessageEnvelope {
                message_id: Uuid::new_v4(),
                source: SOURCE.into(),
                channel: "ephemeral:protobar".into(),
                sender: "app:pub@test-source".into(),
                publish_ts: Utc::now(),
                body: "x".to_string(),
                reply_to: None,
                delivery_deadline: None,
                deliver_after: None,
                urgency: Urgency::Normal,
                envelope_type: ChannelScheme::Ephemeral,
            }),
        })
    }

    /// A message parked on a channel's store is released and fanned out to an
    /// attached receiver by `release_due_and_fan_out`, and only once its release
    /// time is reached.
    #[tokio::test]
    async fn release_due_and_fan_out_delivers_released_messages_live() {
        let bus = one_channel_bus(1024);
        let mut receiver = bus
            .subscribe(
                pid("s"),
                subscriber_policy("protobar"),
                "ephemeral:protobar",
                None,
            )
            .expect("subscribe")
            .receiver;

        let store = bus.store("protobar").unwrap();
        let base = DateTime::from_timestamp_millis(1_700_000_000_000).unwrap();
        let release_at = base + chrono::Duration::seconds(30);
        store
            .park(
                MessageEnvelope {
                    message_id: Uuid::new_v4(),
                    source: SOURCE.into(),
                    channel: "ephemeral:protobar".into(),
                    sender: "app:pub@test-source".into(),
                    publish_ts: base,
                    body: "later".to_string(),
                    reply_to: None,
                    delivery_deadline: None,
                    deliver_after: None,
                    urgency: Urgency::Normal,
                    envelope_type: ChannelScheme::Ephemeral,
                },
                release_at,
            )
            .expect("park");

        // Not due — parked message is not yet observable, so not counted.
        assert_eq!(
            bus.release_due_and_fan_out("protobar", base + chrono::Duration::seconds(15))
                .messages
                .len(),
            0
        );
        assert!(store.retained_tail(10).is_empty());
        assert_eq!(bus.publish_count("protobar"), 0);

        // Due — released and now counted as a publish.
        assert_eq!(
            bus.release_due_and_fan_out("protobar", base + chrono::Duration::seconds(45))
                .messages
                .len(),
            1
        );
        assert_eq!(store.retained_tail(10).len(), 1);
        assert_eq!(bus.publish_count("protobar"), 1);
        match receiver.recv().await {
            Some(EphemeralEvent::Delivery(d)) => assert_eq!(d.envelope.body, "later"),
            other => panic!("expected the released message, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn attach_boundary_no_loss_no_duplication() {
        // A publisher thread races an attach: every seq in 1..=N appears exactly
        // once across (replay ∪ live) — the atomicity guarantee. retain_depth and
        // capacity both exceed N so nothing is evicted or overflowed.
        const N: u64 = 200;
        let bus = bus_with(vec![entry("protobar", 256)], 1024);

        let bus_pub = Arc::clone(&bus);
        let handle = std::thread::spawn(move || {
            let sender = pid("pub");
            for _ in 0..N {
                commit_one(&bus_pub, "protobar", &sender, "x");
                std::thread::yield_now();
            }
        });

        let sub = bus
            .subscribe(
                pid("s"),
                subscriber_policy("protobar"),
                "ephemeral:protobar",
                None,
            )
            .expect("subscribe");
        let mut seen: Vec<u64> = sub.replay.iter().map(|d| d.seq).collect();
        let live_expected = N as usize - seen.len();
        let mut receiver = sub.receiver;
        for _ in 0..live_expected {
            match receiver.recv().await {
                Some(EphemeralEvent::Delivery(d)) => seen.push(d.seq),
                other => panic!("expected Delivery, got {other:?}"),
            }
        }
        handle.join().unwrap();

        seen.sort_unstable();
        assert_eq!(seen, (1..=N).collect::<Vec<_>>());
    }
}
