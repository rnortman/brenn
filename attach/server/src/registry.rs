//! Registry of live attachment sessions, keyed by attacher.
//!
//! The key is the attacher's principal — what `AttachProfile::attacher` answers.
//! The map itself is key-opaque; naming it that way is what lets the route that
//! registers a session and the planes that fan out to it agree without a second
//! identifier travelling between them.
//!
//! Enforces the per-attacher session caps and provides per-session attribution
//! for logging. The attached-session view is also what the push router reads to
//! route wakes to live connections.
//!
//! Everything here is at channel grain. An attachment holds at most one
//! subscription per channel, so "is this session subscribed" is a channel
//! question and a delivery names no target beyond the envelope it carries —
//! whatever sits behind the channel on the attacher's side is the attacher's
//! own bookkeeping.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use brenn_attach_proto::DeferredViewEntry;
use brenn_lib::messaging::MessageEnvelope;
use tokio::sync::{Notify, mpsc, watch};
use tracing::warn;
use uuid::Uuid;

/// Bounded depth of a session's push queue. Every producer hands work over with
/// `try_send`, so a full queue drops the copy rather than stalling the shared
/// dispatch fan-out task.
pub const PUSH_QUEUE_FRAMES: usize = 256;

/// One item handed from a producer outside the session task to a session's own
/// task, over its bounded `push_tx`.
///
/// Two variants because two independent planes reach a session from outside:
/// retained rows the session must sequence against its own cursor state, and
/// deferred-view snapshots it forwards verbatim.
#[derive(Clone)]
pub enum SessionPush {
    Live(LiveDelivery),
    DeferredView(DeferredViewPush),
}

/// One `(channel, attribution)` deferred-view snapshot bound for a session's
/// `ServerFrame::DeferredView`.
///
/// Carries no delivery state: the frame is a full replacement, so a session that
/// drops one under a full queue is corrected by the next emission rather than
/// owed a resend.
#[derive(Clone)]
pub struct DeferredViewPush {
    pub channel: String,
    /// The sub-identity whose parked set this is, or `None` for the attacher's
    /// own bare identity.
    pub attribution: Option<String>,
    /// Every entry of the set, whatever its body. One push reaches every
    /// session of the attacher, and each receiving session leaves out what its
    /// own version cannot carry.
    pub entries: Vec<DeferredViewEntry>,
}

/// One live retained row handed from the `WakeRouter` fan-out to a subscribed
/// session's task via its bounded `push_tx`. The channel is `envelope.channel`,
/// which is the whole address of the subscription it belongs to. A session that
/// misses one — queue full, or gone between the fan-out and the send — resumes
/// past it from its own cursor, so the hand-off owes nothing and carries no
/// delivery state.
#[derive(Clone)]
pub struct LiveDelivery {
    pub envelope: Arc<MessageEnvelope>,
    /// The message's position in its channel's retention order — what the
    /// session mints the wire cursor's position from, and the key its duplicate
    /// suppression runs on.
    pub retained_seq: u64,
}

/// A host-initiated close of one live session: the WS close code the peer sees
/// and the short text carried beside it.
///
/// Opaque to the registry, which only relays it: what a code means is the
/// route's contract with its own client. The attach transport names exactly
/// one code of its own, [`brenn_attach_proto::VIOLATION_CLOSE_CODE`], which the
/// session writes when it ends an attachment for a protocol violation; a
/// route's own codes must differ from it. Both fields are peer-visible, so the
/// text is a fixed host string, never anything an attacher supplied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloseReason {
    /// RFC 6455 §7.4.2 private-range code (3000-3999).
    pub code: u16,
    /// Short reason text, inside the 123-byte websocket close-reason limit.
    pub detail: String,
}

impl CloseReason {
    /// The websocket close-reason field is capped at 123 bytes; a longer one is
    /// a protocol error rather than a truncated message, so the constructor is
    /// where that is caught.
    pub fn new(code: u16, detail: impl Into<String>) -> Self {
        let detail = detail.into();
        assert!(
            detail.len() <= 123,
            "CloseReason: reason text is {} bytes, over the websocket close-reason limit of 123",
            detail.len()
        );
        Self { code, detail }
    }
}

/// Session caps enforced by `try_register`. A struct (not two adjacent
/// `usize` params) so call sites cannot transpose the shared and per-account
/// caps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionCaps {
    /// Max attached sessions per attacher, across all accounts.
    pub per_attacher: usize,
    /// Max attached sessions per (attacher, account).
    pub per_account: usize,
}

/// Why `try_register` refused a registration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegisterRejection {
    /// The attacher is at `per_attacher` capacity across all accounts.
    AttacherFull { current: usize },
    /// This account is at `per_account` capacity on this attacher.
    AccountCapExceeded { account_current: usize },
}

impl SessionCaps {
    /// Caps that never trip, for tests exercising non-capacity paths.
    #[cfg(any(test, feature = "testutils"))]
    pub const UNCAPPED: SessionCaps = SessionCaps {
        per_attacher: usize::MAX,
        per_account: usize::MAX,
    };
}

/// Live attachment sessions, keyed by attacher — a surface's bare slug, a
/// remote's `remote:<slug>`; `AttachScope::registry_key` spells both.
///
/// Sync `Mutex`, never held across `.await` (push-window precedent): every
/// operation is a brief in-memory map mutation. Poisoning is a broken invariant
/// and `expect`s per house rules.
#[derive(Clone, Default)]
pub struct AttachRegistry {
    inner: Arc<Mutex<HashMap<String, Vec<Arc<AttachSessionHandle>>>>>,
    /// Per-attacher count of sessions that have released their registry slot
    /// and whose route has not finished the work it owes on their behalf.
    ///
    /// Separate from `inner` because the two answer different questions. A cap
    /// is about how many sockets are open, and a draining session's socket is
    /// closed — counting it would refuse a reconnecting page a slot it is
    /// entitled to. A host waiting for an attacher to go silent is asking
    /// something else: the terminal action a route runs after its session
    /// returns still publishes under the attacher's identity, so an attacher
    /// with a draining session is not silent yet.
    draining: Arc<Mutex<HashMap<String, usize>>>,
}

/// Per-connection record for one attached session.
///
/// The push fields (`push_tx`, `active_channels`, `drain_notify`) are shared
/// between the registry (where producers write) and the session task (which
/// drains). Created by the route handler at upgrade.
#[derive(Clone)]
pub struct AttachSessionHandle {
    /// Per-connection id, for log attribution.
    pub session_id: Uuid,
    /// The authenticated account behind this attachment — the logged-in user
    /// for a browser page, `remote:<slug>` for a daemon, whose two cap grains
    /// therefore collapse. Held for the per-account cap and for log attribution;
    /// the attacher's *authority* comes from its profile, never from here.
    pub account: String,
    /// Live rows and deferred-view snapshots to this session's task (bounded,
    /// `try_send`).
    pub push_tx: mpsc::Sender<SessionPush>,
    /// The channels this session currently holds a subscription on. Written by
    /// the session task (subscribe/unsubscribe), read by the router fan-out.
    /// Sync `Mutex`, never held across `.await` (registry discipline).
    pub active_channels: Arc<Mutex<HashSet<String>>>,
    /// Eager-wake nudge: the router notifies it so the session runs a drain pass
    /// (flushing quiet/parked rows the live path did not carry).
    pub drain_notify: Arc<Notify>,
    /// Host-initiated close. The session task holds the receiving half and exits
    /// through its normal detach path when a reason lands here, so a close costs
    /// the same teardown as a peer hangup — counters, terminal stamp, registry
    /// slot — and differs only in the frame the peer is sent.
    ///
    /// A `watch` and not a `oneshot` because the sender is shared: a handle is
    /// cloned out of the registry by whoever is closing, and a second closer
    /// arriving on a session already asked to leave must not panic on a consumed
    /// channel. Last write wins; the session reads once.
    pub close: watch::Sender<Option<CloseReason>>,
}

impl AttachSessionHandle {
    /// Whether this session currently holds an active subscription on `channel`.
    /// Confines the `active_channels` lock scope to this method so the
    /// sync-Mutex-never-across-await discipline lives in one place rather than
    /// being re-implemented at every reader.
    pub fn is_subscribed(&self, channel: &str) -> bool {
        self.active_channels
            .lock()
            .expect("active_channels poisoned")
            .contains(channel)
    }

    /// Push one deferred-view snapshot at this session, reporting whether the
    /// queue took it. A full queue drops it: the snapshot is a full replacement,
    /// so the next emission carries the same answer and nothing is owed.
    pub fn try_push_deferred_view(&self, view: DeferredViewPush) -> bool {
        self.push_tx
            .try_send(SessionPush::DeferredView(view))
            .is_ok()
    }

    /// Minimal handle for tests that only care about `account` / capacity:
    /// fresh id, throwaway push channel, no subscriptions.
    /// One constructor so a new field lands in one place, not every test file.
    #[cfg(any(test, feature = "testutils"))]
    pub fn for_test(account: &str) -> Self {
        let (push_tx, _push_rx) = mpsc::channel(PUSH_QUEUE_FRAMES);
        Self {
            session_id: Uuid::new_v4(),
            account: account.to_string(),
            push_tx,
            active_channels: Arc::new(Mutex::new(HashSet::new())),
            drain_notify: Arc::new(Notify::new()),
            close: watch::channel(None).0,
        }
    }
}

/// Unregisters its session on `Drop` — panic-safe, and correct even if the WS
/// upgrade callback never runs. Travels from the route handler into the session
/// task, which holds it for the session's lifetime.
pub struct AttachSessionGuard {
    registry: AttachRegistry,
    attacher: String,
    session_id: Uuid,
}

impl AttachRegistry {
    /// Atomic capacity check + insert. Both caps are checked before any map
    /// mutation so a rejected registration (e.g. a zero cap) never leaves a
    /// phantom empty attacher entry — pruning only runs on guard Drop, and no
    /// guard is issued here. The per-account check runs first so the more
    /// specific diagnosis wins when both caps are at their limit. The returned
    /// guard unregisters on `Drop`, which also releases the per-account slot.
    pub fn try_register(
        &self,
        attacher: &str,
        handle: AttachSessionHandle,
        caps: SessionCaps,
    ) -> Result<AttachSessionGuard, RegisterRejection> {
        let session_id = handle.session_id;
        let mut map = self.inner.lock().expect("attach_registry poisoned");
        let sessions = map.get(attacher);
        let account_current = sessions.map_or(0, |v| {
            v.iter().filter(|h| h.account == handle.account).count()
        });
        if account_current >= caps.per_account {
            return Err(RegisterRejection::AccountCapExceeded { account_current });
        }
        let current = sessions.map_or(0, Vec::len);
        if current >= caps.per_attacher {
            return Err(RegisterRejection::AttacherFull { current });
        }
        map.entry(attacher.to_string())
            .or_default()
            .push(Arc::new(handle));
        Ok(AttachSessionGuard {
            registry: self.clone(),
            attacher: attacher.to_string(),
            session_id,
        })
    }

    /// Snapshot of the sessions attached to `attacher`.
    pub fn sessions(&self, attacher: &str) -> Vec<Arc<AttachSessionHandle>> {
        let map = self.inner.lock().expect("attach_registry poisoned");
        map.get(attacher).cloned().unwrap_or_default()
    }

    /// Hand one deferred-view snapshot to every session attached to `attacher`.
    ///
    /// Every session, not just the one whose action changed the set: the parked
    /// set belongs to the sub-identity, which every attachment of the attacher
    /// shares, so a view held by only one of them would be a second answer to a
    /// question that has one.
    ///
    /// One place for the fan-out because two producers reach it — the session
    /// task's own park/cancel/edit and the release sweep, which arrives through
    /// the `WakeRouter` seam with no session of its own.
    pub fn push_deferred_view(&self, attacher: &str, view: &DeferredViewPush) {
        for handle in self.sessions(attacher) {
            if !handle.try_push_deferred_view(view.clone()) {
                warn!(
                    attacher,
                    attribution = view.attribution.as_deref().unwrap_or("<attacher>"),
                    channel = view.channel,
                    session = %handle.session_id,
                    "deferred view dropped: session push queue full; the next change to this \
                     sender's parked set carries the whole snapshot again"
                );
            }
        }
    }

    /// Ask every session attached to `attacher` to close with `reason`, and
    /// report how many were asked.
    ///
    /// Asks, and does not wait: each session leaves through its own task's
    /// detach path, which sends the close frame, publishes whatever its route's
    /// terminal action owes and releases its registry slot. A caller that needs
    /// the attacher quiet before it proceeds polls [`AttachRegistry::count`] to
    /// zero.
    ///
    /// A session already asked to close is asked again harmlessly: the session
    /// reads the value once and the second write lands on a receiver nobody is
    /// waiting on any more.
    pub fn close_all(&self, attacher: &str, reason: &CloseReason) -> usize {
        let sessions = self.sessions(attacher);
        for handle in &sessions {
            // The receiver lives in the session task, which drops it only as it
            // exits — a send error therefore means "already gone", which is the
            // outcome asked for.
            let _ = handle.close.send(Some(reason.clone()));
        }
        sessions.len()
    }

    /// Count of sessions attached to `attacher`. Draining sessions are not
    /// counted: their slot is released and their socket is gone.
    pub fn count(&self, attacher: &str) -> usize {
        let map = self.inner.lock().expect("attach_registry poisoned");
        map.get(attacher).map_or(0, Vec::len)
    }

    /// Whether `attacher` has neither an attached session nor a draining one.
    ///
    /// What a host asks before it takes an attacher's wiring away. A session
    /// that has left the registry may still owe its route a publish under the
    /// attacher's identity — the terminal telemetry a surface writes when its
    /// last page goes — so "the slot list is empty" is the wrong question and
    /// this is the right one.
    pub fn is_quiet(&self, attacher: &str) -> bool {
        if self.count(attacher) != 0 {
            return false;
        }
        let draining = self.draining.lock().expect("attach_registry poisoned");
        draining.get(attacher).copied().unwrap_or(0) == 0
    }

    /// Mark one session of `attacher` as owing post-session work, until the
    /// returned ticket is dropped.
    ///
    /// Taken by the route *before* it hands the session off, so there is no
    /// moment between the session releasing its registry slot and the ticket
    /// existing. Released when the route's terminal action has run.
    pub fn drain_ticket(&self, attacher: &str) -> AttachDrainTicket {
        let mut draining = self.draining.lock().expect("attach_registry poisoned");
        *draining.entry(attacher.to_string()).or_insert(0) += 1;
        drop(draining);
        AttachDrainTicket {
            registry: self.clone(),
            attacher: attacher.to_string(),
        }
    }
}

/// Held by a route for as long as one of its sessions owes work that publishes
/// under the attacher's identity. While one exists,
/// [`AttachRegistry::is_quiet`] answers `false` for that attacher.
pub struct AttachDrainTicket {
    registry: AttachRegistry,
    attacher: String,
}

impl Drop for AttachDrainTicket {
    fn drop(&mut self) {
        let mut draining = self
            .registry
            .draining
            .lock()
            .expect("attach_registry poisoned");
        let Some(count) = draining.get_mut(&self.attacher) else {
            return;
        };
        *count -= 1;
        if *count == 0 {
            draining.remove(&self.attacher);
        }
    }
}

impl AttachSessionGuard {
    /// Atomically remove this guard's session from the registry and return the
    /// number of sessions still attached to the attacher afterward. Teardown
    /// calls this to decide "am I the last session for this attacher" atomically:
    /// reading `count()` while still registered races two concurrent closers into
    /// both observing the other and both skipping the terminal action, leaving no
    /// last-session decider. Idempotent with [`Drop`] — the drop-time removal
    /// becomes a no-op once this has run.
    pub fn unregister_returning_remaining(&self) -> usize {
        let mut map = self
            .registry
            .inner
            .lock()
            .expect("attach_registry poisoned");
        match map.get_mut(&self.attacher) {
            Some(sessions) => {
                sessions.retain(|h| h.session_id != self.session_id);
                let remaining = sessions.len();
                if sessions.is_empty() {
                    map.remove(&self.attacher);
                }
                remaining
            }
            None => 0,
        }
    }
}

impl Drop for AttachSessionGuard {
    fn drop(&mut self) {
        let _ = self.unregister_returning_remaining();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const UNCAPPED: SessionCaps = SessionCaps::UNCAPPED;

    fn handle_for(account: &str) -> AttachSessionHandle {
        AttachSessionHandle::for_test(account)
    }

    fn view(channel: &str, attribution: &str) -> DeferredViewPush {
        DeferredViewPush {
            channel: channel.to_string(),
            attribution: Some(attribution.to_string()),
            entries: Vec::new(),
        }
    }

    /// The registry slot and the route's post-session work are two facts, and
    /// a host taking an attacher's wiring away has to wait for both. A slot
    /// released while the route still owes a publish under the attacher's
    /// identity leaves `count` at zero and the attacher anything but quiet.
    #[test]
    fn a_drain_ticket_keeps_an_attacher_from_reading_quiet() {
        let registry = AttachRegistry::default();
        assert!(registry.is_quiet("deskbar"));

        let guard = registry
            .try_register("deskbar", handle_for("operator"), UNCAPPED)
            .unwrap();
        let ticket = registry.drain_ticket("deskbar");
        assert!(!registry.is_quiet("deskbar"));

        drop(guard);
        assert_eq!(
            registry.count("deskbar"),
            0,
            "the slot is free for a reattach"
        );
        assert!(
            !registry.is_quiet("deskbar"),
            "the route still owes this attacher a publish",
        );
        assert!(registry.is_quiet("sidebar"), "the ticket is scoped");

        drop(ticket);
        assert!(registry.is_quiet("deskbar"));
    }

    /// Two sessions draining at once are two tickets, and the attacher is quiet
    /// only when both are done — a per-attacher flag would go quiet on the
    /// first.
    #[test]
    fn two_drain_tickets_both_have_to_go() {
        let registry = AttachRegistry::default();
        let first = registry.drain_ticket("deskbar");
        let second = registry.drain_ticket("deskbar");
        drop(first);
        assert!(!registry.is_quiet("deskbar"));
        drop(second);
        assert!(registry.is_quiet("deskbar"));
    }

    /// What the reload's wait relies on when it re-asks on every poll: a
    /// session that registered after an earlier `close_all` took its snapshot
    /// is closed by the next one. Without the re-ask that session is a page
    /// nobody told to leave, holding an unbounded wait open.
    #[test]
    fn a_session_registered_after_a_close_is_closed_by_the_next_one() {
        let registry = AttachRegistry::default();
        let reason = CloseReason::new(3002, "surface reconfigured");
        assert_eq!(registry.close_all("deskbar", &reason), 0);

        let handle = handle_for("operator");
        let mut close_rx = handle.close.subscribe();
        let _guard = registry.try_register("deskbar", handle, UNCAPPED).unwrap();
        assert_eq!(*close_rx.borrow_and_update(), None);

        assert_eq!(registry.close_all("deskbar", &reason), 1);
        assert_eq!(close_rx.borrow_and_update().as_ref(), Some(&reason));
    }

    #[test]
    fn register_and_guard_drop_lifecycle() {
        let registry = AttachRegistry::default();
        assert_eq!(registry.count("deskbar"), 0);

        let guard = registry
            .try_register("deskbar", handle_for("alice"), UNCAPPED)
            .unwrap();
        assert_eq!(registry.count("deskbar"), 1);
        assert_eq!(registry.sessions("deskbar").len(), 1);

        drop(guard);
        assert_eq!(registry.count("deskbar"), 0);
        // Empty attacher entry is pruned, so an unknown-attacher snapshot is
        // empty.
        assert!(registry.sessions("deskbar").is_empty());
    }

    #[test]
    fn unregister_returning_remaining_reports_survivors_and_is_idempotent() {
        let registry = AttachRegistry::default();
        let g1 = registry
            .try_register("deskbar", handle_for("a"), UNCAPPED)
            .unwrap();
        let g2 = registry
            .try_register("deskbar", handle_for("b"), UNCAPPED)
            .unwrap();
        assert_eq!(registry.count("deskbar"), 2);

        // First closer removes itself and observes one survivor — not the last
        // session, so teardown would skip the terminal stamp.
        assert_eq!(g1.unregister_returning_remaining(), 1);
        assert_eq!(registry.count("deskbar"), 1);
        // Idempotent: a second call for the already-removed guard is a no-op and
        // still reports the current survivor count, never underflowing.
        assert_eq!(g1.unregister_returning_remaining(), 1);
        assert_eq!(registry.count("deskbar"), 1);

        // Last closer removes itself and observes zero — the terminal-snapshot
        // trigger.
        assert_eq!(g2.unregister_returning_remaining(), 0);
        assert_eq!(registry.count("deskbar"), 0);

        // Drop of already-unregistered guards does not re-decrement or panic.
        drop(g1);
        drop(g2);
        assert_eq!(registry.count("deskbar"), 0);
    }

    #[test]
    fn capacity_boundary() {
        let registry = AttachRegistry::default();
        // High per-account cap so the shared per-attacher cap is what trips.
        let caps = SessionCaps {
            per_attacher: 2,
            per_account: 64,
        };
        let _g1 = registry
            .try_register("deskbar", handle_for("a"), caps)
            .unwrap();
        let _g2 = registry
            .try_register("deskbar", handle_for("b"), caps)
            .unwrap();
        assert_eq!(registry.count("deskbar"), 2);

        let Err(rej) = registry.try_register("deskbar", handle_for("c"), caps) else {
            panic!("expected registration to fail at cap");
        };
        assert_eq!(rej, RegisterRejection::AttacherFull { current: 2 });
        assert_eq!(registry.count("deskbar"), 2);
    }

    #[test]
    fn per_account_boundary() {
        let registry = AttachRegistry::default();
        let caps = SessionCaps {
            per_attacher: 64,
            per_account: 2,
        };
        let _a1 = registry
            .try_register("deskbar", handle_for("alice"), caps)
            .unwrap();
        let _a2 = registry
            .try_register("deskbar", handle_for("alice"), caps)
            .unwrap();

        // Alice is at her per-account cap; the attacher is nowhere near full.
        let Err(rej) = registry.try_register("deskbar", handle_for("alice"), caps) else {
            panic!("expected alice to be refused at her per-account cap");
        };
        assert_eq!(
            rej,
            RegisterRejection::AccountCapExceeded { account_current: 2 }
        );

        // A different account is still admitted.
        let _b1 = registry
            .try_register("deskbar", handle_for("bob"), caps)
            .unwrap();
        assert_eq!(registry.count("deskbar"), 3);
    }

    #[test]
    fn rejection_precedence_account_before_attacher() {
        let registry = AttachRegistry::default();
        let caps = SessionCaps {
            per_attacher: 2,
            per_account: 2,
        };
        let _a1 = registry
            .try_register("deskbar", handle_for("alice"), caps)
            .unwrap();
        let _a2 = registry
            .try_register("deskbar", handle_for("alice"), caps)
            .unwrap();

        // Both caps are at their limit; the per-account check runs first.
        let Err(rej) = registry.try_register("deskbar", handle_for("alice"), caps) else {
            panic!("expected registration to fail");
        };
        assert_eq!(
            rej,
            RegisterRejection::AccountCapExceeded { account_current: 2 }
        );
    }

    #[test]
    fn per_account_slot_release_readmits() {
        let registry = AttachRegistry::default();
        let caps = SessionCaps {
            per_attacher: 64,
            per_account: 2,
        };
        let _a1 = registry
            .try_register("deskbar", handle_for("alice"), caps)
            .unwrap();
        let a2 = registry
            .try_register("deskbar", handle_for("alice"), caps)
            .unwrap();
        assert!(
            registry
                .try_register("deskbar", handle_for("alice"), caps)
                .is_err()
        );

        drop(a2);
        let _a3 = registry
            .try_register("deskbar", handle_for("alice"), caps)
            .expect("alice re-admitted after releasing a slot");
    }

    #[test]
    fn guard_releases_on_panic() {
        let registry = AttachRegistry::default();
        let registry_clone = registry.clone();

        let joined = std::thread::spawn(move || {
            let _guard = registry_clone
                .try_register("deskbar", handle_for("alice"), UNCAPPED)
                .unwrap();
            assert_eq!(registry_clone.count("deskbar"), 1);
            panic!("boom");
        })
        .join();
        assert!(joined.is_err(), "thread must have panicked");

        // The guard dropped during unwind, releasing the slot.
        assert_eq!(registry.count("deskbar"), 0);
    }

    #[test]
    fn zero_cap_registration_leaves_no_phantom_entry() {
        let registry = AttachRegistry::default();
        // A zero per-account cap trips first (the per-account check precedes the
        // per-attacher check), and still leaves no phantom attacher entry.
        let caps = SessionCaps {
            per_attacher: 0,
            per_account: 0,
        };
        let Err(rej) = registry.try_register("deskbar", handle_for("alice"), caps) else {
            panic!("expected registration to fail at a zero cap");
        };
        assert_eq!(
            rej,
            RegisterRejection::AccountCapExceeded { account_current: 0 }
        );
        // No empty attacher entry was created: the snapshot is empty and the
        // attacher is absent (a guard-drop would have pruned it, but none was
        // issued).
        assert!(registry.sessions("deskbar").is_empty());
        assert_eq!(registry.count("deskbar"), 0);
    }

    #[test]
    fn snapshot_isolation() {
        let registry = AttachRegistry::default();
        let _g = registry
            .try_register("deskbar", handle_for("alice"), UNCAPPED)
            .unwrap();

        let snapshot = registry.sessions("deskbar");
        assert_eq!(snapshot.len(), 1);

        // A later registration does not mutate an already-taken snapshot.
        let _g2 = registry
            .try_register("deskbar", handle_for("other"), UNCAPPED)
            .unwrap();
        assert_eq!(snapshot.len(), 1);
        assert_eq!(registry.count("deskbar"), 2);
    }

    #[test]
    fn attachers_are_independent() {
        let registry = AttachRegistry::default();
        let _g = registry
            .try_register("deskbar", handle_for("alice"), UNCAPPED)
            .unwrap();
        assert_eq!(registry.count("deskbar"), 1);
        assert_eq!(registry.count("kitchen"), 0);
    }

    /// Subscription membership is the channel and nothing else: the attachment
    /// holds one subscription per channel, so a row on a channel it subscribed
    /// is its row however many of its own bindings sit behind it.
    #[test]
    fn subscription_membership_is_per_channel() {
        let handle = AttachSessionHandle::for_test("alice");
        handle
            .active_channels
            .lock()
            .expect("active_channels poisoned")
            .insert("brenn:home.temp".to_string());

        assert!(handle.is_subscribed("brenn:home.temp"));
        assert!(!handle.is_subscribed("brenn:home.humidity"));
    }

    #[tokio::test]
    async fn a_view_reaches_every_session_of_the_attacher() {
        let registry = AttachRegistry::default();
        let mut queues = Vec::new();
        let mut guards = Vec::new();
        for account in ["alice", "bob"] {
            let (push_tx, push_rx) = mpsc::channel(PUSH_QUEUE_FRAMES);
            let mut handle = AttachSessionHandle::for_test(account);
            handle.push_tx = push_tx;
            guards.push(
                registry
                    .try_register("deskbar", handle, UNCAPPED)
                    .expect("registered"),
            );
            queues.push(push_rx);
        }

        registry.push_deferred_view("deskbar", &view("brenn:home.cmd", "clock"));

        for queue in &mut queues {
            let SessionPush::DeferredView(pushed) = queue.try_recv().expect("view pushed") else {
                panic!("expected a deferred-view push");
            };
            assert_eq!(pushed.channel, "brenn:home.cmd");
            assert_eq!(pushed.attribution.as_deref(), Some("clock"));
        }
    }

    /// A full queue drops the snapshot rather than blocking the shared fan-out:
    /// the next emission restates the whole set, so nothing is owed.
    #[tokio::test]
    async fn a_full_queue_drops_a_view_without_blocking() {
        let registry = AttachRegistry::default();
        let (push_tx, mut push_rx) = mpsc::channel(1);
        let mut handle = AttachSessionHandle::for_test("alice");
        handle.push_tx = push_tx;
        let _guard = registry
            .try_register("deskbar", handle, UNCAPPED)
            .expect("registered");

        registry.push_deferred_view("deskbar", &view("brenn:home.cmd", "clock"));
        registry.push_deferred_view("deskbar", &view("brenn:home.cmd", "clock"));

        assert!(push_rx.try_recv().is_ok());
        assert!(
            push_rx.try_recv().is_err(),
            "the second snapshot was dropped by the full queue, not queued behind it"
        );
    }
}
