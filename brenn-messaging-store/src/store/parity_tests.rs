//! One battery run against every [`RetentionStore`] implementation.
//!
//! The point of the trait is that a caller cannot tell which store it holds, so
//! the tests that matter most are the ones neither implementation gets its own
//! copy of. Store-specific behaviour (restart survival, epoch gaps, cursor
//! accounting) is tested next to its implementation; what lives here is the
//! shared contract.
//!
//! The one exception is the last section: the durable store keeps a second,
//! per-subscriber grain (push rows) that the shared contract cannot see, and a
//! regression there is silent non-delivery. Those checks read the tables
//! directly and live here because they use these fixtures.

use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use uuid::Uuid;

use brenn_envelope::{ChannelScheme, MessageBody, Urgency};
use brenn_queue::{GapReason, ReplayDecision};

use crate::db::init_db_memory;
use crate::db::{bus_gc_evict_channel, load_subscriber_cursor, upsert_channels, utc_to_ns};
use crate::store::{
    AdvanceOutcome, Attached, DbStore, DeferralOutcome, MessageSeq, NewMessage, OverflowEvent,
    ResumeCursor, RetentionStore, RingStore, StoreReplay, SubscriberWindow,
};
use brenn_lib::messaging::ParticipantId;
use brenn_lib::messaging::SubscriberEntry;
use brenn_lib::messaging::config::{Depth, Sink};
use brenn_lib::messaging::test_support::test_channel_entry;

/// Retain depth every case uses unless it is testing the cap itself.
const DEPTH: u64 = 8;

const ATTACH_DEPTH: Depth = Depth::Bounded(DEPTH);

/// Build both stores for one channel at `retain_depth`, so a case body runs
/// twice without knowing which it holds.
async fn stores(retain_depth: u64) -> Vec<Arc<dyn RetentionStore>> {
    stores_subscribed(retain_depth, vec![]).await
}

/// Both stores for a channel carrying `subscribers` — the set a release pass
/// resolves as its targets on the durable side, and the set the ring's cursors
/// stand in for on the other.
async fn stores_subscribed(
    retain_depth: u64,
    subscribers: Vec<SubscriberEntry>,
) -> Vec<Arc<dyn RetentionStore>> {
    let (db_store, _) =
        durable_store_at_subscribed(Depth::Bounded(retain_depth), subscribers).await;
    vec![
        Arc::new(db_store),
        Arc::new(RingStore::new(
            Uuid::new_v4(),
            "ephemeral:parity",
            Depth::Bounded(retain_depth),
        )),
    ]
}

/// The durable store alone, with the database behind it, for the cases that
/// assert on the push-row grain the trait does not expose.
async fn durable_store(retain_depth: u64) -> (DbStore, brenn_db::Db) {
    durable_store_at(Depth::Bounded(retain_depth)).await
}

/// [`durable_store`] at an arbitrary retain depth, for the cases that exercise
/// `Unbounded` — a legitimate durable choice with its own query shapes.
async fn durable_store_at(retain_depth: Depth) -> (DbStore, brenn_db::Db) {
    durable_store_at_subscribed(retain_depth, vec![]).await
}

/// [`durable_store`] whose channel row carries `subscribers` in the directory.
///
/// The store itself reads no registration — a commit and a release are
/// target-blind — so the subscriber list is here for the cases that also read
/// the directory, and for the channel row's own shape.
async fn durable_store_at_subscribed(
    retain_depth: Depth,
    subscribers: Vec<SubscriberEntry>,
) -> (DbStore, brenn_db::Db) {
    let db = init_db_memory();
    let entry = test_channel_entry("parity", subscribers);
    {
        let conn = db.lock().await;
        upsert_channels(&conn, std::slice::from_ref(&entry));
    }
    let store = DbStore::new(db.clone(), entry.uuid, entry.address.clone(), retain_depth);
    (store, db)
}

/// A WASM consumer on the parity channel, as the directory carries it.
fn wasm_target(slug: &str, wake_min: Option<brenn_lib::messaging::WakeMin>) -> SubscriberEntry {
    wasm_target_at(slug, DEPTH, wake_min)
}

/// The same subscriber at an explicit `push_depth` — how many messages one
/// activation may hand it.
fn wasm_target_at(
    slug: &str,
    push_depth: u64,
    wake_min: Option<brenn_lib::messaging::WakeMin>,
) -> SubscriberEntry {
    SubscriberEntry {
        kind: brenn_lib::messaging::SubscriberEntryKind::Wasm(slug.to_string()),
        push_depth: Depth::Bounded(push_depth),
        retain_depth: Depth::Bounded(DEPTH),
        noise: brenn_lib::messaging::config::NoiseLevel::Silent,
        wake_min,
    }
}

/// Both stores for a channel carrying one WASM consumer — the commonest shape:
/// a case that publishes and reads back one subscriber's delivery state.
async fn stores_for_proc(retain_depth: u64) -> Vec<Arc<dyn RetentionStore>> {
    stores_subscribed(retain_depth, vec![wasm_target("proc", None)]).await
}

/// The durable store alone, its channel carrying one WASM consumer at
/// `push_depth`.
async fn durable_store_for(slug: &str, push_depth: u64) -> (DbStore, brenn_db::Db) {
    durable_store_at_subscribed(
        Depth::Bounded(DEPTH),
        vec![wasm_target_at(slug, push_depth, None)],
    )
    .await
}

fn message(sender: &str, body: &str) -> NewMessage {
    NewMessage {
        source: "node".to_string(),
        sender: sender.to_string(),
        body: body.into(),
        urgency: Urgency::Normal,
        envelope_type: ChannelScheme::Brenn,
        transport: None,
        reply_to: None,
        delivery_deadline: None,
        impetus: None,
        publish_ts_ns: utc_to_ns(Utc::now()),
        parameters: Default::default(),
        message_id: None,
        attachments: crate::blob::HeldAttachments::none(),
    }
}

/// A ring-backed store stamps its own channel address on the envelope, so the
/// scheme a case passes in must match the store it is running against.
fn message_for(store: &dyn RetentionStore, sender: &str, body: &str) -> NewMessage {
    let mut msg = message(sender, body);
    if !store.capabilities().durable {
        msg.envelope_type = ChannelScheme::Ephemeral;
    }
    msg
}

/// The instant every case passes as the deferred surface's `now`.
///
/// Chosen freely, not anchored to the wall clock: no store reads a clock, so a
/// case's `now` is the only one that decides what is parked. On a whole second
/// because that is the granularity the durable side persists.
fn now() -> DateTime<Utc> {
    DateTime::from_timestamp(1_800_000_000, 0).expect("representable")
}

/// A release time a minute past [`now`], on a whole second: the durable store
/// persists timestamps at second granularity, so sub-second release times are
/// not a property either store promises.
fn soon() -> DateTime<Utc> {
    now() + Duration::seconds(60)
}

async fn retained_bodies(store: &dyn RetentionStore) -> Vec<String> {
    store
        .retained_tail(Depth::Unbounded)
        .await
        .iter()
        .map(|e| e.body.as_text().unwrap().to_owned())
        .collect()
}

async fn deferred_bodies(store: &dyn RetentionStore, sender: &str) -> Vec<String> {
    store
        .deferred_for_sender(sender)
        .await
        .iter()
        .map(|d| d.envelope.body.as_text().unwrap().to_owned())
        .collect()
}

// ── Transport metadata ────────────────────────────────────────────────────

fn outbound_transport() -> brenn_envelope::TransportMeta {
    brenn_envelope::TransportMeta::MqttPublish(brenn_envelope::MqttPublishTransport {
        client_slug: "home".to_string(),
        topic: "lights/kitchen/set".to_string(),
        qos: 1,
        retain: true,
        content_type: Some("application/json".to_string()),
        expires: brenn_envelope::MqttExpiry::At(now() + Duration::seconds(30)),
        status_to: None,
        response_topic: None,
    })
}

/// A message's transport metadata comes back on the envelope exactly as it
/// went in, appended or parked, and a message carrying none comes back with
/// none.
#[tokio::test]
async fn transport_metadata_is_retained_verbatim() {
    for store in stores(DEPTH).await {
        let mut carried = message_for(&*store, "app:alice", "on");
        carried.transport = Some(outbound_transport());
        store.append(carried).await;
        store
            .append(message_for(&*store, "app:alice", "plain"))
            .await;
        let tail = store.retained_tail(Depth::Unbounded).await;
        assert_eq!(tail.len(), 2, "{}", store.address());
        assert_eq!(
            tail[0].transport,
            Some(outbound_transport()),
            "{}",
            store.address()
        );
        assert_eq!(tail[1].transport, None, "{}", store.address());

        let mut parked = message_for(&*store, "app:bob", "later");
        parked.transport = Some(outbound_transport());
        store.park(parked, soon()).await.expect("under the cap");
        let deferred = store.deferred_for_sender("app:bob").await;
        assert_eq!(
            deferred[0].envelope.transport,
            Some(outbound_transport()),
            "{}",
            store.address()
        );
    }
}

// ── Identity ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn address_and_capabilities_agree_with_the_scheme() {
    for store in stores(DEPTH).await {
        let (scheme, _) = ChannelScheme::split(store.address()).expect("canonical address");
        assert_eq!(
            store.capabilities(),
            scheme.capabilities().expect("pub/sub scheme"),
            "{}",
            store.address()
        );
    }
}

// ── Retention ─────────────────────────────────────────────────────────────

#[tokio::test]
async fn appended_messages_are_retained_oldest_first() {
    for store in stores(DEPTH).await {
        for body in ["a", "b", "c"] {
            let msg = message_for(&*store, "alice", body);
            store.append(msg).await;
        }
        assert_eq!(
            retained_bodies(&*store).await,
            vec!["a", "b", "c"],
            "{}",
            store.address()
        );
    }
}

#[tokio::test]
async fn retained_tail_is_capped_by_the_requested_limit() {
    for store in stores(DEPTH).await {
        for body in ["a", "b", "c"] {
            let msg = message_for(&*store, "alice", body);
            store.append(msg).await;
        }
        let tail: Vec<String> = store
            .retained_tail(Depth::Bounded(2))
            .await
            .iter()
            .map(|e| e.body.as_text().unwrap().to_owned())
            .collect();
        assert_eq!(tail, vec!["b", "c"], "{}", store.address());
    }
}

#[tokio::test]
async fn append_reports_the_uuid_the_envelope_carries() {
    for store in stores(DEPTH).await {
        let msg = message_for(&*store, "alice", "a");
        let committed = store.append(msg).await.committed;
        let retained = store.retained_tail(Depth::Unbounded).await;
        assert_eq!(
            retained[0].message_id,
            committed.message_uuid,
            "{}",
            store.address()
        );
    }
}

// ── Deferral ──────────────────────────────────────────────────────────────

/// The load-bearing invariant of `deliver_after`: a parked message is in no
/// retention read until it releases, on every scheme.
#[tokio::test]
async fn parked_messages_are_not_observable_before_release() {
    for store in stores(DEPTH).await {
        let release_at = soon();
        let msg = message_for(&*store, "alice", "later");
        store.park(msg, release_at).await.expect("within cap");

        assert!(
            retained_bodies(&*store).await.is_empty(),
            "{}",
            store.address()
        );
        assert_eq!(store.deferred_len().await, 1, "{}", store.address());
        assert_eq!(
            store.next_release().await.map(|t| t.timestamp_millis()),
            Some(release_at.timestamp_millis()),
            "{}",
            store.address()
        );
        assert!(
            store
                .release_due(release_at - Duration::seconds(1))
                .await
                .released
                .is_empty(),
            "{}",
            store.address()
        );
    }
}

#[tokio::test]
async fn released_messages_enter_retention_and_are_reported() {
    for store in stores(DEPTH).await {
        let release_at = soon();
        let msg = message_for(&*store, "alice", "later");
        let parked = store.park(msg, release_at).await.expect("within cap");

        let released = store.release_due(release_at).await.released;
        assert_eq!(released.len(), 1, "{}", store.address());
        assert_eq!(
            released[0].envelope.message_id,
            parked.message_uuid,
            "{}",
            store.address()
        );
        assert_eq!(
            retained_bodies(&*store).await,
            vec!["later"],
            "{}",
            store.address()
        );
        assert_eq!(store.deferred_len().await, 0, "{}", store.address());
        assert!(store.next_release().await.is_none(), "{}", store.address());
    }
}

/// A released message records the release time it was parked for, both on
/// the envelope the release reports and on the one retention holds; a message
/// appended, or still parked, records none.
#[tokio::test]
async fn a_release_records_the_time_the_message_was_parked_for() {
    for store in stores(DEPTH).await {
        store.append(message_for(&*store, "alice", "now")).await;
        let release_at = soon();
        store
            .park(message_for(&*store, "alice", "later"), release_at)
            .await
            .expect("within cap");
        let parked = store.deferred_for_sender("alice").await;
        assert_eq!(
            parked[0].envelope.deferred_until,
            None,
            "{}",
            store.address()
        );

        let released = store
            .release_due(release_at + Duration::seconds(10))
            .await
            .released;
        assert_eq!(
            released[0].envelope.deferred_until,
            Some(release_at),
            "{}",
            store.address()
        );
        assert_eq!(
            released[0].envelope.deliver_after,
            None,
            "{}",
            store.address()
        );
        let tail = store.retained_tail(Depth::Unbounded).await;
        assert_eq!(
            tail.iter().map(|e| e.deferred_until).collect::<Vec<_>>(),
            vec![None, Some(release_at)],
            "{}",
            store.address()
        );
    }
}

/// A release-time edit moves what the release records with it.
#[tokio::test]
async fn a_release_after_a_release_time_edit_records_the_edited_time() {
    for store in stores(DEPTH).await {
        let parked = store
            .park(message_for(&*store, "alice", "later"), soon())
            .await
            .expect("within cap");
        let moved_to = soon() + Duration::seconds(30);
        assert_eq!(
            store
                .edit_deferred("alice", parked.message_uuid, None, Some(moved_to), now())
                .await,
            DeferralOutcome::Applied,
            "{}",
            store.address()
        );
        let released = store.release_due(moved_to).await.released;
        assert_eq!(
            released[0].envelope.deferred_until,
            Some(moved_to),
            "{}",
            store.address()
        );
    }
}

/// A message's parameters come back on the envelope as they went in, appended
/// or parked and released, and a message given an id is committed under it.
#[tokio::test]
async fn parameters_and_a_given_id_are_retained() {
    let parameters = brenn_envelope::PublishParameters::from([
        ("device".to_string(), "pump-1".to_string()),
        ("site".to_string(), "north".to_string()),
    ]);
    for store in stores(DEPTH).await {
        let appended_id = Uuid::new_v4();
        let mut appended = message_for(&*store, "alice", "now");
        appended.parameters = parameters.clone();
        appended.message_id = Some(appended_id);
        let committed = store.append(appended).await.committed;
        assert_eq!(committed.message_uuid, appended_id, "{}", store.address());

        let parked_id = Uuid::new_v4();
        let mut parked = message_for(&*store, "alice", "later");
        parked.parameters = parameters.clone();
        parked.message_id = Some(parked_id);
        let outcome = store.park(parked, soon()).await.expect("within cap");
        assert_eq!(outcome.message_uuid, parked_id, "{}", store.address());
        let view = store.deferred_for_sender("alice").await;
        assert_eq!(
            view[0].envelope.parameters,
            parameters,
            "{}",
            store.address()
        );

        store.append(message_for(&*store, "alice", "plain")).await;
        store.release_due(soon()).await;
        let tail = store.retained_tail(Depth::Unbounded).await;
        assert_eq!(
            tail.iter()
                .map(|e| (e.message_id, e.parameters.clone()))
                .collect::<Vec<_>>(),
            vec![
                (appended_id, parameters.clone()),
                (tail[1].message_id, Default::default()),
                (parked_id, parameters.clone()),
            ],
            "{}",
            store.address()
        );
    }
}

/// A message parked with nobody to deliver it to still enters retention at its
/// release time, so it is still part of the released batch the caller accounts
/// for. Reporting only the messages that had targets would make the two stores
/// disagree about what a release did.
#[tokio::test]
async fn release_reports_messages_parked_without_targets() {
    for store in stores(DEPTH).await {
        let release_at = soon();
        let lonely = store
            .park(message_for(&*store, "alice", "lonely"), release_at)
            .await
            .expect("within cap");
        store
            .park(message_for(&*store, "alice", "watched"), release_at)
            .await
            .expect("within cap");

        let released = store.release_due(release_at).await.released;
        let bodies: Vec<String> = released
            .iter()
            .map(|r| r.envelope.body.as_text().unwrap().to_owned())
            .collect();
        assert_eq!(bodies, vec!["lonely", "watched"], "{}", store.address());
        assert!(
            released[0].envelope.message_id.eq(&lonely.message_uuid),
            "{}",
            store.address()
        );
        assert_eq!(
            retained_bodies(&*store).await,
            vec!["lonely", "watched"],
            "{}",
            store.address()
        );
    }
}

#[tokio::test]
async fn deferred_view_is_sender_scoped_and_release_ordered() {
    for store in stores(DEPTH).await {
        let base = soon();
        for (sender, body, offset) in [
            ("alice", "a-late", 30),
            ("bob", "b", 20),
            ("alice", "a-soon", 10),
        ] {
            let msg = message_for(&*store, sender, body);
            store
                .park(msg, base + Duration::seconds(offset))
                .await
                .expect("within cap");
        }

        assert_eq!(
            deferred_bodies(&*store, "alice").await,
            vec!["a-soon", "a-late"],
            "{}",
            store.address()
        );
        assert_eq!(
            deferred_bodies(&*store, "bob").await,
            vec!["b"],
            "{}",
            store.address()
        );
        assert_eq!(store.deferred_len().await, 3, "{}", store.address());
    }
}

/// The channel-wide peer of the sender view, on the *authority* boundary
/// rather than the view's: every holder of something still cancellable, named
/// once, sorted. A sender whose only entry has come due is absent, because its
/// caller is offering an operator ops to run and a due entry is past acting on
/// — while the sender's own view still shows that entry.
#[tokio::test]
async fn deferred_senders_names_every_holder_once_on_the_authority_boundary() {
    for store in stores(DEPTH).await {
        for (sender, body, offset) in [
            ("bob", "b", 60),
            ("alice", "a-first", 30),
            ("alice", "a-second", 90),
            ("carol", "matured", -60),
        ] {
            let msg = message_for(&*store, sender, body);
            store
                .park(msg, now() + Duration::seconds(offset))
                .await
                .expect("within cap");
        }

        assert_eq!(
            store.deferred_senders(now()).await,
            vec!["alice".to_string(), "bob".to_string()],
            "{}",
            store.address()
        );
        assert_eq!(
            store.deferred_len().await,
            4,
            "the matured entry still holds its cap slot: {}",
            store.address()
        );
        assert_eq!(
            deferred_bodies(&*store, "carol").await,
            vec!["matured"],
            "carol's own view still holds the due entry: {}",
            store.address()
        );
        assert!(
            store
                .deferred_senders(now() + Duration::seconds(120))
                .await
                .is_empty(),
            "past every release time nothing is actionable: {}",
            store.address()
        );
    }
}

/// The cap is the channel's `retain_depth`, shared across senders — a channel
/// holds at most as much parked future as retained past.
#[tokio::test]
async fn deferred_cap_is_channel_wide_and_shared_across_senders() {
    for store in stores(2).await {
        for sender in ["alice", "bob"] {
            let msg = message_for(&*store, sender, "parked");
            store.park(msg, soon()).await.expect("within cap");
        }
        let over = message_for(&*store, "alice", "over");
        let err = store.park(over, soon()).await.expect_err("cap reached");
        assert_eq!(err.cap, 2, "{}", store.address());
        assert_eq!(store.deferred_len().await, 2, "{}", store.address());
    }
}

/// The cap counts what is held, not what is still in the future. Between a
/// message's release time and the pass that acts on it, its slot is still
/// occupied — on both stores, or a park admitted on one class is refused on the
/// other exactly when a lagging release loop makes it matter.
#[tokio::test]
async fn a_matured_but_unreleased_message_still_holds_its_cap_slot() {
    for store in stores(1).await {
        let release_at = soon();
        store
            .park(message_for(&*store, "alice", "parked"), release_at)
            .await
            .expect("within cap");

        // Time passes, but nothing calls `release_due`.
        let after = release_at + Duration::seconds(1);
        assert_eq!(store.deferred_len().await, 1, "{}", store.address());
        assert_eq!(
            store.deferred_for_sender("alice").await.len(),
            1,
            "a matured message is still in the sender view: {}",
            store.address()
        );
        let err = store
            .park(
                message_for(&*store, "alice", "over"),
                after + Duration::seconds(60),
            )
            .await
            .expect_err("the matured message still holds the only slot");
        assert_eq!(err.cap, 1, "{}", store.address());

        // Releasing it is what frees the slot, on both stores.
        assert_eq!(
            store.release_due(after).await.released.len(),
            1,
            "{}",
            store.address()
        );
        assert_eq!(store.deferred_len().await, 0, "{}", store.address());
        store
            .park(
                message_for(&*store, "alice", "next"),
                after + Duration::seconds(60),
            )
            .await
            .expect("slot freed by the release");
    }
}

/// A deadline already in the past is still reported. A release loop that
/// computes its sleep after its release pass must be told about the entry that
/// matured in between, or nothing ever wakes it for that entry.
#[tokio::test]
async fn next_release_reports_a_deadline_already_past() {
    for store in stores(DEPTH).await {
        let release_at = soon();
        store
            .park(message_for(&*store, "alice", "overdue"), release_at)
            .await
            .expect("within cap");

        // The entry matured long ago and no pass has taken it; the deadline is
        // reported all the same, so a loop waking on it releases immediately.
        assert_eq!(
            store.next_release().await.map(|t| t.timestamp_millis()),
            Some(release_at.timestamp_millis()),
            "{}",
            store.address()
        );
        store.release_due(release_at + Duration::seconds(5)).await;
        assert!(store.next_release().await.is_none(), "{}", store.address());
    }
}

#[tokio::test]
async fn zero_retain_depth_parks_nothing() {
    for store in stores(0).await {
        let msg = message_for(&*store, "alice", "a");
        let err = store.park(msg, soon()).await.expect_err("cap of zero");
        assert_eq!(err.cap, 0, "{}", store.address());
    }
}

#[tokio::test]
async fn cancel_removes_the_parked_message_entirely() {
    for store in stores(DEPTH).await {
        let release_at = soon();
        let msg = message_for(&*store, "alice", "a");
        let parked = store.park(msg, release_at).await.expect("within cap");

        assert_eq!(
            store
                .cancel_deferred("alice", parked.message_uuid, now())
                .await,
            DeferralOutcome::Applied,
            "{}",
            store.address()
        );
        assert_eq!(store.deferred_len().await, 0, "{}", store.address());
        // A cancelled message must not resurface as retained ambience when its
        // release time passes.
        assert!(
            store.release_due(release_at).await.released.is_empty(),
            "{}",
            store.address()
        );
        assert!(
            retained_bodies(&*store).await.is_empty(),
            "{}",
            store.address()
        );
    }
}

/// A message that released between the view the caller acted on and the call is
/// a reportable no-op, not a failure. Nothing of it is held, so the outcome
/// names no instant.
#[tokio::test]
async fn cancel_after_release_is_a_no_op() {
    for store in stores(DEPTH).await {
        let release_at = soon();
        let msg = message_for(&*store, "alice", "a");
        let parked = store.park(msg, release_at).await.expect("within cap");
        store.release_due(release_at).await;

        assert_eq!(
            store
                .cancel_deferred("alice", parked.message_uuid, now())
                .await,
            DeferralOutcome::NotDeferred {
                deliver_after: None
            },
            "{}",
            store.address()
        );
    }
}

#[tokio::test]
async fn cancel_of_an_unknown_message_is_a_no_op() {
    for store in stores(DEPTH).await {
        assert_eq!(
            store.cancel_deferred("alice", Uuid::new_v4(), now()).await,
            DeferralOutcome::NotDeferred {
                deliver_after: None
            },
            "{}",
            store.address()
        );
    }
}

/// Bodies of every kind are retained, parked, released and edited byte-exact
/// with their content type, and an edit may change a parked body's kind.
#[tokio::test]
async fn bodies_of_every_kind_round_trip_through_append_park_and_edit() {
    let not_utf8 =
        MessageBody::from_parts(Some("application/octet-stream"), &[0xff, 0x00, 0xfe, 0x80])
            .unwrap();
    let markdown = MessageBody::from_parts(Some("text/markdown"), b"# notes").unwrap();
    let kinds = [MessageBody::text("plain"), markdown, not_utf8];

    for store in stores(DEPTH).await {
        for body in &kinds {
            let mut msg = message_for(&*store, "alice", "");
            msg.body = body.clone();
            store.append(msg).await;
        }
        let retained: Vec<MessageBody> = store
            .retained_tail(Depth::Unbounded)
            .await
            .iter()
            .map(|e| e.body.clone())
            .collect();
        assert_eq!(retained, kinds, "{}", store.address());

        // Each parked body is edited to the next kind round the list, so every
        // kind is replaced by a different one.
        for (i, body) in kinds.iter().enumerate() {
            let mut msg = message_for(&*store, "alice", "");
            msg.body = body.clone();
            let parked = store
                .park(msg, soon() + Duration::seconds(i as i64))
                .await
                .expect("within cap");
            let replacement = kinds[(i + 1) % kinds.len()].clone();
            assert_eq!(
                store
                    .edit_deferred("alice", parked.message_uuid, Some(replacement), None, now())
                    .await,
                DeferralOutcome::Applied,
                "{}",
                store.address()
            );
        }
        let rotated: Vec<MessageBody> = (0..kinds.len())
            .map(|i| kinds[(i + 1) % kinds.len()].clone())
            .collect();
        let deferred: Vec<MessageBody> = store
            .deferred_for_sender("alice")
            .await
            .iter()
            .map(|d| d.envelope.body.clone())
            .collect();
        assert_eq!(deferred, rotated, "{}", store.address());

        let released: Vec<MessageBody> = store
            .release_due(soon() + Duration::seconds(60))
            .await
            .released
            .iter()
            .map(|r| r.envelope.body.clone())
            .collect();
        assert_eq!(released, rotated, "{}", store.address());
    }
}

#[tokio::test]
async fn edit_replaces_the_body_and_reschedules() {
    for store in stores(DEPTH).await {
        let base = soon();
        let msg = message_for(&*store, "alice", "original");
        let parked = store
            .park(msg, base + Duration::seconds(30))
            .await
            .expect("within cap");
        let moved_to = base + Duration::seconds(5);

        assert_eq!(
            store
                .edit_deferred(
                    "alice",
                    parked.message_uuid,
                    Some("edited".into()),
                    Some(moved_to),
                    now(),
                )
                .await,
            DeferralOutcome::Applied,
            "{}",
            store.address()
        );
        assert_eq!(
            deferred_bodies(&*store, "alice").await,
            vec!["edited"],
            "{}",
            store.address()
        );
        assert_eq!(
            store.next_release().await.map(|t| t.timestamp_millis()),
            Some(moved_to.timestamp_millis()),
            "{}",
            store.address()
        );
        assert_eq!(
            store.release_due(moved_to).await.released.len(),
            1,
            "{}",
            store.address()
        );
    }
}

/// The mirror of rescheduling earlier, and the half that pins the write rather
/// than the ordering: a message moved *later* must not release at the time it
/// was originally parked for.
#[tokio::test]
async fn edit_can_push_a_release_further_out() {
    for store in stores(DEPTH).await {
        let originally = soon();
        let msg = message_for(&*store, "alice", "a");
        let parked = store.park(msg, originally).await.expect("within cap");
        let moved_to = originally + Duration::seconds(60);

        assert_eq!(
            store
                .edit_deferred("alice", parked.message_uuid, None, Some(moved_to), now())
                .await,
            DeferralOutcome::Applied,
            "{}",
            store.address()
        );
        assert!(
            store.release_due(originally).await.released.is_empty(),
            "the original release time must no longer be due: {}",
            store.address()
        );
        assert_eq!(store.deferred_len().await, 1, "{}", store.address());
        assert_eq!(
            store.release_due(moved_to).await.released.len(),
            1,
            "{}",
            store.address()
        );
    }
}

#[tokio::test]
async fn edit_after_release_is_a_no_op() {
    for store in stores(DEPTH).await {
        let release_at = soon();
        let msg = message_for(&*store, "alice", "a");
        let parked = store.park(msg, release_at).await.expect("within cap");
        store.release_due(release_at).await;

        assert_eq!(
            store
                .edit_deferred(
                    "alice",
                    parked.message_uuid,
                    Some("edited".into()),
                    None,
                    now()
                )
                .await,
            DeferralOutcome::NotDeferred {
                deliver_after: None
            },
            "{}",
            store.address()
        );
    }
}

/// The view and the authority reads answer on different boundaries, alike on
/// both stores: an entry whose release instant has passed with no release pass
/// run is in its sender's view, carrying that past instant, and is past
/// cancelling or editing. That is what lets an empty view mean "nothing
/// standing" at every instant — the re-arm rule a self-ticking component
/// reconciles from.
#[tokio::test]
async fn a_due_but_unreleased_entry_is_shown_and_is_not_cancellable() {
    for store in stores(DEPTH).await {
        let release_at = soon();
        let msg = message_for(&*store, "alice", "due");
        let parked = store.park(msg, release_at).await.expect("within cap");

        // Its instant passes; nothing calls `release_due`.
        let after = release_at + Duration::seconds(1);

        let view = store.deferred_for_sender("alice").await;
        assert_eq!(
            view.iter().map(|d| d.release_at).collect::<Vec<_>>(),
            vec![release_at],
            "the view carries the instant that has passed: {}",
            store.address()
        );
        assert_eq!(
            store
                .cancel_deferred("alice", parked.message_uuid, after)
                .await,
            DeferralOutcome::NotDeferred {
                deliver_after: Some(release_at)
            },
            "a due entry is past cancelling, and the outcome names when it came \
             due: {}",
            store.address()
        );
        assert_eq!(
            store
                .edit_deferred(
                    "alice",
                    parked.message_uuid,
                    Some("edited".into()),
                    None,
                    after
                )
                .await,
            DeferralOutcome::NotDeferred {
                deliver_after: Some(release_at)
            },
            "{}",
            store.address()
        );
        assert!(
            store.deferred_senders(after).await.is_empty(),
            "a sender whose only entry is due holds nothing actionable: {}",
            store.address()
        );
        assert_eq!(
            deferred_bodies(&*store, "alice").await,
            vec!["due"],
            "the refused ops leave the entry alone: {}",
            store.address()
        );
        assert_eq!(
            store.release_due(after).await.released.len(),
            1,
            "release is what takes it: {}",
            store.address()
        );
        assert!(
            deferred_bodies(&*store, "alice").await.is_empty(),
            "{}",
            store.address()
        );
    }
}

/// Structural authorization, reported alike by both stores: an id parked under
/// another sender is `WrongSender` — distinct from the release race's
/// `NotDeferred`, and leaving the entry untouched.
#[tokio::test]
async fn touching_another_senders_parked_message_is_reported() {
    for store in stores(DEPTH).await {
        let msg = message_for(&*store, "bob", "b");
        let parked = store.park(msg, soon()).await.expect("within cap");

        assert_eq!(
            store
                .cancel_deferred("alice", parked.message_uuid, now())
                .await,
            DeferralOutcome::WrongSender,
            "{}",
            store.address()
        );
        assert_eq!(
            store
                .edit_deferred(
                    "alice",
                    parked.message_uuid,
                    Some("edited".into()),
                    None,
                    now()
                )
                .await,
            DeferralOutcome::WrongSender,
            "{}",
            store.address()
        );
        assert_eq!(
            deferred_bodies(&*store, "bob").await,
            vec!["b"],
            "the refused ops must leave the owner's entry alone: {}",
            store.address()
        );
        assert_eq!(store.deferred_len().await, 1, "{}", store.address());
    }
}

// ── Wake source ─────────────────────────────────────────────────────────────
//
// Each store registers subscribers through its own mechanism (push rows vs
// cursors), but both must answer the trait contract identically.

fn wasm_sub(slug: &str) -> ParticipantId {
    ParticipantId::for_wasm(slug)
}

/// Just the identities from the owed walk, for rows that assert on who is owed
/// rather than on how loud their backlog is.
async fn owed_ids(store: &dyn RetentionStore) -> Vec<ParticipantId> {
    store
        .deliverable_subscribers()
        .await
        .into_iter()
        .map(|owed| owed.subscriber)
        .collect()
}

/// A fresh queue is owed the channel's retained tail as NEW — both stores
/// agree, and there is no other priming to ask for.
#[tokio::test]
async fn a_fresh_attach_seeds_the_retained_tail_as_owed() {
    for store in stores(DEPTH).await {
        for body in ["a", "b", "c"] {
            let msg = message_for(store.as_ref(), "alice", body);
            store.append(msg).await;
        }
        let sub = wasm_sub("proc");
        let attached = store.attach(&sub, "proc", ATTACH_DEPTH).await;
        assert_eq!(attached, Attached::Created, "{}", store.address());
        assert!(store.has_deliverable(&sub).await, "{}", store.address());
        assert_eq!(
            owed_ids(store.as_ref()).await,
            vec![sub],
            "{}",
            store.address()
        );
    }
}

/// A fresh attach on a channel retaining nothing is owed nothing: priming has
/// no tail to reach back over, so the queue starts owed only what publishes
/// next. Both stores agree.
#[tokio::test]
async fn attach_on_an_empty_channel_owes_nothing() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        let attached = store.attach(&sub, "proc", ATTACH_DEPTH).await;
        assert_eq!(attached, Attached::Created, "{}", store.address());
        assert!(!store.has_deliverable(&sub).await, "{}", store.address());

        let msg = message_for(store.as_ref(), "alice", "a");
        store.append(msg).await;
        assert!(store.has_deliverable(&sub).await, "{}", store.address());
    }
}

/// A durable queue survives the restart, and the cursor row is what says so: an
/// attach that finds one is `Existing` and re-primes nothing. The subscriber
/// below caught up before the "restart", so it stays caught up.
#[tokio::test]
async fn durable_attach_does_not_reprime_a_surviving_queue() {
    let (store, _db) = durable_store(DEPTH).await;
    let sub = wasm_sub("proc");
    RetentionStore::attach(&store, &sub, "proc", ATTACH_DEPTH).await;
    for body in ["a", "b"] {
        store.append(message("alice", body)).await;
    }
    serve(&store, &sub, DEPTH, 0).await;

    let attached = RetentionStore::attach(&store, &sub, "proc", ATTACH_DEPTH).await;
    assert_eq!(attached, Attached::Existing);
    assert!(!store.has_deliverable(&sub).await);
}

/// A new cursor is primed behind the retained tail, and the push depth decides
/// how far back that reaches: two messages for a depth of two, and the whole
/// retained set for an unbounded one — the system-subscriber shape, where a
/// bound quietly taken as one would start the queue's life having skipped its
/// backlog. A depth of zero holds no position at all, so it is not a priming
/// case.
#[tokio::test]
async fn durable_attach_creates_a_cursor_at_the_primed_position() {
    for (depth, expected) in [(Depth::Bounded(2), 2), (Depth::Unbounded, 1)] {
        let (store, db) = durable_store(DEPTH).await;
        for body in ["a", "b", "c"] {
            store.append(message("alice", body)).await;
        }
        let sub = wasm_sub("proc");
        RetentionStore::attach(&store, &sub, "proc", depth).await;

        let conn = db.lock().await;
        let row = load_subscriber_cursor(&conn, store.channel_uuid(), &sub).expect("cursor row");
        assert_eq!(row.next_owed_seq, expected, "primed at {depth:?}");
        assert_eq!(row.app_slug, "proc");
        assert_eq!(row.push_depth, depth);
    }
}

/// Two subscribers of different kinds sharing one app slug hold two positions.
/// The cursor is keyed by the kind-prefixed participant, not by the
/// `(channel, app_slug)` pair the rest of the messaging schema keys on, so a
/// component and an app that happen to be named the same neither inherit each
/// other's position nor move it.
#[tokio::test]
async fn subscribers_of_different_kinds_sharing_a_slug_hold_independent_cursors() {
    let (store, db) = durable_store(DEPTH).await;
    for body in ["a", "b", "c"] {
        store.append(message("alice", body)).await;
    }
    let component = wasm_sub("proc");
    let conversation = ParticipantId::for_conversation(7);

    RetentionStore::attach(&store, &component, "proc", Depth::Bounded(2)).await;
    let attached = RetentionStore::attach(&store, &conversation, "proc", ATTACH_DEPTH).await;
    assert_eq!(
        attached,
        Attached::Created,
        "the component's position is not the conversation's"
    );

    {
        let conn = db.lock().await;
        let channel = store.channel_uuid();
        assert_eq!(
            load_subscriber_cursor(&conn, channel, &component)
                .expect("component cursor")
                .next_owed_seq,
            2,
            "primed over the retained tail at its own depth"
        );
        assert_eq!(
            load_subscriber_cursor(&conn, channel, &conversation)
                .expect("conversation cursor")
                .next_owed_seq,
            1,
            "primed over the whole retained tail at its own deeper reach"
        );
    }

    let (new, _) = serve(&store, &component, DEPTH, 0).await;
    assert_eq!(new, vec!["b", "c"]);

    let conn = db.lock().await;
    assert_eq!(
        load_subscriber_cursor(&conn, store.channel_uuid(), &conversation)
            .expect("conversation cursor")
            .next_owed_seq,
        1,
        "the component's advance moved only the component"
    );
}

/// An unbounded attach caches unbounded. Collapsing it to a count would put a
/// bound nobody asked for in the row, and eviction reporting reads that cache in
/// exactly the window between attach and first read where nothing has retuned it
/// yet.
#[tokio::test]
async fn a_durable_unbounded_attach_caches_unbounded() {
    let (store, db) = durable_store(DEPTH).await;
    let sub = wasm_sub("proc");
    RetentionStore::attach(&store, &sub, "proc", Depth::Unbounded).await;

    let conn = db.lock().await;
    let row = load_subscriber_cursor(&conn, store.channel_uuid(), &sub).expect("cursor row");
    assert_eq!(row.push_depth, Depth::Unbounded);
}

#[tokio::test]
async fn durable_reattach_keeps_the_position_and_detach_removes_it() {
    let (store, db) = durable_store(DEPTH).await;
    for body in ["a", "b", "c"] {
        store.append(message("alice", body)).await;
    }
    let sub = wasm_sub("proc");
    RetentionStore::attach(&store, &sub, "proc", Depth::Bounded(1)).await;
    RetentionStore::attach(&store, &sub, "proc", Depth::Bounded(4)).await;
    {
        let conn = db.lock().await;
        let row = load_subscriber_cursor(&conn, store.channel_uuid(), &sub).expect("cursor row");
        assert_eq!(row.next_owed_seq, 3, "the position it already held");
        assert_eq!(row.push_depth, Depth::Bounded(4), "the depth cache retunes");
    }

    store.detach(&sub).await;
    let conn = db.lock().await;
    assert!(load_subscriber_cursor(&conn, store.channel_uuid(), &sub).is_none());
}

/// A sampled attach creates no queue on either class and takes away any the
/// subscriber held before the demotion, so a caller cannot tell the two stores
/// apart by what it gets back: `Existing` — there is nothing new — and nothing
/// deliverable, whatever the channel is carrying.
#[tokio::test]
async fn a_sampled_attach_creates_no_queue_on_either_class() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        for body in ["a", "b"] {
            let msg = message_for(store.as_ref(), "alice", body);
            store.append(msg).await;
        }

        let attached = store.attach(&sub, "proc", Depth::Bounded(0)).await;
        assert_eq!(attached, Attached::Existing, "{}", store.address());
        assert!(!store.has_deliverable(&sub).await, "{}", store.address());
        assert!(
            store.deliverable_subscribers().await.is_empty(),
            "{}",
            store.address()
        );

        let attached = store.attach(&sub, "proc", ATTACH_DEPTH).await;
        assert_eq!(
            attached,
            Attached::Created,
            "the promotion is where the queue begins: {}",
            store.address()
        );
        assert!(store.has_deliverable(&sub).await, "{}", store.address());

        let attached = store.attach(&sub, "proc", Depth::Bounded(0)).await;
        assert_eq!(attached, Attached::Existing, "{}", store.address());
        assert!(
            !store.has_deliverable(&sub).await,
            "the demotion took the position with it: {}",
            store.address()
        );
        assert!(
            store.deliverable_subscribers().await.is_empty(),
            "{}",
            store.address()
        );
    }
}

#[tokio::test]
async fn a_sampled_durable_attach_holds_no_cursor() {
    let (store, db) = durable_store(DEPTH).await;
    store.append(message("alice", "a")).await;
    let sub = wasm_sub("proc");

    RetentionStore::attach(&store, &sub, "proc", Depth::Bounded(0)).await;
    {
        let conn = db.lock().await;
        assert!(load_subscriber_cursor(&conn, store.channel_uuid(), &sub).is_none());
    }

    RetentionStore::attach(&store, &sub, "proc", Depth::Bounded(4)).await;
    {
        let conn = db.lock().await;
        assert!(load_subscriber_cursor(&conn, store.channel_uuid(), &sub).is_some());
    }

    RetentionStore::attach(&store, &sub, "proc", Depth::Bounded(0)).await;
    let conn = db.lock().await;
    assert!(
        load_subscriber_cursor(&conn, store.channel_uuid(), &sub).is_none(),
        "the demotion removes the position"
    );
}

/// The window read is where the caller's depth reaches the store: the row's
/// copy follows the argument, so the next read of the same cursor cannot cut a
/// window at a depth nobody asked for.
#[tokio::test]
async fn a_durable_window_retunes_the_stored_depth() {
    let (store, db) = durable_store(DEPTH).await;
    let sub = wasm_sub("proc");
    RetentionStore::attach(&store, &sub, "proc", Depth::Bounded(2)).await;

    RetentionStore::window(&store, &sub, Depth::Bounded(5), Depth::Bounded(0)).await;

    let conn = db.lock().await;
    let row = load_subscriber_cursor(&conn, store.channel_uuid(), &sub).expect("cursor row");
    assert_eq!(row.push_depth, Depth::Bounded(5));
    assert_eq!(row.next_owed_seq, 1, "a read moves nothing");
}

/// A position retention has outrun owes nothing that can still be served, so it
/// wakes nobody. Reading the wake question off the channel's high-water instead
/// of its retained rows would keep naming this subscriber on every tick, with
/// no window able to satisfy the wake it caused.
///
/// Durable-only: the ring answers the same question from an empty ring, which
/// its own cursor tests pin.
#[tokio::test]
async fn a_position_below_an_emptied_retention_is_not_deliverable() {
    let (store, db) = durable_store_for("proc", DEPTH).await;
    let sub = wasm_sub("proc");
    RetentionStore::attach(&store, &sub, "proc", ATTACH_DEPTH).await;
    store.append(message("alice", "a")).await;
    assert!(store.has_deliverable(&sub).await);

    {
        let conn = db.lock().await;
        let eviction = bus_gc_evict_channel(
            &conn,
            store.channel_uuid(),
            store.address(),
            ChannelScheme::Brenn,
            0,
            Sink::Drop,
            None,
        );
        assert_eq!(
            eviction.messages_evicted, 1,
            "the channel retains nothing now"
        );
    }

    assert!(!store.has_deliverable(&sub).await);
    assert!(store.deliverable_subscribers().await.is_empty());
}

#[tokio::test]
async fn deliverable_subscribers_and_has_deliverable_agree_across_stores() {
    let (db_store, _db) = durable_store_for("proc", DEPTH).await;
    let ring = RingStore::new(Uuid::new_v4(), "ephemeral:parity", Depth::Bounded(DEPTH));

    RetentionStore::attach(&db_store, &wasm_sub("proc"), "proc", Depth::Bounded(4)).await;
    db_store.append(message("alice", "a")).await;
    ring.attach(&wasm_sub("proc"), "proc", 4);
    RetentionStore::append(&ring, message_for(&ring, "alice", "a")).await;

    for store in [
        &db_store as &dyn RetentionStore,
        &ring as &dyn RetentionStore,
    ] {
        assert!(
            store.has_deliverable(&wasm_sub("proc")).await,
            "{}",
            store.address()
        );
        assert_eq!(
            owed_ids(store).await,
            vec![wasm_sub("proc")],
            "{}",
            store.address()
        );
        assert!(
            !store.has_deliverable(&wasm_sub("ghost")).await,
            "{}",
            store.address()
        );
    }

    serve(&db_store, &wasm_sub("proc"), DEPTH, 0).await;
    serve(&ring, &wasm_sub("proc"), DEPTH, 0).await;

    for store in [
        &db_store as &dyn RetentionStore,
        &ring as &dyn RetentionStore,
    ] {
        assert!(
            !store.has_deliverable(&wasm_sub("proc")).await,
            "{}",
            store.address()
        );
        assert!(
            store.deliverable_subscribers().await.is_empty(),
            "{}",
            store.address()
        );
    }
}

/// The owed walk reports the loudest urgency a subscriber has not seen, on both
/// classes — the figure the wake pass gates an urgency-gated subscriber on. It
/// is read from the unseen suffix, not from the channel, so a loud message the
/// subscriber has already passed does not keep waking it: what the walk answers
/// changes as the position moves, without anything being stored per message.
#[tokio::test]
async fn the_owed_walk_reports_the_loudest_unseen_urgency() {
    for store in stores_for_proc(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;

        for (body, urgency) in [
            ("shout", Urgency::High),
            ("chat", Urgency::Low),
            ("chat again", Urgency::Low),
        ] {
            let mut msg = message_for(store.as_ref(), "alice", body);
            msg.urgency = urgency;
            store.append(msg).await;
        }
        let owed = store.deliverable_subscribers().await;
        assert_eq!(
            owed.iter()
                .map(|o| o.max_unseen_urgency)
                .collect::<Vec<_>>(),
            vec![Urgency::High],
            "{}",
            store.address()
        );

        // Pass the loud one; the quiet remainder is what is left to decide on.
        store
            .advance(&sub, MessageSeq(1), MessageSeq(1))
            .await
            .expect("the case attached this subscriber");
        let owed = store.deliverable_subscribers().await;
        assert_eq!(
            owed.iter()
                .map(|o| o.max_unseen_urgency)
                .collect::<Vec<_>>(),
            vec![Urgency::Low],
            "{}",
            store.address()
        );
    }
}

/// Every level in turn is the loudest thing a position has not seen. The
/// durable side ranks urgency in hand-written SQL, so the walk is driven off
/// `Urgency::ALL` rather than the two levels one case happens to use: a level
/// added to the enum and not to that mapping fails here instead of quietly
/// ranking below the levels the SQL does know.
#[tokio::test]
async fn the_owed_walk_ranks_every_urgency_level() {
    for urgency in Urgency::ALL {
        for store in stores_for_proc(DEPTH).await {
            let sub = wasm_sub("proc");
            store.attach(&sub, "proc", ATTACH_DEPTH).await;
            let mut msg = message_for(store.as_ref(), "alice", "one");
            msg.urgency = urgency;
            store.append(msg).await;
            assert_eq!(
                store
                    .deliverable_subscribers()
                    .await
                    .iter()
                    .map(|owed| owed.max_unseen_urgency)
                    .collect::<Vec<_>>(),
                vec![urgency],
                "{} at {urgency:?}",
                store.address()
            );
        }
    }
}

/// The owed walk reports the earliest delivery deadline a position has not
/// passed, which is what lets a wake pass serve a message by T without any
/// per-subscriber copy of T: the figure is read from the unseen suffix, so it
/// vanishes for a subscriber that has passed the message and stays for one that
/// has not.
///
/// Both stores answer it — the deadline is an urgency override, and nothing
/// about it requires a disk.
#[tokio::test]
async fn the_owed_walk_reports_the_earliest_unseen_deadline() {
    for store in stores_for_proc(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;

        let mut early = message_for(store.as_ref(), "alice", "by soon");
        early.delivery_deadline = Some(soon());
        store.append(early).await;
        let mut late = message_for(store.as_ref(), "alice", "by later");
        late.delivery_deadline = Some(soon() + chrono::Duration::minutes(5));
        store.append(late).await;
        store
            .append(message_for(store.as_ref(), "alice", "whenever"))
            .await;

        let owed = store.deliverable_subscribers().await;
        assert_eq!(
            owed.iter()
                .map(|o| o.earliest_unseen_deadline)
                .collect::<Vec<_>>(),
            vec![Some(soon())],
            "{}: the earliest of the two deadlines in the unseen suffix",
            store.address()
        );

        // Passing the first message leaves the later deadline as the next one
        // owed.
        store.advance(&sub, MessageSeq(1), MessageSeq(1)).await;
        let owed = store.deliverable_subscribers().await;
        assert_eq!(
            owed.iter()
                .map(|o| o.earliest_unseen_deadline)
                .collect::<Vec<_>>(),
            vec![Some(soon() + chrono::Duration::minutes(5))],
            "{}",
            store.address()
        );

        // Past both, only the deadline-less message is left: nothing to wake for
        // by any time in particular.
        store.advance(&sub, MessageSeq(2), MessageSeq(2)).await;
        let owed = store.deliverable_subscribers().await;
        assert_eq!(
            owed.iter()
                .map(|o| o.earliest_unseen_deadline)
                .collect::<Vec<_>>(),
            vec![None],
            "{}",
            store.address()
        );
    }
}

/// The figure is the minimum over the unseen suffix, not the first deadline the
/// walk meets in it. A deadline is an absolute time each publisher picks for
/// itself, so nothing makes them ascend with publish order: the message that has
/// to be in front of someone soonest can be the last one published.
#[tokio::test]
async fn the_owed_walk_takes_the_minimum_deadline_not_the_first_one_published() {
    let earliest = soon() - Duration::seconds(30);
    for store in stores_for_proc(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;

        let mut later = message_for(store.as_ref(), "alice", "by later");
        later.delivery_deadline = Some(soon() + Duration::minutes(5));
        store.append(later).await;
        store
            .append(message_for(store.as_ref(), "alice", "whenever"))
            .await;
        let mut soonest = message_for(store.as_ref(), "alice", "by soonest");
        soonest.delivery_deadline = Some(earliest);
        store.append(soonest).await;

        let owed = store.deliverable_subscribers().await;
        assert_eq!(
            owed.iter()
                .map(|o| o.earliest_unseen_deadline)
                .collect::<Vec<_>>(),
            vec![Some(earliest)],
            "{}: the minimum over the suffix, whatever order the deadlines arrived in",
            store.address()
        );
    }
}

/// A deadline the retained window has already evicted is nobody's obligation:
/// the ring folds the minimum over what it still holds, so a position whose
/// suffix is empty of deadlines reports none however many were published.
#[tokio::test]
async fn a_deadline_evicted_from_the_ring_leaves_the_walk() {
    let ring = RingStore::new(Uuid::new_v4(), "ephemeral:parity", Depth::Bounded(2));
    let sub = wasm_sub("proc");
    ring.attach(&sub, "proc", 2);
    let mut deadlined = message_for(&ring, "alice", "by soon");
    deadlined.delivery_deadline = Some(soon());
    RetentionStore::append(&ring, deadlined).await;
    assert_eq!(
        RetentionStore::deliverable_subscribers(&ring)
            .await
            .iter()
            .map(|o| o.earliest_unseen_deadline)
            .collect::<Vec<_>>(),
        vec![Some(soon())]
    );

    // Two more messages push the deadlined one out of the window entirely.
    RetentionStore::append(&ring, message_for(&ring, "alice", "two")).await;
    RetentionStore::append(&ring, message_for(&ring, "alice", "three")).await;
    assert_eq!(
        RetentionStore::deliverable_subscribers(&ring)
            .await
            .iter()
            .map(|o| o.earliest_unseen_deadline)
            .collect::<Vec<_>>(),
        vec![None],
        "the message carrying the deadline is gone, and so is the deadline"
    );
}

/// A reply address survives the round trip on both stores — retained via
/// different representations but read back as the same string.
#[tokio::test]
async fn a_reply_address_reads_back_the_same_on_both_stores() {
    let (durable, _db) = durable_store_at_subscribed(Depth::Bounded(DEPTH), vec![]).await;
    // The parity channel stands in as its own reply target: the durable join
    // needs a channel row, and this is the row the fixture already wrote.
    let reply_to = super::ReplyTarget {
        uuid: durable.channel_uuid(),
        address: durable.address().to_string(),
    };
    let stores: Vec<Arc<dyn RetentionStore>> = vec![
        Arc::new(durable),
        Arc::new(RingStore::new(
            Uuid::new_v4(),
            "ephemeral:parity",
            Depth::Bounded(DEPTH),
        )),
    ];
    for store in stores {
        let mut msg = message_for(store.as_ref(), "alice", "ask me back");
        msg.reply_to = Some(reply_to.clone());
        store.append(msg).await;
        assert_eq!(
            store
                .retained_tail(Depth::Bounded(1))
                .await
                .first()
                .expect("the case appended one message")
                .reply_to
                .as_deref(),
            Some(reply_to.address.as_str()),
            "{}",
            store.address()
        );
    }
}

/// The ring answers the same question from a table of suffix maxima indexed by
/// where the position lands in what is *still retained*, so the cases that
/// matter are the ends of that table: a position retention has already outrun
/// reads the loudest survivor, and one sitting just above the loudest survivor
/// reads the quieter suffix over it — down to the last retained seq.
#[tokio::test]
async fn the_ring_ranks_the_unseen_suffix_of_what_survived() {
    let ring = RingStore::new(Uuid::new_v4(), "ephemeral:parity", Depth::Bounded(3));
    let sub = wasm_sub("proc");
    ring.attach(&sub, "proc", DEPTH);
    for (body, urgency) in [
        ("a", Urgency::High),
        ("b", Urgency::High),
        ("c", Urgency::High),
        ("d", Urgency::Low),
        ("e", Urgency::VeryLow),
    ] {
        let mut msg = message_for(&ring, "alice", body);
        msg.urgency = urgency;
        RetentionStore::append(&ring, msg).await;
    }

    let loudest = |ring: &RingStore| {
        ring.deliverable_subscribers()
            .into_iter()
            .map(|owed| owed.max_unseen_urgency)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        loudest(&ring),
        vec![Urgency::High],
        "the position is below the frontier, so the whole retained window is unseen"
    );

    // Past the loudest survivor — which is also the oldest retained entry.
    RetentionStore::advance(&ring, &sub, MessageSeq(3), MessageSeq(3)).await;
    assert_eq!(
        loudest(&ring),
        vec![Urgency::Low],
        "a loud message the position has passed does not keep waking it"
    );

    RetentionStore::advance(&ring, &sub, MessageSeq(4), MessageSeq(4)).await;
    assert_eq!(
        loudest(&ring),
        vec![Urgency::VeryLow],
        "at the last retained seq the suffix is that one entry"
    );

    RetentionStore::advance(&ring, &sub, MessageSeq(5), MessageSeq(5)).await;
    assert!(
        loudest(&ring).is_empty(),
        "caught up: nothing unseen, so nothing to rank"
    );
}

/// A sampled subscriber holds no position, so nothing is ever owed to it and the
/// walk never names it — on either class, and whatever the channel carries.
#[tokio::test]
async fn a_sampled_subscriber_is_never_owed_anything() {
    for store in stores_for_proc(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", Depth::Bounded(0)).await;
        store
            .append(message_for(store.as_ref(), "alice", "loud"))
            .await;
        assert!(
            store.deliverable_subscribers().await.is_empty(),
            "{}",
            store.address()
        );
    }
}

#[tokio::test]
async fn detach_tears_down_a_subscribers_delivery_state() {
    for store in stores(DEPTH).await {
        for body in ["a", "b", "c"] {
            let msg = message_for(store.as_ref(), "alice", body);
            store.append(msg).await;
        }
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        assert!(store.has_deliverable(&sub).await, "{}", store.address());

        // Detaching an unknown subscriber removes nothing and leaves the real
        // one owed.
        store.detach(&wasm_sub("ghost")).await;
        assert!(store.has_deliverable(&sub).await, "{}", store.address());

        store.detach(&sub).await;
        assert!(!store.has_deliverable(&sub).await, "{}", store.address());
        assert!(
            store.deliverable_subscribers().await.is_empty(),
            "{}",
            store.address()
        );

        // The messages are still retained for whoever attaches next.
        assert_eq!(
            retained_bodies(store.as_ref()).await,
            vec!["a", "b", "c"],
            "{}",
            store.address()
        );
    }
}

// ── Inheriting a position ───────────────────────────────────────────────────

/// Append one message and return the seq retention assigned it.
async fn append_seq(store: &dyn RetentionStore, body: &str) -> MessageSeq {
    let msg = message_for(store, "alice", body);
    store.append(msg).await.committed.seq
}

/// A detach reports the `next_owed` of the position it removed, and nothing for
/// a subscriber holding none — whether it detached already or never attached.
#[tokio::test]
async fn detach_reports_the_position_it_dropped() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        for body in ["a", "b", "c"] {
            append_seq(store.as_ref(), body).await;
        }
        serve(store.as_ref(), &sub, DEPTH, 0).await;
        let d = append_seq(store.as_ref(), "d").await;

        assert_eq!(store.detach(&sub).await, Some(d), "{}", store.address());
        assert_eq!(store.detach(&sub).await, None, "{}", store.address());
        assert_eq!(
            store.detach(&wasm_sub("ghost")).await,
            None,
            "{}",
            store.address()
        );
    }
}

/// A floor below where priming would start cannot owe more than the push depth
/// hands over, so the queue starts at the primed tail.
#[tokio::test]
async fn attach_from_below_the_tail_floor_primes_at_the_tail() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        let mut seqs = Vec::new();
        for body in ["a", "b", "c", "d", "e"] {
            seqs.push(append_seq(store.as_ref(), body).await);
        }
        assert_eq!(
            store
                .attach_from(&sub, "proc", Depth::Bounded(2), seqs[0])
                .await,
            Attached::Created,
            "{}",
            store.address()
        );
        let (new, _) = serve(store.as_ref(), &sub, 8, 0).await;
        assert_eq!(new, vec!["d", "e"], "{}", store.address());
    }
}

/// A floor above where priming would start wins: what lies below it stays seen.
#[tokio::test]
async fn attach_from_above_the_tail_floor_starts_at_the_floor() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        let mut seqs = Vec::new();
        for body in ["a", "b", "c", "d", "e"] {
            seqs.push(append_seq(store.as_ref(), body).await);
        }
        assert_eq!(
            store.attach_from(&sub, "proc", ATTACH_DEPTH, seqs[3]).await,
            Attached::Created,
            "{}",
            store.address()
        );
        let (new, _) = serve(store.as_ref(), &sub, DEPTH, 0).await;
        assert_eq!(new, vec!["d", "e"], "{}", store.address());
    }
}

/// An inherited floor never moves a position that already exists.
#[tokio::test]
async fn attach_from_on_an_existing_position_moves_nothing() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        let mut seqs = Vec::new();
        for body in ["a", "b", "c", "d", "e"] {
            seqs.push(append_seq(store.as_ref(), body).await);
        }
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        assert_eq!(
            store.attach_from(&sub, "proc", ATTACH_DEPTH, seqs[4]).await,
            Attached::Existing,
            "{}",
            store.address()
        );
        let (new, _) = serve(store.as_ref(), &sub, DEPTH, 0).await;
        assert_eq!(new, vec!["a", "b", "c", "d", "e"], "{}", store.address());
    }
}

/// A message landing between the detach and the attach it hands its position
/// to is at or above the floor, so the inheriting queue is owed it.
#[tokio::test]
async fn a_message_appended_between_detach_and_attach_from_is_owed() {
    for store in stores(DEPTH).await {
        let old = wasm_sub("old");
        let new = wasm_sub("new");
        store.attach(&old, "proc", ATTACH_DEPTH).await;
        for body in ["a", "b"] {
            append_seq(store.as_ref(), body).await;
        }
        serve(store.as_ref(), &old, DEPTH, 0).await;
        let floor = store
            .detach(&old)
            .await
            .expect("the old subscriber held a position");
        append_seq(store.as_ref(), "c").await;
        store.attach_from(&new, "proc", ATTACH_DEPTH, floor).await;

        let (served, _) = serve(store.as_ref(), &new, DEPTH, 0).await;
        assert_eq!(served, vec!["c"], "{}", store.address());
        assert!(!store.has_deliverable(&new).await, "{}", store.address());
    }
}

// ── Appending while attached, detaching with the unseen ────────────────────

/// While the subscriber holds a position, the guarded append commits exactly as
/// a plain one does: the next seq, retained, and new to the subscriber.
#[tokio::test]
async fn append_while_attached_appends_while_the_position_is_held() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        let a = append_seq(store.as_ref(), "a").await;
        let msg = message_for(store.as_ref(), "alice", "b");
        let outcome = store
            .append_while_attached(msg, &sub)
            .await
            .expect("the subscriber holds a position");
        assert_eq!(
            outcome.committed.seq,
            MessageSeq(a.0 + 1),
            "{}",
            store.address()
        );
        assert_eq!(
            retained_bodies(store.as_ref()).await,
            vec!["a", "b"],
            "{}",
            store.address()
        );
        let (new, _) = serve(store.as_ref(), &sub, DEPTH, 0).await;
        assert_eq!(new, vec!["a", "b"], "{}", store.address());
    }
}

/// With no position — never attached, or detached — the guarded append writes
/// nothing, and retention and the seq counter are as they were.
#[tokio::test]
async fn append_while_attached_writes_nothing_without_a_position() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        append_seq(store.as_ref(), "a").await;
        let msg = message_for(store.as_ref(), "alice", "never");
        assert!(
            store.append_while_attached(msg, &sub).await.is_none(),
            "never attached: {}",
            store.address()
        );

        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        store.detach(&sub).await;
        let msg = message_for(store.as_ref(), "alice", "detached");
        assert!(
            store.append_while_attached(msg, &sub).await.is_none(),
            "detached: {}",
            store.address()
        );

        assert_eq!(
            retained_bodies(store.as_ref()).await,
            vec!["a"],
            "{}",
            store.address()
        );
        let b = append_seq(store.as_ref(), "b").await;
        assert_eq!(b, MessageSeq(2), "no seq was spent: {}", store.address());
    }
}

/// The take returns exactly what the window at the push limit served as new the
/// moment before, reports the outrun an advance over it would have, and leaves
/// no position behind.
#[tokio::test]
async fn detach_taking_all_takes_the_windows_new_entries_and_the_position() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        for body in ["a", "b"] {
            append_seq(store.as_ref(), body).await;
        }
        serve(store.as_ref(), &sub, DEPTH, 0).await;
        for body in ["c", "d", "e"] {
            append_seq(store.as_ref(), body).await;
        }
        let push = Depth::Bounded(2);
        let before = store
            .window(&sub, push, Depth::Bounded(0))
            .await
            .expect("attached");
        let expected = head_entries(before.new_entries());
        assert_eq!(
            expected.iter().map(|(_, b)| b.as_str()).collect::<Vec<_>>(),
            vec!["d", "e"],
            "{}",
            store.address()
        );

        let taken = store
            .detach_taking_all(&sub, push)
            .await
            .expect("the subscriber held a position");
        assert_eq!(head_entries(&taken.unseen), expected, "{}", store.address());
        assert!(taken.parked.is_empty(), "{}", store.address());
        assert_eq!(
            taken.outrun,
            AdvanceOutcome {
                dropped: 1,
                noise_charge: 1,
            },
            "c was unseen, retained, and below the window: {}",
            store.address()
        );

        assert!(
            store.window(&sub, push, Depth::Bounded(0)).await.is_none(),
            "{}",
            store.address()
        );
        assert_eq!(store.detach(&sub).await, None, "{}", store.address());
        assert!(
            store.detach_taking_all(&sub, push).await.is_none(),
            "{}",
            store.address()
        );
        assert_eq!(
            retained_bodies(store.as_ref()).await,
            vec!["a", "b", "c", "d", "e"],
            "the messages stay: {}",
            store.address()
        );
    }
}

/// A position with nothing unseen gives up an empty set and a zero outrun; a
/// subscriber never attached gives up nothing at all.
#[tokio::test]
async fn detach_taking_all_with_nothing_unseen_or_no_position() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        for body in ["a", "b"] {
            append_seq(store.as_ref(), body).await;
        }
        serve(store.as_ref(), &sub, DEPTH, 0).await;
        let taken = store
            .detach_taking_all(&sub, ATTACH_DEPTH)
            .await
            .expect("the subscriber held a position");
        assert!(taken.unseen.is_empty(), "{}", store.address());
        assert_eq!(
            taken.outrun,
            AdvanceOutcome::default(),
            "{}",
            store.address()
        );
        assert!(
            store
                .detach_taking_all(&wasm_sub("ghost"), ATTACH_DEPTH)
                .await
                .is_none(),
            "{}",
            store.address()
        );
    }
}

/// Once the position is taken, the guarded append for that subscriber is
/// refused, and the plain append still commits for everyone else.
#[tokio::test]
async fn append_while_attached_is_refused_after_the_take() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        append_seq(store.as_ref(), "a").await;
        let taken = store
            .detach_taking_all(&sub, ATTACH_DEPTH)
            .await
            .expect("the subscriber held a position");
        assert_eq!(
            head_entries(&taken.unseen)
                .into_iter()
                .map(|(_, b)| b)
                .collect::<Vec<_>>(),
            vec!["a"],
            "{}",
            store.address()
        );
        let msg = message_for(store.as_ref(), "alice", "late");
        assert!(
            store.append_while_attached(msg, &sub).await.is_none(),
            "{}",
            store.address()
        );
        append_seq(store.as_ref(), "b").await;
        assert_eq!(
            retained_bodies(store.as_ref()).await,
            vec!["a", "b"],
            "{}",
            store.address()
        );
    }
}

/// The detach also removes every parked message, whoever sent it and whether
/// or not it is due, soonest release first; the unseen it returns beside them
/// is unchanged by their presence.
#[tokio::test]
async fn detach_taking_all_removes_every_senders_parked_messages_in_release_order() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        append_seq(store.as_ref(), "a").await;
        for (sender, body, offset) in [
            ("alice", "late", 300),
            ("bob", "due", -10),
            ("alice", "mid", 120),
        ] {
            store
                .park(
                    message_for(store.as_ref(), sender, body),
                    now() + Duration::seconds(offset),
                )
                .await
                .expect("within cap");
        }

        let taken = store
            .detach_taking_all(&sub, ATTACH_DEPTH)
            .await
            .expect("the subscriber held a position");
        assert_eq!(
            head_entries(&taken.unseen)
                .into_iter()
                .map(|(_, b)| b)
                .collect::<Vec<_>>(),
            vec!["a"],
            "{}",
            store.address()
        );
        assert_eq!(
            taken
                .parked
                .iter()
                .map(|d| (
                    d.envelope.sender.as_str(),
                    d.envelope.body.as_text().unwrap(),
                    d.release_at
                ))
                .collect::<Vec<_>>(),
            vec![
                ("bob", "due", now() - Duration::seconds(10)),
                ("alice", "mid", now() + Duration::seconds(120)),
                ("alice", "late", now() + Duration::seconds(300)),
            ],
            "{}",
            store.address()
        );
        assert_eq!(store.deferred_len().await, 0, "{}", store.address());
        assert_eq!(store.next_release().await, None, "{}", store.address());
        assert!(
            store
                .release_due(now() + Duration::days(1))
                .await
                .released
                .is_empty(),
            "nothing is left to release: {}",
            store.address()
        );
        assert_eq!(
            retained_bodies(store.as_ref()).await,
            vec!["a"],
            "{}",
            store.address()
        );
    }
}

/// A subscriber holding no position takes nothing: the parked messages stay.
#[tokio::test]
async fn detach_taking_all_without_a_position_leaves_the_parked_messages() {
    for store in stores(DEPTH).await {
        store
            .park(message_for(store.as_ref(), "alice", "kept"), soon())
            .await
            .expect("within cap");
        assert!(
            store
                .detach_taking_all(&wasm_sub("ghost"), ATTACH_DEPTH)
                .await
                .is_none(),
            "{}",
            store.address()
        );
        assert_eq!(
            deferred_bodies(store.as_ref(), "alice").await,
            vec!["kept"],
            "{}",
            store.address()
        );
    }
}

/// `take_deferred` removes every parked message, every sender, due or not,
/// soonest release first, and touches neither retention nor any position.
#[tokio::test]
async fn take_deferred_removes_every_parked_message_and_nothing_else() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        append_seq(store.as_ref(), "a").await;
        for (sender, body, offset) in [("alice", "second", 60), ("bob", "first", -5)] {
            store
                .park(
                    message_for(store.as_ref(), sender, body),
                    now() + Duration::seconds(offset),
                )
                .await
                .expect("within cap");
        }

        let taken = store.take_deferred().await;
        assert_eq!(
            taken
                .iter()
                .map(|d| d.envelope.body.as_text().unwrap())
                .collect::<Vec<_>>(),
            vec!["first", "second"],
            "{}",
            store.address()
        );
        assert_eq!(store.deferred_len().await, 0, "{}", store.address());
        assert!(
            store.take_deferred().await.is_empty(),
            "{}",
            store.address()
        );
        assert_eq!(
            retained_bodies(store.as_ref()).await,
            vec!["a"],
            "{}",
            store.address()
        );
        assert!(
            store
                .window(&sub, ATTACH_DEPTH, Depth::Bounded(0))
                .await
                .is_some(),
            "the position stays: {}",
            store.address()
        );
        // The cap slots are free again.
        for i in 0..DEPTH {
            store
                .park(
                    message_for(store.as_ref(), "alice", &format!("p{i}")),
                    soon(),
                )
                .await
                .expect("the take freed every slot");
        }
    }
}

/// The guarded park parks while the subscriber holds a position, answers the
/// cap like `park`, and refuses with nothing written when it holds none — the
/// position judged before the cap.
#[tokio::test]
async fn park_while_attached_parks_only_under_a_position() {
    for store in stores(2).await {
        let sub = wasm_sub("proc");
        let ghost = wasm_sub("ghost");

        assert!(
            store
                .park_while_attached(message_for(store.as_ref(), "alice", "early"), soon(), &sub)
                .await
                .is_none(),
            "not attached yet: {}",
            store.address()
        );
        assert_eq!(store.deferred_len().await, 0, "{}", store.address());

        store.attach(&sub, "proc", Depth::Bounded(2)).await;
        let parked = store
            .park_while_attached(message_for(store.as_ref(), "alice", "one"), soon(), &sub)
            .await
            .expect("attached")
            .expect("within cap");
        store
            .park_while_attached(message_for(store.as_ref(), "bob", "two"), soon(), &sub)
            .await
            .expect("attached")
            .expect("within cap");
        let refused = store
            .park_while_attached(message_for(store.as_ref(), "alice", "three"), soon(), &sub)
            .await
            .expect("attached")
            .expect_err("at the cap");
        assert_eq!(refused.cap, 2, "{}", store.address());
        assert!(
            store
                .park_while_attached(message_for(store.as_ref(), "alice", "x"), soon(), &ghost)
                .await
                .is_none(),
            "no position answers before the cap: {}",
            store.address()
        );
        assert_eq!(
            store
                .deferred_for_sender("alice")
                .await
                .iter()
                .map(|d| d.message_uuid())
                .collect::<Vec<_>>(),
            vec![parked.message_uuid],
            "{}",
            store.address()
        );
        assert!(
            retained_bodies(store.as_ref()).await.is_empty(),
            "a park is not retained: {}",
            store.address()
        );
    }
}

/// Once the take has run, the guarded park for that subscriber is refused
/// and nothing is parked.
#[tokio::test]
async fn park_while_attached_is_refused_after_the_take() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        store
            .detach_taking_all(&sub, ATTACH_DEPTH)
            .await
            .expect("the subscriber held a position");
        assert!(
            store
                .park_while_attached(message_for(store.as_ref(), "alice", "late"), soon(), &sub)
                .await
                .is_none(),
            "{}",
            store.address()
        );
        assert_eq!(store.deferred_len().await, 0, "{}", store.address());
    }
}

#[tokio::test]
#[should_panic(expected = "a detach taking the unseen of a sampled subscriber")]
async fn durable_detach_taking_all_at_a_sampled_depth_panics() {
    let (store, _db) = durable_store(DEPTH).await;
    store
        .detach_taking_all(&wasm_sub("proc"), Depth::Bounded(0))
        .await;
}

#[tokio::test]
#[should_panic(expected = "a detach taking the unseen of a sampled subscriber")]
async fn ring_detach_taking_all_at_a_sampled_depth_panics() {
    let store = parity_ring();
    RetentionStore::detach_taking_all(&store, &wasm_sub("proc"), Depth::Bounded(0)).await;
}

fn parity_ring() -> RingStore {
    RingStore::new(Uuid::new_v4(), "ephemeral:parity", Depth::Bounded(DEPTH))
}

#[tokio::test]
#[should_panic(expected = "sampled push depth")]
async fn durable_attach_from_at_a_sampled_depth_panics() {
    let (store, _db) = durable_store(DEPTH).await;
    let floor = append_seq(&store, "a").await;
    store
        .attach_from(&wasm_sub("proc"), "proc", Depth::Bounded(0), floor)
        .await;
}

#[tokio::test]
#[should_panic(expected = "sampled push depth")]
async fn ring_attach_from_at_a_sampled_depth_panics() {
    let store = parity_ring();
    let floor = append_seq(&store, "a").await;
    RetentionStore::attach_from(&store, &wasm_sub("proc"), "proc", Depth::Bounded(0), floor).await;
}

#[tokio::test]
#[should_panic(expected = "above the next seq")]
async fn durable_attach_from_above_the_head_panics() {
    let (store, _db) = durable_store(DEPTH).await;
    let head = append_seq(&store, "a").await;
    store
        .attach_from(
            &wasm_sub("proc"),
            "proc",
            ATTACH_DEPTH,
            MessageSeq(head.0 + 2),
        )
        .await;
}

#[tokio::test]
#[should_panic(expected = "above the next seq")]
async fn ring_attach_from_above_the_head_panics() {
    let store = parity_ring();
    let head = append_seq(&store, "a").await;
    RetentionStore::attach_from(
        &store,
        &wasm_sub("proc"),
        "proc",
        ATTACH_DEPTH,
        MessageSeq(head.0 + 2),
    )
    .await;
}

// ── The window and the advance ──────────────────────────────────────────────

/// Bodies of a window's new portion, oldest first.
fn new_bodies(window: &SubscriberWindow) -> Vec<String> {
    window
        .new_entries()
        .iter()
        .map(|(_, envelope)| envelope.body.as_text().unwrap().to_owned())
        .collect()
}

/// Bodies of the whole window — context then new — oldest first.
fn window_bodies(window: &SubscriberWindow) -> Vec<String> {
    window
        .entries
        .iter()
        .map(|(_, envelope)| envelope.body.as_text().unwrap().to_owned())
        .collect()
}

/// Read the window and advance over it, as a push consumer does: what it was
/// handed, and what the advance found it had never been handed.
async fn serve(
    store: &dyn RetentionStore,
    sub: &ParticipantId,
    push_limit: u64,
    retain_limit: u64,
) -> (Vec<String>, AdvanceOutcome) {
    let window = store
        .window(
            sub,
            Depth::Bounded(push_limit),
            Depth::Bounded(retain_limit),
        )
        .await
        .expect("the case attached this subscriber");
    let new = new_bodies(&window);
    let advance = match window.advance_span() {
        Some((through, seen_floor)) => store
            .advance(sub, through, seen_floor)
            .await
            .expect("the case attached this subscriber"),
        None => AdvanceOutcome::default(),
    };
    (new, advance)
}

/// Seqs and bodies of a head read, oldest first.
fn head_entries(head: &[(MessageSeq, Arc<brenn_envelope::MessageEnvelope>)]) -> Vec<(u64, String)> {
    head.iter()
        .map(|(seq, envelope)| (seq.0, envelope.body.as_text().unwrap().to_owned()))
        .collect()
}

/// The head read serves exactly the first `limit` of what the window calls new,
/// whatever the position, the push limit and the cap: nothing unseen, fewer
/// unseen than the cap, more than the cap, and more unseen than the push limit.
#[tokio::test]
async fn the_head_read_is_the_oldest_of_the_windows_new_entries() {
    // (messages before the read, already advanced over, push limit, cap)
    let cases: [(usize, usize, u64, usize); 6] = [
        (3, 3, 4, 2),
        (3, 1, 4, 5),
        (6, 1, 8, 2),
        (6, 0, 3, 2),
        (6, 0, 3, 5),
        (0, 0, 4, 2),
    ];
    for (published, seen, push_limit, cap) in cases {
        for store in stores(DEPTH).await {
            let sub = wasm_sub("proc");
            store.attach(&sub, "proc", ATTACH_DEPTH).await;
            for i in 0..published {
                let msg = message_for(store.as_ref(), "alice", &format!("m{i}"));
                store.append(msg).await;
            }
            if seen > 0 {
                let window = store
                    .window(&sub, ATTACH_DEPTH, Depth::Bounded(0))
                    .await
                    .expect("attached");
                let (through, _) = window.new_entries()[seen - 1];
                let floor = window.new_entries()[0].0;
                store.advance(&sub, through, floor).await.expect("attached");
            }

            let push = Depth::Bounded(push_limit);
            let head = store
                .unseen_head(&sub, push, cap)
                .await
                .expect("the case attached this subscriber");
            let window = store.window(&sub, push, push).await.expect("attached");
            let expected: Vec<(u64, String)> = window
                .new_entries()
                .iter()
                .take(cap)
                .map(|(seq, envelope)| (seq.0, envelope.body.as_text().unwrap().to_owned()))
                .collect();
            let case = format!(
                "{}: published {published}, seen {seen}, push {push_limit}, cap {cap}",
                store.address()
            );
            assert_eq!(head_entries(&head), expected, "{case}");
            assert_eq!(
                head.len(),
                published
                    .saturating_sub(seen)
                    .min(push_limit as usize)
                    .min(cap),
                "{case}"
            );
        }
    }
}

/// The head read moves nothing: read twice, it answers the same, and an advance
/// over its first entry reports the gap the push limit cut, as an advance over
/// the window does.
#[tokio::test]
async fn the_head_read_is_pure_and_its_advance_reports_the_cut() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        for body in ["a", "b", "c", "d", "e"] {
            let msg = message_for(store.as_ref(), "alice", body);
            store.append(msg).await;
        }
        let push = Depth::Bounded(2);
        let first = store.unseen_head(&sub, push, 1).await.expect("attached");
        let again = store.unseen_head(&sub, push, 1).await.expect("attached");
        assert_eq!(
            head_entries(&first),
            head_entries(&again),
            "{}",
            store.address()
        );
        assert_eq!(
            head_entries(&first)[0].1,
            "d",
            "the oldest of the newest two: {}",
            store.address()
        );

        let (seq, _) = first[0];
        let advance = store.advance(&sub, seq, seq).await.expect("attached");
        assert_eq!(advance.dropped, 3, "a, b and c: {}", store.address());
        let next = store.unseen_head(&sub, push, 5).await.expect("attached");
        assert_eq!(
            head_entries(&next)
                .into_iter()
                .map(|(_, b)| b)
                .collect::<Vec<_>>(),
            vec!["e"],
            "{}",
            store.address()
        );
    }
}

/// A subscriber the store holds no position for gets `None`.
#[tokio::test]
async fn the_head_read_of_an_unattached_subscriber_is_none() {
    for store in stores(DEPTH).await {
        let msg = message_for(store.as_ref(), "alice", "a");
        store.append(msg).await;
        assert!(
            store
                .unseen_head(&wasm_sub("ghost"), ATTACH_DEPTH, 4)
                .await
                .is_none(),
            "{}",
            store.address()
        );
    }
}

/// A retained-primed queue is owed the tail, and the window hands it over oldest
/// first with nothing reported.
#[tokio::test]
async fn a_window_serves_the_owed_tail_oldest_first() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        for body in ["a", "b", "c"] {
            let msg = message_for(store.as_ref(), "alice", body);
            store.append(msg).await;
        }
        store.attach(&sub, "proc", ATTACH_DEPTH).await;

        let (new, advance) = serve(store.as_ref(), &sub, DEPTH, 0).await;
        assert_eq!(new, vec!["a", "b", "c"], "{}", store.address());
        assert_eq!(advance.dropped, 0, "{}", store.address());
        assert_eq!(advance.noise_charge, 0, "{}", store.address());
    }
}

/// The push limit is a drop-oldest cut on both classes: the window serves the
/// newest, and the advance over it reports what it skipped. Nothing is held back
/// for a next read.
#[tokio::test]
async fn the_push_limit_serves_the_newest_and_reports_the_rest() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        for body in ["a", "b", "c", "d"] {
            let msg = message_for(store.as_ref(), "alice", body);
            store.append(msg).await;
        }
        store.attach(&sub, "proc", ATTACH_DEPTH).await;

        let (new, advance) = serve(store.as_ref(), &sub, 2, 0).await;
        assert_eq!(
            new,
            vec!["c", "d"],
            "newest window wins: {}",
            store.address()
        );
        assert_eq!(
            advance.dropped,
            2,
            "the two the cut skipped: {}",
            store.address()
        );

        let (again, _) = serve(store.as_ref(), &sub, 2, 0).await;
        assert!(
            again.is_empty(),
            "nothing was held back for the next read: {}",
            store.address()
        );
    }
}

/// `retain_limit` above `push_limit` widens the window without widening what is
/// new. The extra unseen entries are served as context — delivered, so the
/// advance charges nothing for them.
#[tokio::test]
async fn unseen_context_inside_the_window_is_not_a_drop() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        for body in ["a", "b", "c", "d"] {
            let msg = message_for(store.as_ref(), "alice", body);
            store.append(msg).await;
        }
        store.attach(&sub, "proc", ATTACH_DEPTH).await;

        let window = store
            .window(&sub, Depth::Bounded(1), Depth::Bounded(4))
            .await
            .expect("the case attached this subscriber");
        assert_eq!(
            window_bodies(&window),
            vec!["a", "b", "c", "d"],
            "{}",
            store.address()
        );
        assert_eq!(new_bodies(&window), vec!["d"], "{}", store.address());

        let (through, seen_floor) = window.advance_span().expect("the window served entries");
        let advance = store
            .advance(&sub, through, seen_floor)
            .await
            .expect("the case attached this subscriber");
        assert_eq!(
            advance.dropped,
            0,
            "every unseen entry was served: {}",
            store.address()
        );
    }
}

/// A sampled subscriber (`push_limit = 0`) is never delivered to: its window is
/// all context, whatever the channel holds.
#[tokio::test]
async fn a_sampled_window_is_all_context() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        for body in ["a", "b"] {
            let msg = message_for(store.as_ref(), "alice", body);
            store.append(msg).await;
        }
        store.attach(&sub, "proc", ATTACH_DEPTH).await;

        let window = store
            .window(&sub, Depth::Bounded(0), Depth::Bounded(4))
            .await
            .expect("a sampled window needs no position");
        assert_eq!(
            window_bodies(&window),
            vec!["a", "b"],
            "{}",
            store.address()
        );
        assert!(window.new_entries().is_empty(), "{}", store.address());
        assert_eq!(window.new_from, 2, "{}", store.address());
    }
}

/// The window is one span of `max(push_limit, retain_limit)`, not a context read
/// glued to a delivery read: a `P = 2`, `R = 4` port over a longer retained
/// history gets four entries, of which two are new — never `R + P` of them.
#[tokio::test]
async fn the_window_is_capped_by_the_larger_limit_not_their_sum() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        for body in ["a", "b", "c", "d", "e", "f", "g", "h"] {
            let msg = message_for(store.as_ref(), "alice", body);
            store.append(msg).await;
        }
        store.attach(&sub, "proc", ATTACH_DEPTH).await;

        let window = store
            .window(&sub, Depth::Bounded(2), Depth::Bounded(4))
            .await
            .expect("the case attached this subscriber");
        assert_eq!(
            window_bodies(&window),
            vec!["e", "f", "g", "h"],
            "the newest max(2, 4): {}",
            store.address()
        );
        assert_eq!(new_bodies(&window), vec!["g", "h"], "{}", store.address());
    }
}

/// An unbounded push limit — the system-subscriber shape — makes every unseen
/// retained message new, and the advance over that window reports nothing: an
/// unbounded window clamps nothing away.
#[tokio::test]
async fn an_unbounded_push_limit_serves_every_unseen_entry() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        for body in ["a", "b", "c", "d", "e"] {
            let msg = message_for(store.as_ref(), "alice", body);
            store.append(msg).await;
        }
        store.attach(&sub, "proc", ATTACH_DEPTH).await;

        let window = store
            .window(&sub, Depth::Unbounded, Depth::Bounded(0))
            .await
            .expect("the case attached this subscriber");
        assert_eq!(
            new_bodies(&window),
            vec!["a", "b", "c", "d", "e"],
            "{}",
            store.address()
        );

        let (through, seen_floor) = window.advance_span().expect("the window served entries");
        let advance = store
            .advance(&sub, through, seen_floor)
            .await
            .expect("the case attached this subscriber");
        assert_eq!(advance.dropped, 0, "{}", store.address());
        assert_eq!(advance.noise_charge, 0, "{}", store.address());
    }
}

/// An unbounded retain limit widens the window to the whole retained set without
/// widening what is new: the push limit alone decides the boundary.
#[tokio::test]
async fn an_unbounded_retain_limit_widens_the_window_not_the_new_set() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        for body in ["a", "b", "c", "d", "e"] {
            let msg = message_for(store.as_ref(), "alice", body);
            store.append(msg).await;
        }
        store.attach(&sub, "proc", ATTACH_DEPTH).await;

        let window = store
            .window(&sub, Depth::Bounded(1), Depth::Unbounded)
            .await
            .expect("the case attached this subscriber");
        assert_eq!(
            window_bodies(&window),
            vec!["a", "b", "c", "d", "e"],
            "{}",
            store.address()
        );
        assert_eq!(new_bodies(&window), vec!["e"], "{}", store.address());

        let (through, seen_floor) = window.advance_span().expect("the window served entries");
        let advance = store
            .advance(&sub, through, seen_floor)
            .await
            .expect("the case attached this subscriber");
        assert_eq!(
            advance.dropped,
            0,
            "every unseen entry was served, as context or as new: {}",
            store.address()
        );
    }
}

/// A sampled subscriber holds no position, so its window offers nothing to
/// advance over: the generic window→advance pattern cannot move or charge one.
#[tokio::test]
async fn a_sampled_window_offers_no_advance() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        for body in ["a", "b"] {
            let msg = message_for(store.as_ref(), "alice", body);
            store.append(msg).await;
        }
        store.attach(&sub, "proc", ATTACH_DEPTH).await;

        let window = store
            .window(&sub, Depth::Bounded(0), Depth::Bounded(4))
            .await
            .expect("a sampled window needs no position");
        assert!(!window.entries.is_empty(), "{}", store.address());
        assert!(
            window.advance_span().is_none(),
            "a sampled window advances nothing: {}",
            store.address()
        );

        let (_, advance) = serve(store.as_ref(), &sub, 0, 4).await;
        assert_eq!(advance, AdvanceOutcome::default(), "{}", store.address());
    }
}

/// A sampled attach leaves no position on either class, so advancing one anyway
/// finds nothing to move: the store reports the absence and mutates nothing,
/// leaving the caller to decide whether absence is legal on its path.
#[tokio::test]
async fn advancing_a_sampled_ring_subscriber_reports_no_position() {
    let ring = RingStore::new(Uuid::new_v4(), "ephemeral:parity", Depth::Bounded(DEPTH));
    let sub = wasm_sub("sampled");
    RetentionStore::attach(&ring, &sub, "sampled", Depth::Bounded(0)).await;
    RetentionStore::append(&ring, message_for(&ring, "alice", "a")).await;
    assert!(
        RetentionStore::advance(&ring, &sub, MessageSeq(1), MessageSeq(1))
            .await
            .is_none()
    );
    // The refused advance moved nothing: the sampled read still sees the whole
    // ambience as context.
    let after = RetentionStore::window(&ring, &sub, Depth::Bounded(0), Depth::Bounded(DEPTH))
        .await
        .expect("a sampled window needs no position");
    assert_eq!(window_bodies(&after), vec!["a"]);
    assert!(after.new_entries().is_empty());
}

#[tokio::test]
async fn advancing_a_sampled_durable_subscriber_reports_no_position() {
    let (store, _db) = durable_store(DEPTH).await;
    let sub = wasm_sub("sampled");
    RetentionStore::attach(&store, &sub, "sampled", Depth::Bounded(0)).await;
    store.append(message("alice", "a")).await;
    assert!(
        RetentionStore::advance(&store, &sub, MessageSeq(1), MessageSeq(1))
            .await
            .is_none()
    );
    let after = RetentionStore::window(&store, &sub, Depth::Bounded(0), Depth::Bounded(DEPTH))
        .await
        .expect("a sampled window needs no position");
    assert_eq!(window_bodies(&after), vec!["a"]);
    assert!(after.new_entries().is_empty());
}

/// The same contract for a subscriber that never attached at all: no position,
/// so nothing to move and nothing to report. The store cannot tell a stranger
/// from a departure, which is why it reports rather than judges.
#[tokio::test]
async fn advancing_an_unattached_durable_subscriber_reports_no_position() {
    let (store, _db) = durable_store(DEPTH).await;
    store.append(message("alice", "a")).await;
    let sub = wasm_sub("stranger");
    assert!(
        RetentionStore::advance(&store, &sub, MessageSeq(1), MessageSeq(1))
            .await
            .is_none()
    );
    let after = RetentionStore::window(&store, &sub, Depth::Bounded(0), Depth::Bounded(DEPTH))
        .await
        .expect("a sampled window needs no position");
    assert_eq!(window_bodies(&after), vec!["a"]);
}

/// Reading a window owed nothing is empty, not an error, and there is nothing to
/// advance over.
#[tokio::test]
async fn an_idle_queue_serves_an_empty_window() {
    for store in stores(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;

        let window = store
            .window(&sub, Depth::Bounded(DEPTH), Depth::Bounded(0))
            .await
            .expect("the case attached this subscriber");
        assert!(window.entries.is_empty(), "{}", store.address());
        assert!(window.advance_span().is_none(), "{}", store.address());
    }
}

/// The read moves nothing: two windows in a row are the same window, and the
/// subscriber is still owed what it has not advanced over.
#[tokio::test]
async fn a_window_read_moves_nothing() {
    for store in stores_for_proc(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        for body in ["a", "b", "c"] {
            let msg = message_for(store.as_ref(), "alice", body);
            store.append(msg).await;
        }

        let first = store
            .window(&sub, Depth::Bounded(DEPTH), Depth::Bounded(0))
            .await
            .expect("the case attached this subscriber");
        assert_eq!(
            new_bodies(&first),
            vec!["a", "b", "c"],
            "{}",
            store.address()
        );
        let second = store
            .window(&sub, Depth::Bounded(DEPTH), Depth::Bounded(0))
            .await
            .expect("the case attached this subscriber");
        assert_eq!(
            new_bodies(&second),
            new_bodies(&first),
            "{}",
            store.address()
        );
        assert!(store.has_deliverable(&sub).await, "{}", store.address());
    }
}

/// The activation trigger gate is sound on both classes: whenever a store says
/// a subscriber is owed nothing, the window it would serve carries nothing new.
/// A `false` hiding new messages would silently prevent an activation.
#[tokio::test]
async fn nothing_deliverable_means_nothing_new_in_the_window() {
    for store in stores_for_proc(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;

        // Idle: attached, nothing published.
        assert!(!store.has_deliverable(&sub).await, "{}", store.address());
        let window = store
            .window(&sub, Depth::Bounded(DEPTH), Depth::Bounded(DEPTH))
            .await
            .expect("the case attached this subscriber");
        assert!(window.new_entries().is_empty(), "{}", store.address());

        // Owed.
        for body in ["a", "b"] {
            let msg = message_for(store.as_ref(), "alice", body);
            store.append(msg).await;
        }
        assert!(store.has_deliverable(&sub).await, "{}", store.address());

        // Caught up: advanced over everything the window served.
        let window = store
            .window(&sub, Depth::Bounded(DEPTH), Depth::Bounded(DEPTH))
            .await
            .expect("the case attached this subscriber");
        let (through, seen_floor) = window.advance_span().expect("the window served entries");
        store
            .advance(&sub, through, seen_floor)
            .await
            .expect("the case attached this subscriber");
        assert!(!store.has_deliverable(&sub).await, "{}", store.address());
        let window = store
            .window(&sub, Depth::Bounded(DEPTH), Depth::Bounded(DEPTH))
            .await
            .expect("the case attached this subscriber");
        assert!(
            window.new_entries().is_empty(),
            "caught up but the window still holds new entries: {}",
            store.address()
        );
        assert_eq!(
            window_bodies(&window),
            vec!["a", "b"],
            "the context is still served: {}",
            store.address()
        );
    }
}

/// A delivery that got partway through advances only over what the far end took,
/// and the remainder is served again — the property that lets a store serve a
/// consumer whose delivery can fail halfway.
#[tokio::test]
async fn advancing_over_a_prefix_leaves_the_remainder_owed() {
    for store in stores_for_proc(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        for body in ["a", "b", "c"] {
            let msg = message_for(store.as_ref(), "alice", body);
            store.append(msg).await;
        }

        let window = store
            .window(&sub, Depth::Bounded(DEPTH), Depth::Bounded(0))
            .await
            .expect("the case attached this subscriber");
        let accepted = &window.new_entries()[..2];
        let advance = store
            .advance(&sub, accepted[1].0, accepted[0].0)
            .await
            .expect("the case attached this subscriber");
        assert_eq!(advance.dropped, 0, "{}", store.address());

        let (new, _) = serve(store.as_ref(), &sub, DEPTH, 0).await;
        assert_eq!(
            new,
            vec!["c"],
            "only the unaccepted remainder is still owed: {}",
            store.address()
        );
    }
}

/// A delivery that failed outright advances nothing and keeps every obligation.
#[tokio::test]
async fn advancing_nothing_keeps_every_obligation() {
    for store in stores_for_proc(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        store
            .append(message_for(store.as_ref(), "alice", "a"))
            .await;

        let window = store
            .window(&sub, Depth::Bounded(DEPTH), Depth::Bounded(0))
            .await
            .expect("the case attached this subscriber");
        let floor = window.entries[0].0;
        // Advancing to just below the floor is the "accepted nothing" advance.
        let advance = store
            .advance(&sub, MessageSeq(floor.0 - 1), floor)
            .await
            .expect("the case attached this subscriber");
        assert_eq!(advance.dropped, 0, "{}", store.address());

        let (new, _) = serve(store.as_ref(), &sub, DEPTH, 0).await;
        assert_eq!(new, vec!["a"], "{}", store.address());
    }
}

/// Re-advancing over a window already passed reports nothing a second time: the
/// figure is a subtraction against a position that has already moved.
#[tokio::test]
async fn advance_is_idempotent() {
    for store in stores_for_proc(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        for body in ["a", "b"] {
            let msg = message_for(store.as_ref(), "alice", body);
            store.append(msg).await;
        }

        let window = store
            .window(&sub, Depth::Bounded(DEPTH), Depth::Bounded(0))
            .await
            .expect("the case attached this subscriber");
        let (through, seen_floor) = window.advance_span().expect("entries were served");
        store
            .advance(&sub, through, seen_floor)
            .await
            .expect("the case attached this subscriber");
        let again = store
            .advance(&sub, through, seen_floor)
            .await
            .expect("the case attached this subscriber");
        assert_eq!(again.dropped, 0, "{}", store.address());
        assert_eq!(again.noise_charge, 0, "{}", store.address());
    }
}

/// A sampled subscriber holds no position on either class, so its window is a
/// pure channel read: the ambience, none of it new, whether or not the store
/// ever heard of it.
#[tokio::test]
async fn a_durable_sampled_window_is_all_context() {
    let (store, _db) = durable_store_for("proc", DEPTH).await;
    store.append(message("alice", "a")).await;
    let window = store
        .window(&wasm_sub("ghost"), Depth::Bounded(0), Depth::Bounded(DEPTH))
        .await
        .expect("a sampled window needs no position");
    assert!(window.new_entries().is_empty());
    assert_eq!(window_bodies(&window), vec!["a"], "the ambience is served");
    assert_eq!(window.new_from, 1, "and all of it is context");
}

/// Both classes keep an explicit position per push-enabled subscriber, so a
/// push window over a queue that does not exist reports the absence rather than
/// fabricating an empty window. The sampled read of the same subscriber still
/// serves the ambience: only the push half needs a position.
#[tokio::test]
async fn a_durable_push_window_reports_no_position_when_unattached() {
    let (store, _db) = durable_store_for("proc", DEPTH).await;
    store.append(message("alice", "a")).await;
    let ghost = wasm_sub("ghost");
    assert!(
        RetentionStore::window(&store, &ghost, Depth::Bounded(DEPTH), Depth::Bounded(0))
            .await
            .is_none()
    );
    let sampled = RetentionStore::window(&store, &ghost, Depth::Bounded(0), Depth::Bounded(DEPTH))
        .await
        .expect("a sampled window needs no position");
    assert_eq!(window_bodies(&sampled), vec!["a"]);
}

/// The ring twin of the same contract.
#[tokio::test]
async fn a_ring_push_window_reports_no_position_when_unattached() {
    let ring = RingStore::new(Uuid::new_v4(), "ephemeral:parity", Depth::Bounded(DEPTH));
    RetentionStore::append(&ring, message_for(&ring, "alice", "a")).await;
    let ghost = wasm_sub("ghost");
    assert!(
        RetentionStore::window(&ring, &ghost, Depth::Bounded(DEPTH), Depth::Bounded(0))
            .await
            .is_none()
    );
    let sampled = RetentionStore::window(&ring, &ghost, Depth::Bounded(0), Depth::Bounded(DEPTH))
        .await
        .expect("a sampled window needs no position");
    assert_eq!(window_bodies(&sampled), vec!["a"]);
}

/// A detach landing between a window read and the advance over it: the advance
/// finds no position, reports it, and moves nothing. A re-attach afterwards
/// primes from the channel rather than from whatever the stale advance carried.
#[tokio::test]
async fn an_advance_over_a_detached_subscribers_window_reports_no_position() {
    for store in stores_for_proc(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        for body in ["a", "b"] {
            let msg = message_for(store.as_ref(), "alice", body);
            store.append(msg).await;
        }
        let window = store
            .window(&sub, Depth::Bounded(DEPTH), Depth::Bounded(0))
            .await
            .expect("the case attached this subscriber");
        let (through, seen_floor) = window.advance_span().expect("entries were served");

        store.detach(&sub).await;

        assert!(
            store.advance(&sub, through, seen_floor).await.is_none(),
            "the departed subscriber has no position to move: {}",
            store.address()
        );

        // Re-attaching mints a fresh position at the retained tail: the stale
        // advance marked nothing seen on the way past.
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        let (new, _) = serve(store.as_ref(), &sub, DEPTH, 0).await;
        assert_eq!(new, vec!["a", "b"], "{}", store.address());
    }
}

/// A depth-0 attach removes the position it demotes, so an advance behind it
/// meets the same absence a detach leaves — one absence path in the contract,
/// however the position went.
#[tokio::test]
async fn an_advance_behind_a_sampled_demotion_reports_no_position() {
    for store in stores_for_proc(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        let msg = message_for(store.as_ref(), "alice", "a");
        store.append(msg).await;
        let window = store
            .window(&sub, Depth::Bounded(DEPTH), Depth::Bounded(0))
            .await
            .expect("the case attached this subscriber");
        let (through, seen_floor) = window.advance_span().expect("entries were served");

        store.attach(&sub, "proc", Depth::Bounded(0)).await;

        assert!(
            store.advance(&sub, through, seen_floor).await.is_none(),
            "{}",
            store.address()
        );
    }
}

/// The ring twin of the durable clamp: an eviction retires a delivery obligation,
/// so it is reported by the append that retired it. Neither store makes a
/// subscriber read before its losses are accountable — which is what lets an
/// absent consumer's overflow escalate at all.
#[tokio::test]
async fn ring_eviction_reports_the_loss_without_a_read() {
    let ring = RingStore::new(Uuid::new_v4(), "ephemeral:parity", Depth::Bounded(2));
    let sub = wasm_sub("absent");
    ring.attach(&sub, "absent", 8);
    for body in ["a", "b"] {
        assert!(
            RetentionStore::append(&ring, message_for(&ring, "alice", body))
                .await
                .overflow
                .is_empty(),
            "nothing evicted yet"
        );
    }

    let evicting = RetentionStore::append(&ring, message_for(&ring, "alice", "c")).await;
    assert_eq!(
        evicting.overflow,
        vec![OverflowEvent {
            subscriber: sub.clone(),
            dropped: 1,
            app_slug: Some("absent".to_string()),
        }]
    );
}

/// The durable twin of the row above: the GC pass that outruns a position
/// reports against it by name, with no read from the subscriber and no cursor
/// movement — and reports each evicted seq exactly once, so a wedged subscriber
/// escalates at the pass's cadence rather than accumulating a re-report per
/// pass.
#[tokio::test]
async fn durable_eviction_reports_the_loss_once_per_evicted_span() {
    let (store, db) = durable_store_for("proc", DEPTH).await;
    let sub = wasm_sub("proc");
    store.attach(&sub, "proc", ATTACH_DEPTH).await;
    for body in ["a", "b", "c", "d"] {
        RetentionStore::append(&store, message_for(&store, "alice", body)).await;
    }

    let evict = |frontier: u64| {
        let db = db.clone();
        let store = &store;
        async move {
            let conn = db.lock().await;
            bus_gc_evict_channel(
                &conn,
                store.channel_uuid(),
                store.address(),
                ChannelScheme::Brenn,
                frontier,
                Sink::Drop,
                None,
            )
        }
    };

    let first = evict(3).await;
    assert_eq!(first.messages_evicted, 1);
    assert_eq!(
        first.overflow,
        vec![OverflowEvent {
            subscriber: sub.clone(),
            dropped: 1,
            app_slug: Some("proc".to_string()),
        }],
        "the app slug rides the cursor row, so the report is attributable"
    );

    let second = evict(2).await;
    assert_eq!(second.messages_evicted, 1);
    assert_eq!(
        second.overflow,
        vec![OverflowEvent {
            subscriber: sub.clone(),
            dropped: 1,
            app_slug: Some("proc".to_string()),
        }],
        "the second pass reports only its own span, never the first pass's"
    );

    let third = evict(2).await;
    assert_eq!(third.messages_evicted, 0);
    assert!(
        third.overflow.is_empty(),
        "a pass that evicts nothing reports nothing, however far the cursor lags"
    );
}

/// The two eviction reporters agree on the figure for the same history. They
/// report at different moments — the ring at the displacing append, the durable
/// store at the GC pass that outruns the position — but the same four messages
/// over a two-deep retention cost a never-running subscriber the same two seqs
/// on either class. Deposition, not delivery, is what a drop is.
#[tokio::test]
async fn eviction_reporting_agrees_across_the_classes() {
    let sub = wasm_sub("absent");
    const HISTORY: [&str; 4] = ["a", "b", "c", "d"];
    const RETAINED: u64 = 2;

    let ring = RingStore::new(Uuid::new_v4(), "ephemeral:parity", Depth::Bounded(RETAINED));
    ring.attach(&sub, "absent", DEPTH);
    let mut ring_reported = 0;
    for body in HISTORY {
        ring_reported += RetentionStore::append(&ring, message_for(&ring, "alice", body))
            .await
            .overflow
            .iter()
            .map(|e| e.dropped)
            .sum::<u64>();
    }

    let (store, db) = durable_store_for("absent", DEPTH).await;
    store.attach(&sub, "absent", ATTACH_DEPTH).await;
    for body in HISTORY {
        RetentionStore::append(&store, message_for(&store, "alice", body)).await;
    }
    let durable_reported = {
        let conn = db.lock().await;
        bus_gc_evict_channel(
            &conn,
            store.channel_uuid(),
            store.address(),
            ChannelScheme::Brenn,
            RETAINED,
            Sink::Drop,
            None,
        )
        .overflow
        .iter()
        .map(|e| e.dropped)
        .sum::<u64>()
    };

    assert_eq!(ring_reported, 2);
    assert_eq!(durable_reported, ring_reported);
}

/// A caught-up subscriber is not reported against by an eviction: its position
/// is above the span the pass removed, and a sampled subscriber holds no
/// position for a pass to find at all.
#[tokio::test]
async fn durable_eviction_reports_only_positions_it_outran() {
    let (store, db) = durable_store_for("proc", DEPTH).await;
    let caught_up = wasm_sub("proc");
    let sampled = wasm_sub("sampled");
    store.attach(&caught_up, "proc", ATTACH_DEPTH).await;
    store.attach(&sampled, "sampled", Depth::Bounded(0)).await;
    for body in ["a", "b", "c"] {
        RetentionStore::append(&store, message_for(&store, "alice", body)).await;
    }
    serve(&store, &caught_up, DEPTH, 0).await;

    let conn = db.lock().await;
    let eviction = bus_gc_evict_channel(
        &conn,
        store.channel_uuid(),
        store.address(),
        ChannelScheme::Brenn,
        1,
        Sink::Drop,
        None,
    );
    assert_eq!(eviction.messages_evicted, 2);
    assert!(eviction.overflow.is_empty());
}

/// The durable advance reports a loss whatever retired the claims that named
/// it: the figure is the distance between the cursor and the window's own
/// floor, so two messages evicted out from under a lagging subscriber are two
/// drops, exactly as the ring reports for the same history.
///
/// The ladder is charged nothing here, and that is the frontier bound doing its
/// job: everything below the retention frontier was reported by the eviction
/// that retired it, so the advance that passes it does not enact it a second
/// time.
#[tokio::test]
async fn durable_advance_reports_a_loss_gc_already_retired() {
    let (store, db) = durable_store_for("proc", DEPTH).await;
    let sub = wasm_sub("proc");
    store.attach(&sub, "proc", ATTACH_DEPTH).await;
    for body in ["a", "b", "c", "d"] {
        let msg = message_for(&store, "alice", body);
        RetentionStore::append(&store, msg).await;
    }

    // Retention outruns the subscriber: the two oldest go.
    {
        let conn = db.lock().await;
        let eviction = bus_gc_evict_channel(
            &conn,
            store.channel_uuid(),
            store.address(),
            ChannelScheme::Brenn,
            2,
            Sink::Drop,
            None,
        );
        assert_eq!(eviction.messages_evicted, 2);
        assert_eq!(
            eviction.overflow.first().map(|e| e.dropped),
            Some(2),
            "the pass reports the whole span it took from this position"
        );
    }

    let (new, advance) = serve(&store, &sub, DEPTH, 0).await;
    assert_eq!(new, vec!["c", "d"], "only what survived is servable");
    assert_eq!(
        advance.dropped, 2,
        "the two seqs no window ever served it, by subtraction"
    );
    assert_eq!(
        advance.noise_charge, 0,
        "the eviction that retired them reports them; the advance does not re-enact it"
    );
}

/// A loss straddling the retention frontier splits between the two reporters:
/// the part the eviction pass already reported is not charged again, and the
/// part it never touched — unseen but still retained, clamped away by the push
/// limit — is. Both terms of the bound are load-bearing here, because the
/// cursor sits above the frontier rather than at it: charging from the frontier
/// alone would re-enact what the eviction pass already escalated.
#[tokio::test]
async fn durable_advance_charges_only_the_still_retained_half_of_a_loss() {
    let (store, db) = durable_store_for("proc", DEPTH).await;
    let sub = wasm_sub("proc");
    store.attach(&sub, "proc", ATTACH_DEPTH).await;

    for body in ["a", "b"] {
        RetentionStore::append(&store, message_for(&store, "alice", body)).await;
    }
    let (new, _) = serve(&store, &sub, DEPTH, 0).await;
    assert_eq!(new, vec!["a", "b"], "the cursor is at seq 3 now");

    for body in ["c", "d", "e"] {
        RetentionStore::append(&store, message_for(&store, "alice", body)).await;
    }
    {
        let conn = db.lock().await;
        let eviction = bus_gc_evict_channel(
            &conn,
            store.channel_uuid(),
            store.address(),
            ChannelScheme::Brenn,
            2,
            Sink::Drop,
            None,
        );
        assert_eq!(
            eviction.messages_evicted, 3,
            "the frontier lands above the cursor, at seq 4"
        );
        assert_eq!(
            eviction.overflow.first().map(|e| e.dropped),
            Some(1),
            "only seq 3 was both unseen and evicted"
        );
    }

    // The push limit serves only the newest, so seq 4 is unseen, still
    // retained, and never served: the advance's own charge.
    let (new, advance) = serve(&store, &sub, 1, 0).await;
    assert_eq!(new, vec!["e"]);
    assert_eq!(advance.dropped, 2, "seqs 3 and 4 were never served");
    assert_eq!(
        advance.noise_charge, 1,
        "seq 3 went with the eviction that reported it; only seq 4 is charged here"
    );
}

/// A parked message is not in retention, so it moves nobody's position: an
/// attached subscriber is owed nothing until the release puts the message in
/// front of it. Both classes — a park that leaked into the owed walk would wake
/// a subscriber for a message no window can serve.
#[tokio::test]
async fn a_parked_message_owes_no_subscriber_until_release() {
    for store in stores_for_proc(DEPTH).await {
        let sub = wasm_sub("proc");
        store.attach(&sub, "proc", ATTACH_DEPTH).await;
        store
            .park(message_for(&*store, "alice", "later"), soon())
            .await
            .expect("within cap");
        assert!(
            store.deliverable_subscribers().await.is_empty(),
            "a parked message owes no one: {}",
            store.address()
        );
        assert!(
            !store.has_deliverable(&sub).await,
            "and its subscriber has nothing deliverable: {}",
            store.address()
        );
    }
}

/// Targeting happens at release, not at park: a subscriber that attached while
/// the message waited is owed it.
#[tokio::test]
async fn a_subscriber_attached_mid_park_receives_the_message_at_release() {
    for store in stores_for_proc(DEPTH).await {
        let release_at = soon();
        store
            .park(message_for(&*store, "alice", "later"), release_at)
            .await
            .expect("within cap");

        // Attaches after the park, so nothing about it was knowable then.
        let latecomer = wasm_sub("proc");
        store.attach(&latecomer, "proc", ATTACH_DEPTH).await;

        store.release_due(release_at).await;

        let (new, _) = serve(store.as_ref(), &latecomer, DEPTH, 0).await;
        assert_eq!(
            new,
            vec!["later"],
            "attached mid-park and owed the release: {}",
            store.address()
        );
    }
}

#[tokio::test]
async fn a_released_durable_push_makes_its_target_owed() {
    let (store, _db) =
        durable_store_at_subscribed(Depth::Bounded(DEPTH), vec![wasm_target("proc", None)]).await;
    store.attach(&wasm_sub("proc"), "proc", ATTACH_DEPTH).await;
    let release_at = soon();
    store
        .park(message("alice", "later"), release_at)
        .await
        .expect("within cap");
    assert!(store.deliverable_subscribers().await.is_empty());

    store.release_due(release_at).await;
    assert_eq!(owed_ids(&store).await, vec![wasm_sub("proc")]);
    assert!(store.has_deliverable(&wasm_sub("proc")).await);
}

/// A commit names its own targets from the channel's registrations, so a
/// publisher cannot decide who a message is owed to — nor forget someone who
/// subscribed since it resolved a list of its own.
#[tokio::test]
async fn a_commit_owes_the_message_to_the_channels_registered_subscribers() {
    for store in stores_for_proc(DEPTH).await {
        // The ring's registration is its attached cursor; the durable store's is
        // the directory subscriber the fixture registered. Neither is told by
        // this caller who to deliver to.
        store.attach(&wasm_sub("proc"), "proc", ATTACH_DEPTH).await;
        store.append(message_for(&*store, "alice", "a")).await;

        assert_eq!(
            owed_ids(store.as_ref()).await,
            vec![wasm_sub("proc")],
            "{}",
            store.address()
        );
    }
}

/// Cancelling a parked message erases it, so no release ever positions it. A
/// cancelled message that still released would be readable by everyone
/// subscribed — exactly what its sender cancelled.
#[tokio::test]
async fn a_cancelled_parked_message_never_reaches_retention() {
    let (store, _db) =
        durable_store_at_subscribed(Depth::Bounded(DEPTH), vec![wasm_target("proc", None)]).await;
    let release_at = soon();
    let cancelled = store
        .park(message("alice", "a"), release_at)
        .await
        .expect("within cap");
    // A second parked message keeps the release from being trivially empty.
    store
        .park(message("alice", "b"), release_at)
        .await
        .expect("within cap");

    assert_eq!(
        store
            .cancel_deferred("alice", cancelled.message_uuid, now())
            .await,
        DeferralOutcome::Applied
    );
    let released = store.release_due(release_at).await.released;
    assert_eq!(released.len(), 1, "only the surviving message releases");
    assert_eq!(retained_bodies(&store).await, vec!["b"]);
}

/// Rescheduling moves the release, and the message enters retention at the
/// moved-to instant. A reschedule that left the release time behind would strand
/// the message outside retention, where no position can ever see it.
#[tokio::test]
async fn edit_reschedules_the_durable_release() {
    let (store, _db) =
        durable_store_at_subscribed(Depth::Bounded(DEPTH), vec![wasm_target("proc", None)]).await;
    let base = soon();
    let parked = store
        .park(message("alice", "a"), base + Duration::seconds(60))
        .await
        .expect("within cap");
    let moved_to = base + Duration::seconds(5);

    assert_eq!(
        store
            .edit_deferred("alice", parked.message_uuid, None, Some(moved_to), now())
            .await,
        DeferralOutcome::Applied
    );
    let released = store.release_due(moved_to).await.released;
    assert_eq!(released.len(), 1);
    assert_eq!(retained_bodies(&store).await, vec!["a"]);
}

// ── Resume replay ───────────────────────────────────────────────────────────

/// Append `bodies` in order, returning each committed message's dense retention
/// sequence so a case can build the store's resume cursor from it.
async fn append_all(store: &dyn RetentionStore, bodies: &[&str]) -> Vec<u64> {
    let mut seqs = Vec::new();
    for body in bodies {
        let committed = store.append(message_for(store, "s1", body)).await;
        seqs.push(committed.committed.seq.0);
    }
    seqs
}

fn replay_bodies(replay: &StoreReplay) -> Vec<String> {
    replay
        .messages
        .iter()
        .map(|e| e.message.body.as_text().unwrap().to_owned())
        .collect()
}

/// A cursor factory bound to the store's own epoch.
async fn cursor_of(store: &dyn RetentionStore) -> impl Fn(u64) -> ResumeCursor {
    let epoch = store.replay_from(None, Depth::Unbounded).await.epoch;
    move |seq| ResumeCursor { epoch, seq }
}

/// The core resume decisions: fresh replays the whole window, a cursor at the
/// newest message is up to date, a trailing cursor is owed exactly the suffix
/// after it, and a cursor past the newest is a resume-ahead gap.
async fn replay_scenarios(store: Arc<dyn RetentionStore>) {
    let seqs = append_all(&*store, &["m1", "m2", "m3", "m4"]).await;
    let cursor = cursor_of(&*store).await;
    let addr = store.address().to_string();

    let fresh = store.replay_from(None, Depth::Unbounded).await;
    assert_eq!(fresh.decision, ReplayDecision::Fresh, "{addr}");
    assert_eq!(replay_bodies(&fresh), ["m1", "m2", "m3", "m4"], "{addr}");

    let up_to_date = store
        .replay_from(Some(cursor(seqs[3])), Depth::Unbounded)
        .await;
    assert_eq!(up_to_date.decision, ReplayDecision::UpToDate, "{addr}");
    assert!(up_to_date.messages.is_empty(), "{addr}");

    let exact = store
        .replay_from(Some(cursor(seqs[1])), Depth::Unbounded)
        .await;
    assert_eq!(exact.decision, ReplayDecision::Exact, "{addr}");
    assert_eq!(replay_bodies(&exact), ["m3", "m4"], "{addr}");

    let ahead = store
        .replay_from(Some(cursor(seqs[3] + 5)), Depth::Unbounded)
        .await;
    assert_eq!(
        ahead.decision,
        ReplayDecision::Gap(GapReason::ResumeAhead),
        "{addr}"
    );
    assert_eq!(replay_bodies(&ahead), ["m1", "m2", "m3", "m4"], "{addr}");
}

/// A cursor the retained window has dropped out from under (depth 2, four
/// messages) is a `BeyondRetained` gap: the whole surviving window plus the
/// typed signal.
async fn replay_gap_on_overflow(store: Arc<dyn RetentionStore>) {
    let seqs = append_all(&*store, &["m1", "m2", "m3", "m4"]).await;
    let cursor = cursor_of(&*store).await;
    let addr = store.address().to_string();

    let gap = store
        .replay_from(Some(cursor(seqs[0])), Depth::Unbounded)
        .await;
    assert_eq!(
        gap.decision,
        ReplayDecision::Gap(GapReason::BeyondRetained),
        "{addr}"
    );
    assert_eq!(replay_bodies(&gap), ["m3", "m4"], "{addr}");
}

/// A consumer whose window is narrower than the channel's gets the newest
/// `limit` messages, and an owed suffix that no longer fits comes back as the
/// loss it is rather than as a silently short `Exact`.
async fn replay_honors_a_narrower_consumer_window(store: Arc<dyn RetentionStore>) {
    let seqs = append_all(&*store, &["m1", "m2", "m3", "m4"]).await;
    let cursor = cursor_of(&*store).await;
    let addr = store.address().to_string();

    let fresh = store.replay_from(None, Depth::Bounded(2)).await;
    assert_eq!(fresh.decision, ReplayDecision::Fresh, "{addr}");
    assert_eq!(replay_bodies(&fresh), ["m3", "m4"], "{addr}");

    // Owed three, window carries two: the oldest is dropped, so the answer is a
    // gap rather than an exact suffix.
    let clamped = store
        .replay_from(Some(cursor(seqs[0])), Depth::Bounded(2))
        .await;
    assert_eq!(
        clamped.decision,
        ReplayDecision::Gap(GapReason::BeyondRetained),
        "{addr}"
    );
    assert_eq!(replay_bodies(&clamped), ["m3", "m4"], "{addr}");

    // Owed two, window carries two: nothing is lost, so the suffix stays exact.
    let fitting = store
        .replay_from(Some(cursor(seqs[1])), Depth::Bounded(2))
        .await;
    assert_eq!(fitting.decision, ReplayDecision::Exact, "{addr}");
    assert_eq!(replay_bodies(&fitting), ["m3", "m4"], "{addr}");

    // Nothing owed: a limit narrows a window, it does not manufacture one.
    let up_to_date = store
        .replay_from(Some(cursor(seqs[3])), Depth::Bounded(1))
        .await;
    assert_eq!(up_to_date.decision, ReplayDecision::UpToDate, "{addr}");
    assert!(up_to_date.messages.is_empty(), "{addr}");
}

#[tokio::test]
async fn ring_replay_from_honors_a_narrower_consumer_window() {
    let ring = RingStore::new(Uuid::new_v4(), "ephemeral:parity", Depth::Bounded(DEPTH));
    replay_honors_a_narrower_consumer_window(Arc::new(ring)).await;
}

#[tokio::test]
async fn durable_replay_from_honors_a_narrower_consumer_window() {
    let (db_store, _db) = durable_store(DEPTH).await;
    replay_honors_a_narrower_consumer_window(Arc::new(db_store)).await;
}

#[tokio::test]
async fn ring_replay_from_covers_fresh_exact_uptodate_and_resume_ahead() {
    let ring = RingStore::new(Uuid::new_v4(), "ephemeral:parity", Depth::Bounded(DEPTH));
    replay_scenarios(Arc::new(ring)).await;
}

#[tokio::test]
async fn durable_replay_from_covers_fresh_exact_uptodate_and_resume_ahead() {
    let (db_store, _db) = durable_store(DEPTH).await;
    replay_scenarios(Arc::new(db_store)).await;
}

#[tokio::test]
async fn ring_replay_from_reports_gap_when_the_window_dropped_the_cursor() {
    let ring = RingStore::new(Uuid::new_v4(), "ephemeral:parity", Depth::Bounded(2));
    replay_gap_on_overflow(Arc::new(ring)).await;
}

#[tokio::test]
async fn durable_replay_from_reports_gap_when_the_window_dropped_the_cursor() {
    let (db_store, _db) = durable_store(2).await;
    replay_gap_on_overflow(Arc::new(db_store)).await;
}

/// A parked message is in no store's resume window before release, and once
/// released it is owed to a cursor at the pre-park head as ordinary NEW — the
/// released row sorts newest on both stores (the ring by construction, the
/// durable store by assigning its seq at release). This is the escalated loss
/// case the durable seq model exists to close.
async fn replay_parked_then_released(store: Arc<dyn RetentionStore>) {
    let seqs = append_all(&*store, &["m1", "m2", "m3", "m4"]).await;
    let cursor = cursor_of(&*store).await;
    let addr = store.address().to_string();

    store
        .park(message_for(&*store, "s1", "parked"), soon())
        .await
        .expect("park within cap");

    // Parked message is not owed: a cursor at the newest retained is up to date.
    let before = store
        .replay_from(Some(cursor(seqs[3])), Depth::Unbounded)
        .await;
    assert_eq!(before.decision, ReplayDecision::UpToDate, "{addr}");
    assert!(before.messages.is_empty(), "{addr}");

    store.release_due(soon()).await;

    // After release the same cursor is owed exactly the released message.
    let after = store
        .replay_from(Some(cursor(seqs[3])), Depth::Unbounded)
        .await;
    assert_eq!(after.decision, ReplayDecision::Exact, "{addr}");
    assert_eq!(replay_bodies(&after), ["parked"], "{addr}");
}

#[tokio::test]
async fn ring_replay_from_ignores_a_parked_message_and_serves_it_after_release() {
    let ring = RingStore::new(Uuid::new_v4(), "ephemeral:parity", Depth::Bounded(DEPTH));
    replay_parked_then_released(Arc::new(ring)).await;
}

#[tokio::test]
async fn durable_replay_from_ignores_a_parked_message_and_serves_it_after_release() {
    let (db_store, _db) = durable_store(DEPTH).await;
    replay_parked_then_released(Arc::new(db_store)).await;
}

/// The escalated loss case in its sharpest form: park A, publish B, resume at
/// B's seq (up to date — A holds no retention position), release A, resume again
/// ⇒ owed exactly A. Both stores agree because A's retention sequence is
/// assigned at release, above every trailing cursor.
async fn replay_escalated_loss(store: Arc<dyn RetentionStore>) {
    let cursor = cursor_of(&*store).await;
    let addr = store.address().to_string();

    store
        .park(message_for(&*store, "s1", "A"), soon())
        .await
        .expect("park within cap");
    let seqs = append_all(&*store, &["B"]).await;

    let at_b = store
        .replay_from(Some(cursor(seqs[0])), Depth::Unbounded)
        .await;
    assert_eq!(at_b.decision, ReplayDecision::UpToDate, "{addr}");

    let released = store.release_due(soon()).await.released;
    assert_eq!(released.len(), 1, "{addr}");

    let owed = store
        .replay_from(Some(cursor(seqs[0])), Depth::Unbounded)
        .await;
    assert_eq!(owed.decision, ReplayDecision::Exact, "{addr}");
    assert_eq!(replay_bodies(&owed), ["A"], "{addr}");
    // The sequence the release reported is the one replay answers with, so a
    // consumer that minted its cursor from the live release lands on the same
    // position a resume would.
    assert_eq!(
        owed.messages[0].seq, released[0].seq.0,
        "release must report the retention sequence replay uses: {addr}"
    );
}

#[tokio::test]
async fn ring_replay_owes_a_late_released_message() {
    let ring = RingStore::new(Uuid::new_v4(), "ephemeral:parity", Depth::Bounded(DEPTH));
    replay_escalated_loss(Arc::new(ring)).await;
}

#[tokio::test]
async fn durable_replay_owes_a_late_released_message() {
    let (db_store, _db) = durable_store(DEPTH).await;
    replay_escalated_loss(Arc::new(db_store)).await;
}

/// After a late release, the retained tail *and* a `Fresh` replay order the
/// released message last on both stores — retention order, not publish order.
/// The two are served by different reads, so both are pinned: a consumer mints
/// its next cursor from the last message of the replay window, and a window in
/// publish order would hand it the wrong one.
async fn retained_tail_orders_late_release_last(store: Arc<dyn RetentionStore>) {
    let addr = store.address().to_string();
    store
        .park(message_for(&*store, "s1", "late"), soon())
        .await
        .expect("park within cap");
    append_all(&*store, &["a", "b"]).await;
    store.release_due(soon()).await;
    assert_eq!(retained_bodies(&*store).await, ["a", "b", "late"], "{addr}");

    let fresh = store.replay_from(None, Depth::Unbounded).await;
    assert_eq!(fresh.decision, ReplayDecision::Fresh, "{addr}");
    assert_eq!(replay_bodies(&fresh), ["a", "b", "late"], "{addr}");
    let highest = fresh
        .messages
        .iter()
        .map(|m| m.seq)
        .max()
        .expect("window is non-empty");
    assert_eq!(
        fresh.messages.last().expect("window is non-empty").seq,
        highest,
        "the released message must carry the window's highest seq: {addr}"
    );
}

#[tokio::test]
async fn ring_retained_tail_orders_late_release_last() {
    let ring = RingStore::new(Uuid::new_v4(), "ephemeral:parity", Depth::Bounded(DEPTH));
    retained_tail_orders_late_release_last(Arc::new(ring)).await;
}

#[tokio::test]
async fn durable_retained_tail_orders_late_release_last() {
    let (db_store, _db) = durable_store(DEPTH).await;
    retained_tail_orders_late_release_last(Arc::new(db_store)).await;
}

/// The durable Exact branch serves only rows in retention: a parked row whose
/// release time is already in the wall-clock past but which the release pass has
/// not swept (its `retained_seq` is still null) is excluded, matching the ring
/// that never holds a parked message.
#[tokio::test]
async fn durable_replay_exact_excludes_a_due_but_unreleased_parked_row() {
    let (store, _db) = durable_store(DEPTH).await;
    let seqs = append_all(&store, &["m1", "m2"]).await;
    let cursor = cursor_of(&store).await;

    // Release time in the wall-clock past, but never released: the strict
    // seq-keyed loader must not leak it.
    let past = DateTime::from_timestamp(1_000_000_000, 0).expect("representable");
    store
        .park(message("s1", "due-unreleased"), past)
        .await
        .expect("park within cap");

    let exact = store
        .replay_from(Some(cursor(seqs[0])), Depth::Unbounded)
        .await;
    assert_eq!(exact.decision, ReplayDecision::Exact);
    assert_eq!(replay_bodies(&exact), ["m2"]);
}

/// A foreign epoch is answered `EpochChanged` with the full window on the durable
/// store, the same way the ring answers a restart — the persisted per-channel
/// epoch makes the condition reachable on both.
#[tokio::test]
async fn durable_replay_reports_epoch_changed_for_a_foreign_epoch() {
    let (store, _db) = durable_store(DEPTH).await;
    append_all(&store, &["m1", "m2"]).await;

    let foreign = ResumeCursor {
        epoch: Uuid::new_v4(),
        seq: 1,
    };
    let replay = store.replay_from(Some(foreign), Depth::Unbounded).await;
    assert_eq!(
        replay.decision,
        ReplayDecision::Gap(GapReason::EpochChanged)
    );
    assert_eq!(replay_bodies(&replay), ["m1", "m2"]);
}

/// An all-parked channel has an empty retained window and a persisted high-water
/// of 0: a cursor at 0 is up to date (nothing newer was ever assigned), one
/// above it is a resume-ahead gap. (The fully-evicted case — a cursor *below* a
/// positive high-water over an emptied window — is covered by
/// `durable_empty_window_after_eviction_discriminates_by_high_water`, which uses
/// the seq-keyed reaper to empty a window without dropping the high-water.)
#[tokio::test]
async fn durable_empty_window_is_decided_by_the_persisted_high_water() {
    let (store, _db) = durable_store(DEPTH).await;
    let cursor = cursor_of(&store).await;
    store
        .park(message("s1", "parked"), soon())
        .await
        .expect("park within cap");

    let up_to_date = store.replay_from(Some(cursor(0)), Depth::Unbounded).await;
    assert_eq!(up_to_date.decision, ReplayDecision::UpToDate);
    assert!(up_to_date.messages.is_empty());

    let ahead = store.replay_from(Some(cursor(5)), Depth::Unbounded).await;
    assert_eq!(ahead.decision, ReplayDecision::Gap(GapReason::ResumeAhead));
}

/// After the seq-keyed reaper empties a fully-retained window (frontier 0), the
/// channel row keeps its persisted high-water, so resume against the empty window
/// is still fully discriminable: a cursor at the high-water is up to date, one
/// below it is `BeyondRetained` (everything it was owed was evicted), one above
/// it is `ResumeAhead`. This is the fully-evicted case the all-parked test cannot
/// reach without GC.
#[tokio::test]
async fn durable_empty_window_after_eviction_discriminates_by_high_water() {
    let db = init_db_memory();
    let entry = test_channel_entry("evicted", vec![]);
    {
        let conn = db.lock().await;
        upsert_channels(&conn, std::slice::from_ref(&entry));
    }
    let store = DbStore::new(
        db.clone(),
        entry.uuid,
        entry.address.clone(),
        Depth::Bounded(DEPTH),
    );
    let cursor = cursor_of(&store).await;

    // seqs 1..4, high-water 4.
    append_all(&store, &["m1", "m2", "m3", "m4"]).await;

    // Evict the whole retained window. The channel row's last_retained_seq stays
    // at 4 — GC removes rows, never the high-water.
    {
        let conn = db.lock().await;
        let eviction = bus_gc_evict_channel(
            &conn,
            entry.uuid,
            &entry.address,
            ChannelScheme::Brenn,
            0,
            Sink::Drop,
            None,
        );
        assert_eq!(
            eviction.messages_evicted, 4,
            "all four retained rows evicted"
        );
    }

    let at_hw = store.replay_from(Some(cursor(4)), Depth::Unbounded).await;
    assert_eq!(at_hw.decision, ReplayDecision::UpToDate);
    assert!(at_hw.messages.is_empty());

    let below = store.replay_from(Some(cursor(2)), Depth::Unbounded).await;
    assert_eq!(
        below.decision,
        ReplayDecision::Gap(GapReason::BeyondRetained)
    );

    let above = store.replay_from(Some(cursor(9)), Depth::Unbounded).await;
    assert_eq!(above.decision, ReplayDecision::Gap(GapReason::ResumeAhead));
}

/// Two durable channels sharing one DB interleave rowids (and a parked row
/// consumes one between them); a trailing cursor with every owed row still
/// retained resolves `Exact`, never a spurious `BeyondRetained` — the dense
/// per-channel seq is immune to the sparse shared rowid space.
#[tokio::test]
async fn durable_replay_is_immune_to_sparse_rowids() {
    let db = init_db_memory();
    let e1 = test_channel_entry("parity1", vec![]);
    let e2 = test_channel_entry("parity2", vec![]);
    {
        let conn = db.lock().await;
        upsert_channels(&conn, &[e1.clone(), e2.clone()]);
    }
    let s1 = DbStore::new(
        db.clone(),
        e1.uuid,
        e1.address.clone(),
        Depth::Bounded(DEPTH),
    );
    let s2 = DbStore::new(
        db.clone(),
        e2.uuid,
        e2.address.clone(),
        Depth::Bounded(DEPTH),
    );
    let cursor = cursor_of(&s1).await;

    s1.append(message("s", "a1")).await; // ch1 seq 1
    s2.append(message("s", "x")).await;
    s1.park(message("s", "p"), soon()).await.expect("park"); // rowid, no seq
    s1.append(message("s", "a2")).await; // ch1 seq 2
    s2.append(message("s", "y")).await;
    s1.append(message("s", "a3")).await; // ch1 seq 3

    let replay = s1.replay_from(Some(cursor(1)), Depth::Unbounded).await;
    assert_eq!(replay.decision, ReplayDecision::Exact);
    assert_eq!(replay_bodies(&replay), ["a2", "a3"]);
}

/// An `Unbounded` durable retain depth is a legitimate config and takes its own
/// query shapes (no row cap on the window reads). The resume decisions must be
/// the same ones a bounded channel gives.
#[tokio::test]
async fn durable_replay_from_is_exact_on_an_unbounded_retain_depth() {
    let (store, _db) = durable_store_at(Depth::Unbounded).await;
    let seqs = append_all(&store, &["m1", "m2", "m3", "m4"]).await;
    let cursor = cursor_of(&store).await;

    let fresh = store.replay_from(None, Depth::Unbounded).await;
    assert_eq!(fresh.decision, ReplayDecision::Fresh);
    assert_eq!(replay_bodies(&fresh), ["m1", "m2", "m3", "m4"]);

    // The window edge: a cursor at the oldest retained message is owed the rest.
    let from_edge = store
        .replay_from(Some(cursor(seqs[0])), Depth::Unbounded)
        .await;
    assert_eq!(from_edge.decision, ReplayDecision::Exact);
    assert_eq!(replay_bodies(&from_edge), ["m2", "m3", "m4"]);

    let up_to_date = store
        .replay_from(Some(cursor(seqs[3])), Depth::Unbounded)
        .await;
    assert_eq!(up_to_date.decision, ReplayDecision::UpToDate);
}

/// The retained set is a contiguous suffix by construction — eviction deletes
/// in retention order and spares nothing — so `replay_from`'s counting test has
/// no in-tree way to disagree with an edge test. It is the defense against a
/// hole arriving anyway (an operator restore, a manual delete): a cursor below
/// an interior hole is owed seqs that are gone, and answering `Exact` would
/// report perfect continuity while silently dropping them.
#[tokio::test]
async fn durable_replay_reports_a_gap_when_an_interior_seq_is_missing() {
    let (store, db) = durable_store_for("proc", DEPTH).await;
    let cursor = cursor_of(&store).await;

    let seqs = append_all(&store, &["m1", "m2", "m3", "m4"]).await;

    {
        let conn = db.lock().await;
        // Delete the interior seqs directly, leaving seq 1 below the hole and
        // seq 4 above it — the shape no eviction pass can produce.
        conn.execute(
            "DELETE FROM messaging_pending_pushes WHERE message_id IN
                 (SELECT id FROM messaging_messages WHERE retained_seq IN (?1, ?2))",
            rusqlite::params![seqs[1] as i64, seqs[2] as i64],
        )
        .expect("clear the rows referencing them");
        conn.execute(
            "DELETE FROM messaging_messages WHERE retained_seq IN (?1, ?2)",
            rusqlite::params![seqs[1] as i64, seqs[2] as i64],
        )
        .expect("punch the hole");
    }

    // Cursor at seq 1: seqs 2 and 3 are gone, so it is not an exact suffix even
    // though the surviving window reaches back past the cursor.
    let holed = store
        .replay_from(Some(cursor(seqs[0])), Depth::Unbounded)
        .await;
    assert_eq!(
        holed.decision,
        ReplayDecision::Gap(GapReason::BeyondRetained),
        "a missing interior seq is a gap, not an exact suffix"
    );

    // A cursor above the hole is still an exact suffix.
    let clean = store
        .replay_from(Some(cursor(seqs[2])), Depth::Unbounded)
        .await;
    assert_eq!(clean.decision, ReplayDecision::Exact);
    assert_eq!(replay_bodies(&clean), ["m4"]);
}

// ── Drop accounting ───────────────────────────────────────────────────────

/// A durable commit past the subscriber's depth reports nothing: the claim it
/// writes displaces no earlier one, and the loss the depth implies is the
/// subscriber's own read to report. Charging it here as well would count one
/// loss twice, on the class where the design says both classes agree.
#[tokio::test]
async fn a_durable_commit_past_the_depth_reports_no_overflow() {
    let (store, _db) = durable_store_for("slow", 1).await;
    let sub = wasm_sub("slow");
    store.attach(&sub, "slow", Depth::Bounded(1)).await;

    for body in ["a", "b", "c"] {
        let outcome = store.append(message("alice", body)).await;
        assert!(
            outcome.overflow.is_empty(),
            "a commit is not a drop-reporting site"
        );
    }

    // The depth-1 subscriber's own read is where the two it never sees are
    // reported, in one figure.
    let (new, advance) = serve(&store, &sub, 1, 0).await;
    assert_eq!(new, vec!["c"], "the newest is what a depth-1 read serves");
    assert_eq!(advance.dropped, 2, "the two it never saw, by subtraction");
    assert_eq!(
        advance.noise_charge, 2,
        "still retained, so no eviction pass has reported them"
    );
}
