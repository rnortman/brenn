//! A surface's publishes into a port channel one of its own instances owns:
//! the attach plane's shape gate admits that name and no other egress name,
//! for the owning surface's session and no other attacher; each commit lands
//! only while the egress reader holds its position; and a delivery status
//! about a page's message is published on the surface's authority.

use super::super::*;
use super::CountingRouter;
use crate::config::{AttachSendBudget, Depth, MessagingGlobalConfig, SystemChannelTuning};
use crate::db::{init_db_memory, load_channel_retained_tail, upsert_channels};
use crate::mqtt_outbound::{mqtt_egress_entry, mqtt_port_channel_entry};
use crate::testutils::{attach_egress_reader_at, surface_registrations, test_channel_entry};
use crate::{ChannelEntry, MessagingDirectory, PortOwner, Urgency, WakeRouter};
use brenn_envelope::delivery::{DeliveryKind, DeliveryStatus, StatusBody};
use brenn_envelope::grants::AppCapability;
use brenn_lib::access::AppPolicy;
use brenn_lib::access::acl::ChannelMatcher;
use indexmap::IndexMap;
use std::sync::{Arc, LazyLock};
use std::time::Duration;
use uuid::Uuid;

static NO_ATTACHMENTS: LazyLock<HeldAttachments> = LazyLock::new(HeldAttachments::none);

const SURFACE: &str = "desk";
const INSTANCE: &str = "lamp";
const CLIENT: &str = "home";
const OUTCOMES: &str = "brenn:lamp-outcomes";

fn placed(surface: &str) -> PortOwner {
    PortOwner::Surface {
        surface: surface.to_owned(),
        instance: INSTANCE.to_owned(),
    }
}

fn port_entry(owner: &PortOwner) -> ChannelEntry {
    mqtt_port_channel_entry(
        CLIENT,
        owner,
        "command",
        &SystemChannelTuning::default(),
        &MessagingGlobalConfig::default(),
    )
}

/// The surface's policy as boot builds it: `MessagingPublish`, the one exact
/// entry on its own port channel, and the outcomes channel when `outcomes`.
fn desk_policy(own: &str, outcomes: bool) -> AppPolicy {
    let mut policy = AppPolicy::default();
    policy.grants.insert(AppCapability::MessagingPublish);
    policy.acls.brenn_publish.push(ChannelMatcher::Exact(
        own.strip_prefix("brenn:").unwrap().to_owned(),
    ));
    if outcomes {
        policy
            .acls
            .brenn_publish
            .push(ChannelMatcher::Exact("lamp-outcomes".to_owned()));
    }
    policy
}

struct Fixture {
    m: Arc<Messenger>,
    own: ChannelEntry,
    other_surface: ChannelEntry,
    consumer: ChannelEntry,
    client: ChannelEntry,
    outcomes: ChannelEntry,
}

/// The port channels of `desk`'s and `hall`'s `lamp` and of the consumer
/// `lamp`, `home`'s client channel and the outcomes channel; `desk`
/// registered with [`desk_policy`]; the egress reader positioned on `desk`'s
/// port channel when `reader`.
async fn fixture(reader: bool, outcomes: bool) -> Fixture {
    let db = init_db_memory();
    let own = port_entry(&placed(SURFACE));
    let other_surface = port_entry(&placed("hall"));
    let consumer = port_entry(&PortOwner::Consumer(INSTANCE.to_owned()));
    let client = mqtt_egress_entry(
        CLIENT,
        &SystemChannelTuning::default(),
        &MessagingGlobalConfig::default(),
    );
    let outcomes_entry = test_channel_entry("lamp-outcomes", vec![]);
    let entries = vec![
        own.clone(),
        other_surface.clone(),
        consumer.clone(),
        client.clone(),
        outcomes_entry.clone(),
    ];
    upsert_channels(&*db.lock().await, &entries);
    let m = Messenger::new(
        db,
        Arc::new(MessagingDirectory::with_entries(entries)),
        Arc::from("test"),
        Arc::new(IndexMap::new()),
        Arc::new(CountingRouter::default()) as Arc<dyn WakeRouter>,
        MessagingGlobalConfig::default(),
    )
    .with_subscriber_registrations(surface_registrations(
        [(SURFACE.to_owned(), desk_policy(&own.address, outcomes))].into(),
    ))
    .with_attach_send_budgets(crate::attach_principal_budgets(
        AttachScope::surface(SURFACE),
        vec![
            (None, AttachSendBudget::default()),
            (Some(INSTANCE.to_owned()), AttachSendBudget::default()),
        ],
    ));
    if reader {
        attach_egress_reader_at(&m, &own.address).await;
    }
    Fixture {
        m,
        own,
        other_surface,
        consumer,
        client,
        outcomes: outcomes_entry,
    }
}

impl Fixture {
    async fn publish(&self, scope: AttachScope<'_>, addr: &str) -> PublishResult {
        let attribution = (scope.kind == crate::AttachKind::Surface).then_some(INSTANCE);
        self.m
            .publish_from_attacher(
                scope,
                attribution,
                addr,
                "on".into(),
                Urgency::Normal,
                HeldAttachments::none(),
            )
            .await
    }

    async fn rows(&self, entry: &ChannelEntry) -> Vec<crate::MessageEnvelope> {
        let conn = self.m.db.lock().await;
        load_channel_retained_tail(&conn, entry.uuid, Depth::Unbounded)
            .into_iter()
            .map(|(_, envelope)| envelope)
            .collect()
    }
}

/// A surface's session commits into its own instance's port channel, under
/// the instance's sub-identity.
#[tokio::test]
async fn a_surface_publishes_into_its_own_port_channel() {
    let f = fixture(true, false).await;
    let result = f
        .publish(AttachScope::surface(SURFACE), &f.own.address)
        .await;
    assert!(matches!(result, PublishResult::Ok { .. }), "{result:?}");
    let rows = f.rows(&f.own).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].sender, "surface:desk#lamp");
    assert!(rows[0].transport.is_none());
}

/// Another surface's port channel, a consumer's and a client channel are each
/// a malformed address to the surface; every egress name is one to a remote.
#[tokio::test]
async fn every_other_egress_name_is_malformed_to_an_attacher() {
    let f = fixture(true, false).await;
    for entry in [&f.other_surface, &f.consumer, &f.client] {
        let result = f
            .publish(AttachScope::surface(SURFACE), &entry.address)
            .await;
        assert!(
            matches!(&result, PublishResult::MalformedAddress(a) if *a == entry.address),
            "{}: {result:?}",
            entry.address
        );
    }
    for entry in [&f.own, &f.other_surface, &f.consumer, &f.client] {
        let result = f
            .publish(AttachScope::remote(SURFACE), &entry.address)
            .await;
        assert!(
            matches!(&result, PublishResult::MalformedAddress(a) if *a == entry.address),
            "remote at {}: {result:?}",
            entry.address
        );
    }
    for entry in [&f.own, &f.other_surface, &f.consumer, &f.client] {
        assert!(f.rows(entry).await.is_empty(), "{}", entry.address);
    }
}

/// A commit into a port channel whose reader holds no position is a host
/// bug: boot and reload keep the position from before a page can publish.
#[tokio::test]
#[should_panic(expected = "whose egress reader holds no position on it")]
async fn a_single_publish_with_no_reader_position_panics() {
    let f = fixture(false, false).await;
    f.publish(AttachScope::surface(SURFACE), &f.own.address)
        .await;
}

fn entry_at(
    addr: &str,
    i: i64,
    deliver_after: Option<chrono::DateTime<Utc>>,
) -> AttachBatchPublish<'_> {
    AttachBatchPublish {
        channel_address: addr,
        body: "on".into(),
        urgency: Urgency::Normal,
        publish_ts_ns: 1_700_000_000_000_000_000 + i,
        deliver_after,
        attachments: &NO_ATTACHMENTS,
    }
}

/// A flush commits into the surface's own port channel and parks a deferred
/// entry there, under the deferred cap like any bound output.
#[tokio::test]
async fn a_batch_commits_and_parks_into_its_own_port_channel() {
    let f = fixture(true, false).await;
    let later = Utc::now() + Duration::from_secs(600);
    let dropped =
        f.m.publish_batch_from_attacher(
            AttachScope::surface(SURFACE),
            Some(INSTANCE),
            &[
                entry_at(&f.own.address, 0, None),
                entry_at(&f.own.address, 1, Some(later)),
            ],
            MissingChannelPosture::Invariant,
        )
        .await;
    assert_eq!(dropped, 0);
    let rows = f.rows(&f.own).await;
    assert_eq!(rows.len(), 1, "the immediate entry is retained");
    assert_eq!(rows[0].sender, "surface:desk#lamp");
    let parked: i64 =
        f.m.db
            .lock()
            .await
            .query_row(
                "SELECT COUNT(*) FROM messaging_messages WHERE deliver_after IS NOT NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
    assert_eq!(parked, 1, "the deferred entry parks");
}

/// The batch path holds a port channel commit to the reader's position too.
#[tokio::test]
#[should_panic(expected = "whose egress reader holds no position on it")]
async fn a_batch_with_no_reader_position_panics() {
    let f = fixture(false, false).await;
    f.m.publish_batch_from_attacher(
        AttachScope::surface(SURFACE),
        Some(INSTANCE),
        &[entry_at(&f.own.address, 0, None)],
        MissingChannelPosture::Invariant,
    )
    .await;
}

/// A page's parked message on its own port channel is listed in its
/// instance's deferred view, and is edited and cancelled there by that
/// instance's identity, as on any bound output.
#[tokio::test]
async fn a_parked_message_on_the_port_channel_is_viewed_edited_and_cancelled() {
    let f = fixture(true, false).await;
    let sender = format!("surface:{SURFACE}#{INSTANCE}");
    let later = Utc::now() + Duration::from_secs(600);
    assert_eq!(
        f.m.publish_batch_from_attacher(
            AttachScope::surface(SURFACE),
            Some(INSTANCE),
            &[entry_at(&f.own.address, 0, Some(later))],
            MissingChannelPosture::Invariant,
        )
        .await,
        0
    );
    let view = f.m.deferred_view_for_sender(&f.own.address, &sender).await;
    let [parked] = view.as_slice() else {
        panic!("one parked message in the instance's view, got {view:?}");
    };
    let id = parked.message_uuid();
    assert!(
        f.m.deferred_view_for_sender(&f.own.address, &format!("surface:{SURFACE}"))
            .await
            .is_empty(),
        "the view is the instance's own"
    );

    assert_eq!(
        f.m.edit_deferred_for_sender(
            &f.own.address,
            &sender,
            id,
            Some("off".into()),
            None,
            Utc::now(),
        )
        .await,
        store::DeferralOutcome::Applied
    );
    let view = f.m.deferred_view_for_sender(&f.own.address, &sender).await;
    assert_eq!(view.len(), 1);
    assert_eq!(view[0].envelope.body.as_text(), Some("off"));

    assert_eq!(
        f.m.cancel_deferred_for_sender(&f.own.address, &sender, id, Utc::now())
            .await,
        store::DeferralOutcome::Applied
    );
    assert!(
        f.m.deferred_view_for_sender(&f.own.address, &sender)
            .await
            .is_empty()
    );
}

fn handed() -> StatusBody {
    StatusBody::Message(DeliveryStatus {
        message_id: Uuid::from_u128(7),
        kind: DeliveryKind::Handed,
        mqtt: None,
    })
}

/// A status about a page's message is published on its surface's authority,
/// whether the stored sender names an instance or not.
#[tokio::test]
async fn a_status_about_a_pages_message_is_published_under_its_surface() {
    let f = fixture(true, true).await;
    for sender in ["surface:desk#lamp", "surface:desk"] {
        assert_eq!(
            f.m.publish_delivery_status(sender, OUTCOMES, &handed())
                .await,
            DeliveryStatusPublish::Published,
            "{sender}"
        );
    }
    assert_eq!(f.rows(&f.outcomes).await.len(), 2);
}

/// The surface's publish ACL is asked: one not covering the outcomes channel
/// refuses the status.
#[tokio::test]
async fn a_status_the_surfaces_policy_does_not_cover_is_not_permitted() {
    let f = fixture(true, false).await;
    assert_eq!(
        f.m.publish_delivery_status("surface:desk#lamp", OUTCOMES, &handed())
            .await,
        DeliveryStatusPublish::Refused(DeliveryStatusRefusal::SenderNotPermitted)
    );
}

/// A surface with no registration is gone.
#[tokio::test]
async fn a_status_about_an_unregistered_surface_is_sender_gone() {
    let f = fixture(true, true).await;
    assert_eq!(
        f.m.publish_delivery_status("surface:hall#lamp", OUTCOMES, &handed())
            .await,
        DeliveryStatusPublish::Refused(DeliveryStatusRefusal::SenderGone)
    );
    assert!(f.rows(&f.outcomes).await.is_empty());
}
