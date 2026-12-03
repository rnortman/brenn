//! A port's publish members held to the forms the profile states: what fits
//! commits under the id the server derives, and everything else is a
//! violation that commits nothing.

use std::collections::BTreeSet;

use brenn_attach_proto::{MqttPortOptions, PublishParameters, publisher_message_id};
use brenn_envelope::{MqttLifetime, TransportMeta};

use super::*;
use crate::profile::PortForm;

/// The parameter the fixture's ports declare.
const ROOM: &str = "room";

fn form(parameters: &[&str], typed: bool) -> PortForm {
    PortForm {
        parameters: parameters.iter().map(|name| name.to_string()).collect(),
        typed,
    }
}

/// [`profile`] granting the sub-identity its port channel, with a typed port
/// declaring `room` bound there and an untyped one declaring `room` bound to
/// `EPH`.
fn port_profile() -> TestProfile {
    let mut profile = egress_profile(&[OWN_PORT], brenn_lib::messaging::AttachKind::Surface);
    profile.missing_channel_posture = MissingChannelPosture::Invariant;
    profile.port_forms = HashMap::from([
        (
            (Some(SUB.to_string()), OWN_PORT.to_string()),
            vec![form(&[ROOM], true)],
        ),
        (
            (Some(SUB.to_string()), EPH.to_string()),
            vec![form(&[ROOM], false)],
        ),
    ]);
    profile
}

/// Wide enough that the port channel's long address fits the batch law.
const PORT_BODY_CAP: usize = 4096;

async fn attach_ports(db: &Db) -> (AttachSessionCtx, FrameRx) {
    attach_at_version(db, port_profile(), true, 64, PORT_BODY_CAP, 7).await
}

fn room(value: &str) -> PublishParameters {
    PublishParameters::from([(ROOM.to_string(), value.to_string())])
}

fn qos(qos: u8) -> MqttPortOptions {
    MqttPortOptions {
        qos: Some(qos),
        ..Default::default()
    }
}

/// Every message `channel` holds, retained or parked by the sub-identity.
async fn held(ctx: &AttachSessionCtx, channel: &str) -> usize {
    let retained = ctx
        .messenger
        .store_for_address(channel)
        .replay_from(None, Depth::Bounded(512))
        .await
        .messages
        .len();
    let parked = ctx
        .messenger
        .deferred_view_for_sender(channel, sender_of(Some(SUB)).as_str())
        .await
        .len();
    retained + parked
}

/// Send `publishes` as one batch and return the violation's detail.
async fn violation_of(ctx: &AttachSessionCtx, publishes: &[BatchEntry]) -> String {
    let mut counters = SessionCounters::default();
    let outcome = handle_publish_batch(ctx, batch(Some(SUB), publishes, &[]), &mut counters).await;
    let FrameOutcome::Violation(detail) = outcome else {
        panic!("the batch must kill the connection: {publishes:?}");
    };
    assert_eq!(counters.publishes, 0);
    detail
}

/// An entry that fits commits under the id derived from its seed and the
/// sender the server authenticated, with its parameters and stated options
/// on the row, immediate and parked.
#[tokio::test]
async fn an_entry_that_fits_commits_under_the_derived_id() {
    let db = brenn_messaging_store::db::init_db_memory();
    let (ctx, mut rx) = attach_ports(&db).await;
    let seed = Uuid::from_u128(0x5eed);
    let parked_seed = Uuid::from_u128(0x5eee);
    let options = MqttPortOptions {
        qos: Some(1),
        retain: Some(true),
        lifetime: Some(MqttLifetime::Forever),
    };
    let later = u64::try_from((Utc::now() + chrono::Duration::minutes(10)).timestamp_millis())
        .expect("after the epoch");
    let publishes = [
        entry(OWN_PORT, "on", None)
            .parameters(room("kitchen"))
            .mqtt(options)
            .id_seed(seed),
        entry(OWN_PORT, "off", Some(later))
            .parameters(room("hall"))
            .id_seed(parked_seed),
    ];
    let mut counters = SessionCounters::default();
    let outcome =
        handle_publish_batch(&ctx, batch(Some(SUB), &publishes, &[]), &mut counters).await;
    assert!(matches!(outcome, FrameOutcome::Continue));
    assert_eq!(batch_outcome(&mut rx), PublishBatchOutcome::Ok);

    let attacher = ctx.profile.attacher().as_str().to_owned();
    let rows = ctx
        .messenger
        .store_for_address(OWN_PORT)
        .replay_from(None, Depth::Bounded(8))
        .await
        .messages;
    assert_eq!(rows.len(), 1);
    let row = &rows[0].message;
    assert_eq!(
        row.message_id,
        publisher_message_id(&attacher, Some(SUB), seed)
    );
    assert_eq!(row.parameters, room("kitchen"));
    assert_eq!(row.transport, Some(TransportMeta::MqttPortPublish(options)));

    let parked = ctx
        .messenger
        .deferred_view_for_sender(OWN_PORT, sender_of(Some(SUB)).as_str())
        .await;
    assert_eq!(parked.len(), 1);
    assert_eq!(
        parked[0].envelope.message_id,
        publisher_message_id(&attacher, Some(SUB), parked_seed)
    );
    assert_eq!(parked[0].envelope.parameters, room("hall"));
    assert_eq!(parked[0].envelope.transport, None, "it stated no option");
}

/// Each way an entry can contradict the forms is a violation, and nothing of
/// its batch commits.
#[tokio::test]
async fn an_entry_that_does_not_fit_kills_the_batch() {
    let good = || entry(OWN_PORT, "{}", None).parameters(room("kitchen"));
    let two = PublishParameters::from([
        (ROOM.to_string(), "kitchen".to_string()),
        ("lamp".to_string(), "desk".to_string()),
    ]);
    let cases = [
        ("no parameters", entry(OWN_PORT, "{}", None), "fits no port"),
        (
            "undeclared name",
            entry(OWN_PORT, "{}", None).parameters(PublishParameters::from([(
                "lamp".to_string(),
                "desk".to_string(),
            )])),
            "fits no port",
        ),
        (
            "extra name",
            entry(OWN_PORT, "{}", None).parameters(two),
            "fits no port",
        ),
        ("a `/` in a value", good().parameters(room("a/b")), "`/`"),
        ("a `$` value", good().parameters(room("$sys")), "`$`"),
        ("QoS 3", good().mqtt(qos(3)), "qos 3"),
        (
            "options on an untyped port",
            entry(EPH, "{}", None)
                .parameters(room("kitchen"))
                .mqtt(qos(1)),
            "fits no port",
        ),
    ];
    for (what, broken, expected) in cases {
        let db = brenn_messaging_store::db::init_db_memory();
        let (ctx, mut rx) = attach_ports(&db).await;
        let detail = violation_of(&ctx, &[good(), broken]).await;
        assert!(detail.contains(expected), "{what}: {detail}");
        assert!(
            rx.try_recv().is_err(),
            "{what}: no frame answers a violation"
        );
        assert_eq!(held(&ctx, OWN_PORT).await, 0, "{what}");
        assert_eq!(held(&ctx, EPH).await, 0, "{what}");
    }
}

/// A channel no port of the sender is bound to admits none of the members,
/// even beside a port the profile states.
#[tokio::test]
async fn a_member_on_a_channel_with_no_port_kills_the_batch() {
    let db = brenn_messaging_store::db::init_db_memory();
    let (ctx, _rx) = attach_ports(&db).await;
    let detail = violation_of(&ctx, &[entry(OUT, "{}", None).id_seed(Uuid::from_u128(1))]).await;
    assert!(detail.contains("port publish member"), "{detail}");
    assert!(bodies(&ctx, OUT).await.is_empty());
}

/// One seed on two entries of one batch is a violation before anything
/// applies.
#[tokio::test]
async fn one_seed_twice_in_a_batch_kills_it() {
    let db = brenn_messaging_store::db::init_db_memory();
    let (ctx, _rx) = attach_ports(&db).await;
    let seed = Uuid::from_u128(9);
    let detail = violation_of(
        &ctx,
        &[
            entry(OWN_PORT, "{}", None)
                .parameters(room("kitchen"))
                .id_seed(seed),
            entry(EPH, "{}", None)
                .parameters(room("hall"))
                .id_seed(seed),
        ],
    )
    .await;
    assert!(detail.contains("two entries"), "{detail}");
    assert_eq!(held(&ctx, OWN_PORT).await, 0);
    assert_eq!(held(&ctx, EPH).await, 0);
}

/// A seed a later batch reuses derives an id the store holds: on a durable
/// channel the later batch commits nothing, on a ring it is refused under the
/// ring's lock. Either is a violation, and the earlier message stands alone.
#[tokio::test]
async fn a_reused_seed_is_a_violation_on_either_substrate() {
    for channel in [OWN_PORT, EPH] {
        let db = brenn_messaging_store::db::init_db_memory();
        let (ctx, mut rx) = attach_ports(&db).await;
        let seed = Uuid::from_u128(0xd0d0);
        let first = [entry(channel, "first", None)
            .parameters(room("kitchen"))
            .id_seed(seed)];
        let mut counters = SessionCounters::default();
        let outcome =
            handle_publish_batch(&ctx, batch(Some(SUB), &first, &[]), &mut counters).await;
        assert!(matches!(outcome, FrameOutcome::Continue), "{channel}");
        assert_eq!(batch_outcome(&mut rx), PublishBatchOutcome::Ok);

        let again = [entry(channel, "again", None)
            .parameters(room("hall"))
            .id_seed(seed)];
        let detail = violation_of(&ctx, &again).await;
        assert!(
            detail.contains("already names a message"),
            "{channel}: {detail}"
        );
        assert_eq!(bodies(&ctx, channel).await, vec!["first"], "{channel}");
    }
}

/// A ring's refusal comes after the batch's durable half committed: the
/// durable entry and the ring entries before the refused one stand, the ring
/// entries after it are not attempted, and the batch is a violation.
#[tokio::test]
async fn a_ring_refusal_leaves_the_durable_half_and_the_ring_entries_before_it() {
    let db = brenn_messaging_store::db::init_db_memory();
    let (ctx, mut rx) = attach_ports(&db).await;
    let held_seed = Uuid::from_u128(0xd0d0);
    let first = [entry(EPH, "first", None)
        .parameters(room("kitchen"))
        .id_seed(held_seed)];
    let mut counters = SessionCounters::default();
    let outcome = handle_publish_batch(&ctx, batch(Some(SUB), &first, &[]), &mut counters).await;
    assert!(matches!(outcome, FrameOutcome::Continue));
    assert_eq!(batch_outcome(&mut rx), PublishBatchOutcome::Ok);

    let mixed = [
        entry(OWN_PORT, "durable", None)
            .parameters(room("kitchen"))
            .id_seed(Uuid::from_u128(0xa1)),
        entry(EPH, "before", None)
            .parameters(room("hall"))
            .id_seed(Uuid::from_u128(0xa2)),
        entry(EPH, "again", None)
            .parameters(room("hall"))
            .id_seed(held_seed),
        entry(EPH, "after", None)
            .parameters(room("hall"))
            .id_seed(Uuid::from_u128(0xa3)),
    ];
    let detail = violation_of(&ctx, &mixed).await;
    assert!(detail.contains("already names a message"), "{detail}");
    assert_eq!(bodies(&ctx, OWN_PORT).await, vec!["durable"]);
    assert_eq!(bodies(&ctx, EPH).await, vec!["first", "before"]);
}

/// A single `Publish` carries none of the members, so onto a channel whose
/// ports all declare parameters it fits no form; onto one where a port
/// declares none it lands.
#[tokio::test]
async fn a_single_publish_must_fit_a_parameterless_form() {
    let db = brenn_messaging_store::db::init_db_memory();
    let (ctx, _rx) = attach_ports(&db).await;
    let mut counters = SessionCounters::default();
    let outcome = handle_publish(
        &ctx,
        &mut wide_bucket(),
        request(OWN_PORT, Some(SUB), &"{}".into()),
        &mut counters,
    )
    .await;
    let FrameOutcome::Violation(detail) = outcome else {
        panic!("a parameterless publish onto a parameterized port must kill the connection");
    };
    assert!(detail.contains("fits no port"), "{detail}");
    assert!(bodies(&ctx, OWN_PORT).await.is_empty());

    let mut profile = port_profile();
    profile
        .port_forms
        .get_mut(&(Some(SUB.to_string()), OWN_PORT.to_string()))
        .expect("the fixture's port")
        .push(PortForm {
            parameters: BTreeSet::new(),
            typed: false,
        });
    let db = brenn_messaging_store::db::init_db_memory();
    let (ctx, mut rx) = attach_at_version(&db, profile, true, 64, PORT_BODY_CAP, 7).await;
    let outcome = handle_publish(
        &ctx,
        &mut wide_bucket(),
        request(OWN_PORT, Some(SUB), &"{}".into()),
        &mut counters,
    )
    .await;
    assert!(matches!(outcome, FrameOutcome::Continue));
    assert_eq!(published_outcome(&mut rx), PublishOutcome::Ok);
}
