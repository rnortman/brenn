//! The front door, driven against a real [`SurfacePage`] — real stores, a real
//! subscription plane, a real confined router carrying the surface's plane policy
//! and real outboxes — so a registration really subscribes and a frame is the one
//! that would go on the wire.
//!
//! What the passes below do with an input is covered where they live. What is
//! under test here is the routing: which pass one input reaches, and what the turn
//! says afterwards.

use brenn_attach_client::driver::flush_stamps;
use brenn_attach_client::publish::{FlushBatch, TimerChange};
use brenn_attach_client::router::{MessageStamp, Origin, ReleaseTimer, RouteOutcome, RouteRequest};
use brenn_attach_proto::{
    BatchEntry, ClientFrame, PublishBatchOutcome, PublishOutcome, SubscribeOutcome,
};
use brenn_envelope::grants::ProcessorContract;
use brenn_envelope::{GuestBody, MessageBody, Urgency};
use brenn_surface_contract::MOUNT_SYNC_PORT;
use brenn_surface_schema::bindings::BindingsDocument;
use brenn_surface_schema::telemetry::{InstanceReport, StatusCounters};
use brenn_surface_schema::{
    Binding, CONTROL_PLANE_VERSION, ComponentGrant, InstanceState, LOCAL_OVERLAY_STATE_CHANNEL,
    LinkState, LocalChannel, NoiseLevel, OverlayStateBody,
};
use uuid::Uuid;

use crate::activation::ActivationOutcome;
use crate::logic::KernelCore;
use crate::outbound::PublishStatus;
use crate::outbound::{PortPublish, resolve_output};
use crate::publish_buffer::PublishBuffer;
use crate::registry::BindingKey;
use crate::session::Event;
use crate::test_support::bindings as fixtures;
use crate::test_support::bindings::output;
use crate::test_support::pages;

use super::*;

const CONFIG: &str = "ephemeral:site.surface.bar.bindings";
const OUT: &str = "ephemeral:site.bar.out";
const IN: &str = "ephemeral:site.bar.in";
const NOTES: &str = "local:app/notes";
const EPOCH: Uuid = Uuid::from_u128(0x7011);
const NOW: Millis = Millis(1_000);
const NOW_MS: u64 = 1_000;

/// `p1` reads one wire channel and writes another; `p2` and chrome exist because
/// every surface document declares its cast.
///
/// `p1` also writes the page-local `NOTES` — read by `p2` one message at a time —
/// and the overlay plane it has no business writing, which is the one refusal a
/// single publish can produce. `reader_noise` is what a loss on `NOTES` costs
/// `p2`, and `notes_depth` decides where that loss happens: at depth 1 a second
/// publish evicts what the first left unread, while a deeper ring retains what
/// `p2`'s window cannot carry, so the loss is the window's own step-over.
fn doc_with(reader_noise: NoiseLevel, notes_depth: u64) -> BindingsDocument {
    fixtures::doc(
        vec![
            fixtures::component("p1"),
            fixtures::component("p2"),
            fixtures::component(fixtures::CHROME),
        ],
        vec![
            fixtures::subscription("p1", "in", IN, 2, 2),
            fixtures::subscription("p2", "in", IN, 2, 2),
            Binding {
                noise: reader_noise,
                ..fixtures::subscription("p2", "notes", NOTES, 1, 0)
            },
        ],
        vec![
            output("p1", "out", OUT),
            output("p1", "notes", NOTES),
            output("p1", "over", LOCAL_OVERLAY_STATE_CHANNEL),
        ],
        vec![
            fixtures::local(NOTES, notes_depth),
            fixtures::local(LOCAL_OVERLAY_STATE_CHANNEL, 1),
        ],
    )
}

fn doc() -> BindingsDocument {
    doc_with(NoiseLevel::Metered, 1)
}

fn fresh() -> SurfacePage {
    SurfacePage::new(CONFIG.to_string(), EPOCH)
}

/// A configured page: attached, `p1`/`p2`/chrome mounted, the document in force.
fn page() -> SurfacePage {
    page_with(&doc())
}

fn page_with(document: &BindingsDocument) -> SurfacePage {
    pages::configured_page(
        CONFIG,
        EPOCH,
        pages::facts(),
        &["p1", "p2", fixtures::CHROME],
        document,
        NOW,
    )
}

fn stamp(seed: u128) -> MessageStamp {
    MessageStamp {
        message_id: Uuid::from_u128(seed),
        publish_ts: chrono::DateTime::from_timestamp(0, 0).expect("a representable instant"),
    }
}

/// One publish command on `(instance, port)`, under its own envelope identity: a
/// confined store dedups by message id, so two publishes onto one channel must not
/// share a stamp.
fn publish_cmd(instance: &str, port: &str, body: &str, seed: u128) -> Input {
    Input::Command(Command::Publish {
        publish: PortPublish {
            instance: instance.to_string(),
            port: port.to_string(),
            body: body.to_string(),
            urgency: None,
            correlation: 7,
        },
        stamp: stamp(seed),
    })
}

/// One overlay-plane body naming its holder — a body only chrome may write.
fn overlay_body(holder: &str) -> String {
    serde_json::to_string(&OverlayStateBody {
        v: CONTROL_PLANE_VERSION,
        holder: Some(holder.to_string()),
        since_stamp: 0,
    })
    .expect("an overlay body serializes")
}

/// Park one of `p1`'s messages on the page-local channel it writes, so the page
/// holds a confined release deadline. Routed directly: what is under test is what
/// a *turn* does with the schedule, not how it got there.
fn park_notes(page: &mut SurfacePage, body: &str, release_at: u64, seed: u128) {
    let outcome = page.router.route(
        &mut page.stores,
        RouteRequest {
            channel: NOTES,
            origin: Origin::Sub("p1"),
            body: (body.to_string()).into(),
            stamp: stamp(seed),
            urgency: Urgency::Normal,
            deliver_after: Some(release_at),
            parameters: Default::default(),
        },
    );
    assert!(matches!(outcome, RouteOutcome::Parked { .. }));
}

/// Put one of `p1`'s flushes on the wire and have the peer meter it, so the
/// instance's outbox holds a blocked head the retry deadline is owed.
fn block_the_outbox(page: &mut SurfacePage) {
    let SurfacePage {
        connect, outbound, ..
    } = page;
    let bindings = connect
        .bindings()
        .expect("the fixture page has a document in force");
    let steps = outbound.flush(
        bindings,
        connect.facts(),
        "p1",
        FlushBatch {
            entries: vec![BatchEntry {
                channel: OUT.to_string(),
                body: "{}".into(),
                urgency: Urgency::Normal,
                deliver_after: None,
                attachments: Vec::new(),
                parameters: Default::default(),
                mqtt: None,
                id_seed: None,
            }],
            ops: Vec::new(),
        },
        NOW,
    );
    let [ClientFrame::PublishBatch { correlation, .. }] = &steps.frames[..] else {
        panic!("the flush went straight out: {steps:?}");
    };
    outbound
        .on_batch_result(*correlation, PublishBatchOutcome::RateLimited, NOW)
        .expect("the correlation is outstanding");
}

/// What `channel`'s store retains, oldest first.
fn retained(page: &SurfacePage, channel: &str) -> Vec<String> {
    page.stores
        .get(channel)
        .expect("the fixture hosts the channel")
        .retained()
        .map(|(envelope, _)| envelope.body.as_text().unwrap().to_owned())
        .collect()
}

/// One status command over `instances`, at a fixed uptime and with no counters.
fn status_cmd(instances: &[&str]) -> Input {
    Input::Command(Command::Status {
        instances: instances
            .iter()
            .map(|instance| InstanceReport {
                instance: (*instance).to_string(),
                kind: "protobar".to_string(),
                state: InstanceState::Mounted,
                reason: None,
                ports_attached: 2,
            })
            .collect(),
        uptime_secs: 42,
        counters: StatusCounters::default(),
    })
}

fn feed(page: &mut SurfacePage, input: Input) -> Vec<Effect> {
    on_input(page, input, NOW, NOW_MS)
}

fn events(effects: &[Effect]) -> Vec<&Event> {
    effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::EmitEvent(event) => Some(event),
            _ => None,
        })
        .collect()
}

fn frames(effects: &[Effect]) -> Vec<&ClientFrame> {
    effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::SendFrame(frame) => Some(frame),
            _ => None,
        })
        .collect()
}

/// An empty buffer, for a completion that published nothing.
fn empty_buffer() -> PublishBuffer {
    PublishBuffer::new(
        "p1",
        None,
        Default::default(),
        Default::default(),
        Default::default(),
        0,
        Default::default(),
    )
}

/// Put one publish of `p1`'s on the wire, so a `PublishResult` has a correlation
/// to settle. Composed through the outbound layer directly: what is under test is
/// where the *answer* lands, not how the publish was stated.
fn send_one_publish(page: &mut SurfacePage) {
    let SurfacePage {
        connect, outbound, ..
    } = page;
    let bindings = connect
        .bindings()
        .expect("the fixture page has a document in force");
    let out = resolve_output(bindings, "p1", "out", None).expect("the fixture binds p1/out");
    outbound.publish_port(
        out,
        PortPublish {
            instance: "p1".to_string(),
            port: "out".to_string(),
            body: "hi".to_string(),
            urgency: None,
            correlation: 7,
        },
    );
}

// ---------------------------------------------------------------------------
// The routing table
// ---------------------------------------------------------------------------

#[test]
fn a_connection_event_reaches_the_fold() {
    let mut page = page();
    let effects = feed(
        &mut page,
        Input::Conn(ConnEvent::Fatal {
            detail: "unreconcilable".to_string(),
        }),
    );
    assert!(matches!(events(&effects).as_slice(), [Event::Fatal { .. }]));
}

#[test]
fn an_attachment_coming_up_subscribes_the_config_channel_and_announces_nothing() {
    let mut page = fresh();
    let effects = feed(&mut page, Input::Conn(ConnEvent::Attached(pages::facts())));
    assert!(events(&effects).is_empty());
    assert!(matches!(
        frames(&effects).as_slice(),
        [
            ClientFrame::Subscribe {
                channel,
                resume: None,
                ..
            },
        ] if channel == CONFIG
    ));
}

#[test]
fn a_routed_frame_reaches_the_inbound_pass() {
    let mut page = page();
    send_one_publish(&mut page);
    let effects = feed(
        &mut page,
        Input::Frame(ServerFrame::PublishResult {
            correlation: Some(0),
            outcome: PublishOutcome::Ok,
        }),
    );
    assert!(matches!(
        events(&effects).as_slice(),
        [Event::PublishResult {
            correlation: 7,
            status: PublishStatus::Ok,
            ..
        }]
    ));
}

#[test]
fn a_subscribe_result_settles_the_channel_it_names() {
    let mut page = page();
    let effects = feed(
        &mut page,
        Input::Frame(ServerFrame::SubscribeResult {
            channel: IN.to_string(),
            outcome: SubscribeOutcome::Ok,
            replay_count: 0,
            gap: None,
        }),
    );
    assert!(effects.is_empty());
    assert!(page.subs.is_active(IN));
}

#[test]
fn a_command_reaches_its_pass_and_answers_the_caller_that_asked() {
    let mut page = page();
    let effects = feed(
        &mut page,
        Input::Command(Command::Publish {
            publish: PortPublish {
                instance: "p1".to_string(),
                port: "nowhere".to_string(),
                body: "hi".to_string(),
                urgency: None,
                correlation: 3,
            },
            stamp: MessageStamp {
                message_id: Uuid::from_u128(0x9),
                publish_ts: chrono::DateTime::from_timestamp(0, 0)
                    .expect("a representable instant"),
            },
        }),
    );
    assert!(matches!(
        events(&effects).as_slice(),
        [Event::PublishResult {
            correlation: 3,
            status: PublishStatus::UnboundPort,
            ..
        }]
    ));
}

#[test]
fn a_close_is_asked_for_before_the_callers_it_stranded_are_answered() {
    let mut page = page();
    send_one_publish(&mut page);
    let effects = feed(&mut page, Input::Command(Command::Close));
    assert!(matches!(
        effects.as_slice(),
        [
            Effect::Close,
            Effect::EmitEvent(Event::PublishResult {
                correlation: 7,
                status: PublishStatus::ConnectionLost,
                ..
            }),
            ..
        ]
    ));
}

#[test]
fn an_unreconcilable_frame_asks_the_connection_to_go_fatal() {
    let mut page = page();
    let effects = feed(
        &mut page,
        Input::Frame(ServerFrame::PublishResult {
            correlation: Some(41),
            outcome: PublishOutcome::Ok,
        }),
    );
    assert!(matches!(effects.as_slice(), [Effect::GoFatal { .. }]));
}

#[test]
fn a_host_fatal_takes_the_same_path_as_any_other() {
    let mut page = page();
    let effects = feed(
        &mut page,
        Input::HostFatal {
            detail: "clock before the epoch".to_string(),
        },
    );
    assert_eq!(
        effects,
        vec![Effect::GoFatal {
            detail: "clock before the epoch".to_string()
        }]
    );
}

#[test]
fn the_retry_deadline_reaches_the_outboxes() {
    let mut page = page();
    block_the_outbox(&mut page);
    let effects = feed(&mut page, Input::RetryDue);
    assert!(
        matches!(
            frames(&effects).as_slice(),
            [ClientFrame::PublishBatch { attribution, .. }] if attribution.as_deref() == Some("p1")
        ),
        "the blocked head is offered again: {effects:?}"
    );
}

#[test]
fn a_retry_fire_with_nothing_blocked_produces_nothing() {
    let mut page = page();
    let effects = feed(&mut page, Input::RetryDue);
    assert!(effects.is_empty());
}

/// The release pass, positively: what is due at the fire enters retention, wakes
/// the readers of its channel, and charges whoever it evicted — a release is an
/// ordinary arrival.
#[test]
fn a_release_fire_takes_what_is_due_into_retention_and_charges_the_ladder() {
    let mut page = page();
    // One message already retained and unread by `p2`, and one parked behind it:
    // releasing the second is what pushes the first past `p2`'s position.
    feed(&mut page, publish_cmd("p1", "notes", "first", 0x901));
    park_notes(&mut page, "second", NOW_MS + 5_000, 0x902);

    let effects = on_input(&mut page, Input::ReleaseDue, NOW, NOW_MS + 5_000);

    assert_eq!(
        retained(&page, NOTES),
        vec!["second".to_string()],
        "the depth-1 channel keeps the newest of the two it released"
    );
    assert!(
        page.stores
            .get(NOTES)
            .expect("the fixture hosts the page-local channel")
            .has_deliverable(&BindingKey::new("p2", "notes"))
    );
    assert_eq!(
        page.schedules.metered_drops("p2", "notes"),
        1,
        "the release evicted what p2 had not been served: {effects:?}"
    );
}

/// The clock the release is judged against is the one read *at the fire*, not the
/// deadline that armed it: a timer that fires early releases nothing, and says so
/// by leaving the deadline stated.
#[test]
fn a_release_fire_before_anything_is_due_releases_nothing() {
    let mut page = page();
    park_notes(&mut page, "later", NOW_MS + 5_000, 0x903);

    let effects = on_input(&mut page, Input::ReleaseDue, NOW, NOW_MS + 1);

    assert!(retained(&page, NOTES).is_empty());
    assert_eq!(
        effects,
        vec![Effect::SetReleaseWakeup(ReleaseTimer::Arm(NOW_MS + 5_000))]
    );
}

#[test]
fn a_release_fire_with_nothing_due_is_not_an_error() {
    let mut page = page();
    let effects = feed(&mut page, Input::ReleaseDue);
    assert!(effects.is_empty());
}

/// The restatement every turn ends with, whatever the input was. Asserted
/// positively, because its absence is exactly what a turn that moved no schedule
/// also produces — so only a turn that *did* move one tells the two apart.
#[test]
fn every_turn_ends_by_stating_the_release_deadline() {
    let mut page = page();
    park_notes(&mut page, "later", NOW_MS + 5_000, 0x904);

    // An input whose own pass touches no schedule at all: the deadline is stated
    // by the fold that closes the turn, not by the pass that ran in it.
    let effects = feed(&mut page, Input::RetryDue);

    assert_eq!(
        effects,
        vec![Effect::SetReleaseWakeup(ReleaseTimer::Arm(NOW_MS + 5_000))]
    );
}

#[test]
fn a_turn_that_moves_no_schedule_states_no_release_deadline() {
    let mut page = page();
    let effects = feed(&mut page, Input::RetryDue);
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::SetReleaseWakeup(_)))
    );
}

/// The refusal reaches the log before the bare status reaches the publisher —
/// ordering the fold documents and the only thing that says which rule was broken,
/// since a plane's status enum carries no reason.
#[test]
fn a_refused_confined_publish_is_diagnosed_before_its_publisher_is_answered() {
    let mut page = page();
    let effects = feed(
        &mut page,
        publish_cmd("p1", "over", &overlay_body("p1"), 0x905),
    );

    match events(&effects).as_slice() {
        [
            Event::PlaneRefused {
                instance,
                port,
                channel,
                reason,
            },
            Event::PublishResult {
                status: PublishStatus::Refused,
                ..
            },
        ] => {
            assert_eq!((instance.as_str(), port.as_str()), ("p1", "over"));
            assert_eq!(channel, LOCAL_OVERLAY_STATE_CHANNEL);
            assert!(reason.contains("chrome"), "{reason}");
        }
        other => panic!("the reason is reported ahead of the status: {other:?}"),
    }
}

/// A status document that contradicts the wiring it was assembled from is this
/// build disagreeing with itself, so the fold takes the attachment fatal rather
/// than dropping the diagnosis on the floor.
#[test]
fn a_status_that_contradicts_the_wiring_takes_the_attachment_fatal() {
    let mut page = page();
    let effects = feed(&mut page, status_cmd(&["stranger"]));
    let [Effect::GoFatal { detail }] = effects.as_slice() else {
        panic!("the contradiction is the caller's fatal: {effects:?}");
    };
    assert!(detail.contains("stranger"), "{detail}");
}

/// A `fatal`-rung loss a command's own publish caused: the kill announcement is
/// not the end of it — the fold enacts the kill and says so, on the page as a
/// toast and to the operator as an alert.
#[test]
fn a_fatal_loss_a_command_caused_kills_its_instance_and_says_so() {
    let mut page = page_with(&doc_with(NoiseLevel::Fatal, 1));
    feed(&mut page, publish_cmd("p1", "notes", "first", 0x906));
    let effects = feed(&mut page, publish_cmd("p1", "notes", "second", 0x907));

    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::SendFrame(ClientFrame::Alert { .. }))),
        "the operator is paged: {effects:?}"
    );
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::PublishControl { .. })),
        "and the page says it too: {effects:?}"
    );
    assert!(
        events(&effects).iter().any(
            |event| matches!(event, Event::InstanceFailed { instance, .. } if instance == "p2")
        ),
        "the victim is the reader that lost the message, not the publisher: {effects:?}"
    );
    assert!(page.registrations.is_failed("p2"));
}

/// The outboxes' answer to a close: the retry deadline dies with the wire it was
/// armed against, rather than firing into a page with no attachment.
#[test]
fn a_close_disarms_the_retry_deadline_a_blocked_head_armed() {
    let mut page = page();
    block_the_outbox(&mut page);
    let effects = feed(&mut page, Input::Command(Command::Close));
    assert!(
        effects.contains(&Effect::SetRetryWakeup(TimerChange::Disarm)),
        "{effects:?}"
    );
}

#[test]
fn a_completion_for_an_unmounted_instance_is_absorbed() {
    let mut page = page();
    let effects = feed(
        &mut page,
        Input::ActivationDone(Box::new(Completed {
            instance: "gone".to_string(),
            generation: 0,
            outcome: ActivationOutcome::Ok(None),
            buffer: empty_buffer(),
            stamps: Vec::new(),
        })),
    );
    assert!(effects.is_empty());
}

#[test]
fn a_trapped_completion_takes_its_instance_terminal() {
    let mut page = page();
    let generation = page
        .registrations
        .generation("p1")
        .expect("the fixture mounted p1");
    let effects = feed(
        &mut page,
        Input::ActivationDone(Box::new(Completed {
            instance: "p1".to_string(),
            generation,
            outcome: ActivationOutcome::Trap("it panicked".to_string()),
            buffer: empty_buffer(),
            stamps: Vec::new(),
        })),
    );
    assert!(matches!(
        events(&effects).as_slice(),
        [
            Event::ActivationFailed { instance, .. },
            Event::InstanceFailed { instance: terminal, .. }
        ] if instance == "p1" && terminal == "p1"
    ));
    assert!(page.registrations.is_failed("p1"));
}

// ---------------------------------------------------------------------------
// The activation entries' lifecycle
// ---------------------------------------------------------------------------

#[test]
fn a_registration_before_the_first_document_subscribes_nothing() {
    let mut page = fresh();
    let effects = feed(
        &mut page,
        Input::ActivationRegistered {
            instance: "p1".to_string(),
            contract: ProcessorContract::V0_1,
        },
    );
    assert!(effects.is_empty());
    assert!(page.registrations.is_registered("p1"));
    assert!(page.schedules.is_tracked("p1"));
    assert!(!page.outbound.is_registered("p1"));
}

#[test]
fn a_registration_under_a_document_subscribes_and_opens_an_outbox() {
    let mut page = pages::attached_page(CONFIG, EPOCH, pages::facts());
    page.apply_config(&doc().to_body(), NOW)
        .expect("the fixture document applies");
    let effects = feed(
        &mut page,
        Input::ActivationRegistered {
            instance: "p1".to_string(),
            contract: ProcessorContract::V0_1,
        },
    );
    assert!(matches!(
        frames(&effects).as_slice(),
        [ClientFrame::Subscribe { channel, .. }] if channel == IN
    ));
    assert!(page.outbound.is_registered("p1"));
    assert!(page.schedules.is_tracked("p1"));
}

#[test]
fn an_instance_no_document_declares_gets_no_outbox() {
    let mut page = page();
    let effects = feed(
        &mut page,
        Input::ActivationRegistered {
            instance: "stranger".to_string(),
            contract: ProcessorContract::V0_1,
        },
    );
    assert!(effects.is_empty());
    assert!(page.registrations.is_registered("stranger"));
    assert!(!page.outbound.is_registered("stranger"));
}

#[test]
fn an_unmount_unsubscribes_and_closes_the_outbox() {
    let mut page = page();
    // The subscription has to be acknowledged before an `Unsubscribe` is
    // composable: the plane defers one for a `Subscribe` the peer has not answered
    // yet.
    page.subs
        .on_subscribe_result(IN, SubscribeOutcome::Ok, 0, None)
        .expect("the fixture's one application channel is pending");
    feed(
        &mut page,
        Input::ActivationDeregistered {
            instance: "p2".to_string(),
        },
    );
    let effects = feed(
        &mut page,
        Input::ActivationDeregistered {
            instance: "p1".to_string(),
        },
    );
    assert!(matches!(
        frames(&effects).as_slice(),
        [ClientFrame::Unsubscribe { channel }] if channel == IN
    ));
    assert!(!page.registrations.is_registered("p1"));
    assert!(!page.schedules.is_tracked("p1"));
    assert!(!page.outbound.is_registered("p1"));
}

#[test]
fn an_unmount_leaves_a_subscription_a_sibling_still_holds() {
    let mut page = page();
    page.subs
        .on_subscribe_result(IN, SubscribeOutcome::Ok, 0, None)
        .expect("the fixture's one application channel is pending");
    let effects = feed(
        &mut page,
        Input::ActivationDeregistered {
            instance: "p2".to_string(),
        },
    );
    assert!(frames(&effects).is_empty());
    assert!(page.subs.is_active(IN));
}

#[test]
#[should_panic(expected = "registered twice")]
fn registering_one_instance_twice_is_a_bug() {
    let mut page = page();
    feed(
        &mut page,
        Input::ActivationRegistered {
            instance: "p1".to_string(),
            contract: ProcessorContract::V0_1,
        },
    );
}

#[test]
#[should_panic(expected = "deregistration of unregistered instance")]
fn unmounting_an_instance_that_never_registered_is_a_bug() {
    let mut page = page();
    feed(
        &mut page,
        Input::ActivationDeregistered {
            instance: "stranger".to_string(),
        },
    );
}

// ---------------------------------------------------------------------------
// The dispatch pass
// ---------------------------------------------------------------------------

#[test]
fn a_page_owed_nothing_dispatches_nothing() {
    let mut page = page();
    let (ready, effects) = dispatch(&mut page, NOW, NOW_MS);
    assert!(ready.is_none());
    assert!(effects.is_empty(), "{effects:?}");
}

/// The assembly is handed over whole and its instance is left in flight, so the
/// caller owes exactly one completion for it and a second ask answers nothing.
#[test]
fn a_ready_instance_is_handed_over_in_flight() {
    let mut page = page();
    feed(&mut page, publish_cmd("p1", "notes", "one", 0x9a1));

    let (ready, effects) = dispatch(&mut page, NOW, NOW_MS);
    let ready = ready.expect("p2 reads what p1 just wrote");
    assert_eq!(ready.instance, "p2");
    let notes = ready
        .activation
        .ports
        .iter()
        .find(|window| window.port == "notes")
        .expect("p2 binds the page-local channel");
    assert_eq!(
        notes
            .new_envelopes()
            .iter()
            .map(|envelope| envelope.body.as_text().unwrap().to_owned())
            .collect::<Vec<_>>(),
        ["one"]
    );
    assert!(
        effects.is_empty(),
        "a quiet window says nothing: {effects:?}"
    );

    let (again, _) = dispatch(&mut page, NOW, NOW_MS);
    assert!(again.is_none(), "the instance is in flight");
}

// ---------------------------------------------------------------------------
// The sync door
// ---------------------------------------------------------------------------

/// One sync request at the fixture's instant, under its own envelope identity —
/// a native caller's, so nobody is on the stack above it.
fn sync(
    page: &mut SurfacePage,
    instance: &str,
    port: &str,
    body: &str,
) -> (SyncDispatch, Vec<Effect>) {
    sync_chained(page, instance, port, body, &[])
}

/// The same request raised from inside `chain`'s innermost activation — what a
/// component's `call` carries.
fn sync_chained(
    page: &mut SurfacePage,
    instance: &str,
    port: &str,
    body: &str,
    chain: &[String],
) -> (SyncDispatch, Vec<Effect>) {
    dispatch_sync(
        page,
        SyncCall {
            instance,
            port,
            body: &MessageBody::text(body),
            chain,
        },
        stamp(0x59c),
        NOW,
        NOW_MS,
    )
}

fn chain_of(callers: &[&str]) -> Vec<String> {
    callers.iter().map(|c| (*c).to_string()).collect()
}

fn refusal(answer: SyncDispatch) -> SyncRefusal {
    match answer {
        SyncDispatch::Refused(refusal) => refusal,
        other => panic!("the request was admitted: {other:?}"),
    }
}

fn admitted(answer: SyncDispatch) -> ReadyActivation {
    match answer {
        SyncDispatch::Ready(ready) => *ready,
        other => panic!("the request was not admitted: {other:?}"),
    }
}

/// A request body the target's contract cannot read is refused before anything
/// is assembled: the target does not run, so it is not in flight and is owed
/// nothing. A typed text request is not refused — the target reads its text.
#[test]
fn a_non_text_request_to_a_string_contract_target_is_refused_before_assembly() {
    let mut page = page();
    let bytes = MessageBody::from_parts(Some("application/octet-stream"), &[0xff, 0x00])
        .expect("a byte body builds");
    let (answer, _) = dispatch_sync(
        &mut page,
        SyncCall {
            instance: "p2",
            port: "ack",
            body: &bytes,
            chain: &[],
        },
        stamp(0x5a1),
        NOW,
        NOW_MS,
    );
    assert_eq!(refusal(answer), SyncRefusal::TextOnlyTarget);
    assert!(!page.schedules.in_flight("p2"), "the target did not run");

    let typed = MessageBody::from_parts(Some("text/csv"), b"a,b").expect("typed text builds");
    let (answer, _) = dispatch_sync(
        &mut page,
        SyncCall {
            instance: "p2",
            port: "ack",
            body: &typed,
            chain: &[],
        },
        stamp(0x5a2),
        NOW,
        NOW_MS,
    );
    let ready = admitted(answer);
    let lowered = ready.activation.lower_v0_1();
    let request = lowered.ports.last().expect("the request window");
    assert!(request.envelopes[0].contains(r#""body":"a,b""#));
}

/// The whole point of "not something special": the handler sees its full normal
/// worldview — every bound input port windowed, positions advanced, the deferred
/// snapshot present — plus the request, as one more ordinary window on a port only
/// this activation carries.
#[test]
fn a_sync_activation_carries_the_full_worldview_and_the_request() {
    let mut page = page();
    feed(&mut page, publish_cmd("p1", "notes", "queued", 0x9c1));

    let (answer, effects) = sync(&mut page, "p2", "ack", "{\"kind\":\"dismiss\"}");
    let ready = admitted(answer);
    assert!(
        effects.is_empty(),
        "a quiet assembly says nothing: {effects:?}"
    );
    assert_eq!(ready.instance, "p2");
    assert_eq!(ready.activation.sync.as_deref(), Some("ack"));
    assert_eq!(ready.activation.now, Some(NOW_MS));
    // Every bound port, in wiring order, then the request last.
    assert_eq!(
        ready
            .activation
            .ports
            .iter()
            .map(|window| window.port.as_str())
            .collect::<Vec<_>>(),
        ["in", "notes", "ack"]
    );
    // The queued input is served by this activation, not held back for a later
    // async one: the handler's worldview is the real one.
    let notes = &ready.activation.ports[1];
    assert_eq!(
        notes
            .new_envelopes()
            .iter()
            .map(|envelope| envelope.body.as_text().unwrap().to_owned())
            .collect::<Vec<_>>(),
        ["queued"]
    );

    let request = &ready.activation.ports[2];
    assert_eq!(request.new_from, 0, "a sync port has no context");
    assert_eq!(request.dropped, 0, "a sync port has no position to pass");
    let [envelope] = &request.envelopes[..] else {
        panic!("a sync window is exactly the one live request: {request:?}");
    };
    assert_eq!(envelope.channel, "local:brenn/sync/ack");
    assert_eq!(envelope.envelope_type, brenn_envelope::ChannelScheme::Local);
    assert_eq!(envelope.sender, "p2");
    assert_eq!(envelope.source, "p2");
    assert_eq!(envelope.body.as_text(), Some("{\"kind\":\"dismiss\"}"));
    assert_eq!(envelope.urgency, Urgency::Normal);
    assert_eq!(envelope.message_id, stamp(0x59c).message_id);
    assert_eq!(envelope.deliver_after, None);
}

/// A sync assembly is a delivery: it advances the positions it served, so the
/// instance stops being ready and nothing follows it with an empty activation.
#[test]
fn a_sync_drain_leaves_no_follow_up_async_activation() {
    let mut page = page();
    feed(&mut page, publish_cmd("p1", "notes", "queued", 0x9c2));
    let ready = admitted(sync(&mut page, "p2", "ack", "{}").0);
    feed(
        &mut page,
        Input::ActivationDone(Box::new(Completed {
            instance: ready.instance,
            generation: ready.generation,
            outcome: ActivationOutcome::Ok(None),
            buffer: ready.buffer,
            stamps: Vec::new(),
        })),
    );

    let (again, _) = dispatch(&mut page, NOW, NOW_MS);
    assert!(again.is_none(), "the sync activation already served it");
}

/// Err consumes here exactly as it does on the async path: the positions advanced
/// at assembly, so a failed sync activation is never re-driven and what it saw
/// comes back only as retained context.
#[test]
fn a_sync_activation_that_errs_still_consumed_its_input() {
    let mut page = page();
    feed(&mut page, publish_cmd("p1", "notes", "queued", 0x9c3));
    let ready = admitted(sync(&mut page, "p2", "ack", "{}").0);
    feed(
        &mut page,
        Input::ActivationDone(Box::new(Completed {
            instance: ready.instance,
            generation: ready.generation,
            outcome: ActivationOutcome::Err(brenn_surface_contract::ActivationError {
                message: "no".to_string(),
            }),
            buffer: ready.buffer,
            stamps: Vec::new(),
        })),
    );

    let (again, _) = dispatch(&mut page, NOW, NOW_MS);
    assert!(again.is_none(), "an err does not redeliver");
    assert_eq!(
        retained(&page, NOTES),
        ["queued"],
        "retention is the recovery"
    );
}

/// The reply rides the ok and changes nothing about the flush: a sync activation's
/// buffer commits on ok and is discarded on err, verbatim the async rules.
#[test]
fn a_sync_reply_commits_the_buffer_and_an_err_discards_it() {
    let mut page = page();
    let mut ready = admitted(sync(&mut page, "p1", "ack", "{}").0);
    ready
        .buffer
        .publish(
            "notes",
            brenn_envelope::GuestBody::Text("from the gesture".to_string()),
        )
        .expect("p1 binds the page-local channel");
    feed(
        &mut page,
        Input::ActivationDone(Box::new(Completed {
            instance: ready.instance,
            generation: ready.generation,
            outcome: ActivationOutcome::Ok(Some(GuestBody::Text("{\"cancel\":true}".to_string()))),
            buffer: ready.buffer,
            stamps: vec![stamp(0x9c4)],
        })),
    );
    assert_eq!(retained(&page, NOTES), ["from the gesture"]);

    let mut ready = admitted(sync(&mut page, "p1", "ack", "{}").0);
    ready
        .buffer
        .publish(
            "notes",
            brenn_envelope::GuestBody::Text("never routed".to_string()),
        )
        .expect("p1 binds the page-local channel");
    feed(
        &mut page,
        Input::ActivationDone(Box::new(Completed {
            instance: ready.instance,
            generation: ready.generation,
            outcome: ActivationOutcome::Err(brenn_surface_contract::ActivationError {
                message: "no".to_string(),
            }),
            buffer: ready.buffer,
            stamps: vec![stamp(0x9c5)],
        })),
    );
    assert_eq!(retained(&page, NOTES), ["from the gesture"]);
}

/// The request is one new envelope and draws exactly the grant one new envelope
/// draws — no special budget rule survives for gestures. Read off the unspent
/// carry of an activation that published nothing, which is the seeded bucket.
#[test]
fn the_request_draws_the_ordinary_per_envelope_grant() {
    let mut page = page();
    let ready = admitted(sync(&mut page, "p1", "ack", "{}").0);
    let carry = ready.buffer.into_carry();
    let expected = brenn_budget::seed_sink_budget(
        0,
        brenn_budget::SinkBudget {
            fill_mt: 1_000,
            capacity_mt: 4_000,
        },
        brenn_budget::grant_input_mt([(brenn_budget::MILLITOKENS_PER_PUBLISH, 1)]),
    );
    assert_eq!(carry.get("notes"), Some(&expected));
}

/// An entry is on the stack iff an activation is in flight, so a request arriving
/// then came from inside one — a component dispatching an event at itself or at a
/// sibling mid-activation. Refused whichever instance is running.
///
/// Each refusal is checked for an empty effect list, here and in the four below:
/// the door drops a refusal's effects rather than waking the loop for them, so a
/// refusal that ever stated something — a moved release deadline is the one that
/// would silently freeze every parked schedule on the page — must be caught here.
#[test]
fn a_request_during_any_activation_is_refused_as_re_entrant() {
    let mut page = page();
    feed(&mut page, publish_cmd("p1", "notes", "queued", 0x9c6));
    let (in_flight, _) = dispatch(&mut page, NOW, NOW_MS);
    assert!(in_flight.is_some(), "p2 reads what p1 wrote");

    let (own, effects) = sync(&mut page, "p1", "ack", "{}");
    assert_eq!(refusal(own), SyncRefusal::ReEntrant);
    assert!(effects.is_empty(), "{effects:?}");
    let (sibling, effects) = sync(&mut page, "p2", "ack", "{}");
    assert_eq!(refusal(sibling), SyncRefusal::ReEntrant);
    assert!(effects.is_empty(), "{effects:?}");
}

/// A chained request is the caller's own stack asking, so the page-wide rule is
/// the wrong one: the caller being in flight is what a call *is*. Only the target
/// is asked about.
#[test]
fn a_chained_request_is_judged_against_its_target_and_not_the_page() {
    let mut page = page();
    feed(&mut page, publish_cmd("p1", "notes", "queued", 0x9c6));
    let (in_flight, _) = dispatch(&mut page, NOW, NOW_MS);
    let caller = in_flight.expect("p2 reads what p1 wrote").instance;
    assert_eq!(caller, "p2", "the fixture's reader is the one in flight");

    let (answer, _) = sync_chained(&mut page, "p1", "ack", "{}", &chain_of(&["p2"]));
    let ready = admitted(answer);
    assert_eq!(ready.instance, "p1");
    assert!(
        ready
            .activation
            .ports
            .iter()
            .any(|window| window.port == "ack"),
        "the request rides in as its own window: {:?}",
        ready.activation.ports
    );
}

/// The target being in flight is still a refusal, in the facility's own word. The
/// page cannot reach it — one thread means the only way a target runs while its
/// caller does is that it is in the caller's chain, which panics above — so this
/// drives the gate directly.
#[test]
fn a_chained_request_to_an_in_flight_target_is_refused_as_re_entrant() {
    let mut page = page();
    feed(&mut page, publish_cmd("p1", "notes", "queued", 0x9c7));
    let (in_flight, _) = dispatch(&mut page, NOW, NOW_MS);
    assert_eq!(
        in_flight.expect("p2 reads what p1 wrote").instance,
        "p2",
        "the fixture's reader is the one in flight"
    );

    let (answer, effects) = sync_chained(&mut page, "p2", "ack", "{}", &chain_of(&["p1"]));
    assert_eq!(refusal(answer), SyncRefusal::ReEntrant);
    assert!(effects.is_empty(), "{effects:?}");
}

/// The document is the only source of call wiring and it refused cycles, so a
/// target that finds itself in its own caller's chain means the compiler and the
/// kernel disagree about the graph.
#[test]
#[should_panic(expected = "acyclicity check was bypassed")]
fn a_chained_request_to_an_instance_already_in_the_chain_panics() {
    let mut page = page();
    sync_chained(&mut page, "p1", "ack", "{}", &chain_of(&["p1", "p2"]));
}

#[test]
fn a_request_from_an_instance_the_page_does_not_hold_is_refused() {
    let mut page = page();
    let (answer, effects) = sync(&mut page, "stranger", "ack", "{}");
    assert_eq!(refusal(answer), SyncRefusal::Unregistered);
    assert!(effects.is_empty(), "{effects:?}");
}

#[test]
fn a_request_from_a_terminal_instance_is_refused() {
    let mut page = page();
    let generation = page
        .registrations
        .generation("p1")
        .expect("the fixture mounted p1");
    feed(
        &mut page,
        Input::ActivationDone(Box::new(Completed {
            instance: "p1".to_string(),
            generation,
            outcome: ActivationOutcome::Trap("it panicked".to_string()),
            buffer: empty_buffer(),
            stamps: Vec::new(),
        })),
    );
    let (answer, effects) = sync(&mut page, "p1", "ack", "{}");
    assert_eq!(refusal(answer), SyncRefusal::Failed);
    assert!(effects.is_empty(), "{effects:?}");
}

/// Registration is admitted before the page's first document, so an instance can
/// hold an entry with no wiring to window against. There is nothing to assemble.
#[test]
fn a_request_before_any_document_is_refused() {
    let mut page = fresh();
    pages::mount(&mut page, &["p1"]);
    let (answer, effects) = sync(&mut page, "p1", "ack", "{}");
    assert_eq!(refusal(answer), SyncRefusal::Unwired);
    assert!(effects.is_empty(), "{effects:?}");
}

/// Nothing is assembled and nothing is left in flight by a refusal, so the page is
/// exactly where it was and the next request is judged on its own merits.
#[test]
fn a_refusal_leaves_the_page_untouched() {
    let mut page = page();
    let (answer, effects) = sync(&mut page, "stranger", "ack", "{}");
    assert!(matches!(answer, SyncDispatch::Refused(_)));
    assert!(effects.is_empty(), "{effects:?}");
    assert!(!page.schedules.any_in_flight());
    assert!(matches!(
        sync(&mut page, "p1", "ack", "{}").0,
        SyncDispatch::Ready(_)
    ));
}

/// The assembly's own `fatal` rung, on the sync path: the instance is terminal
/// before any entry could run. The caller is blocked on an answer, so this comes
/// back as its own outcome rather than the async pass's silent skip — and no
/// completion is owed, because nothing is in flight.
#[test]
fn a_fatal_window_at_sync_assembly_kills_before_the_entry_runs() {
    let mut page = page_with(&doc_with(NoiseLevel::Fatal, 4));
    for (nth, seed) in [0x9d1, 0x9d2, 0x9d3].into_iter().enumerate() {
        feed(
            &mut page,
            publish_cmd("p1", "notes", &nth.to_string(), seed),
        );
    }

    let (answer, effects) = sync(&mut page, "p2", "ack", "{}");
    assert!(matches!(answer, SyncDispatch::Killed), "{answer:?}");
    assert!(
        events(&effects).iter().any(
            |event| matches!(event, Event::InstanceFailed { instance, .. } if instance == "p2")
        ),
        "{effects:?}"
    );
    assert!(page.registrations.is_failed("p2"));
    assert!(
        !page.schedules.any_in_flight(),
        "nothing is owed a completion"
    );
}

/// The window's own `fatal` rung: the assembly happened, but the instance is
/// terminal before its entry could run — so nothing is handed over, and the kill
/// and its announcement are in the effects.
#[test]
fn a_fatal_window_at_assembly_kills_before_the_entry_runs() {
    let mut page = page_with(&doc_with(NoiseLevel::Fatal, 4));
    for (nth, seed) in [0x9b1, 0x9b2, 0x9b3].into_iter().enumerate() {
        feed(
            &mut page,
            publish_cmd("p1", "notes", &nth.to_string(), seed),
        );
    }

    let (ready, effects) = dispatch(&mut page, NOW, NOW_MS);
    assert!(ready.is_none(), "there is nothing left to deliver to");
    assert!(
        events(&effects).iter().any(
            |event| matches!(event, Event::InstanceFailed { instance, .. } if instance == "p2")
        ),
        "{effects:?}"
    );
    assert!(page.registrations.is_failed("p2"));
}

// ---------------------------------------------------------------------------
// The mount activation
// ---------------------------------------------------------------------------

/// A page whose mounts still owe their guaranteed first activation — the state
/// [`page`] deliberately starts past.
fn mounting() -> SurfacePage {
    pages::mounting_page(
        CONFIG,
        EPOCH,
        pages::facts(),
        &["p1", "p2", fixtures::CHROME],
        &doc(),
        NOW,
    )
}

/// Take the whole ready set one activation at a time, completing each ok, and
/// answer which instance each was for and what its windows carried.
fn drain(page: &mut SurfacePage) -> Vec<(String, Vec<String>)> {
    let mut taken = Vec::new();
    // Bounded rather than `while`: a page that keeps answering ready is the bug
    // this helper would otherwise hang on.
    for _ in 0..16 {
        let (ready, _) = dispatch(page, NOW, NOW_MS);
        let Some(ready) = ready else { return taken };
        let bodies = ready
            .activation
            .ports
            .iter()
            .flat_map(|window| window.new_envelopes())
            .map(|envelope| envelope.body.as_text().unwrap().to_owned())
            .collect();
        taken.push((ready.instance.clone(), bodies));
        feed(
            page,
            Input::ActivationDone(Box::new(Completed {
                instance: ready.instance,
                generation: ready.generation,
                outcome: ActivationOutcome::Ok(None),
                buffer: ready.buffer,
                stamps: Vec::new(),
            })),
        );
    }
    panic!("the page never stopped being ready: {taken:?}");
}

/// The guarantee itself. Every mount gets exactly one activation with nothing to
/// deliver, which is the one place the empty-activation elision does not apply —
/// and it is not followed by a second one.
#[test]
fn every_mount_gets_exactly_one_activation_with_empty_windows() {
    let mut page = mounting();
    let taken = drain(&mut page);
    assert_eq!(
        taken,
        vec![
            (fixtures::CHROME.to_string(), Vec::new()),
            ("p1".to_string(), Vec::new()),
            ("p2".to_string(), Vec::new()),
        ],
        "one per mount, all-empty, and nothing after them"
    );
}

/// The debt is incurred by the document, not by the registration: an instance that
/// mounted before the page's first bindings document is owed its activation from
/// the moment there is wiring to window against, and not one instant earlier.
#[test]
fn a_mount_before_the_first_document_owes_nothing_until_one_lands() {
    let mut page = pages::attached_page(CONFIG, EPOCH, pages::facts());
    pages::mount(&mut page, &["p1", "p2", fixtures::CHROME]);
    assert!(
        !page.schedules.owes_mount_activation("p1"),
        "there is no wiring to window against"
    );
    let (ready, _) = dispatch(&mut page, NOW, NOW_MS);
    assert!(ready.is_none());

    page.apply_config(&doc().to_body(), NOW)
        .expect("the fixture document applies");
    assert!(page.schedules.owes_mount_activation("p1"));
    assert_eq!(drain(&mut page).len(), 3);
}

/// A mount whose channels already hold history gets an ordinary first activation
/// rather than an extra empty one: the guarantee is *an* activation, and the
/// retained replay is one.
#[test]
fn a_mount_with_history_gets_it_as_its_first_activation() {
    let mut page = mounting();
    feed(&mut page, publish_cmd("p1", "notes", "already here", 0x9e1));

    let taken = drain(&mut page);
    assert_eq!(
        taken,
        vec![
            (fixtures::CHROME.to_string(), Vec::new()),
            ("p1".to_string(), Vec::new()),
            ("p2".to_string(), vec!["already here".to_string()]),
        ],
        "p2's one activation carries the history; no empty one precedes or follows it"
    );
}

/// A sync activation settles the debt too. The guarantee is one activation per
/// mount, not one of a particular flavor, and a component that has run has had its
/// chance to schedule.
#[test]
fn a_sync_activation_settles_the_mount_debt() {
    let mut page = mounting();
    let ready = admitted(sync(&mut page, "p1", "ack", "{}").0);
    assert!(!page.schedules.owes_mount_activation("p1"));
    feed(
        &mut page,
        Input::ActivationDone(Box::new(Completed {
            instance: ready.instance,
            generation: ready.generation,
            outcome: ActivationOutcome::Ok(None),
            buffer: ready.buffer,
            stamps: Vec::new(),
        })),
    );

    let taken = drain(&mut page);
    assert_eq!(
        taken
            .iter()
            .map(|(who, _)| who.as_str())
            .collect::<Vec<_>>(),
        // The rotation resumes after p1, which its sync assembly advanced onto.
        ["p2", fixtures::CHROME],
        "p1 already had its activation"
    );
}

/// A page that still owes its mounts, whose `p1` renders and whose `p2` does not
/// — the one distinction the unmounted gate reads.
fn mounting_with_renderer() -> SurfacePage {
    let mut document = doc();
    document.components[0].grants = vec![
        ComponentGrant::Ports,
        ComponentGrant::Log,
        ComponentGrant::Dom,
    ];
    pages::mounting_page(
        CONFIG,
        EPOCH,
        pages::facts(),
        &["p1", "p2", fixtures::CHROME],
        &document,
        NOW,
    )
}

/// A `dom` instance's mount is the call that fills its host element, and the
/// runner's mount pass is what makes it — never the scheduler's debt. A peer
/// reaching it first would run a handler against an element its author has not
/// filled, so it is refused and the caller sees an ordinary transient.
#[test]
fn a_chained_call_to_a_rendering_instance_before_its_mount_is_refused() {
    let mut page = mounting_with_renderer();
    let (answer, effects) = sync_chained(&mut page, "p1", "ack", "{}", &chain_of(&["p2"]));
    assert_eq!(refusal(answer), SyncRefusal::Unmounted);
    assert!(effects.is_empty(), "{effects:?}");
    assert!(
        page.schedules.owes_mount_activation("p1"),
        "nothing was assembled, so the debt still stands"
    );
    assert!(!page.schedules.in_flight("p1"));
}

/// The same call once the mount has run: the element is filled, and the instance
/// answers like any other peer.
#[test]
fn a_chained_call_to_a_rendering_instance_after_its_mount_assembles() {
    let mut page = mounting_with_renderer();
    let (mount, _) = sync(&mut page, "p1", MOUNT_SYNC_PORT, "{}");
    let mounted = admitted(mount);
    feed(
        &mut page,
        Input::ActivationDone(Box::new(Completed {
            instance: mounted.instance,
            generation: mounted.generation,
            outcome: ActivationOutcome::Ok(None),
            buffer: mounted.buffer,
            stamps: Vec::new(),
        })),
    );

    let ready = admitted(sync_chained(&mut page, "p1", "ack", "{}", &chain_of(&["p2"])).0);
    assert_eq!(ready.instance, "p1");
}

/// A headless callee has no element to fill, so its mount is the scheduler's debt
/// and a call settles it: the guarantee is one activation per mount, not one of a
/// particular shape.
#[test]
fn a_chained_call_to_a_headless_instance_before_its_mount_assembles() {
    let mut page = mounting_with_renderer();
    let ready = admitted(sync_chained(&mut page, "p2", "ack", "{}", &chain_of(&["p1"])).0);
    assert_eq!(ready.instance, "p2");
    assert!(!page.schedules.owes_mount_activation("p2"));
}

/// The gate is the chained caller's alone. The mount pass itself and a gesture
/// both arrive with an empty chain, and refusing either would be refusing the very
/// activation that fills the element.
#[test]
fn an_unchained_request_to_a_rendering_instance_before_its_mount_assembles() {
    let mut page = mounting_with_renderer();
    let (mount, _) = sync(&mut page, "p1", MOUNT_SYNC_PORT, "{}");
    let ready = admitted(mount);
    assert_eq!(ready.instance, "p1");
    assert!(!page.schedules.owes_mount_activation("p1"));
}

/// A remount is a new mount and owes a new one. An instance unmounted and mounted
/// again under the same id is a different component with the same spelling, and it
/// has never run.
#[test]
fn a_re_registration_owes_a_fresh_mount_activation() {
    let mut page = mounting();
    drain(&mut page);

    feed(
        &mut page,
        Input::ActivationDeregistered {
            instance: "p1".to_string(),
        },
    );
    feed(
        &mut page,
        Input::ActivationRegistered {
            instance: "p1".to_string(),
            contract: ProcessorContract::V0_1,
        },
    );
    assert!(page.schedules.owes_mount_activation("p1"));
    assert_eq!(
        drain(&mut page),
        vec![("p1".to_string(), Vec::new())],
        "the new mount's own activation, and only it"
    );
}

/// A second document mid-attachment reconciles everything, but it does not hand a
/// component that has already run a second mount activation: the debt is per
/// mount, and this mount's was settled.
#[test]
fn a_second_document_does_not_revive_a_settled_debt() {
    let mut page = mounting();
    drain(&mut page);

    page.apply_config(&doc().to_body(), NOW)
        .expect("the fixture document applies");
    assert!(!page.schedules.owes_mount_activation("p1"));
    assert!(drain(&mut page).is_empty());
}

// ---------------------------------------------------------------------------
// The completion rules a reply admissible
// ---------------------------------------------------------------------------

/// Complete one activation as its caller would, and answer what the page ruled.
fn complete_ok(
    page: &mut SurfacePage,
    ready: ReadyActivation,
    reply: Option<&str>,
) -> (ActivationOutcome, Vec<Effect>) {
    complete_with(
        page,
        ready,
        reply.map(|reply| GuestBody::Text(reply.to_string())),
    )
}

/// [`complete_ok`] with the reply as the component's body, before it is built.
fn complete_with(
    page: &mut SurfacePage,
    ready: ReadyActivation,
    reply: Option<GuestBody>,
) -> (ActivationOutcome, Vec<Effect>) {
    let stamps = flush_stamps(ready.buffer.len());
    complete(
        page,
        Completed {
            instance: ready.instance,
            generation: ready.generation,
            outcome: ActivationOutcome::Ok(reply),
            buffer: ready.buffer,
            stamps,
        },
        NOW,
        NOW_MS,
    )
}

/// A reply on an activation that asked nothing is a trap, ruled where the
/// question can be answered: the entry's own boundary sees a return, and only the
/// page knows whether anything asked for one.
#[test]
fn a_reply_on_an_async_activation_is_a_trap_at_the_completion() {
    let mut page = page();
    feed(&mut page, publish_cmd("p1", "notes", "queued", 0x9d1));
    let (ready, _) = dispatch(&mut page, NOW, NOW_MS);
    let ready = ready.expect("the queued message readies its instance");
    assert!(ready.activation.sync.is_none(), "an async activation");
    let instance = ready.instance.clone();

    let (ruled, _) = complete_ok(&mut page, ready, Some("unasked-for"));
    assert!(
        matches!(&ruled, ActivationOutcome::Trap(detail) if detail.contains("asked nothing")),
        "the completion reclassified the ok: {ruled:?}",
    );
    assert!(
        page.registrations.is_failed(&instance),
        "and took the instance terminal, as any trap does",
    );
}

/// The same reply on a sync-call activation is read: the assembly recorded the
/// port, so the question has an answer.
#[test]
fn a_reply_on_a_sync_activation_is_read() {
    let mut page = page();
    let ready = admitted(sync(&mut page, "p2", "ack", "{}").0);

    let (ruled, _) = complete_ok(&mut page, ready, Some("answered"));
    assert_eq!(
        ruled,
        ActivationOutcome::Ok(Some(MessageBody::text("answered")))
    );
    assert!(!page.registrations.is_failed("p2"));
}

/// A callee the page stopped activating while its sync activation ran flushed
/// nothing, so its reply is not the caller's: the caller is answered a trap.
#[test]
fn a_reply_from_a_callee_gone_mid_flight_is_answered_as_a_trap() {
    let mut page = page();
    let ready = admitted(sync(&mut page, "p2", "ack", "{}").0);
    feed(
        &mut page,
        Input::ActivationDeregistered {
            instance: "p2".to_string(),
        },
    );

    let (ruled, _) = complete_ok(&mut page, ready, Some("answered"));
    assert_eq!(answer_for(ruled), SyncAnswer::Trap);
}

/// A reply the component built malformed is the callee's trap, judged before
/// the cap; a well-formed typed or non-text reply is read with its type.
#[test]
fn a_malformed_reply_is_a_trap_and_a_typed_one_is_read() {
    let mut page = page();
    let ready = admitted(sync(&mut page, "p2", "ack", "{}").0);
    let malformed = GuestBody::Parts {
        content_type: Some("text/plain".to_string()),
        bytes: vec![0xff],
    };
    let (ruled, _) = complete_with(&mut page, ready, Some(malformed));
    assert!(
        matches!(&ruled, ActivationOutcome::Trap(detail) if detail.contains("receive replied with an invalid body")),
        "the completion reclassified the ok: {ruled:?}",
    );
    assert!(page.registrations.is_failed("p2"));

    let mut page = self::page();
    let ready = admitted(sync(&mut page, "p2", "ack", "{}").0);
    let bytes = GuestBody::Parts {
        content_type: Some("image/png".to_string()),
        bytes: vec![0x89, 0x50],
    };
    let (ruled, _) = complete_with(&mut page, ready, Some(bytes));
    assert_eq!(
        ruled,
        ActivationOutcome::Ok(Some(
            MessageBody::from_parts(Some("image/png"), &[0x89, 0x50]).expect("a byte body builds")
        ))
    );
    assert!(!page.registrations.is_failed("p2"));
}

/// The cap is inclusive, and it is the attachment's body cap: a reply is bounded
/// by the same number as a publish body, so a callee cannot hand a caller more
/// than it could have published.
#[test]
fn a_reply_of_exactly_the_body_cap_is_read() {
    let mut page = page();
    let ready = admitted(sync(&mut page, "p2", "ack", "{}").0);

    let reply = "x".repeat(pages::BODY_CAP as usize);
    let (ruled, _) = complete_ok(&mut page, ready, Some(&reply));
    assert_eq!(ruled, ActivationOutcome::Ok(Some(MessageBody::text(reply))));
    assert!(!page.registrations.is_failed("p2"));
}

/// One byte over is a trap of the callee — not a truncation, and not an answer
/// given in its place.
#[test]
fn a_reply_one_byte_over_the_body_cap_is_a_trap() {
    let mut page = page();
    let ready = admitted(sync(&mut page, "p2", "ack", "{}").0);

    let reply = "x".repeat(pages::BODY_CAP as usize + 1);
    let (ruled, _) = complete_ok(&mut page, ready, Some(&reply));
    assert!(
        matches!(&ruled, ActivationOutcome::Trap(detail) if detail.contains("reply cap")),
        "the completion reclassified the ok: {ruled:?}",
    );
    assert!(
        page.registrations.is_failed("p2"),
        "and took the instance terminal, as any trap does",
    );
}

/// A trapped reply flushes nothing. The buffer was built under a
/// misapprehension, so the one thing that must not happen is that it lands.
#[test]
fn a_trapped_reply_discards_the_buffer() {
    let mut page = page();
    let mut ready = admitted(sync(&mut page, "p1", "ack", "{}").0);
    ready
        .buffer
        .publish(
            "notes",
            brenn_envelope::GuestBody::Text("never routed".to_string()),
        )
        .expect("p1 binds the page-local channel");

    let oversize = "x".repeat(pages::BODY_CAP as usize + 1);
    let (ruled, _) = complete_ok(&mut page, ready, Some(&oversize));
    assert!(matches!(ruled, ActivationOutcome::Trap(_)));
    assert!(
        retained(&page, NOTES).is_empty(),
        "the buffer of a trapped activation is discarded, not routed",
    );
}

/// One config-channel delivery carrying `body` as its only row, at `seq`.
fn config_delivery(body: &str, seq: u64) -> Input {
    Input::Frame(ServerFrame::Deliver {
        channel: CONFIG.to_string(),
        rows: vec![crate::test_support::frames::row(
            CONFIG,
            body,
            seq,
            0xc0f1_0000 + u128::from(seq),
        )],
    })
}

/// What `core` answers to every event the turn emitted, in order.
fn core_answers(core: &mut KernelCore, effects: &[Effect]) -> Vec<crate::logic::KernelAction> {
    events(effects)
        .into_iter()
        .flat_map(|event| core.on_event(event))
        .collect()
}

/// The turn hands the refusal up as skew and `core` reloads on it, reporting
/// the refusal in its own words — never the fatal a broken contract takes, and
/// never a close of the attachment.
fn assert_refused_with_a_reload(core: &mut KernelCore, effects: &[Effect], named: &str) {
    use crate::logic::KernelAction;
    assert!(
        events(effects)
            .iter()
            .any(|event| matches!(event, Event::BindingsUnusable { .. })),
        "the refusal is announced: {effects:?}"
    );
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::GoFatal { .. } | Effect::Close)),
        "an unusable document is neither fatal nor a close: {effects:?}"
    );
    let actions = core_answers(core, effects);
    assert!(
        actions.iter().any(|action| matches!(
            action,
            KernelAction::Report {
                level: crate::schema::LogLevel::Error,
                message,
                ..
            } if message.contains(named)
        )),
        "the report names {named:?}: {actions:?}"
    );
    assert!(
        actions.iter().any(|action| matches!(
            action,
            KernelAction::RequestReload { reason } if reason == "unusable bindings document"
        )),
        "the core reloads: {actions:?}"
    );
    assert!(
        !actions
            .iter()
            .any(|action| matches!(action, KernelAction::StartProcessors { .. })),
        "nothing is started from a refused document: {actions:?}"
    );
}

#[test]
fn an_unknown_grant_word_in_a_first_document_reloads() {
    let mut page = pages::attached_page(CONFIG, EPOCH, pages::facts());
    let effects = feed(
        &mut page,
        config_delivery(&fixtures::body_with_unknown_grant(doc()), 1),
    );
    assert_refused_with_a_reload(&mut KernelCore::new(), &effects, "telepathy");
    assert!(page.bindings().is_none(), "nothing is in force");
}

#[test]
fn an_unknown_grant_word_in_a_changed_document_reloads() {
    let mut page = pages::attached_page(CONFIG, EPOCH, pages::facts());
    let first = doc().to_body();
    let mut core = KernelCore::new();
    let connected = feed(&mut page, config_delivery(&first, 1));
    assert!(
        events(&connected)
            .iter()
            .any(|event| matches!(event, Event::Connected { .. })),
        "the first document connects the page: {connected:?}"
    );
    core_answers(&mut core, &connected);
    assert_eq!(core.link_state(), &LinkState::Connected);
    let effects = feed(
        &mut page,
        config_delivery(&fixtures::body_with_unknown_grant(doc()), 2),
    );
    assert_refused_with_a_reload(&mut core, &effects, "telepathy");
    assert_eq!(core.link_state(), &LinkState::Reloading);
    assert!(
        core.instance_granted("p1", ComponentGrant::Ports),
        "the core keeps the wiring in force until the navigation"
    );
    assert!(
        !events(&effects)
            .iter()
            .any(|event| matches!(event, Event::WiringChanged)),
        "the refusal, not a wiring change, answers the document: {effects:?}"
    );
    assert_eq!(
        page.bindings().map(|applied| applied.body()),
        Some(first.as_str()),
        "the prior document stays in force"
    );
}

#[test]
fn a_schema_version_mismatch_reloads() {
    let mut page = pages::attached_page(CONFIG, EPOCH, pages::facts());
    let mut skewed = doc();
    skewed.v = crate::schema::bindings::BINDINGS_DOCUMENT_VERSION + 1;
    let effects = feed(&mut page, config_delivery(&skewed.to_body(), 1));
    assert_refused_with_a_reload(&mut KernelCore::new(), &effects, "schema version");
    assert!(page.bindings().is_none(), "nothing is in force");
}

/// A page whose first document was refused keeps its attachment — the state a
/// page past the bootstrap's reload cap is left in. A reconnect redelivers the
/// document and it is refused again; a readable one configures the page.
#[test]
fn a_refused_first_document_is_refused_again_on_reconnect_and_a_readable_one_connects() {
    let mut page = pages::attached_page(CONFIG, EPOCH, pages::facts());
    let refused = fixtures::body_with_unknown_grant(doc());
    let effects = feed(&mut page, config_delivery(&refused, 1));
    assert_refused_with_a_reload(&mut KernelCore::new(), &effects, "telepathy");

    feed(
        &mut page,
        Input::Conn(ConnEvent::Detached {
            reason: brenn_attach_client::conn::DetachReason::LivenessTimeout,
        }),
    );
    let reattached = feed(&mut page, Input::Conn(ConnEvent::Attached(pages::facts())));
    assert!(
        frames(&reattached).iter().any(
            |frame| matches!(frame, ClientFrame::Subscribe { channel, .. } if channel == CONFIG)
        ),
        "the reattachment subscribes the config channel again: {reattached:?}"
    );
    feed(
        &mut page,
        Input::Frame(ServerFrame::SubscribeResult {
            channel: CONFIG.to_string(),
            outcome: SubscribeOutcome::Ok,
            replay_count: 1,
            gap: None,
        }),
    );
    let again = feed(&mut page, config_delivery(&refused, 1));
    assert_refused_with_a_reload(&mut KernelCore::new(), &again, "telepathy");
    assert!(page.bindings().is_none(), "nothing is in force");

    let readable = feed(&mut page, config_delivery(&doc().to_body(), 2));
    assert!(
        events(&readable)
            .iter()
            .any(|event| matches!(event, Event::Connected { .. })),
        "a readable document configures the page: {readable:?}"
    );
    assert!(
        page.bindings().is_some(),
        "the readable document is in force"
    );
}

// ---------------------------------------------------------------------------
// A page-local channel declared `non_text`
// ---------------------------------------------------------------------------

/// `p1` writes `NOTES` at ring depth 2, declared `non_text` or not; with
/// `reader`, the 0.1.0 instance `p2` reads it, one new message with two of
/// context.
fn blob_doc(non_text: bool, reader: bool) -> BindingsDocument {
    let subscriptions = if reader {
        vec![fixtures::subscription("p2", "notes", NOTES, 1, 2)]
    } else {
        Vec::new()
    };
    fixtures::doc(
        vec![
            fixtures::component("p1"),
            fixtures::component("p2"),
            fixtures::component(fixtures::CHROME),
        ],
        subscriptions,
        vec![output("p1", "notes", NOTES)],
        vec![LocalChannel {
            non_text,
            ..fixtures::local(NOTES, 2)
        }],
    )
}

fn octets(bytes: &[u8]) -> GuestBody {
    GuestBody::Parts {
        content_type: Some("application/octet-stream".to_string()),
        bytes: bytes.to_vec(),
    }
}

/// Route one of `p1`'s non-text bodies onto `NOTES` directly, parked when
/// `release_at` is given.
fn route_octets(page: &mut SurfacePage, bytes: &[u8], release_at: Option<u64>, seed: u128) {
    let outcome = page.router.route(
        &mut page.stores,
        RouteRequest {
            channel: NOTES,
            origin: Origin::Sub("p1"),
            body: MessageBody::from_parts(Some("application/octet-stream"), bytes)
                .expect("a byte body builds"),
            stamp: stamp(seed),
            urgency: Urgency::Normal,
            deliver_after: release_at,
            parameters: Default::default(),
        },
    );
    match release_at {
        Some(_) => assert!(matches!(outcome, RouteOutcome::Parked { .. })),
        None => assert!(matches!(outcome, RouteOutcome::Routed { .. })),
    }
}

/// `p1` alone mounted under `document` and owed its mount activation, handed
/// over with a buffer seeded under `document`.
fn p1_in_flight(document: &BindingsDocument, park_text: bool) -> (SurfacePage, ReadyActivation) {
    let mut page = pages::mounting_page(CONFIG, EPOCH, pages::facts(), &["p1"], document, NOW);
    if park_text {
        park_notes(&mut page, "later", 9_000, 0xb0a);
    }
    let (ready, _) = dispatch(&mut page, NOW, NOW_MS);
    let ready = ready.expect("p1 is owed its mount activation");
    assert_eq!(ready.instance, "p1");
    (page, ready)
}

fn commit_across(page: &mut SurfacePage, ready: ReadyActivation, stamps: Vec<MessageStamp>) {
    feed(
        page,
        Input::ActivationDone(Box::new(Completed {
            instance: ready.instance,
            generation: ready.generation,
            outcome: ActivationOutcome::Ok(None),
            buffer: ready.buffer,
            stamps,
        })),
    );
}

#[test]
fn a_redelivered_document_differing_only_in_non_text_changes_the_wiring() {
    let mut page = pages::attached_page(CONFIG, EPOCH, pages::facts());
    feed(
        &mut page,
        config_delivery(&blob_doc(true, true).to_body(), 1),
    );
    let effects = feed(
        &mut page,
        config_delivery(&blob_doc(false, true).to_body(), 2),
    );
    assert!(
        events(&effects)
            .iter()
            .any(|event| matches!(event, Event::WiringChanged)),
        "{effects:?}"
    );
    assert!(
        !page
            .bindings()
            .expect("the second document is in force")
            .carries_non_text(NOTES)
    );
}

/// The store invariant across a flip off: what the declaration admitted goes,
/// its parked sender is charged, and a 0.1.0 reader the new document binds
/// there is primed onto an empty store and lowers its next activation.
#[test]
fn withdrawing_the_declaration_empties_a_store_holding_non_text() {
    let mut page = page_with(&blob_doc(true, false));
    route_octets(&mut page, &[0xff, 0x00], None, 0xb01);
    route_octets(&mut page, &[0xfe], Some(9_000), 0xb02);
    assert_eq!(page.schedules.deferred_dropped("p1"), 0);

    let applied = page
        .apply_config(&blob_doc(false, true).to_body(), NOW)
        .expect("the undeclaring document applies");
    assert!(applied.wiring_changed);

    let store = page.stores.get(NOTES).expect("recreated");
    assert_eq!(store.retained().count(), 0);
    assert_eq!(store.parked().count(), 0);
    assert_eq!(
        page.schedules.deferred_dropped("p1"),
        1,
        "the lost schedule is charged to the instance that parked it"
    );
    assert!(!store.has_deliverable(&BindingKey::new("p2", "notes")));
    let (ready, _) = dispatch(&mut page, NOW, NOW_MS);
    assert!(ready.is_none(), "nothing is owed");

    feed(&mut page, publish_cmd("p1", "notes", "fresh", 0xb03));
    let (ready, _) = dispatch(&mut page, NOW, NOW_MS);
    let ready = ready.expect("p2 reads what p1 just wrote");
    assert_eq!(ready.instance, "p2");
    let lowered = ready.activation.lower_v0_1();
    let notes = lowered
        .ports
        .iter()
        .find(|window| window.port == "notes")
        .expect("p2 binds the channel");
    assert_eq!(notes.envelopes.len(), 1, "only the text published since");
    assert!(notes.envelopes[0].contains(r#""body":"fresh""#));
}

#[test]
fn withdrawing_the_declaration_drops_a_store_whose_only_non_text_body_is_parked() {
    let mut page = page_with(&blob_doc(true, false));
    route_octets(&mut page, &[0xfe], Some(9_000), 0xb04);

    page.apply_config(&blob_doc(false, true).to_body(), NOW)
        .expect("the undeclaring document applies");

    let store = page.stores.get(NOTES).expect("recreated");
    assert_eq!(store.parked().count(), 0);
    assert_eq!(page.schedules.deferred_dropped("p1"), 1);
    on_input(&mut page, Input::ReleaseDue, NOW, 9_000);
    let store = page.stores.get(NOTES).expect("recreated");
    assert_eq!(store.retained().count(), 0, "nothing was released");
    assert!(!store.has_deliverable(&BindingKey::new("p2", "notes")));
    let (ready, _) = dispatch(&mut page, NOW, 9_000);
    assert!(ready.is_none(), "nothing is owed to p2");
}

#[test]
#[should_panic(
    expected = "the buffer was judged under a bindings document other than the one in force"
)]
fn a_non_text_publish_committed_after_its_declaration_is_withdrawn_panics() {
    let (mut page, mut ready) = p1_in_flight(&blob_doc(true, false), false);
    ready
        .buffer
        .publish("notes", octets(&[0xff]))
        .expect("the declared channel admits it");
    // A frame between dispatch and completion: no driver in the tree does this.
    page.apply_config(&blob_doc(false, false).to_body(), NOW)
        .expect("the undeclaring document applies");
    commit_across(&mut page, ready, vec![stamp(0xb11)]);
}

#[test]
#[should_panic(
    expected = "the buffer was judged under a bindings document other than the one in force"
)]
fn a_non_text_edit_committed_after_its_declaration_is_withdrawn_panics() {
    let (mut page, mut ready) = p1_in_flight(&blob_doc(true, false), true);
    ready
        .buffer
        .defer_edit("notes", 0, Some(octets(&[0xff])), None)
        .expect("the declared channel admits it");
    page.apply_config(&blob_doc(false, false).to_body(), NOW)
        .expect("the undeclaring document applies");
    commit_across(&mut page, ready, Vec::new());
}

#[test]
fn a_text_buffer_commits_across_a_withdrawn_declaration() {
    let (mut page, mut ready) = p1_in_flight(&blob_doc(true, false), true);
    ready
        .buffer
        .publish("notes", GuestBody::Text("plain".to_string()))
        .expect("bound");
    ready
        .buffer
        .defer_edit(
            "notes",
            0,
            Some(GuestBody::Text("edited".to_string())),
            None,
        )
        .expect("in the window");
    page.apply_config(&blob_doc(false, false).to_body(), NOW)
        .expect("the undeclaring document applies");
    commit_across(&mut page, ready, vec![stamp(0xb12)]);
    assert_eq!(retained(&page, NOTES), ["plain"]);
    let parked: Vec<String> = page
        .stores
        .get(NOTES)
        .expect("kept: it holds only text")
        .parked()
        .map(|(envelope, _)| envelope.body.as_text().unwrap().to_owned())
        .collect();
    assert_eq!(parked, ["edited"]);
}
