//! The surface's outbound side, driven against a real outbox plane and a real
//! bindings document — so what the assertions read is the frame that would go on
//! the wire and the answer a caller would get back.

use std::collections::BTreeMap;

use crate::test_support::bindings::imply_vocabularies;
use brenn_attach_proto::{BatchDeferredOp, BatchEntry, DeferredOpKind, PublishBatchOutcome};
use brenn_surface_schema::bindings::{
    BINDINGS_DOCUMENT_VERSION, BindingsDocument, PlatformSection,
};
use brenn_surface_schema::telemetry::ErrorReportDocument;
use brenn_surface_schema::{ComponentEntry, LocalChannel, OutputBinding, SURFACE_ATTACH_VERSION};
use uuid::Uuid;

use super::*;
use crate::test_support::pages;

const OUT: &str = "ephemeral:site.bar.out";
const SLOW: &str = "brenn:site.bar.slow";
const NOTES: &str = "local:page/notes";
const GEOMETRY: &str = "brenn:site.surface.bar.geometry";
const STATUS: &str = "brenn:site.surface.bar.status";
const ERRORS: &str = "brenn:site.surface.bar.errors";

const NOW: Millis = Millis(1_000);

fn component(instance: &str, parked_batch_depth: u64) -> ComponentEntry {
    ComponentEntry {
        instance: instance.to_string(),
        kind: "protobar".to_string(),
        parked_batch_depth,
        config: BTreeMap::new(),
        grants: vec![],
        declared_out_ports: vec![],
        sync_ports: vec![],
        call_ports: vec![],
        port_parameters: BTreeMap::new(),
        mqtt_typed_ports: BTreeMap::new(),
    }
}

fn output(instance: &str, port: &str, channel: &str, urgency: Urgency) -> OutputBinding {
    OutputBinding {
        channel: channel.to_string(),
        instance: instance.to_string(),
        port: port.to_string(),
        urgency,
        fill_mt: 1_000,
        capacity_mt: 4_000,
    }
}

/// Chrome plus two components. `p1` writes a wire channel at `high` and a
/// page-local one; `p2` writes a durable channel at `low` and holds a
/// single-flush outbox, which is what makes an overflow reachable in one step.
fn doc(outputs: Vec<OutputBinding>, error: Option<(&str, LogLevel)>) -> BindingsDocument {
    imply_vocabularies(BindingsDocument {
        wire_channels: vec![],
        v: BINDINGS_DOCUMENT_VERSION,
        components: vec![
            component("p1", 2),
            component("p2", 1),
            component("chrome", 4),
        ],
        subscriptions: Vec::new(),
        outputs,
        local_channels: vec![LocalChannel {
            channel: NOTES.to_string(),
            ring_depth: 4,
            non_text: false,
        }],
        chrome_instance: "chrome".to_string(),
        platform: PlatformSection {
            geometry_channel: GEOMETRY.to_string(),
            status_channel: STATUS.to_string(),
            status_interval_secs: 60,
            error_channel: error.map(|(channel, _)| channel.to_string()),
            error_report_floor: error.map(|(_, floor)| floor),
        },
        calls: vec![],
    })
}

fn standard_outputs() -> Vec<OutputBinding> {
    vec![
        output("p1", "out", OUT, Urgency::High),
        output("p1", "notes", NOTES, Urgency::Low),
        output("p2", "out", SLOW, Urgency::Low),
    ]
}

fn applied(outputs: Vec<OutputBinding>, error: Option<(&str, LogLevel)>) -> AppliedBindings {
    AppliedBindings::apply(&doc(outputs, error).to_body()).expect("the fixture document applies")
}

/// The standard wiring, reporting at and above `warn`.
fn wiring() -> AppliedBindings {
    applied(standard_outputs(), Some((ERRORS, LogLevel::Warn)))
}

/// The standard wiring plus a second output of `p1`'s on `p2`'s channel: the
/// wiring a flush naming both was composed under, so that what refuses such a
/// flush later is the attachment-time re-validation rather than the offer.
fn also_binding_slow() -> AppliedBindings {
    let mut outputs = standard_outputs();
    outputs.push(output("p1", "slow", SLOW, Urgency::Low));
    applied(outputs, Some((ERRORS, LogLevel::Warn)))
}

/// The standard wiring with `instance` un-wired: its component entry and its
/// output bindings gone, as a document that stops declaring it leaves them.
fn un_wired(instance: &str) -> AppliedBindings {
    let mut shrunk = doc(
        standard_outputs()
            .into_iter()
            .filter(|o| o.instance != instance)
            .collect(),
        Some((ERRORS, LogLevel::Warn)),
    );
    shrunk.components.retain(|c| c.instance != instance);
    AppliedBindings::apply(&shrunk.to_body()).expect("the shrunk fixture document applies")
}

fn port_publish(instance: &str, port: &str, body: &str, correlation: u64) -> PortPublish {
    PortPublish {
        instance: instance.to_string(),
        port: port.to_string(),
        body: body.to_string(),
        urgency: None,
        correlation,
    }
}

fn publish(
    outbound: &mut SurfaceOutbound,
    bindings: &AppliedBindings,
    instance: &str,
    port: &str,
    body: &str,
    correlation: u64,
) -> ClientFrame {
    let out = resolve_output(bindings, instance, port, None).expect("the fixture binds the port");
    outbound.publish_port(out, port_publish(instance, port, body, correlation))
}

/// The fields of a composed `Publish`, as a tuple the assertions read straight.
fn publish_parts(frame: &ClientFrame) -> (&str, Option<&str>, &str, Urgency, Option<u64>) {
    match frame {
        ClientFrame::Publish {
            channel,
            attribution,
            body,
            urgency,
            correlation,
            ..
        } => (
            channel.as_str(),
            attribution.as_deref(),
            body.as_text().expect("a page publishes text"),
            *urgency,
            *correlation,
        ),
        other => panic!("expected a Publish frame, got {other:?}"),
    }
}

fn batch_correlation(frame: &ClientFrame) -> u64 {
    match frame {
        ClientFrame::PublishBatch { correlation, .. } => *correlation,
        other => panic!("expected a PublishBatch frame, got {other:?}"),
    }
}

fn entry(channel: &str, body: &str) -> BatchEntry {
    BatchEntry {
        channel: channel.to_string(),
        body: body.into(),
        urgency: Urgency::Normal,
        deliver_after: None,
        attachments: Vec::new(),
        parameters: Default::default(),
        mqtt: None,
        id_seed: None,
    }
}

fn flush_of(entries: Vec<BatchEntry>) -> FlushBatch {
    FlushBatch {
        entries,
        ops: Vec::new(),
    }
}

fn op(channel: &str, message_id: u128, op: DeferredOpKind) -> BatchDeferredOp {
    BatchDeferredOp {
        channel: channel.to_string(),
        message_id: Uuid::from_u128(message_id),
        op,
    }
}

/// An attachment's transport contract. `max_body_bytes` is what a re-validated
/// flush's entries are measured against; `max_frame_bytes` is derived from it
/// exactly as the peer derives the read cap it advertises.
fn facts(max_body_bytes: u64) -> AttachmentFacts {
    AttachmentFacts {
        max_body_bytes,
        max_frame_bytes: brenn_attach_proto::Codec::negotiated(SURFACE_ATTACH_VERSION)
            .max_client_frame_bytes(max_body_bytes as usize) as u64,
        ..pages::facts()
    }
}

// --- port resolution -------------------------------------------------------

#[test]
fn a_port_resolves_to_its_channel_and_configured_urgency() {
    let bindings = wiring();
    let resolved = resolve_output(&bindings, "p1", "out", None).expect("the port is bound");
    assert_eq!(resolved.channel, OUT);
    assert_eq!(resolved.urgency, Urgency::High);
}

#[test]
fn a_confined_port_resolves_like_any_other() {
    let bindings = wiring();
    let resolved = resolve_output(&bindings, "p1", "notes", None).expect("the port is bound");
    assert_eq!(resolved.channel, NOTES);
    assert_eq!(resolved.urgency, Urgency::Low);
}

#[test]
fn a_callers_urgency_wins_over_the_ports_default() {
    let bindings = wiring();
    let resolved =
        resolve_output(&bindings, "p1", "out", Some(Urgency::VeryLow)).expect("the port is bound");
    assert_eq!(resolved.urgency, Urgency::VeryLow);
}

#[test]
fn an_unbound_port_and_an_unknown_instance_resolve_alike() {
    let bindings = wiring();
    assert!(resolve_output(&bindings, "p1", "nope", None).is_none());
    assert!(resolve_output(&bindings, "ghost", "out", None).is_none());
}

// --- single publishes ------------------------------------------------------

#[test]
fn a_port_publish_is_channel_addressed_and_attributed_to_its_instance() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    let frame = publish(&mut outbound, &bindings, "p1", "out", "hello", 77);
    assert_eq!(
        publish_parts(&frame),
        (OUT, Some("p1"), "hello", Urgency::High, Some(0))
    );
}

#[test]
fn a_result_answers_the_callers_own_token() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    // Two publishes, so the wire correlation (0, 1) and the caller's (77, 78)
    // cannot be confused by coincidence.
    publish(&mut outbound, &bindings, "p1", "out", "a", 77);
    publish(&mut outbound, &bindings, "p2", "out", "b", 78);
    let answer = outbound
        .on_publish_result(Some(1), PublishOutcome::Ok)
        .expect("a correlation this attachment sent");
    assert_eq!(
        answer,
        Some(PublishAnswer::Port {
            instance: "p2".to_string(),
            port: "out".to_string(),
            correlation: 78,
            status: PublishStatus::Ok,
        })
    );
}

#[test]
fn every_wire_outcome_maps_to_a_caller_status() {
    let bindings = wiring();
    let cases = [
        (PublishOutcome::Ok, PublishStatus::Ok),
        (PublishOutcome::RateLimited, PublishStatus::RateLimited),
        (
            PublishOutcome::BodyTooLarge { len: 9, max: 4 },
            PublishStatus::BodyTooLarge { len: 9, max: 4 },
        ),
        (PublishOutcome::Failed, PublishStatus::Failed),
    ];
    for (outcome, expected) in cases {
        let mut outbound = SurfaceOutbound::new();
        publish(&mut outbound, &bindings, "p1", "out", "a", 5);
        let answer = outbound
            .on_publish_result(Some(0), outcome)
            .expect("a correlation this attachment sent");
        let Some(PublishAnswer::Port { status, .. }) = answer else {
            panic!("expected a port answer, got {answer:?}");
        };
        assert_eq!(status, expected);
    }
}

/// The surface route answers a non-text body on a text-only channel with a
/// close, never with this outcome, whoever the publish was for.
#[test]
fn a_text_only_refusal_is_unreconcilable_on_the_surface_route() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    publish(&mut outbound, &bindings, "p1", "out", "a", 5);
    outbound.publish_telemetry(&bindings, TelemetryKind::Status, "{}".to_string());
    outbound
        .report(
            &bindings,
            ErrorReport {
                level: LogLevel::Error,
                source: "kernel",
                message: "boom",
                subject: None,
            },
        )
        .expect("the level clears the floor");
    for correlation in [0, 1, 2] {
        let err = outbound
            .on_publish_result(Some(correlation), PublishOutcome::TextOnlyChannel)
            .expect_err("the surface route never sends the refusal");
        assert!(err.contains("TextOnlyChannel"), "{err}");
    }
}

/// The page names no blob handle in a publish, so an `AttachmentNotHeld`
/// answer is unreconcilable rather than a panic.
#[test]
fn an_attachment_not_held_refusal_is_unreconcilable_on_the_surface_route() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    publish(&mut outbound, &bindings, "p1", "out", "a", 5);
    let err = outbound
        .on_publish_result(Some(0), PublishOutcome::AttachmentNotHeld)
        .expect_err("the page names no blob handle");
    assert!(err.contains("AttachmentNotHeld"), "{err}");
}

#[test]
fn a_result_this_attachment_never_asked_for_is_unreconcilable() {
    let mut outbound = SurfaceOutbound::new();
    assert!(
        outbound
            .on_publish_result(Some(4), PublishOutcome::Ok)
            .is_err()
    );
    assert!(
        outbound
            .on_publish_result(None, PublishOutcome::Ok)
            .is_err()
    );
}

#[test]
fn a_lost_attachment_answers_only_the_callers_publishes() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    publish(&mut outbound, &bindings, "p1", "out", "a", 77);
    outbound.report(
        &bindings,
        ErrorReport {
            level: LogLevel::Error,
            source: "kernel",
            message: "boom",
            subject: None,
        },
    );
    outbound.publish_telemetry(&bindings, TelemetryKind::Status, "{}".to_string());
    publish(&mut outbound, &bindings, "p2", "out", "b", 78);

    let answers = outbound.fail_pending();
    assert_eq!(
        answers,
        vec![
            PublishAnswer::Port {
                instance: "p1".to_string(),
                port: "out".to_string(),
                correlation: 77,
                status: PublishStatus::ConnectionLost,
            },
            PublishAnswer::Port {
                instance: "p2".to_string(),
                port: "out".to_string(),
                correlation: 78,
                status: PublishStatus::ConnectionLost,
            },
        ]
    );
    // Drained, not merely reported: a second attachment cannot be answered for
    // the first's publishes.
    assert!(outbound.fail_pending().is_empty());
}

// --- error reports ---------------------------------------------------------

#[test]
fn a_report_is_published_under_the_component_it_is_about() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    let frame = outbound
        .report(
            &bindings,
            ErrorReport {
                level: LogLevel::Error,
                source: "component:protobar",
                message: "it broke",
                subject: Some("p1"),
            },
        )
        .expect("the level clears the floor");
    let (channel, attribution, body, urgency, correlation) = publish_parts(&frame);
    assert_eq!(channel, ERRORS);
    assert_eq!(attribution, Some("p1"));
    assert_eq!(urgency, Urgency::Normal);
    assert_eq!(correlation, Some(0));
    let doc: ErrorReportDocument = serde_json::from_str(body).expect("the report body parses");
    assert_eq!(doc.source, "component:protobar");
    assert_eq!(doc.message, "it broke");
    assert_eq!(doc.level, LogLevel::Error);
}

#[test]
fn a_kernel_self_report_carries_the_bare_identity() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    let frame = outbound
        .report(
            &bindings,
            ErrorReport {
                level: LogLevel::Warn,
                source: "kernel",
                message: "a breadcrumb",
                subject: None,
            },
        )
        .expect("the level clears the floor");
    assert_eq!(publish_parts(&frame).1, None);
}

#[test]
fn a_report_below_the_floor_publishes_nothing() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    assert!(
        outbound
            .report(
                &bindings,
                ErrorReport {
                    level: LogLevel::Info,
                    source: "kernel",
                    message: "chatter",
                    subject: None,
                },
            )
            .is_none()
    );
}

#[test]
fn a_surface_with_no_error_channel_publishes_no_report() {
    let bindings = applied(standard_outputs(), None);
    let mut outbound = SurfaceOutbound::new();
    assert!(
        outbound
            .report(
                &bindings,
                ErrorReport {
                    level: LogLevel::Error,
                    source: "kernel",
                    message: "boom",
                    subject: None,
                },
            )
            .is_none()
    );
}

#[test]
fn an_over_long_report_is_truncated_to_the_schemas_caps() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    let frame = outbound
        .report(
            &bindings,
            ErrorReport {
                level: LogLevel::Error,
                source: &"s".repeat(MAX_LOG_SOURCE_BYTES * 2),
                message: &"m".repeat(MAX_LOG_MESSAGE_BYTES * 2),
                subject: None,
            },
        )
        .expect("the level clears the floor");
    let doc: ErrorReportDocument =
        serde_json::from_str(publish_parts(&frame).2).expect("the report body parses");
    assert_eq!(doc.source.len(), MAX_LOG_SOURCE_BYTES);
    assert_eq!(doc.message.len(), MAX_LOG_MESSAGE_BYTES);
    assert!(doc.message.ends_with("[truncated]"));
}

#[test]
fn a_reports_outcome_is_consumed_and_dropped() {
    let bindings = wiring();
    for outcome in [PublishOutcome::Ok, PublishOutcome::Failed] {
        let mut outbound = SurfaceOutbound::new();
        outbound
            .report(
                &bindings,
                ErrorReport {
                    level: LogLevel::Error,
                    source: "kernel",
                    message: "boom",
                    subject: None,
                },
            )
            .expect("the level clears the floor");
        assert_eq!(
            outbound
                .on_publish_result(Some(0), outcome)
                .expect("a correlation this attachment sent"),
            None
        );
    }
}

// --- the surface's own documents -------------------------------------------

#[test]
fn a_telemetry_document_is_unattributed_on_the_channel_the_wiring_names() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    let geometry =
        outbound.publish_telemetry(&bindings, TelemetryKind::Geometry, "{\"g\":1}".to_string());
    let status =
        outbound.publish_telemetry(&bindings, TelemetryKind::Status, "{\"s\":1}".to_string());
    assert_eq!(
        publish_parts(&geometry),
        (GEOMETRY, None, "{\"g\":1}", Urgency::Normal, Some(0))
    );
    assert_eq!(
        publish_parts(&status),
        (STATUS, None, "{\"s\":1}", Urgency::Normal, Some(1))
    );
}

#[test]
fn an_accepted_telemetry_document_is_owed_nobody() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.publish_telemetry(&bindings, TelemetryKind::Status, "{}".to_string());
    assert_eq!(
        outbound
            .on_publish_result(Some(0), PublishOutcome::Ok)
            .expect("a correlation this attachment sent"),
        None
    );
    assert_eq!(outbound.telemetry_dropped(), 0);
}

#[test]
fn a_metered_telemetry_document_is_counted_and_never_fatal() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.publish_telemetry(&bindings, TelemetryKind::Geometry, "{}".to_string());
    outbound.publish_telemetry(&bindings, TelemetryKind::Status, "{}".to_string());
    let first = outbound
        .on_publish_result(Some(0), PublishOutcome::RateLimited)
        .expect("a correlation this attachment sent");
    assert_eq!(
        first,
        Some(PublishAnswer::TelemetryDropped {
            kind: TelemetryKind::Geometry,
            outcome: PublishOutcome::RateLimited,
        })
    );
    outbound
        .on_publish_result(Some(1), PublishOutcome::BodyTooLarge { len: 9, max: 4 })
        .expect("a correlation this attachment sent");
    assert_eq!(outbound.telemetry_dropped(), 2);
}

#[test]
fn a_telemetry_document_refused_on_a_declared_channel_is_unreconcilable() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.publish_telemetry(&bindings, TelemetryKind::Status, "{}".to_string());
    assert!(
        outbound
            .on_publish_result(Some(0), PublishOutcome::Failed)
            .is_err()
    );
}

// --- outboxes --------------------------------------------------------------

#[test]
fn an_outbox_holds_what_its_component_entry_declares() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p2", &bindings);
    // Detached, so every flush queues — and `p2` holds one.
    outbound.flush(
        &bindings,
        None,
        "p2",
        flush_of(vec![entry(SLOW, "first")]),
        NOW,
    );
    let steps = outbound.flush(
        &bindings,
        None,
        "p2",
        flush_of(vec![entry(SLOW, "second")]),
        NOW,
    );
    assert_eq!(steps.dropped, vec!["p2".to_string()]);
    assert_eq!(outbound.dropped_count("p2"), 1);
    assert_eq!(outbound.rate_limited_count("p2"), 0);

    // `p1`'s entry declares two, so the two depths are distinguishable: a depth
    // read off anything but the component entry would collapse them.
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &bindings);
    outbound.flush(
        &bindings,
        None,
        "p1",
        flush_of(vec![entry(OUT, "first")]),
        NOW,
    );
    let second = outbound.flush(
        &bindings,
        None,
        "p1",
        flush_of(vec![entry(OUT, "second")]),
        NOW,
    );
    assert!(second.dropped.is_empty());
    assert_eq!(outbound.dropped_count("p1"), 0);
    let third = outbound.flush(
        &bindings,
        None,
        "p1",
        flush_of(vec![entry(OUT, "third")]),
        NOW,
    );
    assert_eq!(third.dropped, vec!["p1".to_string()]);
    assert_eq!(outbound.dropped_count("p1"), 1);
}

#[test]
fn an_open_outbox_keeps_its_queue_when_a_document_redeclares_its_depth() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &bindings);
    outbound.flush(
        &bindings,
        None,
        "p1",
        flush_of(vec![entry(OUT, "queued")]),
        NOW,
    );

    // A document that declares `p1` one flush deep rather than two. Re-opening the
    // outbox to pick that up would discard exactly the queue the depth governs.
    let mut shallower = doc(standard_outputs(), Some((ERRORS, LogLevel::Warn)));
    for component in &mut shallower.components {
        if component.instance == "p1" {
            component.parked_batch_depth = 1;
        }
    }
    let shallower = AppliedBindings::apply(&shallower.to_body())
        .expect("the shallower fixture document applies");
    let lost = outbound.reconcile(&shallower, ["p1"].into_iter());
    assert!(lost.is_empty(), "the queued flush is not thrown away");

    let steps = outbound.on_attached(&shallower, &facts(1_024), NOW);
    assert!(steps.dropped.is_empty());
    assert_eq!(steps.frames.len(), 1, "it goes out at the next attachment");
}

#[test]
#[should_panic(expected = "no component entry for registered instance")]
fn registering_an_undeclared_instance_panics() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("ghost", &bindings);
}

#[test]
fn reconcile_opens_an_outbox_for_a_registration_made_before_the_first_document() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    assert!(!outbound.is_registered("p1"));
    let lost = outbound.reconcile(&bindings, ["p1", "p2"].into_iter());
    assert!(lost.is_empty());
    assert!(outbound.is_registered("p1"));
    assert!(outbound.is_registered("p2"));
}

/// The registration table keeps an instance a new document stops declaring —
/// un-wired is not deregistered — so its outbox stays open with it, and the two
/// tables cannot disagree about whether it has one.
#[test]
fn an_un_wired_instance_keeps_its_outbox_until_it_deregisters() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &bindings);
    outbound.flush(
        &bindings,
        None,
        "p1",
        flush_of(vec![entry(OUT, "queued")]),
        NOW,
    );

    // The instance is still registered, but a new document no longer declares
    // its component.
    let lost = outbound.reconcile(&un_wired("p1"), ["p1", "p2"].into_iter());
    assert!(lost.is_empty(), "nothing died with the un-wiring");
    assert!(outbound.is_registered("p1"));
    assert!(
        outbound.is_registered("p2"),
        "and a registration made before the first document still opens one"
    );

    // A completing activation inside the window before the page reloads finds its
    // outbox, and what it composed names a channel the wiring in force no longer
    // admits — so the offer itself refuses it rather than queueing a frame the peer
    // would answer with a protocol close.
    let refused = outbound.flush(
        &un_wired("p1"),
        None,
        "p1",
        flush_of(vec![entry(OUT, "in flight")]),
        NOW,
    );
    assert_eq!(refused.dropped, vec!["p1".to_string()]);
    assert!(refused.frames.is_empty());
    let steps = outbound.on_attached(&un_wired("p1"), &facts(1_024), NOW);
    assert_eq!(
        steps.dropped,
        vec!["p1".to_string()],
        "and the one queued under the old wiring goes at the attachment"
    );
    assert_eq!(outbound.dropped_count("p1"), 2);

    // And the unmount that follows the reload answers cleanly.
    assert!(outbound.deregister("p1").is_empty());
    assert!(!outbound.is_registered("p1"));
}

/// An instance registered before the page's first document that the document does
/// not declare never gets an outbox — and its unmount is still total.
#[test]
fn deregistering_an_instance_that_never_held_an_outbox_answers_nothing() {
    let mut outbound = SurfaceOutbound::new();
    outbound.reconcile(&un_wired("p1"), ["p1"].into_iter());
    assert!(!outbound.is_registered("p1"));
    assert!(outbound.deregister("p1").is_empty());
}

#[test]
fn reconcile_closes_the_outbox_of_an_instance_that_deregistered() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &bindings);
    outbound.register("p2", &bindings);
    outbound.reconcile(&bindings, ["p2"].into_iter());
    assert!(!outbound.is_registered("p1"));
    assert!(outbound.is_registered("p2"));
}

#[test]
fn a_queued_flush_goes_out_at_the_next_attachment() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &bindings);
    let queued = outbound.flush(
        &bindings,
        None,
        "p1",
        flush_of(vec![entry(OUT, "queued")]),
        NOW,
    );
    assert!(queued.frames.is_empty());

    let steps = outbound.on_attached(&bindings, &facts(1_024), NOW);
    assert!(steps.dropped.is_empty());
    assert_eq!(steps.frames.len(), 1);
    let correlation = batch_correlation(&steps.frames[0]);
    outbound
        .on_batch_result(correlation, PublishBatchOutcome::Ok, NOW)
        .expect("a correlation this attachment sent");
}

#[test]
fn a_flush_naming_a_channel_the_new_wiring_drops_is_dropped_whole() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &bindings);
    // Composed under a wiring that bound `p1` to both channels, so the offer admits
    // it and the attachment's own wiring is what drops it.
    outbound.flush(
        &also_binding_slow(),
        None,
        "p1",
        flush_of(vec![entry(OUT, "keep"), entry(SLOW, "not mine")]),
        NOW,
    );
    let steps = outbound.on_attached(&bindings, &facts(1_024), NOW);
    assert_eq!(steps.dropped, vec!["p1".to_string()]);
    assert!(steps.frames.is_empty());
}

#[test]
fn a_flush_over_the_new_body_cap_is_dropped_whole() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &bindings);
    outbound.flush(
        &bindings,
        None,
        "p1",
        flush_of(vec![entry(OUT, "0123456789")]),
        NOW,
    );
    let steps = outbound.on_attached(&bindings, &facts(4), NOW);
    assert_eq!(steps.dropped, vec!["p1".to_string()]);
    assert!(steps.frames.is_empty());
}

/// The gate spends **one** body-cap budget across the whole flush, so entries
/// that each clear the cap alone can still lose the flush together. This is the
/// case the legality law was written for, and the only one that tells the
/// aggregate rule apart from the per-entry rule it replaced.
#[test]
fn a_flush_whose_entries_only_sum_over_the_body_cap_is_dropped_whole() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &bindings);
    // 2 × (60 + 22) = 164 charged against a 128-byte cap; 82 each on its own.
    outbound.flush(
        &bindings,
        None,
        "p1",
        flush_of(vec![
            entry(OUT, &"a".repeat(60)),
            entry(OUT, &"b".repeat(60)),
        ]),
        NOW,
    );
    let steps = outbound.on_attached(&bindings, &facts(128), NOW);
    assert_eq!(steps.dropped, vec!["p1".to_string()]);
    assert!(steps.frames.is_empty());
}

/// One byte under the same budget goes out — an inverted or off-by-one
/// comparison would drop this too, and the test above would still pass.
#[test]
fn a_flush_one_byte_inside_the_aggregate_budget_is_sent() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &bindings);
    // 2 × (41 + 22) = 126, one under the 127-byte cap.
    outbound.flush(
        &bindings,
        None,
        "p1",
        flush_of(vec![
            entry(OUT, &"a".repeat(41)),
            entry(OUT, &"b".repeat(41)),
        ]),
        NOW,
    );
    let steps = outbound.on_attached(&bindings, &facts(127), NOW);
    assert!(steps.dropped.is_empty(), "{steps:?}");
    assert_eq!(steps.frames.len(), 1);
}

/// The channel address is charged alongside the body. That is what makes the
/// frame-cap derivation a bound rather than an estimate, and it is invisible to
/// any fixture whose bodies alone decide the verdict: this body clears the cap
/// by a wide margin and the flush still dies.
#[test]
fn a_flush_refused_only_for_its_channel_bytes_is_dropped_whole() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &bindings);
    outbound.flush(&bindings, None, "p1", flush_of(vec![entry(OUT, "ab")]), NOW);
    // The body is 2 bytes against a 16-byte cap; the 22-byte channel is what
    // overruns it.
    assert!(OUT.len() > 16);
    let steps = outbound.on_attached(&bindings, &facts(16), NOW);
    assert_eq!(steps.dropped, vec!["p1".to_string()]);
    assert!(steps.frames.is_empty());
}

/// A control op charges its channel at this gate too, so a flush of ops alone
/// answers to the same budget as one of entries.
#[test]
fn a_flush_of_control_ops_alone_answers_to_the_aggregate_budget() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &bindings);
    outbound.flush(
        &bindings,
        None,
        "p1",
        FlushBatch {
            entries: Vec::new(),
            ops: vec![
                op(OUT, 1, DeferredOpKind::Cancel),
                op(OUT, 2, DeferredOpKind::Cancel),
            ],
        },
        NOW,
    );
    // 2 × 22 channel bytes against a 32-byte cap.
    let steps = outbound.on_attached(&bindings, &facts(32), NOW);
    assert_eq!(steps.dropped, vec!["p1".to_string()]);
    assert!(steps.frames.is_empty());
}

#[test]
fn a_flush_whose_composed_frame_is_over_the_new_frame_cap_is_dropped_whole() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &bindings);
    // The batch clears the legality law with room to spare — the body cap is
    // 4 KiB against 444 charged bytes — so the frame cap is the only gate left
    // to decide it. Anything tighter and the law short-circuits the `&&` and
    // this clause is never asked.
    let wide = || {
        flush_of(vec![
            entry(OUT, &"a".repeat(200)),
            entry(OUT, &"b".repeat(200)),
        ])
    };
    let mut shrunk = facts(4_096);
    shrunk.max_frame_bytes = 300;
    let steps = outbound.flush(&bindings, None, "p1", wide(), NOW);
    assert!(steps.frames.is_empty());
    let steps = outbound.on_attached(&bindings, &shrunk, NOW);
    assert_eq!(steps.dropped, vec!["p1".to_string()]);
    assert!(steps.frames.is_empty());

    // The same flush at the frame cap the peer actually derives is sent, so an
    // inverted comparison cannot hide behind the refusal above.
    let mut fresh = SurfaceOutbound::new();
    fresh.register("p1", &bindings);
    fresh.flush(&bindings, None, "p1", wide(), NOW);
    let steps = fresh.on_attached(&bindings, &facts(4_096), NOW);
    assert!(steps.dropped.is_empty(), "{steps:?}");
    assert_eq!(steps.frames.len(), 1);
}

/// The op half of the re-validation has to admit a legitimate op, not only refuse
/// a bad one: an inverted check would drop every flush that carried a deferral
/// control, entries and all, at every reconnect.
#[test]
fn a_flushs_legitimate_control_ops_survive_re_validation() {
    let bindings = wiring();
    let batch = FlushBatch {
        entries: vec![entry(OUT, "keep")],
        ops: vec![
            op(OUT, 1, DeferredOpKind::Cancel),
            op(
                OUT,
                2,
                DeferredOpKind::Edit {
                    body: None,
                    deliver_after: Some(9_000),
                },
            ),
        ],
    };
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &bindings);
    outbound.flush(&bindings, None, "p1", batch.clone(), NOW);

    let steps = outbound.on_attached(&bindings, &facts(1_024), NOW);
    assert!(steps.dropped.is_empty());
    match &steps.frames[..] {
        [
            ClientFrame::PublishBatch {
                publishes,
                deferred_ops,
                ..
            },
        ] => {
            assert_eq!(publishes, &batch.entries);
            assert_eq!(deferred_ops, &batch.ops);
        }
        other => panic!("expected one PublishBatch frame, got {other:?}"),
    }
}

#[test]
fn a_flushs_control_ops_are_re_checked_like_its_entries() {
    let bindings = wiring();
    let over_cap = FlushBatch {
        entries: Vec::new(),
        ops: vec![op(
            OUT,
            1,
            DeferredOpKind::Edit {
                body: Some("0123456789".into()),
                deliver_after: None,
            },
        )],
    };
    // `SLOW` is `p2`'s output channel, which the attachment's wiring does not have
    // `p1` publishing on.
    let unbound_channel = FlushBatch {
        entries: Vec::new(),
        ops: vec![op(SLOW, 2, DeferredOpKind::Cancel)],
    };
    let composed_under = also_binding_slow();
    for batch in [over_cap, unbound_channel] {
        let mut outbound = SurfaceOutbound::new();
        outbound.register("p1", &bindings);
        outbound.flush(&composed_under, None, "p1", batch, NOW);
        let steps = outbound.on_attached(&bindings, &facts(4), NOW);
        assert_eq!(steps.dropped, vec!["p1".to_string()]);
    }
}

/// The standard wiring with `OUT` declared `non_text`.
fn declaring_out_non_text() -> AppliedBindings {
    let mut declared = doc(standard_outputs(), Some((ERRORS, LogLevel::Warn)));
    for wire in &mut declared.wire_channels {
        if wire.channel == OUT {
            wire.non_text = true;
        }
    }
    AppliedBindings::apply(&declared.to_body()).expect("the declared fixture document applies")
}

fn non_text_body(bytes: &[u8]) -> MessageBody {
    MessageBody::from_parts(Some("application/octet-stream"), bytes)
        .expect("a well-formed non-text body")
}

/// A flush carrying non-text bodies to `OUT`, composed while `OUT` was declared
/// `non_text`: an entry, and an edit that changes a parked body.
fn non_text_flush() -> FlushBatch {
    FlushBatch {
        entries: vec![BatchEntry {
            body: non_text_body(&[0xff, 0x00, 0xfe]),
            ..entry(OUT, "")
        }],
        ops: vec![op(
            OUT,
            1,
            DeferredOpKind::Edit {
                body: Some(non_text_body(&[0x80, 0x81])),
                deliver_after: None,
            },
        )],
    }
}

/// A flush queued while its channel was declared `non_text` goes out at an
/// attachment whose wiring still declares it so, non-text bodies and all.
#[test]
fn a_queued_non_text_flush_survives_a_wiring_that_still_declares_its_channel() {
    let declared = declaring_out_non_text();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &declared);
    let queued = outbound.flush(&declared, None, "p1", non_text_flush(), NOW);
    assert!(queued.frames.is_empty() && queued.dropped.is_empty());

    let steps = outbound.on_attached(&declared, &facts(1_024), NOW);
    assert!(steps.dropped.is_empty(), "{steps:?}");
    match &steps.frames[..] {
        [
            ClientFrame::PublishBatch {
                publishes,
                deferred_ops,
                ..
            },
        ] => {
            assert_eq!(publishes, &non_text_flush().entries);
            assert_eq!(deferred_ops, &non_text_flush().ops);
        }
        other => panic!("expected one PublishBatch frame, got {other:?}"),
    }
}

/// The peer answers a non-text body on a text-only channel with a protocol
/// close, so a flush queued under a wiring that declared its channel `non_text`
/// and offered under one that does not is dropped whole — by an entry's body or
/// by an edit's alone.
#[test]
fn a_queued_non_text_flush_is_dropped_when_its_channel_becomes_text_only() {
    let declared = declaring_out_non_text();
    let text_only = wiring();
    let entry_only = FlushBatch {
        ops: Vec::new(),
        ..non_text_flush()
    };
    let edit_only = FlushBatch {
        entries: vec![entry(OUT, "text")],
        ..non_text_flush()
    };
    for batch in [non_text_flush(), entry_only, edit_only] {
        let mut outbound = SurfaceOutbound::new();
        outbound.register("p1", &declared);
        outbound.flush(&declared, None, "p1", batch, NOW);
        let steps = outbound.on_attached(&text_only, &facts(1_024), NOW);
        assert_eq!(steps.dropped, vec!["p1".to_string()]);
        assert!(steps.frames.is_empty());
        assert_eq!(outbound.dropped_count("p1"), 1);
    }
}

/// The same gate at the offer: a flush composed under a declaring wiring and
/// offered once a text-only one is in force never queues.
#[test]
fn a_non_text_flush_offered_under_a_text_only_wiring_is_refused() {
    let text_only = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &text_only);
    let steps = outbound.flush(&text_only, None, "p1", non_text_flush(), NOW);
    assert_eq!(steps.dropped, vec!["p1".to_string()]);
    let steps = outbound.on_attached(&text_only, &facts(1_024), NOW);
    assert!(steps.frames.is_empty() && steps.dropped.is_empty());
}

#[test]
fn a_detach_leaves_the_queue_and_frees_the_wire() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &bindings);
    outbound.on_attached(&bindings, &facts(1_024), NOW);
    outbound.flush(
        &bindings,
        Some(&facts(1_024)),
        "p1",
        flush_of(vec![entry(OUT, "sent")]),
        NOW,
    );
    outbound.on_detached();
    // The unanswered flush died with its attachment; the next one queues rather
    // than waiting behind it.
    outbound.flush(
        &bindings,
        None,
        "p1",
        flush_of(vec![entry(OUT, "queued")]),
        NOW,
    );
    let steps = outbound.on_attached(&bindings, &facts(1_024), NOW);
    assert_eq!(steps.frames.len(), 1);
    assert!(steps.dropped.is_empty());
}

#[test]
fn a_metered_flush_is_re_parked_and_re_offered_on_the_tick() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &bindings);
    outbound.on_attached(&bindings, &facts(1_024), NOW);
    let sent = outbound.flush(
        &bindings,
        Some(&facts(1_024)),
        "p1",
        flush_of(vec![entry(OUT, "sent")]),
        NOW,
    );
    let correlation = batch_correlation(&sent.frames[0]);
    outbound
        .on_batch_result(correlation, PublishBatchOutcome::RateLimited, NOW)
        .expect("a correlation this attachment sent");
    assert_eq!(outbound.rate_limited_count("p1"), 1);
    let retried = outbound.on_retry_tick(NOW);
    assert_eq!(retried.frames.len(), 1);
}

// --- the embedder's own discard ----------------------------------------------

/// The kill path's half of the outbox: a component taken terminal loses what it
/// had queued, and its outbox stays open because it is still registered.
#[test]
fn discarding_a_dead_instances_queue_drops_its_flushes() {
    let bindings = wiring();
    let mut outbound = SurfaceOutbound::new();
    outbound.register("p1", &bindings);
    outbound.flush(
        &bindings,
        None,
        "p1",
        flush_of(vec![entry(OUT, "one")]),
        NOW,
    );
    outbound.flush(
        &bindings,
        None,
        "p1",
        flush_of(vec![entry(OUT, "two")]),
        NOW,
    );

    assert_eq!(outbound.discard_parked("p1", NOW).flushes, 2);
    assert!(outbound.is_registered("p1"));
    let steps = outbound.on_attached(&bindings, &facts(1_024), NOW);
    assert!(
        steps.frames.is_empty() && steps.dropped.is_empty(),
        "there is nothing left to re-validate or send"
    );
}

#[test]
fn check_publish_maps_each_single_failure_to_its_variant() {
    assert_eq!(
        check_publish(false, || true, || false, 0, 100),
        Err(PublishCheckReject::NotConnected)
    );
    assert_eq!(
        check_publish(true, || false, || false, 0, 100),
        Err(PublishCheckReject::UnboundPort)
    );
    assert_eq!(
        check_publish(true, || true, || false, 101, 100),
        Err(PublishCheckReject::BodyTooLarge { len: 101, max: 100 })
    );
    assert_eq!(
        check_publish(true, || true, || true, 0, 100),
        Err(PublishCheckReject::ParameterizedPort)
    );
}

#[test]
fn a_parameterized_port_is_judged_after_the_binding_and_before_the_cap() {
    assert_eq!(
        check_publish(
            true,
            || false,
            || panic!("parameterized is asked only of a bound port"),
            999,
            100
        ),
        Err(PublishCheckReject::UnboundPort)
    );
    assert_eq!(
        check_publish(true, || true, || true, 999, 100),
        Err(PublishCheckReject::ParameterizedPort)
    );
}

#[test]
fn check_publish_order_is_not_connected_then_unbound_then_too_large() {
    // All predicates failing → the first (NotConnected) wins.
    assert_eq!(
        check_publish(false, || false, || false, 999, 100),
        Err(PublishCheckReject::NotConnected)
    );
    // Reachable but both unbound and oversized → UnboundPort wins over
    // BodyTooLarge.
    assert_eq!(
        check_publish(true, || false, || false, 999, 100),
        Err(PublishCheckReject::UnboundPort)
    );
}

#[test]
fn check_publish_body_at_cap_is_ok() {
    assert_eq!(check_publish(true, || true, || false, 100, 100), Ok(()));
}

#[test]
fn check_publish_is_lazy_when_unreachable() {
    // The bound closure must not run when there is no reachable target: the
    // front door's gate resolves the port against a table it holds only while a
    // document is in force, so a non-lazy check would look it up on exactly the
    // reconnect path this pins.
    let reject = check_publish(
        false,
        || panic!("output_bound must not be evaluated when unreachable"),
        || panic!("parameterized must not be evaluated when unreachable"),
        0,
        100,
    );
    assert_eq!(reject, Err(PublishCheckReject::NotConnected));
}

#[test]
fn a_report_field_under_its_cap_is_untouched() {
    assert_eq!(truncate_report_field("short".to_string(), 64), "short");
}

#[test]
fn an_oversized_report_field_is_cut_on_a_char_boundary_and_marked() {
    // 11 ASCII bytes then 16 two-byte code points, and a cap whose naive cut
    // (32 − the marker's 14 bytes = 18) lands *inside* the fourth `é`. The walk
    // back to 17 is what this pins: a byte truncation there would panic.
    let value = format!("{}{}", "a".repeat(11), "é".repeat(16));
    let out = truncate_report_field(value, 32);
    assert_eq!(
        out,
        format!("{}{}…[truncated]", "a".repeat(11), "é".repeat(3))
    );
    assert!(out.len() <= 32, "{} bytes", out.len());
}

#[test]
#[should_panic(expected = "smaller than the truncation marker")]
fn a_cap_under_the_marker_length_dies_loudly() {
    truncate_report_field("anything at all".to_string(), 4);
}

/// The standard wiring with `p1` granted `blobs`.
fn wiring_granting_p1_blobs() -> AppliedBindings {
    let mut doc = doc(standard_outputs(), Some((ERRORS, LogLevel::Warn)));
    doc.components[0].grants.push(ComponentGrant::Blobs);
    AppliedBindings::apply(&doc.to_body()).expect("the fixture document applies")
}

fn attaching_entry(channel: &str) -> BatchEntry {
    entry(channel, "with a blob").attachments(vec![brenn_attach_proto::PublishAttachment::new(
        brenn_attach_proto::AttachmentName::new("pic").expect("a valid name"),
        BlobHandle(1),
    )])
}

#[test]
fn an_entry_naming_attachments_survives_only_under_the_blobs_grant() {
    let flush = flush_of(vec![attaching_entry(OUT)]);
    assert!(survives(&wiring_granting_p1_blobs(), "p1", &flush, None));
    assert!(!survives(&wiring(), "p1", &flush, None));
    // A plain entry needs no grant.
    assert!(survives(
        &wiring(),
        "p1",
        &flush_of(vec![entry(OUT, "plain")]),
        None
    ));
}

#[test]
fn an_entry_naming_attachments_survives_only_on_its_instances_own_output() {
    let bindings = wiring_granting_p1_blobs();
    // `SLOW` is p2's output, and the error channel is no instance's.
    for channel in [SLOW, ERRORS] {
        assert!(!survives(
            &bindings,
            "p1",
            &flush_of(vec![attaching_entry(channel)]),
            None
        ));
    }
}

#[test]
#[should_panic(expected = "names the page-local channel")]
fn a_wire_entry_naming_attachments_on_a_page_local_channel_is_a_bug() {
    survives(
        &wiring_granting_p1_blobs(),
        "p1",
        &flush_of(vec![attaching_entry(NOTES)]),
        None,
    );
}
