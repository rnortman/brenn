// The surface kinds' DOM transcripts, wasmtime half.
//
// The artifacts the page loads transpiled — `brenn_echo_stub.wasm`,
// `brenn_meeting.wasm`, `brenn_chrome.wasm` — and the second shell built on the
// shell kit, `brenn_processor_shell_test.wasm`, driven through scripted
// activation sequences against `brenn-page-harness`, the recording
// implementation of the page's imports, and reduced to an ordered transcript of
// what each asked the page to do.
//
// Why this suite exists: every other test of a page-hosted kind's DOM behaviour
// is a `wasm_bindgen_test` in a browser suite nothing in CI runs
// (TODO(surface-wasm-test-in-ci)). This one runs where the rest of the Rust
// tree runs, so a migrated UI kind's actual element calls, gesture handling and
// publish taxonomy are executable coverage rather than inspection.
//
// What is left here is this suite's own: which artifacts it drives, their
// marker vocabularies, and the scripted fixtures built out of the harness's
// activation constructors.

use std::collections::{BTreeMap, BTreeSet};

use brenn_chrome::spec::port::{LAYOUT, LINK_STATE, SURFACE_STATE, TAKEOVER, TOAST};
use brenn_envelope::grants::ComponentGrant::{Alert, Config, Dom, Log, Ports, Store};
use brenn_envelope::testutils::NOW_MS;
use brenn_meeting::logic::{AckTarget, SNOOZE_SECS, dismiss_body, snooze_body};
use brenn_page_harness::{
    Declared, GestureBody, GestureDetail, GestureModifiers, GesturePointer, Harness, Listener,
    Page, ROOT, bus, delivery_on, gesture, gesture_at, gesture_body, gesture_with, mount, ports,
    sync_call,
};
use brenn_surface_wire::{
    CONTROL_PLANE_VERSION, InstanceState, LinkState, LinkStateBody, OverlayStateBody,
    SurfaceStateBody, SurfaceStateInstance, TakeoverAction, TakeoverBody, TakeoverMode, ToastBody,
    ToastSeverity, ToastSource, ViewportBody,
};
use chrono::{DateTime, Duration, Utc};

mod common;

/// The one input port echo-stub's specification binds.
const ECHO_IN_PORT: &str = "messages";

/// The one output port it publishes on.
const ECHO_OUT_PORT: &str = "out";

/// The `io` port its state rides between activations.
const ECHO_STATE_PORT: &str = "state";

/// Echo-stub's five sync ports: four buttons and the scrollback's pick.
/// Literals because this suite does not depend on its crate; must match the
/// specification or the harness panics.
const SEND: &str = "send";
const SEND_CUSTOM: &str = "send-custom";
const PANIC: &str = "panic";
const ANIMATE: &str = "animate";
const PICK: &str = "pick";

/// What echo-stub's `animate` button hands `dom.animate`, as the transcript
/// records it: an easing no browser accepts, so the page refuses it.
const ECHO_ANIMATE_CALL: &str = "dom.animate(n2, [{\"opacity\":0.5},{\"opacity\":1}], \
     {\"duration\":200,\"easing\":\"ease-out-back\"})";

/// The delivered body that makes echo-stub fail *after* its state has been
/// stored.
const FAIL_AFTER_STORE: &str = "__fail-after-store__";

/// The component's scrollback cap. A copy of its own private constant; the test
/// that uses it asserts the observable bound rather than the number.
const MAX_SCROLLBACK_ENTRIES: usize = 100;

/// meeting's bound input ports, and the two sync ports its buttons ask for.
const AGENDA_PORT: &str = brenn_meeting::spec::port::AGENDA;
const ACKS_PORT: &str = brenn_meeting::spec::port::ACKS;
const MEETING_CONFIG_PORT: &str = brenn_meeting::spec::port::CONFIG;
const MEETING_TICK_PORT: &str = brenn_meeting::spec::port::TICK;
const DISMISS: &str = brenn_meeting::spec::SyncPort::Dismiss.name();
const SNOOZE: &str = brenn_meeting::spec::SyncPort::Snooze.name();

/// The `io` port meeting's state rides between activations, and the `out` port
/// it announces a takeover transition on.
const MEETING_STATE_PORT: &str = "state";
const MEETING_TAKEOVER_PORT: &str = "takeover";

/// The instance chrome runs as in this fixture, and the one other instance
/// already registered on the page it arranges.
const CHROME_INSTANCE: &str = "chrome";
const SIBLING_INSTANCE: &str = "panel-1";

/// A second sibling, registered by the takeover tests beside the first so one
/// can hold the plane while the other is the panel it covers or hides.
const SECOND_SIBLING: &str = "panel-2";

/// The sync port chrome's one delegated toast listener asks for.
const TOAST_DISMISS: &str = brenn_chrome::spec::SyncPort::ToastDismiss.name();

/// The `io` port chrome's state rides between activations.
const CHROME_STATE_PORT: &str = "state";

/// echo-stub, linked with exactly what its specification requires.
fn echo_stub() -> Harness {
    Harness::new(
        &common::artifact_path("brenn_echo_stub"),
        &common::spec_path("echo-stub"),
        Page::new(),
    )
    .retaining_state(ECHO_STATE_PORT)
}

/// echo-stub, mounted: every test past the mount transcript is about what an
/// activation *after* the mount does.
fn echo_stub_mounted() -> Harness {
    Harness::mount(echo_stub())
}

/// mode-clock's bound ports: the retained config snapshot, the boundary wake it
/// parks for itself, and the port its state rides.
const MODE_TICK_PORT: &str = "tick";
const MODE_STATE_PORT: &str = "state";
const MODE_THEME_PORT: &str = "theme";

/// mode-clock, the one headless kind: it holds `dom` for the zone offset and
/// draws nothing.
fn mode_clock() -> Harness {
    Harness::new(
        &common::artifact_path("brenn_mode_clock"),
        &common::spec_path("mode-clock"),
        Page::new(),
    )
    .retaining_state(MODE_STATE_PORT)
}

/// protobar's bound ports, and the markers on the two elements it builds.
const PROTOBAR_IN_PORT: &str = "messages";
const PROTOBAR_STATE_PORT: &str = "state";
const PROTOBAR_MESSAGE_MARKER: &str = "data-protobar-message";
const PROTOBAR_STATUS_MARKER: &str = "data-protobar-status";

/// protobar: the kind whose whole state — priority slots, view handles and the
/// render it diffs against — rides the state port.
fn protobar() -> Harness {
    Harness::new(
        &common::artifact_path("brenn_protobar"),
        &common::spec_path("protobar"),
        Page::new(),
    )
    .retaining_state(PROTOBAR_STATE_PORT)
}

fn meeting_unmounted() -> Harness {
    Harness::new(
        &common::artifact_path("brenn_meeting"),
        &common::spec_path("meeting"),
        Page::new(),
    )
    .retaining_state(MEETING_STATE_PORT)
}

fn meeting() -> Harness {
    Harness::mount(meeting_unmounted())
}

/// chrome, the one kind holding page authority.
fn chrome_unmounted() -> Harness {
    Harness::new(
        &common::artifact_path("brenn_chrome"),
        &common::spec_path("chrome"),
        Page::with_page_authority(CHROME_INSTANCE, SIBLING_INSTANCE),
    )
    .retaining_state(CHROME_STATE_PORT)
}

fn chrome() -> Harness {
    Harness::mount(chrome_unmounted())
}

/// An ordinary delivery on echo-stub's one bound input port.
fn delivery(context: &[&str], new: &[&str], dropped: u32) -> bus::Activation {
    delivery_on(ECHO_IN_PORT, context, new, dropped)
}

/// The whole of what the mount activation asks the page for, in order.
///
/// Regenerate deliberately, never to make this pass: this is the one executable
/// statement in CI of what a migrated UI kind draws.
const MOUNT_TRANSCRIPT: &[&str] = &[
    "dom.root -> n1",
    "dom.create-element(div) -> n2",
    "dom.set-attribute(n2, data-echo-status, \"\")",
    "dom.set-text(n2, \"awaiting data\")",
    "dom.create-element(div) -> n3",
    "dom.set-attribute(n3, data-echo-scrollback, \"\")",
    "dom.create-element(button) -> n4",
    "dom.set-attribute(n4, data-echo-send, \"\")",
    "dom.set-text(n4, \"send\")",
    "dom.create-element(input) -> n5",
    "dom.set-attribute(n5, data-echo-input, \"\")",
    "dom.set-attribute(n5, type, \"text\")",
    "dom.create-element(button) -> n6",
    "dom.set-attribute(n6, data-echo-send-custom, \"\")",
    "dom.set-text(n6, \"send custom\")",
    "dom.create-element(button) -> n7",
    "dom.set-attribute(n7, data-echo-panic, \"\")",
    "dom.set-text(n7, \"panic\")",
    "dom.create-element(button) -> n8",
    "dom.set-attribute(n8, data-echo-animate, \"\")",
    "dom.set-text(n8, \"animate\")",
    "dom.create-element(div) -> n9",
    "dom.set-attribute(n9, data-echo-animate-result, \"\")",
    "dom.create-element(div) -> n10",
    "dom.set-attribute(n10, data-echo-picked, \"\")",
    "dom.append(n1, n2)",
    "dom.append(n1, n3)",
    "dom.append(n1, n4)",
    "dom.append(n1, n5)",
    "dom.append(n1, n6)",
    "dom.append(n1, n7)",
    "dom.append(n1, n8)",
    "dom.append(n1, n9)",
    "dom.append(n1, n10)",
    "dom.listen(n4, click, send)",
    "dom.listen(n6, click, send-custom)",
    "dom.listen(n7, click, panic)",
    "dom.listen(n8, click, animate)",
    "dom.listen(n3, click, pick)",
    "dom.set-text(n2, \"sent: 0  drops: 0\")",
    // The last thing every activation does: the state the next one reads back.
    // The handles in it are the elements built above, which the mount owns and
    // the memory does not.
    "ports.publish(state, \"{\\\"view\\\":{\\\"status\\\":2,\\\"scrollback\\\":3,\\\"input\\\":5,\\\"animate_result\\\":9,\\\"picked\\\":10},\\\"entries\\\":[],\\\"drops\\\":0,\\\"sent\\\":0}\")",
];

#[test]
fn the_mount_activation_builds_the_view_and_wires_its_gestures() {
    let mut harness = echo_stub();
    harness.call(mount());
    assert_eq!(harness.transcript(), MOUNT_TRANSCRIPT);

    let root_children = harness.page().children(ROOT);
    assert_eq!(root_children.len(), 9, "{root_children:?}");
    assert_eq!(
        harness.page().listeners,
        vec![
            Listener {
                node: 4,
                event: "click".to_string(),
                port: SEND.to_string()
            },
            Listener {
                node: 6,
                event: "click".to_string(),
                port: SEND_CUSTOM.to_string()
            },
            Listener {
                node: 7,
                event: "click".to_string(),
                port: PANIC.to_string()
            },
            Listener {
                node: 8,
                event: "click".to_string(),
                port: ANIMATE.to_string()
            },
            Listener {
                node: 3,
                event: "click".to_string(),
                port: PICK.to_string()
            },
        ]
    );
    assert!(
        harness.page().published_on(ECHO_OUT_PORT).is_empty(),
        "mounting publishes nothing but its own state"
    );
}

/// The retained-state port is where a kind's state lives between activations,
/// and the counters here prove the round trip: linear memory holds nothing
/// across calls, so a `sent` that advances can only have come back off the
/// port.
#[test]
fn the_state_port_carries_the_counters_between_activations() {
    let mut harness = echo_stub_mounted();
    let send = harness.page().marked_child(ROOT, "data-echo-send");
    harness.call(gesture(SEND, send));
    let after_first = state_writes(harness.transcript());
    harness.call(gesture(SEND, send));
    let after_second = state_writes(harness.transcript());

    assert_eq!(after_first.len(), 1, "{after_first:?}");
    assert_eq!(after_second.len(), 1, "{after_second:?}");
    assert!(after_first[0].contains("\\\"sent\\\":1"), "{after_first:?}");
    assert!(
        after_second[0].contains("\\\"sent\\\":2"),
        "the second press counted from the first press's state: {after_second:?}"
    );
}

/// An unchanged state costs no message and no budget: the helper compares what
/// it is asked to store with what it read and publishes only a difference.
#[test]
fn an_activation_that_changes_nothing_writes_no_state() {
    let mut harness = echo_stub_mounted();
    harness.call(delivery(&["seen before"], &[], 0));
    let writes = state_writes(harness.transcript());
    assert!(
        writes.is_empty(),
        "nothing about this activation changed the state: {writes:?}"
    );
}

/// A state body that is not this kind's shape is a version skew across a
/// deploy, not a host fault. echo-stub cannot go on without its view handles,
/// so it refuses the activation rather than rebuilding a second view over the
/// first one.
#[test]
fn a_state_body_this_kind_cannot_read_refuses_the_activation() {
    let mut harness = echo_stub().seeding_state("{\"view\":\"not a view\"}");
    let refusal = harness.call_expecting_a_refusal(mount());
    let refusal = format!("{refusal:?}");
    assert!(
        refusal.contains("retained state on port \\\"state\\\" is unreadable"),
        "{refusal}"
    );
}

/// The state publishes in a transcript, in order.
fn state_writes(transcript: Vec<String>) -> Vec<String> {
    transcript
        .into_iter()
        .filter(|line| line.starts_with("ports.publish(state,"))
        .collect()
}

/// A kind whose `io state` port is not bound sees no window on it. That is a
/// deployment fault and not a first mount, and the two must not look alike: a
/// cell that started from a default instead would make an instance whose state
/// never persists behave exactly like one that has none yet.
#[test]
fn an_unbound_state_port_refuses_the_activation_by_name() {
    let mut harness = Harness::new(
        &common::artifact_path("brenn_echo_stub"),
        &common::spec_path("echo-stub"),
        Page::new(),
    );
    let refusal = harness.call_expecting_a_refusal(mount());
    let refusal = format!("{refusal:?}");
    assert!(refusal.contains("no window for port"), "{refusal}");
    assert!(refusal.contains("state"), "{refusal}");
    assert!(refusal.contains("the port is not bound"), "{refusal}");
}

/// The state write is the SDK's publish, not the component's, and a host that
/// refuses it has lost this activation's state. echo-stub's state carries its
/// view handles, so it cannot go on from the body it read: the activation
/// fails, whichever refusal it was. Neither is a trap — a state body's size is
/// driven by what the component was sent, so trapping on the per-message cap
/// would make a large message a way to kill an instance.
#[test]
fn a_refused_state_write_fails_an_activation_whose_state_holds_handles() {
    for refusal in [
        ports::PublishError::QuotaExceeded,
        ports::PublishError::InvalidPayload("payload 99 bytes exceeds max 8".to_string()),
    ] {
        let mut harness = echo_stub_mounted();
        harness
            .page()
            .publish_answer_on
            .insert(ECHO_STATE_PORT.to_string(), refusal.clone());
        let send = harness.page().marked_child(ROOT, "data-echo-send");
        let error = harness.call_expecting_a_refusal(gesture(SEND, send));
        let error = format!("{error:?}");
        assert!(
            error.contains("retained state publish on port \\\"state\\\""),
            "{refusal:?}: {error}"
        );
        assert!(
            error.contains("bytes) was refused"),
            "the diagnostic names the body's size: {error}"
        );
    }
}

/// The other half of that decision: a kind whose state is a recomputable
/// summary loses a recomputation and nothing else, so a refused write is
/// reported and the activation stands — which is what keeps its self-tick
/// chain, parked in the same activation, alive.
#[test]
fn a_refused_state_write_is_reported_where_the_state_is_recomputable() {
    let mut harness = mode_clock();
    harness.page().publish_answer_on.insert(
        MODE_STATE_PORT.to_string(),
        ports::PublishError::QuotaExceeded,
    );
    harness.call(mount());

    let transcript = harness.transcript();
    assert!(
        transcript
            .iter()
            .any(|line| line.starts_with("log.error(") && line.contains("state")),
        "the refusal is reported, not swallowed: {transcript:?}"
    );
    assert_eq!(
        harness.page().published_on(MODE_THEME_PORT).len(),
        1,
        "the recompute this activation did still reached the shell"
    );
    assert_eq!(
        harness
            .page()
            .parked
            .iter()
            .filter(|parked| parked.port == MODE_TICK_PORT)
            .count(),
        1,
        "and the chain that causes the next activation is still armed"
    );
}

/// A page discards a failed activation's whole publish buffer, so the harness
/// must too: a suite that kept the state body a failing activation wrote would
/// model a lifetime the browser does not have, in tree and out of it.
#[test]
fn a_failed_activation_leaves_the_last_committed_state_body() {
    let mut harness = echo_stub_mounted();
    harness.call(delivery(&[], &["first"], 1));
    harness.transcript();

    // This one renders, counts its drops and writes its state, and only then
    // fails.
    harness.call_expecting_a_refusal(delivery(&[], &[FAIL_AFTER_STORE], 4));
    assert_eq!(
        state_writes(harness.transcript()).len(),
        1,
        "the failing activation did publish a state body"
    );

    harness.call(delivery(&[], &["third"], 0));
    let status = harness.page().marked_child(ROOT, "data-echo-status");
    assert_eq!(
        harness.page().text_of(status),
        "sent: 0  drops: 1",
        "the failed activation's four drops went with its publish buffer"
    );
}

/// The body a state-cell hands the component has no window on the state port:
/// the port is the SDK's own mechanism and a component folding through its
/// delivered windows must not meet its own state as traffic. echo-stub says so
/// by refusing such a window, so every one of its scripts above pins the rule.
#[test]
fn the_state_window_is_taken_off_the_activation_the_component_sees() {
    let mut harness = echo_stub_mounted();
    harness.call(delivery(&[], &["one message"], 0));
    let scrollback = harness.page().marked_child(ROOT, "data-echo-scrollback");
    assert_eq!(
        harness.page().children(scrollback).len(),
        1,
        "the state envelope is not a delivery"
    );
}

#[test]
fn a_delivery_renders_its_new_envelopes_and_sums_the_drops() {
    let mut harness = echo_stub_mounted();
    harness.call(delivery(&["seen before"], &["first", "second"], 3));

    let transcript = harness.transcript();
    assert_eq!(
        transcript
            .iter()
            .filter(|line| line.starts_with("dom.create-element"))
            .count(),
        2,
        "only the new envelopes are rendered, never the retained context: {transcript:?}"
    );
    assert!(
        transcript.iter().any(|line| line.contains("first")),
        "{transcript:?}"
    );
    assert!(
        !transcript.iter().any(|line| line.contains("seen before")),
        "the context is what this instance already scrolled back: {transcript:?}"
    );

    let scrollback = harness.page().marked_child(ROOT, "data-echo-scrollback");
    assert_eq!(harness.page().children(scrollback).len(), 2);
    let status = harness.page().marked_child(ROOT, "data-echo-status");
    assert_eq!(harness.page().text_of(status), "sent: 0  drops: 3");
}

#[test]
fn a_press_publishes_a_numbered_message_and_the_status_counts_it() {
    let mut harness = echo_stub_mounted();
    let send = harness.page().marked_child(ROOT, "data-echo-send");
    harness.call(gesture(SEND, send));
    harness.call(gesture(SEND, send));

    assert_eq!(
        harness.page().published_on(ECHO_OUT_PORT),
        ["echo-stub message #1", "echo-stub message #2"],
        "the counter advances only where the publish happened"
    );
    let status = harness.page().marked_child(ROOT, "data-echo-status");
    assert_eq!(harness.page().text_of(status), "sent: 2  drops: 0");
}

/// A press that carries a pointer position says where it landed on its button;
/// one that carries none says nothing more than the counters.
#[test]
fn a_press_with_a_position_appends_it_to_the_status_line() {
    let mut harness = echo_stub_mounted();
    let send = harness.page().marked_child(ROOT, "data-echo-send");
    let at = GestureDetail {
        pointer: Some(GesturePointer {
            x: 12.5,
            y: 7.0,
            width: 60.0,
            height: 20.0,
            button: 0,
            buttons: 0,
            pointer_type: None,
        }),
        modifiers: Some(GestureModifiers::default()),
        ..GestureDetail::default()
    };
    harness.call(gesture_with(SEND, "click", send, send, &at));
    let status = harness.page().marked_child(ROOT, "data-echo-status");
    assert_eq!(
        harness.page().text_of(status),
        "sent: 1  drops: 0 at 12.5,7"
    );

    harness.call(gesture(SEND, send));
    assert_eq!(harness.page().text_of(status), "sent: 2  drops: 0");
}

/// A request on a gesture port that is no gesture body is refused, naming the
/// port, rather than trapping or being read as a default press.
#[test]
fn a_request_that_is_no_gesture_is_refused_with_its_port() {
    let mut harness = echo_stub_mounted();
    let refused = harness
        .receive(&sync_call(SEND, "{}"))
        .expect("a malformed request is a refusal, not a trap")
        .expect_err("a body without `event`, `listener` and `target` is no gesture");
    let bus::ReceiveError::MalformedEnvelope(message) = refused else {
        panic!("the parse failure is a malformed request: {refused:?}");
    };
    assert!(
        message.starts_with(&format!("the gesture request on sync port {SEND:?}: ")),
        "{message}"
    );
    assert!(
        harness.page().published_on(ECHO_OUT_PORT).is_empty(),
        "nothing was sent"
    );
}

#[test]
fn the_custom_send_publishes_the_field_as_it_stood_at_press_time() {
    let mut harness = echo_stub_mounted();
    let input = harness.page().marked_child(ROOT, "data-echo-input");
    // The sync call runs on the press's own event stack, so the component reads
    // the field inside `receive` rather than being handed its content.
    harness.page().element(input).value = "# typed markdown".to_string();
    let send_custom = harness.page().marked_child(ROOT, "data-echo-send-custom");
    harness.call(gesture(SEND_CUSTOM, send_custom));

    let transcript = harness.transcript();
    assert!(
        transcript.contains(&format!("dom.value(n{input}) -> \"# typed markdown\"")),
        "{transcript:?}"
    );
    assert_eq!(
        harness.page().published_on(ECHO_OUT_PORT),
        ["# typed markdown"],
        "the field's text is published verbatim, not JSON-encoded into a string"
    );
}

#[test]
fn a_quota_refusal_is_logged_and_leaves_the_counter_where_it_was() {
    let mut harness = echo_stub_mounted();
    harness.page().publish_answer = Some(ports::PublishError::QuotaExceeded);
    let send = harness.page().marked_child(ROOT, "data-echo-send");
    harness.call(gesture(SEND, send));

    let transcript = harness.transcript();
    assert!(
        transcript.iter().any(|line| line.starts_with("log.error(")),
        "the one transient refusal is reported, not swallowed: {transcript:?}"
    );
    assert!(harness.page().published_on(ECHO_OUT_PORT).is_empty());
    let status = harness.page().marked_child(ROOT, "data-echo-status");
    assert_eq!(
        harness.page().text_of(status),
        "sent: 0  drops: 0",
        "the status line must never claim a message the bus did not see"
    );

    // And the instance is still live: quota is transient, so the next press,
    // accepted, counts.
    harness.page().publish_answer = None;
    harness.call(gesture(SEND, send));
    assert_eq!(
        harness.page().published_on(ECHO_OUT_PORT),
        ["echo-stub message #1"]
    );
}

#[test]
fn a_structural_refusal_takes_the_instance_down() {
    // No later press repairs an unbound port or an oversize body, so the first
    // one is the detection and the instance takes its error card.
    let mut harness = echo_stub_mounted();
    harness.page().publish_answer = Some(ports::PublishError::NotPermitted);
    let send = harness.page().marked_child(ROOT, "data-echo-send");
    harness.call_expecting_a_trap(gesture(SEND, send));
    assert!(
        harness.page().published_on(ECHO_OUT_PORT).is_empty(),
        "the refused publish reached nothing"
    );
}

#[test]
fn the_panic_gesture_traps_the_instance() {
    // The fixture's third button exists to exercise the error-card path from a
    // real component; this is that path, executable.
    let mut harness = echo_stub_mounted();
    let panic_button = harness.page().marked_child(ROOT, "data-echo-panic");
    harness.call_expecting_a_trap(gesture(PANIC, panic_button));
}

/// The `animate` button asks for its animation on the status line and writes
/// what the page answered.
#[test]
fn the_animate_gesture_animates_the_status_line_and_says_so() {
    let mut harness = echo_stub_mounted();
    let animate = harness.page().marked_child(ROOT, "data-echo-animate");
    harness.call(gesture(ANIMATE, animate));

    let transcript = harness.transcript();
    assert!(
        transcript.iter().any(|line| line == ECHO_ANIMATE_CALL),
        "{transcript:?}"
    );
    let result = harness
        .page()
        .marked_child(ROOT, "data-echo-animate-result");
    assert_eq!(harness.page().text_of(result), "animated");
}

/// A browser refusal is a value the guest SDK hands back, not a trap: echo-stub
/// writes the message, the activation stands, and the instance answers the
/// next press.
#[test]
fn a_refused_animation_is_reported_and_the_instance_carries_on() {
    let mut harness = echo_stub_mounted();
    let animate = harness.page().marked_child(ROOT, "data-echo-animate");
    harness.page().with_animate_refusal(1, "boom");
    harness.call(gesture(ANIMATE, animate));

    let result = harness
        .page()
        .marked_child(ROOT, "data-echo-animate-result");
    assert_eq!(harness.page().text_of(result), "refused: boom");

    let send = harness.page().marked_child(ROOT, "data-echo-send");
    harness.call(gesture(SEND, send));
    assert_eq!(
        harness.page().published_on(ECHO_OUT_PORT),
        ["echo-stub message #1"]
    );
}

/// A script that names a sync port the specification does not declare is a
/// broken script: no host can raise that activation, since the kernel refuses
/// the listen that would cause it. It fails here, at the activation, rather
/// than reaching the guest's own refusal.
#[test]
#[should_panic(expected = "does not declare `sync`")]
fn a_gesture_on_a_port_the_specification_does_not_declare_sync_fails_the_script() {
    let mut harness = echo_stub_mounted();
    let _ = harness.receive(&gesture("no-such-port", ROOT));
}

/// Retention is the `io state` port's, and a port that is not `io` cannot carry
/// state between activations however a script names it.
#[test]
#[should_panic(expected = "not declared `io`")]
fn retaining_state_on_a_port_that_is_not_io_fails_the_script() {
    let _ = echo_stub().retaining_state(ECHO_OUT_PORT);
}

/// The harness windows a retained-state port itself, so a script that windows
/// it too would hand the guest two state windows no kernel would build.
#[test]
#[should_panic(expected = "a script must not")]
fn a_scripted_window_on_the_retained_state_port_fails_the_script() {
    let mut harness = echo_stub_mounted();
    let _ = harness.receive(&delivery_on(ECHO_STATE_PORT, &["{}"], &[], 0));
}

/// A delivery windows a port the class binds. One the specification does not
/// declare `in` or `io` is a window no kernel would build.
#[test]
#[should_panic(expected = "does not declare `in` or `io`")]
fn a_delivery_windowing_an_undeclared_port_fails_the_script() {
    let mut harness = echo_stub_mounted();
    let _ = harness.receive(&delivery_on("no-such-port", &[], &["{}"], 0));
}

#[test]
fn the_scrollback_cap_detaches_the_oldest_entries() {
    // The capability offers no traversal and no child count, so the component
    // keeps its own deque of entry handles and detaches from the front. Nothing
    // has executed that until now.
    let mut harness = echo_stub_mounted();
    let overflow = 2;
    let bodies: Vec<String> = (0..MAX_SCROLLBACK_ENTRIES + overflow)
        .map(|i| format!("message {i}"))
        .collect();
    let new: Vec<&str> = bodies.iter().map(String::as_str).collect();
    harness.call(delivery(&[], &new, 0));

    let scrollback = harness.page().marked_child(ROOT, "data-echo-scrollback");
    let children = harness.page().children(scrollback);
    assert_eq!(
        children.len(),
        MAX_SCROLLBACK_ENTRIES,
        "the cap bounds what the page renders"
    );
    assert!(
        harness.page().text_of(children[0]).contains("message 2"),
        "the oldest entries are the ones detached"
    );
    assert!(
        harness
            .page()
            .text_of(children[MAX_SCROLLBACK_ENTRIES - 1])
            .contains(&format!(
                "message {}",
                MAX_SCROLLBACK_ENTRIES + overflow - 1
            )),
        "the newest entry stays"
    );
    let transcript = harness.transcript();
    assert_eq!(
        transcript
            .iter()
            .filter(|line| line.starts_with("dom.remove("))
            .count(),
        overflow,
        "exactly the overflow is detached, one call each"
    );
}

/// echo-stub mounted with three envelopes delivered, and its scrollback's
/// handle and entries, oldest first.
fn echo_stub_with_three_entries() -> (Harness, u64, Vec<u64>) {
    let mut harness = echo_stub_mounted();
    harness.call(delivery(&[], &["first", "second", "third"], 0));
    let scrollback = harness.page().marked_child(ROOT, "data-echo-scrollback");
    let entries = harness.page().children(scrollback);
    assert_eq!(entries.len(), 3, "{entries:?}");
    (harness, scrollback, entries)
}

/// A click on the scrollback as the kernel reports it: the scrollback is the
/// listener, `target` the node hit, `child` the scrollback's child on the path,
/// and the pointer position every mouse event carries.
fn pick_body(scrollback: u64, target: u64, child: Option<u64>) -> bus::Activation {
    gesture_body(
        PICK,
        &GestureBody {
            event: "click".to_string(),
            listener: scrollback,
            target,
            child,
            detail: GestureDetail {
                pointer: Some(GesturePointer {
                    x: 40.0,
                    y: 9.5,
                    width: 300.0,
                    height: 120.0,
                    button: 0,
                    buttons: 0,
                    pointer_type: None,
                }),
                modifiers: Some(GestureModifiers::default()),
                ..GestureDetail::default()
            },
        },
    )
}

fn picked_text(harness: &mut Harness) -> String {
    let picked = harness.page().marked_child(ROOT, "data-echo-picked");
    harness.page().text_of(picked)
}

/// The stub keys on `child`, as a delegating kind does: a hit on the entry
/// itself and a hit on a node beneath it name the same entry.
#[test]
fn a_pick_names_the_entry_the_click_came_through() {
    let (mut harness, scrollback, entries) = echo_stub_with_three_entries();
    let status = harness.page().marked_child(ROOT, "data-echo-status");
    let status_before = harness.page().text_of(status);

    harness.call(pick_body(scrollback, entries[1], Some(entries[1])));
    assert_eq!(picked_text(&mut harness), "picked: 1");

    let beneath = harness.page().mint();
    harness.page().link(entries[1], beneath);
    harness.call(pick_body(scrollback, entries[0], Some(entries[0])));
    assert_eq!(picked_text(&mut harness), "picked: 0");
    harness.call(pick_body(scrollback, beneath, Some(entries[1])));
    assert_eq!(picked_text(&mut harness), "picked: 1");

    assert!(
        harness.page().published_on(ECHO_OUT_PORT).is_empty(),
        "a pick publishes nothing"
    );
    assert_eq!(
        harness.page().text_of(status),
        status_before,
        "a pick moves no counter and reports no press position"
    );
}

/// A click on the scrollback's own surface carries no `child` — the body a
/// host writes when the target is the listener.
#[test]
fn a_pick_on_the_scrollback_itself_names_no_entry() {
    let (mut harness, scrollback, _) = echo_stub_with_three_entries();
    harness.call(pick_body(scrollback, scrollback, None));
    assert_eq!(picked_text(&mut harness), "picked: none");
}

/// The cap trims `entries` and the DOM from the front together, so a position
/// in one is a position in the other after a trim.
#[test]
fn a_pick_after_the_cap_trimmed_the_front_indexes_the_surviving_entries() {
    let mut harness = echo_stub_mounted();
    let bodies: Vec<String> = (0..=MAX_SCROLLBACK_ENTRIES)
        .map(|i| format!("message {i}"))
        .collect();
    let new: Vec<&str> = bodies.iter().map(String::as_str).collect();
    harness.call(delivery(&[], &new, 0));
    let scrollback = harness.page().marked_child(ROOT, "data-echo-scrollback");
    let first = harness.page().children(scrollback)[0];
    assert!(harness.page().text_of(first).contains("message 1"));

    harness.call(pick_body(scrollback, first, Some(first)));
    assert_eq!(picked_text(&mut harness), "picked: 0");
}

/// A `child` the stub built but never put in `entries` is a walk that named
/// the wrong node or bookkeeping that drifted from the DOM: the activation is
/// refused and nothing it did is kept.
#[test]
fn a_pick_naming_a_child_that_is_not_an_entry_is_refused() {
    let (mut harness, scrollback, _) = echo_stub_with_three_entries();
    let send = harness.page().marked_child(ROOT, "data-echo-send");
    harness.transcript();

    let refusal = harness.call_expecting_a_refusal(pick_body(scrollback, send, Some(send)));
    let refusal = format!("{refusal:?}");
    assert!(
        refusal.contains("echo-stub: picked a child that is not a scrollback entry"),
        "{refusal}"
    );
    assert!(
        state_writes(harness.transcript()).is_empty(),
        "a refused pick writes no state"
    );
    assert_eq!(picked_text(&mut harness), "");
}

// ---------------------------------------------------------------------------
// meeting: the press dispatch, which lives entirely in the glue
// ---------------------------------------------------------------------------

/// The instant every meeting fixture is anchored on.
fn now() -> DateTime<Utc> {
    DateTime::from_timestamp_millis(NOW_MS as i64).expect("the fixture clock is representable")
}

/// The one occurrence the agenda fixtures carry: a minute out, which is inside
/// the default takeover window and so the phase that shows the buttons.
fn occurrence() -> AckTarget {
    AckTarget {
        meeting_id: "m1".to_string(),
        start: now() + Duration::seconds(60),
    }
}

/// An agenda snapshot carrying that occurrence, or none at all.
fn agenda(carries_a_meeting: bool) -> String {
    let meetings = if carries_a_meeting {
        vec![occurrence()]
    } else {
        vec![]
    };
    agenda_of(&meetings)
}

/// An agenda snapshot carrying `meetings`, each with the default escalation.
fn agenda_of(meetings: &[AckTarget]) -> String {
    let meetings: Vec<_> = meetings
        .iter()
        .map(|target| {
            serde_json::json!({
                "id": target.meeting_id,
                "start": target.start.to_rfc3339(),
                "title": "Standup",
            })
        })
        .collect();
    serde_json::json!({ "v": 1, "meetings": meetings }).to_string()
}

/// The one meeting `secs` seconds from the fixture clock.
fn seconds_out(secs: i64) -> AckTarget {
    AckTarget {
        meeting_id: "m1".to_string(),
        start: now() + Duration::seconds(secs),
    }
}

/// The release instant of every wake meeting has parked on `tick`, in call
/// order.
fn meeting_wakes(harness: &mut Harness) -> Vec<Option<u64>> {
    harness
        .page()
        .parked
        .iter()
        .filter(|parked| parked.port == MEETING_TICK_PORT)
        .map(|parked| parked.deliver_after)
        .collect()
}

/// meeting, mounted and holding the escalating occurrence on screen.
fn escalated_meeting() -> Harness {
    let mut harness = meeting();
    harness.call(delivery_on(AGENDA_PORT, &[], &[&agenda(true)], 0));
    harness.transcript();
    harness
}

/// The handle of the panel button carrying `marker`.
fn meeting_button(harness: &mut Harness, marker: &str) -> u64 {
    harness.page().marked_descendant(ROOT, marker)
}

#[test]
fn the_dismiss_press_acks_the_occurrence_that_is_on_screen() {
    // The dispatch under test is the glue's: sync port name → action → body.
    // A swapped arm publishes a permanent dismissal where the user asked for a
    // five-minute snooze, on every device, and nothing else tests it.
    let mut harness = escalated_meeting();
    let dismiss = meeting_button(&mut harness, "data-meeting-dismiss");
    harness.call(gesture(DISMISS, dismiss));

    assert_eq!(
        harness.page().published_on(ACKS_PORT),
        [dismiss_body(&occurrence())],
        "the ack names the occurrence the panel was showing"
    );
}

#[test]
fn the_snooze_press_acks_the_same_occurrence_until_the_snooze_deadline() {
    let mut harness = escalated_meeting();
    let snooze = meeting_button(&mut harness, "data-meeting-snooze");
    harness.call(gesture(SNOOZE, snooze));

    assert_eq!(
        harness.page().published_on(ACKS_PORT),
        [snooze_body(
            &occurrence(),
            now() + Duration::seconds(SNOOZE_SECS)
        )],
        "the deadline is the button's own, measured from the activation clock"
    );
}

#[test]
fn a_press_with_nothing_on_screen_acks_nothing_and_does_not_trap() {
    // The buttons are hidden outside the escalated phases, so this is only
    // reachable through a programmatic click — which must cost the instance
    // nothing, not take its error card.
    let mut harness = meeting();
    let dismiss = meeting_button(&mut harness, "data-meeting-dismiss");
    harness.call(delivery_on(AGENDA_PORT, &[], &[&agenda(false)], 0));
    harness.call(gesture(DISMISS, dismiss));

    assert!(harness.page().published_on(ACKS_PORT).is_empty());
    let label = meeting_button(&mut harness, "data-meeting-label");
    assert_eq!(harness.page().text_of(label), "NO MEETINGS");
}

#[test]
fn a_quota_refused_ack_still_takes_the_meeting_off_this_device() {
    // The user dismissed the meeting. A refused publish means the other devices
    // keep escalating, not that this one should.
    //
    // The refusal is the ack port's alone: a refused *state* write is a
    // different loss with a different answer, pinned on its own below.
    let mut harness = escalated_meeting();
    harness
        .page()
        .publish_answer_on
        .insert(ACKS_PORT.to_string(), ports::PublishError::QuotaExceeded);
    let dismiss = meeting_button(&mut harness, "data-meeting-dismiss");
    harness.call(gesture(DISMISS, dismiss));

    assert!(harness.page().published_on(ACKS_PORT).is_empty());
    let transcript = harness.transcript();
    assert!(
        transcript.iter().any(|line| line.starts_with("log.error(")),
        "the refusal is reported, not swallowed: {transcript:?}"
    );
    let label = meeting_button(&mut harness, "data-meeting-label");
    assert_eq!(
        harness.page().text_of(label),
        "NO MEETINGS",
        "the local ack applies whatever the bus said"
    );
}

/// The takeover announcement rides the state port: it goes out on a transition
/// and not on every recompute, which is only true if the flag the last
/// activation set is the flag this one reads.
#[test]
fn the_takeover_announcement_is_made_once_across_activations() {
    let mut harness = escalated_meeting();
    let after_first = harness.page().published_on(MEETING_TAKEOVER_PORT).len();
    harness.call(delivery_on(AGENDA_PORT, &[&agenda(true)], &[], 0));
    let after_second = harness.page().published_on(MEETING_TAKEOVER_PORT).len();

    assert_eq!(after_first, 1, "the escalation announced the takeover once");
    let announced: serde_json::Value =
        serde_json::from_str(harness.page().published_on(MEETING_TAKEOVER_PORT)[0])
            .expect("the announcement is JSON");
    assert_eq!(
        announced["mode"], "takeover",
        "the alarm asks to replace the layout, which preempts an overlay"
    );
    assert_eq!(
        after_second, after_first,
        "the second recompute saw the announcement the first one recorded"
    );
}

/// The optional `config` port is a bound input: a settings snapshot delivered to
/// a mounted panel is folded, not refused as a port the kind does not bind, and
/// the countdown spells its units in both its shapes.
#[test]
fn a_config_snapshot_is_folded_and_the_countdown_spells_its_units() {
    let mut harness = escalated_meeting();
    let countdown = meeting_button(&mut harness, "data-meeting-countdown");
    assert_eq!(
        harness.page().text_of(countdown),
        "1m00s",
        "a minute out is below the default threshold, so seconds show"
    );
    harness.call(delivery_on(
        MEETING_CONFIG_PORT,
        &[],
        &[r#"{"v":1,"show_seconds_below_mins":0}"#],
        0,
    ));
    let countdown = meeting_button(&mut harness, "data-meeting-countdown");
    assert_eq!(
        harness.page().text_of(countdown),
        "1m",
        "a threshold of 0 shows minutes only"
    );
}

/// The glue parks the tick at the instant the view next changes, in epoch
/// milliseconds: the next start-relative second while seconds show, the next
/// minute change once they do not.
#[test]
fn the_tick_is_parked_at_the_next_change_of_the_view() {
    // 200 s out is ambient, and its next phase boundary is 80 s away.
    let mut harness = meeting();
    harness.call(delivery_on(
        AGENDA_PORT,
        &[],
        &[&agenda_of(&[seconds_out(200)])],
        0,
    ));
    // `secs_to_start` first reads 199 one millisecond from now.
    assert_eq!(meeting_wakes(&mut harness).last(), Some(&Some(NOW_MS + 1)));
    harness.call(delivery_on(
        MEETING_CONFIG_PORT,
        &[],
        &[r#"{"show_seconds_below_mins":0}"#],
        0,
    ));
    let countdown = meeting_button(&mut harness, "data-meeting-countdown");
    assert_eq!(harness.page().text_of(countdown), "3m");
    // `3m` turns to `2m` when `secs_to_start` first reads 179.
    assert_eq!(
        meeting_wakes(&mut harness).last(),
        Some(&Some(NOW_MS + 20_001))
    );
}

/// A quota-refused takeover request is retried within a second, even while the
/// view's next change is half a minute away; once the request is taken, the
/// wake goes back to the view's next change.
///
/// 90 s out is in the default 120 s takeover window, and under threshold `0`
/// the view next changes at the critical boundary, when `secs_to_start` first
/// reads 60.
#[test]
fn a_refused_takeover_request_is_retried_within_a_second() {
    let mut harness = meeting();
    harness.call(delivery_on(
        MEETING_CONFIG_PORT,
        &[],
        &[r#"{"show_seconds_below_mins":0}"#],
        0,
    ));
    harness.page().publish_answer_on.insert(
        MEETING_TAKEOVER_PORT.to_string(),
        ports::PublishError::QuotaExceeded,
    );
    harness.call(delivery_on(
        AGENDA_PORT,
        &[],
        &[&agenda_of(&[seconds_out(90)])],
        0,
    ));
    assert!(
        harness
            .page()
            .published_on(MEETING_TAKEOVER_PORT)
            .is_empty()
    );
    assert_eq!(
        meeting_wakes(&mut harness).last(),
        Some(&Some(NOW_MS + 1_000)),
        "the pending request wakes the panel within a second"
    );

    harness.page().publish_answer_on.clear();
    harness.call(delivery_on(
        AGENDA_PORT,
        &[&agenda_of(&[seconds_out(90)])],
        &[],
        0,
    ));
    assert_eq!(harness.page().published_on(MEETING_TAKEOVER_PORT).len(), 1);
    assert_eq!(
        meeting_wakes(&mut harness).last(),
        Some(&Some(NOW_MS + 29_001)),
        "nothing pending, the wake is the view's next change again"
    );
}

/// A state body that is not meeting's shape is a version skew across a deploy.
/// Starting from a default would lose the view handles and build a second panel
/// over the first, so the activation is refused instead.
#[test]
fn a_state_body_meeting_cannot_read_refuses_the_activation() {
    let mut harness = meeting_unmounted().seeding_state("{\"view\":\"not a view\"}");
    let refusal = harness.call_expecting_a_refusal(mount());
    let refusal = format!("{refusal:?}");
    assert!(
        refusal.contains("retained state on port \\\"state\\\" is unreadable"),
        "{refusal}"
    );
}

// ---------------------------------------------------------------------------
// chrome: page authority, which no other kind holds
// ---------------------------------------------------------------------------

/// A surface-state roster naming chrome and its one sibling, both mounted.
fn roster() -> String {
    let row = |instance: &str, kind: &str| SurfaceStateInstance {
        instance: instance.to_string(),
        kind: kind.to_string(),
        state: InstanceState::Mounted,
        reason: None,
    };
    serde_json::to_string(&SurfaceStateBody {
        v: CONTROL_PLANE_VERSION,
        instances: vec![
            row(CHROME_INSTANCE, "chrome"),
            row(SIBLING_INSTANCE, "protobar"),
        ],
    })
    .expect("the roster serializes")
}

#[test]
fn chrome_arranges_its_sibling_and_leaves_its_own_wrapper_alone() {
    // Chrome learns which row is its own from `dom.instance` at mount, which
    // the shell kit asks. If its own name never reached the kit, chrome would
    // arrange its own wrapper into a layout slot and the shell would render
    // inside a panel.
    let mut harness = chrome();
    harness.call(delivery_on(SURFACE_STATE, &[], &[&roster()], 0));

    let page_root = harness
        .page()
        .page_root
        .expect("the fixture has a page root");
    let sibling = harness.page().wrapper_of(SIBLING_INSTANCE);
    let section = harness
        .page()
        .element(sibling)
        .parent
        .expect("the sibling's wrapper was adopted somewhere");
    assert_eq!(
        harness
            .page()
            .element(section)
            .attributes
            .get("data-instance"),
        Some(&SIBLING_INSTANCE.to_string()),
        "the wrapper hangs under its own instance's section"
    );

    let own = harness.page().wrapper_of(CHROME_INSTANCE);
    assert_eq!(
        harness.page().element(own).parent,
        Some(page_root),
        "chrome's own wrapper stays where the kernel put it"
    );
}

#[test]
fn a_click_on_a_toast_dismisses_that_toast_and_a_click_on_the_gap_dismisses_none() {
    // One delegated listener covers every toast and the gaps between them, so
    // which toast (if any) a press dismisses is decided by retargeting the
    // gesture's `target` through chrome's own handle bookkeeping.
    let mut harness = chrome();
    let toast_body = serde_json::to_string(&ToastBody {
        v: CONTROL_PLANE_VERSION,
        severity: ToastSeverity::Warning,
        text: "disk nearly full".to_string(),
        source: ToastSource::Kernel,
    })
    .expect("the toast serializes");
    harness.call(delivery_on(TOAST, &[], &[&toast_body], 0));

    let page_root = harness
        .page()
        .page_root
        .expect("the fixture has a page root");
    let container = harness
        .page()
        .marked_descendant(page_root, "data-surface-toasts");
    let toast = harness.page().children(container)[0];
    assert_eq!(harness.page().text_of(toast), "disk nearly full");

    harness.call(gesture_at(TOAST_DISMISS, container, container));
    assert_eq!(
        harness.page().children(container).len(),
        1,
        "a click that landed on no toast dismisses nothing"
    );

    harness.call(gesture_at(TOAST_DISMISS, container, toast));
    assert!(
        harness.page().children(container).is_empty(),
        "the toast the click landed on is gone"
    );
}

/// chrome, mounted on a page with a second registered sibling, arranged into
/// its default two-column layout.
fn chrome_with_two_siblings() -> Harness {
    let mut page = Page::with_page_authority(CHROME_INSTANCE, SIBLING_INSTANCE);
    let page_root = page.page_root.expect("the fixture has a page root");
    let wrapper = page.mint();
    page.link(page_root, wrapper);
    page.instance_wrappers
        .insert(SECOND_SIBLING.to_string(), wrapper);
    let mut harness = Harness::mount(
        Harness::new(
            &common::artifact_path("brenn_chrome"),
            &common::spec_path("chrome"),
            page,
        )
        .retaining_state(CHROME_STATE_PORT),
    );
    let row = |instance: &str| SurfaceStateInstance {
        instance: instance.to_string(),
        kind: "protobar".to_string(),
        state: InstanceState::Mounted,
        reason: None,
    };
    let roster = serde_json::to_string(&SurfaceStateBody {
        v: CONTROL_PLANE_VERSION,
        instances: vec![
            row(CHROME_INSTANCE),
            row(SIBLING_INSTANCE),
            row(SECOND_SIBLING),
        ],
    })
    .expect("the roster serializes");
    harness.call(delivery_on(SURFACE_STATE, &[], &[&roster], 0));
    harness
}

/// A takeover-plane body from `instance`.
fn takeover_body(action: TakeoverAction, mode: TakeoverMode, instance: &str) -> String {
    serde_json::to_string(&TakeoverBody {
        v: CONTROL_PLANE_VERSION,
        action,
        mode,
        instance: instance.to_string(),
    })
    .expect("the takeover body serializes")
}

/// The attributes of the section `instance`'s wrapper hangs under.
fn section_attributes(harness: &mut Harness, instance: &str) -> BTreeMap<String, String> {
    let wrapper = harness.page().wrapper_of(instance);
    let section = harness
        .page()
        .element(wrapper)
        .parent
        .expect("the wrapper was adopted into a section");
    harness.page().element(section).attributes.clone()
}

/// The attributes on the surface root.
fn page_root_attributes(harness: &mut Harness) -> BTreeMap<String, String> {
    let page_root = harness
        .page()
        .page_root
        .expect("the fixture has a page root");
    harness.page().element(page_root).attributes.clone()
}

#[test]
fn an_overlay_request_stamps_the_holders_section_and_leaves_the_panels_in_place() {
    let mut harness = chrome_with_two_siblings();
    assert_eq!(
        section_attributes(&mut harness, SECOND_SIBLING).get("data-panel"),
        Some(&"b".to_string()),
        "the default layout placed both siblings"
    );

    harness.call(delivery_on(
        TAKEOVER,
        &[],
        &[&takeover_body(
            TakeoverAction::Request,
            TakeoverMode::Overlay,
            SECOND_SIBLING,
        )],
        0,
    ));
    let holder = section_attributes(&mut harness, SECOND_SIBLING);
    assert_eq!(holder.get("data-overlay"), Some(&String::new()));
    assert_eq!(holder.get("data-panel"), None, "the overlay is not a panel");
    let sibling = section_attributes(&mut harness, SIBLING_INSTANCE);
    assert_eq!(sibling.get("data-panel"), Some(&"a".to_string()));
    assert_eq!(sibling.get("data-overlay"), None);
    let root = page_root_attributes(&mut harness);
    assert_eq!(root.get("data-overlay"), Some(&String::new()));
    assert_eq!(root.get("data-takeover"), None);

    harness.call(delivery_on(
        TAKEOVER,
        &[],
        &[&takeover_body(
            TakeoverAction::Release,
            TakeoverMode::Overlay,
            SECOND_SIBLING,
        )],
        0,
    ));
    let holder = section_attributes(&mut harness, SECOND_SIBLING);
    assert_eq!(holder.get("data-overlay"), None);
    assert_eq!(holder.get("data-panel"), Some(&"b".to_string()));
    assert_eq!(page_root_attributes(&mut harness).get("data-overlay"), None);
}

#[test]
fn a_takeover_request_stamps_the_root_and_hides_the_sibling() {
    let mut harness = chrome_with_two_siblings();
    harness.call(delivery_on(
        TAKEOVER,
        &[],
        &[&takeover_body(
            TakeoverAction::Request,
            TakeoverMode::Takeover,
            SECOND_SIBLING,
        )],
        0,
    ));
    let root = page_root_attributes(&mut harness);
    assert_eq!(root.get("data-takeover"), Some(&String::new()));
    assert_eq!(root.get("data-overlay"), None);
    assert_eq!(root.get("data-layout"), Some(&"single".to_string()));
    assert_eq!(
        section_attributes(&mut harness, SECOND_SIBLING).get("data-panel"),
        Some(&"a".to_string())
    );
    assert_eq!(
        section_attributes(&mut harness, SIBLING_INSTANCE).get("data-panel"),
        None,
        "the sibling's section is unassigned, which chrome's stylesheet hides"
    );
}

/// The calls in `transcript` that reach the page: everything but the log
/// lines, the publishes and the deferred-tick bookkeeping.
fn page_calls(transcript: Vec<String>) -> Vec<String> {
    transcript
        .into_iter()
        .filter(|line| line.starts_with("dom.") || line.starts_with("page-dom."))
        .collect()
}

/// A layout document placing `panels`, slot by slot, in `kind`.
fn layout_doc(kind: &str, panels: &[&str]) -> String {
    let panels: serde_json::Map<String, serde_json::Value> = ["a", "b", "c"]
        .into_iter()
        .zip(panels)
        .map(|(slot, instance)| {
            (
                slot.to_string(),
                serde_json::json!({ "instance": instance }),
            )
        })
        .collect();
    serde_json::json!({ "v": 1, "kind": kind, "panels": panels }).to_string()
}

#[test]
fn a_surface_state_window_of_context_alone_touches_nothing_on_the_page() {
    // Retained context is never folded, so a window that carries a roster only
    // as context arranges nothing.
    let mut harness = chrome_unmounted();
    harness.call(mount());
    harness.transcript();
    harness.call(delivery_on(SURFACE_STATE, &[&roster()], &[], 0));
    assert_eq!(page_calls(harness.transcript()), Vec::<String>::new());
}

#[test]
fn a_rejected_layout_document_touches_nothing_and_the_valid_one_stays() {
    let mut harness = chrome_with_two_siblings();
    harness.call(delivery_on(
        LAYOUT,
        &[],
        &[&layout_doc(
            "columns-2",
            &[SECOND_SIBLING, SIBLING_INSTANCE],
        )],
        0,
    ));
    harness.transcript();

    harness.call(delivery_on(
        LAYOUT,
        &[],
        &[&layout_doc("single", &["nobody"])],
        0,
    ));
    let transcript = harness.transcript();
    assert!(
        transcript.iter().any(|line| line.starts_with("log.warn(")),
        "the rejection is reported: {transcript:?}"
    );
    assert_eq!(page_calls(transcript), Vec::<String>::new());
    assert_eq!(
        page_root_attributes(&mut harness).get("data-layout"),
        Some(&"columns-2".to_string())
    );
    assert_eq!(
        section_attributes(&mut harness, SECOND_SIBLING).get("data-panel"),
        Some(&"a".to_string())
    );
    assert_eq!(
        section_attributes(&mut harness, SIBLING_INSTANCE).get("data-panel"),
        Some(&"b".to_string())
    );
}

#[test]
fn a_layout_document_under_a_takeover_waits_for_the_release() {
    let mut harness = chrome_with_two_siblings();
    harness.call(delivery_on(
        TAKEOVER,
        &[],
        &[&takeover_body(
            TakeoverAction::Request,
            TakeoverMode::Takeover,
            SECOND_SIBLING,
        )],
        0,
    ));
    harness.transcript();

    harness.call(delivery_on(
        LAYOUT,
        &[],
        &[&layout_doc(
            "columns-2",
            &[SECOND_SIBLING, SIBLING_INSTANCE],
        )],
        0,
    ));
    assert_eq!(page_calls(harness.transcript()), Vec::<String>::new());
    assert_eq!(
        page_root_attributes(&mut harness).get("data-layout"),
        Some(&"single".to_string())
    );

    harness.call(delivery_on(
        TAKEOVER,
        &[],
        &[&takeover_body(
            TakeoverAction::Release,
            TakeoverMode::Takeover,
            SECOND_SIBLING,
        )],
        0,
    ));
    assert_eq!(
        page_root_attributes(&mut harness).get("data-layout"),
        Some(&"columns-2".to_string())
    );
    assert_eq!(
        section_attributes(&mut harness, SECOND_SIBLING).get("data-panel"),
        Some(&"a".to_string())
    );
    assert_eq!(
        section_attributes(&mut harness, SIBLING_INSTANCE).get("data-panel"),
        Some(&"b".to_string())
    );
}

/// A state body that is not chrome's shape is a version skew across a deploy.
/// Starting from a default would lose the page furniture and build a second
/// banner over the first, so the activation is refused instead.
#[test]
fn a_state_body_chrome_cannot_read_refuses_the_activation() {
    let mut harness = chrome_unmounted().seeding_state("{\"view\":\"not a view\"}");
    let refusal = harness.call_expecting_a_refusal(mount());
    let refusal = format!("{refusal:?}");
    assert!(
        refusal.contains("retained state on port \\\"state\\\" is unreadable"),
        "{refusal}"
    );
}

// processor-shell-test: a second shell, whose glue is the shell kit's calls
// and its own arrangement

/// The instance the second shell runs as.
const SHELL_TEST_INSTANCE: &str = "shell";

/// Its retained state port, its toast-expiry wake port and the port it reports
/// the takeover holder on.
const SHELL_TEST_STATE_PORT: &str = "state";
const SHELL_TEST_TICK_PORT: &str = "toast-tick";
const SHELL_TEST_OVERLAY_PORT: &str = "overlay-state";

/// The port the second shell routes to the kit's viewport fold, and the
/// page-root attribute its arrangement stamps the reading in.
const SHELL_TEST_VIEWPORT_PORT: &str = "viewport";
const SHELL_TEST_VIEWPORT_MARKER: &str = "data-shell-test-viewport";

/// The furniture markers, as the kit stamps them.
const BANNER_MARKER: &str = "data-surface-banner";
const TOASTS_MARKER: &str = "data-surface-toasts";

/// The second shell, mounted on a page holding its own wrapper and the two
/// siblings, neither yet arranged.
fn shell_test() -> Harness {
    Harness::mount(shell_test_unmounted())
}

/// [`shell_test`] before its mount activation.
fn shell_test_unmounted() -> Harness {
    let mut page = Page::with_page_authority(SHELL_TEST_INSTANCE, SIBLING_INSTANCE);
    let page_root = page.page_root.expect("the fixture has a page root");
    let wrapper = page.mint();
    page.link(page_root, wrapper);
    page.instance_wrappers
        .insert(SECOND_SIBLING.to_string(), wrapper);
    Harness::new(
        &common::artifact_path("brenn_processor_shell_test"),
        std::path::Path::new(
            "brenn-wasm/components/processor-shell-test/spec/processor-shell-test.brenn",
        ),
        page,
    )
    .retaining_state(SHELL_TEST_STATE_PORT)
}

/// A roster naming the second shell and both siblings, all mounted.
fn shell_test_roster() -> String {
    shell_test_roster_with(InstanceState::Mounted)
}

/// [`shell_test_roster`] with the second sibling in `second`.
fn shell_test_roster_with(second: InstanceState) -> String {
    let row = |instance: &str, state: InstanceState| SurfaceStateInstance {
        instance: instance.to_string(),
        kind: "protobar".to_string(),
        state,
        reason: None,
    };
    serde_json::to_string(&SurfaceStateBody {
        v: CONTROL_PLANE_VERSION,
        instances: vec![
            row(SHELL_TEST_INSTANCE, InstanceState::Mounted),
            row(SIBLING_INSTANCE, InstanceState::Mounted),
            row(SECOND_SIBLING, second),
        ],
    })
    .expect("the roster serializes")
}

/// The second shell with the roster delivered, so both siblings are arranged.
fn shell_test_arranged() -> Harness {
    let mut harness = shell_test();
    harness.call(delivery_on(SURFACE_STATE, &[], &[&shell_test_roster()], 0));
    harness
}

/// The banner and the toast container, which the kit hangs under the page root.
fn shell_test_furniture(harness: &mut Harness) -> (u64, u64) {
    let page_root = harness
        .page()
        .page_root
        .expect("the fixture has a page root");
    let banner = harness.page().marked_child(page_root, BANNER_MARKER);
    let toasts = harness.page().marked_child(page_root, TOASTS_MARKER);
    (banner, toasts)
}

#[test]
fn the_second_shells_mount_builds_a_hidden_banner_and_a_toast_container() {
    let mut harness = shell_test();
    let (banner, toasts) = shell_test_furniture(&mut harness);
    let page_root = harness
        .page()
        .page_root
        .expect("the fixture has a page root");
    let children = harness.page().children(page_root);
    assert_eq!(
        &children[children.len() - 2..],
        &[banner, toasts],
        "the furniture is the last two children of the node the shell's mount returned"
    );
    assert!(
        harness
            .page()
            .element(banner)
            .attributes
            .contains_key("hidden")
    );
    assert!(harness.page().children(toasts).is_empty());
    assert_eq!(
        harness.page().listeners,
        vec![Listener {
            node: toasts,
            event: "click".to_string(),
            port: TOAST_DISMISS.to_string(),
        }]
    );
}

#[test]
fn the_second_shell_adopts_its_siblings_and_leaves_its_own_wrapper_alone() {
    let mut harness = shell_test_arranged();
    let page_root = harness
        .page()
        .page_root
        .expect("the fixture has a page root");
    for instance in [SIBLING_INSTANCE, SECOND_SIBLING] {
        let wrapper = harness.page().wrapper_of(instance);
        let section = harness
            .page()
            .element(wrapper)
            .parent
            .expect("the sibling's wrapper was adopted");
        assert_eq!(
            harness
                .page()
                .element(section)
                .attributes
                .get("data-instance"),
            Some(&instance.to_string())
        );
        assert_eq!(harness.page().element(section).parent, Some(page_root));
    }
    let own = harness.page().wrapper_of(SHELL_TEST_INSTANCE);
    assert_eq!(
        harness.page().element(own).parent,
        Some(page_root),
        "the shell learns its own name from `dom.instance` and leaves its wrapper where \
         the kernel put it"
    );

    // A changed roster, so the shell arranges again with every wrapper placed.
    harness.transcript();
    harness.call(delivery_on(
        SURFACE_STATE,
        &[],
        &[&shell_test_roster_with(InstanceState::Pending)],
        0,
    ));
    let transcript = harness.transcript();
    for instance in [SIBLING_INSTANCE, SECOND_SIBLING] {
        assert!(
            transcript
                .iter()
                .any(|line| line.starts_with(&format!("page-dom.instance-wrapper({instance})"))),
            "the arrangement adopted {instance} again: {transcript:#?}"
        );
    }
    let moves: Vec<&String> = transcript
        .iter()
        .filter(|line| line.starts_with("dom.append") || line.starts_with("dom.create-element"))
        .collect();
    assert_eq!(
        moves,
        Vec::<&String>::new(),
        "a second arrangement moves no placed wrapper and creates no section"
    );
}

#[test]
fn a_link_state_shows_and_hides_the_second_shells_banner() {
    let mut harness = shell_test();
    let (banner, _) = shell_test_furniture(&mut harness);
    let link = |state: LinkState| {
        serde_json::to_string(&LinkStateBody {
            v: CONTROL_PLANE_VERSION,
            state,
        })
        .expect("the link state serializes")
    };

    harness.call(delivery_on(
        LINK_STATE,
        &[],
        &[&link(LinkState::Reconnecting)],
        0,
    ));
    let attributes = harness.page().element(banner).attributes.clone();
    assert!(!attributes.contains_key("hidden"), "{attributes:?}");
    assert_eq!(
        attributes.get("data-banner-state"),
        Some(&"reconnecting".to_string())
    );
    assert!(!harness.page().text_of(banner).is_empty());

    harness.call(delivery_on(
        LINK_STATE,
        &[],
        &[&link(LinkState::Connected)],
        0,
    ));
    assert!(
        harness
            .page()
            .element(banner)
            .attributes
            .contains_key("hidden")
    );
    assert_eq!(harness.page().text_of(banner), "");
}

#[test]
fn a_toast_on_the_second_shell_shows_parks_its_expiry_and_is_dismissed_by_a_click() {
    let mut harness = shell_test();
    let (_, container) = shell_test_furniture(&mut harness);
    let toast_body = serde_json::to_string(&ToastBody {
        v: CONTROL_PLANE_VERSION,
        severity: ToastSeverity::Warning,
        text: "disk nearly full".to_string(),
        source: ToastSource::Kernel,
    })
    .expect("the toast serializes");
    harness.call(delivery_on(TOAST, &[], &[&toast_body], 0));

    let toast = harness.page().children(container)[0];
    assert_eq!(harness.page().text_of(toast), "disk nearly full");
    assert_eq!(
        harness
            .page()
            .element(toast)
            .attributes
            .get("data-toast-severity"),
        Some(&"warning".to_string())
    );
    let wakes: Vec<Option<u64>> = harness
        .page()
        .parked
        .iter()
        .filter(|parked| parked.port == SHELL_TEST_TICK_PORT)
        .map(|parked| parked.deliver_after)
        .collect();
    assert!(
        matches!(wakes.as_slice(), [Some(at)] if *at > NOW_MS),
        "a warning expires, so one wake is parked after now: {wakes:?}"
    );

    harness.call(gesture_at(TOAST_DISMISS, container, toast));
    assert!(harness.page().children(container).is_empty());
}

#[test]
fn a_takeover_on_the_second_shell_flags_the_root_reports_the_holder_and_hides_the_rest() {
    let mut harness = shell_test_arranged();
    harness.transcript();
    let holders = |harness: &mut Harness| -> Vec<Option<String>> {
        harness
            .page()
            .published_on(SHELL_TEST_OVERLAY_PORT)
            .into_iter()
            .map(|body| {
                serde_json::from_str::<OverlayStateBody>(body)
                    .expect("the overlay-state body reads")
                    .holder
            })
            .collect()
    };

    harness.call(delivery_on(
        TAKEOVER,
        &[],
        &[&takeover_body(
            TakeoverAction::Request,
            TakeoverMode::Takeover,
            SECOND_SIBLING,
        )],
        0,
    ));
    assert_eq!(
        page_root_attributes(&mut harness).get("data-takeover"),
        Some(&String::new())
    );
    assert_eq!(
        holders(&mut harness),
        vec![Some(SECOND_SIBLING.to_string())]
    );
    assert_eq!(
        section_attributes(&mut harness, SIBLING_INSTANCE).get("hidden"),
        Some(&String::new())
    );
    assert_eq!(
        section_attributes(&mut harness, SECOND_SIBLING).get("hidden"),
        None
    );

    harness.call(delivery_on(
        TAKEOVER,
        &[],
        &[&takeover_body(
            TakeoverAction::Release,
            TakeoverMode::Takeover,
            SECOND_SIBLING,
        )],
        0,
    ));
    assert_eq!(
        page_root_attributes(&mut harness).get("data-takeover"),
        None
    );
    assert_eq!(
        holders(&mut harness),
        vec![Some(SECOND_SIBLING.to_string()), None]
    );
    assert_eq!(
        section_attributes(&mut harness, SIBLING_INSTANCE).get("hidden"),
        None
    );
    assert!(
        !harness
            .transcript()
            .iter()
            .any(|line| line.starts_with("dom.append")),
        "hiding and unhiding sections moves no placed wrapper"
    );
}

#[test]
fn an_overlay_on_the_second_shell_marks_the_holders_section() {
    let mut harness = shell_test_arranged();
    harness.call(delivery_on(
        TAKEOVER,
        &[],
        &[&takeover_body(
            TakeoverAction::Request,
            TakeoverMode::Overlay,
            SECOND_SIBLING,
        )],
        0,
    ));
    let holder = section_attributes(&mut harness, SECOND_SIBLING);
    assert_eq!(holder.get("data-overlay"), Some(&String::new()));
    assert_eq!(holder.get("hidden"), None);
    let sibling = section_attributes(&mut harness, SIBLING_INSTANCE);
    assert_eq!(sibling.get("data-overlay"), None);
    assert_eq!(sibling.get("hidden"), None, "an overlay hides nothing");
    assert_eq!(
        page_root_attributes(&mut harness).get("data-overlay"),
        Some(&String::new())
    );
}

/// A viewport body as the kernel publishes it.
fn viewport_body(width: u32, height: u32) -> String {
    serde_json::to_string(&ViewportBody {
        v: CONTROL_PLANE_VERSION,
        width,
        height,
    })
    .expect("the viewport serializes")
}

/// The second shell's viewport stamp on the page root, if any.
fn shell_test_viewport(harness: &mut Harness) -> Option<String> {
    page_root_attributes(harness)
        .get(SHELL_TEST_VIEWPORT_MARKER)
        .cloned()
}

#[test]
fn a_viewport_reading_re_arranges_the_second_shell_and_stamps_the_root() {
    let mut harness = shell_test_arranged();
    assert_eq!(
        shell_test_viewport(&mut harness),
        None,
        "no reading has been delivered, so the root carries none"
    );

    harness.call(delivery_on(
        SHELL_TEST_VIEWPORT_PORT,
        &[],
        &[&viewport_body(1280, 800)],
        0,
    ));
    assert_eq!(
        shell_test_viewport(&mut harness),
        Some("1280x800".to_string())
    );

    harness.call(delivery_on(
        SHELL_TEST_VIEWPORT_PORT,
        &[&viewport_body(1280, 800)],
        &[&viewport_body(390, 844)],
        0,
    ));
    assert_eq!(
        shell_test_viewport(&mut harness),
        Some("390x844".to_string()),
        "a second reading of another size restamps the root"
    );

    // A restatement of the held reading arranges nothing.
    harness.transcript();
    harness.call(delivery_on(
        SHELL_TEST_VIEWPORT_PORT,
        &[&viewport_body(390, 844)],
        &[&viewport_body(390, 844)],
        0,
    ));
    let stamps: Vec<String> = harness
        .transcript()
        .into_iter()
        .filter(|line| line.contains(SHELL_TEST_VIEWPORT_MARKER))
        .collect();
    assert_eq!(stamps, Vec::<String>::new());
}

#[test]
fn a_viewport_held_only_as_context_is_not_folded() {
    // The kit folds new messages only, so a reading the window carries as
    // context leaves the shell as it was.
    let mut harness = shell_test_arranged();
    harness.call(delivery_on(
        SHELL_TEST_VIEWPORT_PORT,
        &[&viewport_body(390, 844)],
        &[],
        0,
    ));
    assert_eq!(shell_test_viewport(&mut harness), None);
}

#[test]
fn a_mount_carrying_a_roster_and_a_reading_ends_arranged_with_the_reading() {
    let mut harness = shell_test_unmounted();
    let mut activation = mount();
    activation
        .ports
        .extend(delivery_on(SURFACE_STATE, &[], &[&shell_test_roster()], 0).ports);
    activation.ports.extend(
        delivery_on(
            SHELL_TEST_VIEWPORT_PORT,
            &[],
            &[&viewport_body(390, 844)],
            0,
        )
        .ports,
    );
    harness.call(activation);

    assert_eq!(
        shell_test_viewport(&mut harness),
        Some("390x844".to_string())
    );
    for instance in [SIBLING_INSTANCE, SECOND_SIBLING] {
        assert_eq!(
            section_attributes(&mut harness, instance).get("data-instance"),
            Some(&instance.to_string()),
            "the roster folded in the same activation placed {instance}"
        );
    }
}

// protobar: the kind whose view handles, priority slots and last render all
// ride one state body

/// The mount activation builds the bar's two elements and draws an empty
/// status line — nothing has been delivered yet.
#[test]
fn the_protobar_mount_activation_builds_its_two_elements() {
    let mut harness = protobar();
    harness.call(mount());

    let message = harness.page().marked_child(ROOT, PROTOBAR_MESSAGE_MARKER);
    let status = harness.page().marked_child(ROOT, PROTOBAR_STATUS_MARKER);
    assert_eq!(harness.page().text_of(message), "");
    assert_eq!(harness.page().text_of(status), "");
}

/// Everything protobar carries between activations is in one state body: the
/// two view handles it writes through, the slot holding the live message, the
/// drop counter, and the render it diffs the next one against. A second
/// delivery that writes into the *same* elements and sums its drops onto the
/// first one's can only have read all four back off the port.
#[test]
fn the_protobar_state_port_carries_its_view_slots_and_counters() {
    let mut harness = protobar();
    harness.call(mount());
    let message = harness.page().marked_child(ROOT, PROTOBAR_MESSAGE_MARKER);
    let status = harness.page().marked_child(ROOT, PROTOBAR_STATUS_MARKER);

    harness.call(delivery_on(PROTOBAR_IN_PORT, &[], &["first message"], 2));
    assert_eq!(harness.page().text_of(status), "dropped: 2");
    let rendered = harness.page().children(message);
    assert_eq!(rendered.len(), 1, "the message subtree is one paragraph");

    harness.call(delivery_on(PROTOBAR_IN_PORT, &[], &[], 3));
    assert_eq!(
        harness.page().text_of(status),
        "dropped: 5",
        "the second activation counted from the first one's state"
    );
    assert_eq!(
        harness.page().children(message),
        rendered,
        "nothing about the displayed message changed, so the render it diffs \
         against came back off the port and the subtree was left alone"
    );
    assert_eq!(
        harness.page().marked_child(ROOT, PROTOBAR_MESSAGE_MARKER),
        message,
        "and the handle it wrote through is the one the mount built"
    );
}

/// A state body that is not protobar's shape is a version skew across a
/// deploy. Starting from a default would lose the view handles and build a
/// second bar over the first, so the activation is refused instead.
#[test]
fn a_state_body_protobar_cannot_read_refuses_the_activation() {
    let mut harness = protobar().seeding_state("{\"view\":\"not a view\"}");
    let refusal = harness.call_expecting_a_refusal(mount());
    let refusal = format!("{refusal:?}");
    assert!(
        refusal.contains("retained state on port \\\"state\\\" is unreadable"),
        "{refusal}"
    );
}

// ---------------------------------------------------------------------------
// The harness itself: what it links, and what it records
// ---------------------------------------------------------------------------

/// A headless processor, driven on the page host. Nothing about `processor-log`
/// or `processor-config` is page-shaped: they are the proof that one artifact
/// runs wherever its import profile is satisfied, and that the page can satisfy
/// a profile with no `dom` in it.
fn headless(
    artifact: &str,
    grants: &[brenn_envelope::grants::ComponentGrant],
    page: Page,
) -> Harness {
    // Neither fixture has an authored `.brenn`, so its vocabulary is stated
    // here: the one directive port it reads and the one port it answers on.
    let declared = Declared {
        grants: grants.iter().copied().collect(),
        inbound: BTreeSet::from([DIRECTIVE_PORT.to_string()]),
        outbound: BTreeSet::from([DIRECTIVE_OUT.to_string()]),
        sync_ports: BTreeSet::new(),
        call_ports: BTreeSet::new(),
    };
    brenn_page_harness::Kind::compile(&common::artifact_path(artifact), declared).instantiate(page)
}

/// The directive port both headless fixtures read, and the one they answer on.
const DIRECTIVE_PORT: &str = "in";
const DIRECTIVE_OUT: &str = "out";

#[test]
fn a_grant_the_caller_did_not_name_is_not_linked() {
    // Deny-by-default, the production host's rule: the linker holds exactly the
    // profile the specification requires, so an artifact that acquired an
    // import nobody granted fails at instantiation rather than at boot.
    //
    // Instantiation is inside the activation (linear memory is
    // activation-scoped), so mounting is not what refuses; the first
    // activation is.
    //
    // Everything but the activation is built outside the `catch_unwind`, so the
    // only panic this can catch is the instantiation one — a mistyped spec path
    // or a windowing rule the harness later grows would otherwise pass this
    // test for a reason that is not the linker's.
    let mut declared = Declared::from_spec(&common::spec_path("echo-stub"), None);
    declared.grants.retain(|grant| *grant != Dom);
    let kind =
        brenn_page_harness::Kind::compile(&common::artifact_path("brenn_echo_stub"), declared);
    let mut harness = kind.instantiate(Page::new());
    let refused = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        harness.call(brenn_page_harness::mount());
    }));
    let panic = refused.expect_err("echo-stub imports `dom`, which nothing here linked");
    let message = panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("");
    assert!(
        message.contains("brenn:processor/dom"),
        "the refusal names the import nothing linked: {message}"
    );
}

/// A specification read off disk may name a capability that is not the surface
/// profile's — `store`, `calls`, `mqtt` — which for a page-hosted kind is an
/// authoring mistake, and the harness says which word it was rather than
/// linking nothing and failing later with a wasmtime import error.
#[test]
#[should_panic(expected = "is not a capability a page can satisfy")]
fn a_grant_no_page_can_satisfy_is_refused_by_name() {
    let mut declared = Declared::from_spec(&common::spec_path("echo-stub"), None);
    declared.grants.insert(Store);
    brenn_page_harness::Kind::compile(&common::artifact_path("brenn_echo_stub"), declared);
}

#[test]
fn the_config_impl_answers_out_of_the_map_the_page_was_built_with() {
    let config = BTreeMap::from([("test-key".to_string(), "carrots".to_string())]);
    let mut harness = headless(
        "brenn_processor_config",
        &[Ports, Config],
        Page::with_config(config),
    );
    harness.call(delivery_on(
        DIRECTIVE_PORT,
        &[],
        &[r#"{"cmd":"get","key":"test-key"}"#],
        0,
    ));
    assert_eq!(harness.page().published_on(DIRECTIVE_OUT), ["carrots"]);

    harness.call(delivery_on(
        DIRECTIVE_PORT,
        &[],
        &[r#"{"cmd":"get","key":"no-such-key"}"#],
        0,
    ));
    assert_eq!(
        harness.page().published_on(DIRECTIVE_OUT),
        ["carrots", "absent"],
        "a key the map does not hold reads as absent, not as an error"
    );
}

#[test]
fn the_alert_impl_records_what_the_component_paged_about() {
    let mut harness = headless("brenn_processor_log", &[Ports, Log, Alert], Page::new());
    harness.call(delivery_on(
        DIRECTIVE_PORT,
        &[],
        &[r#"{"cmd":"alert","severity":"critical","title":"disk","body":"nearly full"}"#],
        0,
    ));

    let alerts = &harness.page().alerts;
    assert_eq!(alerts.len(), 1, "{alerts:?}");
    assert_eq!(alerts[0].severity, "critical");
    assert_eq!(alerts[0].title, "disk");
    assert_eq!(alerts[0].body, "nearly full");
    assert!(
        harness
            .transcript()
            .iter()
            .any(|line| line.starts_with("alert.alert(critical,")),
        "the alert is in the transcript beside the DOM calls"
    );
}

// mode-clock: the headless kind, and the one whose whole observable behaviour
// is a decision carried from one activation to the next

/// The first recompute always dispatches — that is what converges the shell off
/// the page's initial stamp — and it parks the boundary that will cause the
/// next one.
#[test]
fn the_mount_recompute_dispatches_a_theme_and_parks_the_next_boundary() {
    let mut harness = mode_clock();
    harness.call(mount());

    assert_eq!(harness.page().published_on(MODE_THEME_PORT).len(), 1);
    let parked: Vec<&str> = harness
        .page()
        .parked
        .iter()
        .filter(|parked| parked.port == MODE_TICK_PORT)
        .map(|parked| parked.body.as_text().expect("the wake is text"))
        .collect();
    assert_eq!(parked, ["{}"], "the boundary wake is the message");
}

/// mode-clock's state is a recomputable summary — the theme is a function of
/// the clock and the config — so a body it cannot read is reported and the
/// activation starts over from the default rather than failing. The store that
/// ends it overwrites the bad body, which is what stops the skew repeating on
/// every activation forever.
#[test]
fn a_state_body_mode_clock_cannot_read_starts_from_the_default() {
    let mut harness = mode_clock().seeding_state("{\"config\":\"nonsense\"}");
    harness.call(mount());

    let transcript = harness.transcript();
    assert!(
        transcript
            .iter()
            .any(|line| line.starts_with("log.error(") && line.contains("unreadable")),
        "the skew is reported, not swallowed: {transcript:?}"
    );
    assert_eq!(
        state_writes(transcript).len(),
        1,
        "the default-derived state overwrote the body it could not read"
    );
    assert_eq!(
        harness.page().published_on(MODE_THEME_PORT).len(),
        1,
        "and the recompute the default asked for still happened"
    );

    // The overwrite is what the next activation reads: it converges instead of
    // reporting the same skew again.
    harness.call(delivery_on(MODE_TICK_PORT, &[], &["{}"], 0));
    let transcript = harness.transcript();
    assert!(
        !transcript.iter().any(|line| line.starts_with("log.error(")),
        "{transcript:?}"
    );
}

/// The dispatch-on-change decision lives in the state machine, and the state
/// machine lives on the `state` port: a second recompute at the same instant
/// re-dispatches nothing only if the first one's decision came back.
#[test]
fn a_second_recompute_at_the_same_instant_dispatches_nothing() {
    let mut harness = mode_clock();
    harness.call(mount());
    harness.call(delivery_on(MODE_TICK_PORT, &[], &["{}"], 0));

    assert_eq!(
        harness.page().published_on(MODE_THEME_PORT).len(),
        1,
        "the theme is unchanged, so the second activation had nothing to say"
    );
}
