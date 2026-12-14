//! The meeting component — page-hosted target only.
//!
//! Builds its panel in the mount activation and wires the `agenda`, `acks` and
//! `config` ports to the DOM-free [`crate::logic::MeetingState`]. It renders a semantic
//! panel (label / title / big countdown / sub-line + a Dismiss/Snooze button
//! row) with a `data-state` hook the skins dress, publishes a takeover
//! request/release on the `takeover` port as the phase crosses the threshold,
//! and publishes dismiss/snooze acks on the `acks` port.
//!
//! Every text run reaches the page through [`dom::set_text`], which writes inert
//! text and never parses markup — so a meeting title is inert regardless of
//! content.
//!
//! The phase is a pure function of the wall clock, so the panel recomputes on
//! every activation from that activation's own clock reading — never trusting
//! elapsed time. The next wake is a deferred self-publish on the `tick` in/out
//! port, re-parked from each recompute at the instant the view next changes:
//! every second while the countdown shows seconds, on the meeting's minute
//! while it shows minutes, and on any phase boundary or snooze expiry exactly.
//! A quota-refused takeover announcement is retried within a second.
//!
//! Each button is its own sync port. The press names no occurrence: the sync
//! call runs on the press's own event stack, so the occurrence this component
//! recorded at its last render *is* what the user saw when they pressed.

use brenn_guest::{
    Activation, Body, Error, Processor, RetainedState, StateLoss, dom, log, publish, repark,
};
use brenn_surface_wire::{CONTROL_PLANE_VERSION, TakeoverAction, TakeoverBody, TakeoverMode};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::logic::{
    AckAction, AckTarget, ActivationWindow, MeetingState, Recompute, SNOOZE_SECS, WarningLevel,
    dismiss_body, snooze_body,
};
use crate::spec::{
    InPort, SyncPort,
    port::{ACKS, TICK},
};

/// The body of a boundary wake. The tick's payload is irrelevant — the wake is
/// the message — but every body on this bus is JSON.
const TICK_BODY: &str = "{}";

/// How soon a quota-refused takeover announcement is retried, in milliseconds.
const TAKEOVER_RETRY_MS: u64 = 1_000;

/// The marker attribute on this instance's host element. Every meeting rule in
/// `meeting.css` and both skins descends from it, so dropping the stamp
/// silently unstyles the panel with no error raised.
const ROOT_MARKER: &str = "data-meeting-root";

/// The styling hook carrying the rendered escalation state.
const STATE_ATTRIBUTE: &str = "data-state";

/// The attribute that hides the button row outside the escalated phases, so the
/// buttons are neither shown nor clickable until then.
const HIDDEN_ATTRIBUTE: &str = "hidden";

impl crate::spec::TakeoverPayload for TakeoverBody {}
impl crate::spec::StatePayload for Panel {}

/// Everything this instance carries between activations, which rides its
/// retained `state` port because linear memory does not survive one. Two
/// declarations of this one kind each keep their own agenda because each has
/// its own port, bound to its own anonymous ring.
///
/// The handles in it do survive: a handle is owned by the mount, so the element
/// one named when it was stored is the element it names when it is read back.
#[derive(Default, Serialize, Deserialize)]
struct Panel {
    state: MeetingState,
    /// The elements an activation writes into, built by the mount activation.
    view: Option<View>,
    /// The active meeting's occurrence from the last render, so a press acks the
    /// meeting that was on screen.
    active: Option<AckTarget>,
    /// The takeover state of the last announcement the kernel took, so
    /// request/release goes out on a transition rather than on every recompute.
    last_takeover: bool,
}

/// The panel's semantic child elements, updated in place on each recompute.
#[derive(Serialize, Deserialize)]
struct View {
    root: dom::Node,
    label: dom::Node,
    title: dom::Node,
    countdown: dom::Node,
    subline: dom::Node,
    actions: dom::Node,
}

impl Panel {
    /// The view, which every activation after the mount one has.
    fn view(&self) -> &View {
        self.view
            .as_ref()
            .expect("the mount activation builds the view before any other call")
    }
}

struct MeetingComponent;

impl Processor for MeetingComponent {
    fn receive(activation: Activation) -> Result<Option<Body>, Error> {
        // Starting from a default state would lose the view and trap on the
        // first `view()`, so an unreadable body fails the activation and the
        // instance takes its error card.
        RetainedState::around(
            activation,
            crate::spec::state::<Panel>(),
            StateLoss::FailActivation,
            |activation, panel| {
                on_activation(activation, panel)?;
                // Mount is answered with nothing, and neither button's default
                // action is one this component cancels.
                Ok(None)
            },
        )
    }
}

brenn_guest::export_processor!(MeetingComponent);

/// Build the panel when this is the mount call, act on a button press when this
/// is one, feed each delivered window to the pure state machine, then recompute
/// once — not once per message — announcing any takeover transition and parking
/// the next boundary.
fn on_activation(activation: &Activation, panel: &mut Panel) -> Result<(), Error> {
    let now_ms = activation
        .now()
        .ok_or_else(|| Error::failed("meeting: the host stamped no wall clock"))?;
    let now = DateTime::from_timestamp_millis(now_ms as i64).ok_or_else(|| {
        Error::failed(format!("meeting: {now_ms} is not a representable instant"))
    })?;

    if activation.sync_is(brenn_guest::MOUNT) {
        panel.view = Some(build_view());
    } else if let Some(port) = SyncPort::of(activation)? {
        on_gesture(port, panel, now)?;
    }
    for window in activation.delivered_windows() {
        // The tick's payload is irrelevant — the wake is the message.
        if matches!(InPort::of(window)?, InPort::Tick) {
            continue;
        }
        let new = window.new_envelopes().collect::<Result<Vec<_>, _>>()?;
        let notes = panel
            .state
            .on_window(
                ActivationWindow {
                    port: window.port(),
                    new: &new,
                    dropped: u64::from(window.dropped()),
                },
                now,
            )
            .map_err(|violation| {
                Error::failed(format!("meeting: {violation:?} on an activation window"))
            })?;
        for note in notes {
            match note.level {
                WarningLevel::Warn => log::warn(note.message),
                WarningLevel::Error => log::error(note.message),
            }
        }
    }

    // Once per activation, not once per message: the render is a pure function
    // of the folded state and the clock.
    let view = panel.state.recompute(now);
    render(panel.view(), &view);
    panel.active = view.active.clone();
    let takeover_pending = announce_takeover(panel, view.want_takeover);
    // Every activation re-aims the wake at the next instant the view changes,
    // measured from this activation's own clock, so a late wake costs one late
    // render and never shifts the phase of the ones after it. The instant is
    // after `now_ms`, so a pre-epoch one is a broken invariant and fails the
    // activation.
    let next_change = u64::try_from(view.next_wake.timestamp_millis()).map_err(|_| {
        Error::failed(format!(
            "meeting: next wake {} is before the epoch",
            view.next_wake
        ))
    })?;
    // A refused takeover announcement is not part of the view, so the view's
    // next change can be a minute away; the retry wakes sooner. The retry
    // renders the same view and re-aims, so the phase is untouched.
    let release_at = if takeover_pending {
        next_change.min(now_ms.saturating_add(TAKEOVER_RETRY_MS))
    } else {
        next_change
    };
    repark(activation, TICK, TICK_BODY, Some(release_at));
    Ok(())
}

/// Publish the ack the pressed button asked for.
fn on_gesture(port: SyncPort, panel: &mut Panel, now: DateTime<Utc>) -> Result<(), Error> {
    let action = match port {
        SyncPort::Dismiss => AckAction::Dismiss,
        SyncPort::Snooze => AckAction::Snooze {
            until: now + chrono::Duration::seconds(SNOOZE_SECS),
        },
    };
    // A press with nothing on screen acks nothing: the buttons are hidden
    // outside the escalated phases, so this is only reachable through a
    // programmatic click.
    let Some(target) = panel.active.clone() else {
        return Ok(());
    };
    let body = match action {
        AckAction::Dismiss => dismiss_body(&target),
        AckAction::Snooze { until } => snooze_body(&target, until),
    };
    // The local transition happens whatever the bus says: the user dismissed the
    // meeting, and a refused publish means the other devices keep escalating,
    // not that this one should.
    if let Err(err) = publish(ACKS, &body) {
        assert!(
            err.is_quota(),
            "meeting: the ack publish on {ACKS:?} was refused: {err:?}"
        );
        log::error(format!("ack publish on {ACKS:?} refused: quota exceeded"));
    }
    panel.state.apply_local_ack(&target, action, now);
    Ok(())
}

/// Publish a takeover request/release when the desired state changed, and record
/// it as announced only once the kernel took the publish. Answers whether the
/// transition is still pending: a quota-refused announcement stays pending, and
/// the caller wakes within [`TAKEOVER_RETRY_MS`] to retry it.
fn announce_takeover(panel: &mut Panel, want_takeover: bool) -> bool {
    if want_takeover == panel.last_takeover {
        return false;
    }
    let action = if want_takeover {
        TakeoverAction::Request
    } else {
        TakeoverAction::Release
    };
    // Always takeover mode: replace the layout, and preempt any overlay-mode
    // holder. `instance` is left empty because the kernel's local router
    // overwrites it with the publishing instance's identity.
    let body = TakeoverBody {
        v: CONTROL_PLANE_VERSION,
        action,
        mode: TakeoverMode::Takeover,
        instance: String::new(),
    };
    // The refusal taxonomy, not `?`: failing the activation would discard the
    // whole buffer, including the repark below, and stop the panel's clock. A
    // structural refusal is a deployment fault and traps.
    match crate::spec::takeover().publish(&body) {
        Ok(()) => {
            panel.last_takeover = want_takeover;
            false
        }
        Err(err) => {
            assert!(
                err.is_quota(),
                "meeting: the takeover announcement was refused: {err:?}"
            );
            log::error("takeover announcement refused: quota exceeded");
            true
        }
    }
}

/// Build the panel under this instance's host element and wire its two buttons.
///
/// Called once, from the mount activation. Listeners are the kernel's and are
/// page-lifetime: each press arrives as a sync-call activation on its port.
fn build_view() -> View {
    let root = dom::root();
    dom::set_attribute(root, ROOT_MARKER, "");

    let label = dom::marked("div", "data-meeting-label");
    let title = dom::marked("div", "data-meeting-title");
    let countdown = dom::marked("div", "data-meeting-countdown");
    let subline = dom::marked("div", "data-meeting-subline");
    let actions = dom::marked("div", "data-meeting-actions");
    let dismiss = button("data-meeting-dismiss", "Dismiss");
    let snooze = button("data-meeting-snooze", "Snooze 5 min");
    dom::append(actions, dismiss);
    dom::append(actions, snooze);
    for child in [label, title, countdown, subline, actions] {
        dom::append(root, child);
    }

    dom::listen(dismiss, "click", SyncPort::Dismiss);
    dom::listen(snooze, "click", SyncPort::Snooze);

    View {
        root,
        label,
        title,
        countdown,
        subline,
        actions,
    }
}

fn button(marker: &str, label: &str) -> dom::Node {
    let node = dom::marked("button", marker);
    dom::set_text(node, label);
    node
}

/// Write the panel from `view`: the `data-state` hook on the host, each text
/// slot, and the button row's visibility.
fn render(panel: &View, view: &Recompute) {
    dom::set_attribute(panel.root, STATE_ATTRIBUTE, view.state.as_wire_str());
    dom::set_text(panel.label, &view.label);
    dom::set_text(panel.title, &view.title);
    dom::set_text(panel.countdown, &view.countdown);
    dom::set_text(panel.subline, &view.subline);
    dom::set_attribute_present(panel.actions, HIDDEN_ATTRIBUTE, !view.show_buttons);
}
