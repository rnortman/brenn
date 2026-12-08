//! What is chrome's alone, DOM-free: its layout.
//!
//! The states every shell keeps — the banner, the toasts, the theme, the
//! roster and the takeover holder — are the shell kit's
//! [`brenn_shell_kit::ShellCore`], and chrome holds one like any other shell.
//! What this module adds is chrome's layout vocabulary: the layout document
//! read from the layout channel, its validation against the roster and its
//! deferral under a takeover holder, the default layout synthesized from the
//! roster, the single-slot layout a takeover shows, and the mapping of a
//! document to the placements the page glue applies. It also holds which of
//! chrome's ports is which plane, and the help generator's port table.
//!
//! Nothing here holds a DOM handle, so it compiles and is tested on the host.

use brenn_shell_kit::{LogLevel, Plane, Route, ShellCore, latest_text};
use brenn_surface_wire::TakeoverMode;
use serde::{Deserialize, Serialize};

use crate::layout::{LayoutDoc, LayoutKind, Panel};
use crate::spec::InPort;
use crate::spec::port::LAYOUT;
#[cfg(not(target_arch = "wasm32"))]
use crate::spec::port::OVERLAY_STATE;
#[cfg(not(target_arch = "wasm32"))]
use brenn_surface_schema as proto;

/// One panel placement in an applied layout: the section (by component
/// `instance`) that fills a `slot`, with its optional operator `label`. The DOM
/// half stamps `data-panel = slot` on that instance's section and renders the
/// label as `textContent`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayoutPlacement {
    /// The layout slot this instance fills (`"a"`/`"b"`/`"c"`).
    pub slot: String,
    /// The component instance whose section fills the slot.
    pub instance: String,
    /// The operator label rendered above the panel, if any.
    pub label: Option<String>,
}

/// A layout to apply to the page, atomically.
///
/// `instances` is every instance on the roster in configured order, chrome's
/// own left out, so the glue never asks the DOM what exists. `overlay` names the overlay-mode holder, whose section
/// is the overlay and not a panel: `panels` never names it.
///
/// `ratio` is preformatted rather than an `f64`, which keeps the type `Eq`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplyLayout {
    pub kind: LayoutKind,
    pub ratio: Option<String>,
    pub panels: Vec<LayoutPlacement>,
    pub instances: Vec<String>,
    pub overlay: Option<String>,
}

/// The CSS custom-property value for a layout `ratio` fraction (a plain decimal
/// consumed by skin CSS as `--surface-ratio`).
fn format_ratio(ratio: f64) -> String {
    format!("{ratio}")
}

/// Map a **validated** [`LayoutDoc`] to the [`ApplyLayout`] it applies. Slots
/// are emitted in the kind's render order; every slot key is present because
/// the doc passed [`LayoutDoc::validate`] (or was synthesized with exactly
/// those slots). A slot the doc gives to the overlay-mode holder is left out:
/// that instance's section is the overlay, not a panel.
fn apply_layout_for(doc: &LayoutDoc, instances: Vec<String>, overlay: Option<&str>) -> ApplyLayout {
    let panels = doc
        .kind
        .slots()
        .iter()
        .filter(|slot| Some(doc.panels[**slot].instance.as_str()) != overlay)
        .map(|slot| {
            let panel = &doc.panels[*slot];
            LayoutPlacement {
                slot: (*slot).to_string(),
                instance: panel.instance.clone(),
                label: panel.label.clone(),
            }
        })
        .collect();
    ApplyLayout {
        kind: doc.kind,
        ratio: doc.ratio.map(format_ratio),
        panels,
        instances,
        overlay: overlay.map(str::to_string),
    }
}

/// The default layout kind for `n` arrangeable instances, or `None` when nothing
/// is arrangeable.
///
/// The one definition of the count→kind rule: chrome's synthesized default
/// layout and the generated help that documents it both read it here, so the
/// published sentence cannot describe a mapping the code does not implement.
pub(crate) fn default_kind_for_count(n: usize) -> Option<LayoutKind> {
    match n {
        0 => None,
        1 => Some(LayoutKind::Single),
        2 => Some(LayoutKind::Columns2),
        _ => Some(LayoutKind::Columns3),
    }
}

/// Synthesize the default layout from the arrangeable instances: the first three
/// in configured order, no labels, kind by [`default_kind_for_count`]. `None`
/// when nothing is arrangeable. A bare surface (no layout binding) shows this.
fn default_layout_doc(instances: &[String]) -> Option<LayoutDoc> {
    let kind = default_kind_for_count(instances.len())?;
    let panels = kind
        .slots()
        .iter()
        .zip(instances.iter())
        .map(|(slot, instance)| {
            (
                (*slot).to_string(),
                Panel {
                    instance: instance.clone(),
                    label: None,
                },
            )
        })
        .collect();
    Some(LayoutDoc {
        v: 1,
        kind,
        panels,
        ratio: None,
    })
}

/// The synthesized fullscreen layout for a takeover: a `single` layout placing
/// `instance` in the sole slot with no label.
fn takeover_layout_doc(instance: &str) -> LayoutDoc {
    LayoutDoc {
        v: 1,
        kind: LayoutKind::Single,
        panels: std::iter::once((
            "a".to_string(),
            Panel {
                instance: instance.to_string(),
                label: None,
            },
        ))
        .collect(),
        ratio: None,
    }
}

/// The holder, when it holds the takeover plane in `mode`.
fn holder_in(core: &ShellCore, mode: TakeoverMode) -> Option<&str> {
    core.holder()
        .filter(|holder| holder.mode == mode)
        .map(|holder| holder.instance)
}

/// Which plane, if any, a chrome port carries.
///
/// DOM-free and host-tested: transposing two arms would compile clean, so a
/// host `#[test]` pins each port to its route. Exhaustive over [`InPort`]: a
/// port added to the specification fails to compile here until it is routed.
/// `state` is the retained-state port, which the glue's state wrapper consumes
/// before any window is routed, so reaching here is reported as an unbound
/// port.
pub fn route(port: InPort) -> Result<Route, String> {
    Ok(match port {
        InPort::Layout => Route::Own,
        InPort::Theme => Route::Plane(Plane::Theme),
        InPort::Takeover => Route::Plane(Plane::Takeover),
        InPort::LinkState => Route::Plane(Plane::LinkState),
        InPort::SurfaceState => Route::Plane(Plane::SurfaceState),
        InPort::Toast => Route::Plane(Plane::Toast),
        InPort::ToastTick => Route::Wake,
        InPort::State => {
            return Err(format!("chrome received on unbound port {:?}", port.name()));
        }
    })
}

/// What folding one layout window decided.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayoutFold {
    /// The reports, in order, each at its level.
    pub logs: Vec<(LogLevel, String)>,
    /// Whether a document became the base layout and is to be applied now.
    pub apply: bool,
}

/// Chrome's layout state: the base layout, the last valid layout document.
///
/// Not `Eq`: a [`LayoutDoc`]'s `ratio` is an `f64`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ChromeLayout {
    /// The last valid layout document, or `None` before any (then the default
    /// is synthesized from the roster). A document published while a
    /// takeover-mode holder is up replaces this but is not applied until the
    /// holder pops.
    base_layout: Option<LayoutDoc>,
}

impl ChromeLayout {
    /// Fold one window of the layout port: its new bodies, oldest first, with
    /// `None` for a body that is not text.
    ///
    /// The layout port is latest-wins: a document replaces the base layout
    /// wholesale, so only the newest is folded, and a window carrying more than
    /// one is reported as a misconfigured binding. The newest is strict-parsed
    /// and validated against `core`'s roster. A body that is not text, does not
    /// parse or does not validate is reported and changes nothing, so the
    /// last good layout stays on screen — the document's writer is an LLM that
    /// will sometimes emit a bad one, and a kiosk must never blank or partially
    /// apply — and that holds even over a valid older body in the same window.
    /// A valid document always becomes the base; it is applied at once unless a
    /// takeover-mode holder is up, when it is stored and applied by the
    /// holder's pop, so republishing a layout mid-takeover cannot cancel an
    /// active alert. An overlay-mode holder covers nothing the base layout
    /// would uncover, so under one the document applies at once.
    pub fn fold_layout(&mut self, core: &ShellCore, new: &[Option<&str>]) -> LayoutFold {
        let (newest, mut logs) = latest_text(LAYOUT, new);
        let Some(body) = newest else {
            return LayoutFold { logs, apply: false };
        };
        let doc: LayoutDoc = match serde_json::from_str(body) {
            Ok(doc) => doc,
            Err(err) => {
                logs.push((
                    LogLevel::Warn,
                    format!("rejected layout doc: parse error: {err}"),
                ));
                return LayoutFold { logs, apply: false };
            }
        };
        if let Err(reason) = doc.validate(|instance| core.is_placeable(instance)) {
            logs.push((LogLevel::Warn, format!("rejected layout doc: {reason}")));
            return LayoutFold { logs, apply: false };
        }
        self.base_layout = Some(doc);
        if holder_in(core, TakeoverMode::Takeover).is_some() {
            logs.push((
                LogLevel::Debug,
                "stored base layout deferred: takeover overlay active".to_string(),
            ));
            return LayoutFold { logs, apply: false };
        }
        LayoutFold { logs, apply: true }
    }

    /// The layout to show for `core`'s roster and holder: the single-slot
    /// layout while a takeover-mode holder is up, else the base layout, else
    /// the synthesized default; `None` when nothing is arrangeable. An
    /// overlay-mode holder leaves the base layout in place and is named as the
    /// overlay.
    pub fn effective(&self, core: &ShellCore) -> Option<ApplyLayout> {
        let instances: Vec<String> = core
            .roster()
            .iter()
            .map(|row| row.instance.clone())
            .collect();
        let doc = match (holder_in(core, TakeoverMode::Takeover), &self.base_layout) {
            (Some(holder), _) => takeover_layout_doc(holder),
            (None, Some(base)) => base.clone(),
            (None, None) => default_layout_doc(&instances)?,
        };
        Some(apply_layout_for(
            &doc,
            instances,
            holder_in(core, TakeoverMode::Overlay),
        ))
    }
}
/// What to bind a chrome port to.
///
/// The help generator is this type's only reader, and it runs on the host: the
/// plane addresses below come from `brenn-surface-schema`, a host-graph crate.
#[cfg(not(target_arch = "wasm32"))]
pub enum PortChannel {
    /// A fixed reserved plane address, named exactly.
    Address(&'static str),
    /// An operator-chosen channel, described rather than named.
    Described(&'static str),
}

/// One row of the port table in chrome's generated help: the port to bind, the
/// channel it expects, and what that channel carries.
///
/// The `port` and `channel` fields hold the same constants the code binds and
/// parses, so a rename reaches the published doc as a compile error rather than
/// as silence.
#[cfg(not(target_arch = "wasm32"))]
pub struct PortDoc {
    /// The port name, as declared in config on the chrome instance.
    pub port: &'static str,
    /// The channel to bind.
    pub channel: PortChannel,
    /// What the channel carries, for a reader deciding what to bind.
    pub carries: &'static str,
}

/// The help row for one inbound port, or `None` for a port that is not an
/// operator binding.
///
/// Exhaustive over [`InPort`], which the specification generates: a port added
/// to the specification fails to compile here until it is given a row or
/// explicitly refused one.
#[cfg(not(target_arch = "wasm32"))]
fn input_port_doc(port: InPort) -> Option<PortDoc> {
    let (channel, carries) = match port {
        InPort::Layout => (
            PortChannel::Described("a `brenn:` layout channel (retained, depth ≥ 1)"),
            "the layout doc (below)",
        ),
        InPort::Theme => (
            PortChannel::Address(proto::LOCAL_THEME_CHANNEL),
            "`{ v, theme }` — the runtime theme axis",
        ),
        InPort::Takeover => (
            PortChannel::Address(proto::LOCAL_TAKEOVER_CHANNEL),
            "a component's request/release of the screen, `{ v, action, mode, instance }` — \
             `mode` is `takeover` (replace the layout, and the default when absent) or \
             `overlay` (draw over it); a `takeover` request preempts an `overlay` holder \
             (needs the instance's `takeover` grant)",
        ),
        InPort::LinkState => (
            PortChannel::Address(proto::LOCAL_LINK_STATE_CHANNEL),
            "`{ v, state }` — the connection banner",
        ),
        InPort::SurfaceState => (
            PortChannel::Address(proto::LOCAL_SURFACE_STATE_CHANNEL),
            "the mounted-instance set chrome arranges",
        ),
        InPort::Toast => (
            PortChannel::Address(proto::LOCAL_TOAST_CHANNEL),
            "transient notices (live-only, retains nothing)",
        ),
        // Chrome parks its own toast-expiry wake here and writes its own state
        // there, and nothing else ever publishes to either, so an operator has
        // nothing to bind and the table carries no row.
        InPort::ToastTick | InPort::State => return None,
    };
    Some(PortDoc {
        port: port.name(),
        channel,
        carries,
    })
}

/// Chrome's operator-bindable input ports, in specification order.
#[cfg(not(target_arch = "wasm32"))]
pub fn input_port_docs() -> Vec<PortDoc> {
    InPort::ALL.into_iter().filter_map(input_port_doc).collect()
}

/// Chrome's one output port row.
#[cfg(not(target_arch = "wasm32"))]
pub const OUTPUT_PORT_DOC: PortDoc = PortDoc {
    port: OVERLAY_STATE,
    channel: PortChannel::Address(proto::LOCAL_OVERLAY_STATE_CHANNEL),
    carries: "`{ v, holder, since_stamp }` — which instance holds the fullscreen \
              overlay (needs the surface `takeover` grant)",
};
// Host-only: native `#[test]`s run in every `make check`. Excluded from the
// wasm32 target so the browser test binary carries no libtest harness.
#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use brenn_shell_kit::{Effect, Step, latest_wins};
    use brenn_surface_wire::{
        CONTROL_PLANE_VERSION, InstanceState, OverlayStateBody, SurfaceStateBody,
        SurfaceStateInstance, TakeoverAction, TakeoverBody,
    };
    use serde_json::json;

    /// The clock reading every fold in this suite is given. Only the
    /// overlay-state stamp reads it.
    const NOW: u64 = 1_000;

    /// A core that runs as `chrome`.
    fn core() -> ShellCore {
        let mut core = ShellCore::new();
        core.set_self_instance("chrome".to_string());
        core
    }

    /// A surface-state payload with the given (instance, state) rows.
    fn surface_state(rows: &[(&str, InstanceState)]) -> String {
        let body = SurfaceStateBody {
            v: CONTROL_PLANE_VERSION,
            instances: rows
                .iter()
                .map(|(instance, state)| SurfaceStateInstance {
                    instance: (*instance).to_string(),
                    kind: "k".to_string(),
                    state: *state,
                    reason: None,
                })
                .collect(),
        };
        serde_json::to_string(&body).unwrap()
    }

    /// Put mounted p1/p2/p3 on the roster.
    fn seed_three(core: &mut ShellCore) {
        core.fold(
            Plane::SurfaceState,
            &surface_state(&[
                ("p1", InstanceState::Mounted),
                ("p2", InstanceState::Mounted),
                ("p3", InstanceState::Mounted),
            ]),
            NOW,
        );
    }

    /// A takeover-plane body from `instance` in `mode`.
    fn takeover_in(action: TakeoverAction, mode: TakeoverMode, instance: &str) -> String {
        serde_json::to_string(&TakeoverBody {
            v: CONTROL_PLANE_VERSION,
            action,
            mode,
            instance: instance.to_string(),
        })
        .unwrap()
    }

    /// Fold a takeover-plane body into `core`.
    fn takeover(core: &mut ShellCore, action: TakeoverAction, mode: TakeoverMode, instance: &str) {
        core.fold(Plane::Takeover, &takeover_in(action, mode, instance), NOW);
    }

    /// A layout doc placing `instance` in a `single` layout.
    fn layout_doc(instance: &str) -> String {
        json!({
            "v": 1, "kind": "single", "panels": { "a": { "instance": instance } }
        })
        .to_string()
    }

    /// A columns-3 doc over p1/p2/p3.
    fn columns_three() -> String {
        json!({
            "v": 1, "kind": "columns-3",
            "panels": {
                "a": { "instance": "p1" }, "b": { "instance": "p2" }, "c": { "instance": "p3" }
            }
        })
        .to_string()
    }

    /// Fold a window of text bodies on the layout port.
    fn fold(layout: &mut ChromeLayout, core: &ShellCore, bodies: &[&str]) -> LayoutFold {
        let new: Vec<Option<&str>> = bodies.iter().map(|body| Some(*body)).collect();
        layout.fold_layout(core, &new)
    }

    /// The instances `effective` places, slot by slot.
    fn placed(layout: &ChromeLayout, core: &ShellCore) -> Vec<String> {
        layout
            .effective(core)
            .expect("something is arrangeable")
            .panels
            .into_iter()
            .map(|placement| placement.instance)
            .collect()
    }

    /// The levels of `fold`'s reports, in order.
    fn levels(fold: &LayoutFold) -> Vec<LogLevel> {
        fold.logs.iter().map(|(level, _)| *level).collect()
    }

    fn strings(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_string()).collect()
    }

    // ── Routing ─────────────────────────────────────────────────────────────

    #[test]
    fn each_port_routes_to_its_plane() {
        for (port, want) in [
            (InPort::Layout, Route::Own),
            (InPort::Theme, Route::Plane(Plane::Theme)),
            (InPort::Takeover, Route::Plane(Plane::Takeover)),
            (InPort::LinkState, Route::Plane(Plane::LinkState)),
            (InPort::SurfaceState, Route::Plane(Plane::SurfaceState)),
            (InPort::Toast, Route::Plane(Plane::Toast)),
            (InPort::ToastTick, Route::Wake),
        ] {
            assert_eq!(route(port), Ok(want), "{port:?}");
        }
    }

    #[test]
    fn the_state_port_is_reported_as_unbound() {
        let err = route(InPort::State).expect_err("the state window never reaches routing");
        assert!(err.contains("unbound"), "{err}");
        assert!(err.contains("\"state\""), "{err}");
    }

    // ── The layout fold ─────────────────────────────────────────────────────

    #[test]
    fn valid_layout_doc_applies() {
        let mut c = core();
        seed_three(&mut c);
        let mut layout = ChromeLayout::default();
        let doc = json!({
            "v": 1, "kind": "columns-2", "ratio": 0.6,
            "panels": { "a": { "instance": "p1", "label": "L" }, "b": { "instance": "p2" } }
        })
        .to_string();
        let folded = fold(&mut layout, &c, &[&doc]);
        assert_eq!(
            folded,
            LayoutFold {
                logs: Vec::new(),
                apply: true
            }
        );
        assert_eq!(
            layout.effective(&c),
            Some(ApplyLayout {
                kind: LayoutKind::Columns2,
                ratio: Some("0.6".to_string()),
                panels: vec![
                    LayoutPlacement {
                        slot: "a".to_string(),
                        instance: "p1".to_string(),
                        label: Some("L".to_string()),
                    },
                    LayoutPlacement {
                        slot: "b".to_string(),
                        instance: "p2".to_string(),
                        label: None,
                    },
                ],
                instances: strings(&["p1", "p2", "p3"]),
                overlay: None,
            })
        );
    }

    #[test]
    fn bad_layout_doc_keeps_last_good() {
        let mut c = core();
        seed_three(&mut c);
        let mut layout = ChromeLayout::default();
        assert!(fold(&mut layout, &c, &[&layout_doc("p1")]).apply);

        // A doc naming an unknown instance is rejected: one warn, nothing to
        // apply, and the base stays.
        let folded = fold(&mut layout, &c, &[&layout_doc("nope")]);
        assert_eq!(levels(&folded), vec![LogLevel::Warn], "{folded:?}");
        assert!(folded.logs[0].1.starts_with("rejected layout doc: "));
        assert!(!folded.apply);
        assert_eq!(placed(&layout, &c), strings(&["p1"]));
    }

    #[test]
    fn parse_error_layout_doc_reported() {
        let mut c = core();
        seed_three(&mut c);
        let mut layout = ChromeLayout::default();
        assert!(fold(&mut layout, &c, &[&layout_doc("p2")]).apply);

        let folded = fold(&mut layout, &c, &["{"]);
        assert_eq!(levels(&folded), vec![LogLevel::Warn], "{folded:?}");
        assert!(
            folded.logs[0]
                .1
                .starts_with("rejected layout doc: parse error: ")
        );
        assert!(!folded.apply);
        assert_eq!(placed(&layout, &c), strings(&["p2"]));
    }

    #[test]
    fn a_newest_body_that_is_not_text_is_reported_and_changes_nothing() {
        let mut c = core();
        seed_three(&mut c);
        let mut layout = ChromeLayout::default();
        assert!(fold(&mut layout, &c, &[&layout_doc("p2")]).apply);

        let folded = layout.fold_layout(&c, &[None]);
        assert_eq!(
            folded,
            LayoutFold {
                logs: vec![(
                    LogLevel::Error,
                    "the shell could not read a delivery on port \"layout\": body is not text"
                        .to_string()
                )],
                apply: false,
            }
        );
        assert_eq!(placed(&layout, &c), strings(&["p2"]));
    }

    #[test]
    fn an_empty_window_folds_nothing() {
        let mut c = core();
        seed_three(&mut c);
        let mut layout = ChromeLayout::default();
        assert_eq!(
            layout.fold_layout(&c, &[]),
            LayoutFold {
                logs: Vec::new(),
                apply: false
            }
        );
        assert_eq!(layout, ChromeLayout::default());
    }

    #[test]
    fn a_latest_wins_window_folds_only_the_newest() {
        // A layout doc is a complete document, so applying the older two
        // before the newest is three re-renders for one outcome.
        let mut c = core();
        seed_three(&mut c);
        let mut layout = ChromeLayout::default();
        let folded = fold(
            &mut layout,
            &c,
            &[&layout_doc("p1"), &layout_doc("p2"), &layout_doc("p3")],
        );
        assert!(folded.apply);
        assert_eq!(placed(&layout, &c), strings(&["p3"]));

        // And the window itself is the report: three new messages on a
        // latest-wins port means the binding's push_depth is not 1. The text
        // is the kit's.
        let (_, report) = latest_wins(
            LAYOUT,
            &[layout_doc("p1"), layout_doc("p2"), layout_doc("p3")],
        );
        assert_eq!(folded.logs, vec![(LogLevel::Error, report.unwrap())]);
    }

    #[test]
    fn a_single_new_latest_wins_window_reports_no_misconfiguration() {
        let mut c = core();
        seed_three(&mut c);
        let mut layout = ChromeLayout::default();
        let folded = fold(&mut layout, &c, &[&layout_doc("p3")]);
        assert!(folded.apply);
        assert!(folded.logs.is_empty(), "{folded:?}");
        assert_eq!(placed(&layout, &c), strings(&["p3"]));
    }

    #[test]
    fn an_invalid_newest_doc_keeps_last_good_even_over_a_valid_older_new_row() {
        // Take-latest applies the newest and only the newest, so an invalid
        // newest leaves the last-good layout on screen rather than an older
        // doc from the same window: stale-presented-as-current is the worse
        // failure.
        let mut c = core();
        seed_three(&mut c);
        let mut layout = ChromeLayout::default();
        assert!(fold(&mut layout, &c, &[&layout_doc("p2")]).apply);

        let folded = fold(&mut layout, &c, &[&layout_doc("p1"), &layout_doc("ghost")]);
        assert!(!folded.apply);
        assert_eq!(
            levels(&folded),
            vec![LogLevel::Error, LogLevel::Warn],
            "{folded:?}"
        );
        assert_eq!(placed(&layout, &c), strings(&["p2"]));
    }

    #[test]
    fn the_default_layout_is_chosen_by_count() {
        let layout = ChromeLayout::default();
        assert_eq!(layout.effective(&core()), None);

        let mut c = core();
        c.fold(
            Plane::SurfaceState,
            &surface_state(&[
                ("p1", InstanceState::Mounted),
                ("p2", InstanceState::Mounted),
            ]),
            NOW,
        );
        let applied = layout.effective(&c).unwrap();
        assert_eq!(applied.kind, LayoutKind::Columns2);
        assert_eq!(placed(&layout, &c), strings(&["p1", "p2"]));
    }

    #[test]
    fn chrome_excludes_itself_from_arrangement() {
        let mut c = core();
        c.fold(
            Plane::SurfaceState,
            &surface_state(&[
                ("chrome", InstanceState::Mounted),
                ("p1", InstanceState::Mounted),
            ]),
            NOW,
        );
        let applied = ChromeLayout::default().effective(&c).unwrap();
        assert_eq!(applied.kind, LayoutKind::Single);
        assert_eq!(applied.instances, strings(&["p1"]));
    }

    #[test]
    fn a_document_under_a_takeover_is_deferred_and_applied_by_the_release() {
        let mut c = core();
        seed_three(&mut c);
        let mut layout = ChromeLayout::default();
        assert!(fold(&mut layout, &c, &[&columns_three()]).apply);

        takeover(
            &mut c,
            TakeoverAction::Request,
            TakeoverMode::Takeover,
            "p2",
        );
        // The takeover shows a single-slot layout on the requester.
        let applied = layout.effective(&c).unwrap();
        assert_eq!(applied.kind, LayoutKind::Single);
        assert_eq!(placed(&layout, &c), strings(&["p2"]));
        assert_eq!(applied.overlay, None);

        // A layout doc published mid-takeover becomes the base and is not
        // applied.
        let folded = fold(&mut layout, &c, &[&layout_doc("p1")]);
        assert_eq!(
            folded,
            LayoutFold {
                logs: vec![(
                    LogLevel::Debug,
                    "stored base layout deferred: takeover overlay active".to_string()
                )],
                apply: false,
            }
        );
        assert_eq!(placed(&layout, &c), strings(&["p2"]));

        // The release shows the deferred document.
        takeover(
            &mut c,
            TakeoverAction::Release,
            TakeoverMode::Takeover,
            "p2",
        );
        assert_eq!(placed(&layout, &c), strings(&["p1"]));
    }

    #[test]
    fn the_takeover_holders_death_restores_the_base_layout() {
        let mut c = core();
        seed_three(&mut c);
        let mut layout = ChromeLayout::default();
        assert!(fold(&mut layout, &c, &[&columns_three()]).apply);
        takeover(
            &mut c,
            TakeoverAction::Request,
            TakeoverMode::Takeover,
            "p2",
        );
        c.fold(
            Plane::SurfaceState,
            &surface_state(&[
                ("p1", InstanceState::Mounted),
                ("p2", InstanceState::Failed),
                ("p3", InstanceState::Mounted),
            ]),
            NOW,
        );
        assert_eq!(placed(&layout, &c), strings(&["p1", "p2", "p3"]));
    }

    #[test]
    fn an_overlay_holder_keeps_the_base_layout_minus_its_own_slot() {
        let mut c = core();
        seed_three(&mut c);
        let mut layout = ChromeLayout::default();
        assert!(fold(&mut layout, &c, &[&columns_three()]).apply);
        takeover(&mut c, TakeoverAction::Request, TakeoverMode::Overlay, "p2");

        let applied = layout.effective(&c).unwrap();
        assert_eq!(applied.kind, LayoutKind::Columns3);
        assert_eq!(placed(&layout, &c), strings(&["p1", "p3"]));
        assert_eq!(applied.overlay.as_deref(), Some("p2"));
        assert_eq!(applied.instances, strings(&["p1", "p2", "p3"]));
    }

    #[test]
    fn a_takeover_preempting_an_overlay_leaves_no_overlay_section() {
        let mut c = core();
        seed_three(&mut c);
        let mut layout = ChromeLayout::default();
        assert!(fold(&mut layout, &c, &[&columns_three()]).apply);
        takeover(&mut c, TakeoverAction::Request, TakeoverMode::Overlay, "p2");
        takeover(
            &mut c,
            TakeoverAction::Request,
            TakeoverMode::Takeover,
            "p3",
        );

        let applied = layout.effective(&c).unwrap();
        assert_eq!(placed(&layout, &c), strings(&["p3"]));
        assert_eq!(applied.overlay, None);
    }

    #[test]
    fn releasing_an_overlay_restores_every_panel() {
        let mut c = core();
        seed_three(&mut c);
        let mut layout = ChromeLayout::default();
        assert!(fold(&mut layout, &c, &[&columns_three()]).apply);
        takeover(&mut c, TakeoverAction::Request, TakeoverMode::Overlay, "p2");
        takeover(
            &mut c,
            TakeoverAction::Release,
            TakeoverMode::Takeover,
            "p2",
        );

        let applied = layout.effective(&c).unwrap();
        assert_eq!(placed(&layout, &c), strings(&["p1", "p2", "p3"]));
        assert_eq!(applied.overlay, None);
    }

    #[test]
    fn a_layout_published_under_an_overlay_applies_at_once() {
        let mut c = core();
        seed_three(&mut c);
        let mut layout = ChromeLayout::default();
        assert!(fold(&mut layout, &c, &[&columns_three()]).apply);
        takeover(&mut c, TakeoverAction::Request, TakeoverMode::Overlay, "p3");

        let doc = json!({
            "v": 1, "kind": "columns-2",
            "panels": { "a": { "instance": "p2" }, "b": { "instance": "p1" } }
        })
        .to_string();
        let folded = fold(&mut layout, &c, &[&doc]);
        assert_eq!(
            folded,
            LayoutFold {
                logs: Vec::new(),
                apply: true
            }
        );
        let applied = layout.effective(&c).unwrap();
        assert_eq!(applied.kind, LayoutKind::Columns2);
        assert_eq!(placed(&layout, &c), strings(&["p2", "p1"]));
        assert_eq!(applied.overlay.as_deref(), Some("p3"));
    }

    #[test]
    fn an_overlay_holders_death_clears_the_overlay() {
        let mut c = core();
        seed_three(&mut c);
        let layout = ChromeLayout::default();
        takeover(&mut c, TakeoverAction::Request, TakeoverMode::Overlay, "p2");
        assert_eq!(layout.effective(&c).unwrap().overlay.as_deref(), Some("p2"));
        c.fold(
            Plane::SurfaceState,
            &surface_state(&[
                ("p1", InstanceState::Mounted),
                ("p2", InstanceState::Failed),
                ("p3", InstanceState::Mounted),
            ]),
            NOW + 9,
        );
        assert_eq!(layout.effective(&c).unwrap().overlay, None);
    }

    /// The kit's `Arrange` step comes after the flag and the publish, so the
    /// arrangement chrome runs there already reads the new holder.
    #[test]
    fn the_arrangement_at_a_takeover_reads_the_new_holder() {
        let mut c = core();
        seed_three(&mut c);
        let layout = ChromeLayout::default();
        let steps = c.fold(
            Plane::Takeover,
            &takeover_in(TakeoverAction::Request, TakeoverMode::Takeover, "p1"),
            NOW,
        );
        let arrange = steps
            .iter()
            .position(|step| *step == Step::Arrange)
            .expect("a holder change arranges");
        let published = steps[..arrange]
            .iter()
            .find_map(|step| match step {
                Step::Do(Effect::PublishOverlayState { body }) => {
                    Some(serde_json::from_str::<OverlayStateBody>(body).unwrap())
                }
                _ => None,
            })
            .expect("the publish precedes the arrangement");
        assert_eq!(published.holder.as_deref(), Some("p1"));
        assert_eq!(placed(&layout, &c), strings(&["p1"]));
    }
}
