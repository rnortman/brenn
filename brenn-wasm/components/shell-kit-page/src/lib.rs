//! The page half of the shell kit: one activation of a page shell, whole.
//!
//! [`brenn_shell_kit::ShellCore`] decides what state the furniture is in; this
//! crate builds the furniture, applies the core's effects to it, and owns the
//! order every activation runs in. A shell's `receive` calls [`activate`] and
//! nothing else of the kit's, and supplies what differs between shells through
//! [`Shell`]: which of its ports is which plane, where its furniture hangs, and
//! how it places the page's instances.
//!
//! The steps of the sequence are private, so a shell cannot reorder them or
//! hold a copy of them, and a step the kit gains is gained by every shell at
//! its next build. The furniture is stamped with [`brenn_shell_kit::markers`]'
//! names and no literal of this crate's own.
//!
//! wasm32-only, because the guest SDK it calls is.

use std::collections::BTreeMap;

use brenn_guest::{
    Activation, Error, ListenPort, PortWindow, dom, dom::Node, log, page_dom, publish, repark,
};
use brenn_shell_kit::{
    BannerState, Effect, LogLevel, Route, ShellCore, Step, banner_state_name, banner_text, markers,
};
use brenn_surface_wire::{ToastSeverity, ToastSource};
use serde::{Deserialize, Serialize};

/// The body of a toast-expiry wake. The wake is the message and its payload is
/// never read, but every body on this bus is JSON.
const TICK_BODY: &str = "{}";

/// The attribute hiding the banner while the link is up.
const HIDDEN: &str = "hidden";

/// The shell's ports the kit drives.
pub struct Ports<P: ListenPort> {
    /// The shell's `sync` port a click on the toast container arrives on.
    pub toast_dismiss: P,
    /// The shell's `io` port the toast-expiry wake is parked on.
    pub toast_tick: &'static str,
    /// The shell's `out` port bound to the overlay-state plane; `None` for a
    /// shell that binds no takeover plane.
    pub overlay_state: Option<&'static str>,
}

/// The core and the furniture's handles. Rides the shell's retained state.
///
/// A handle is owned by the mount, so the element one named when it was stored
/// is the element it names when it is read back: the furniture is built once
/// and written into thereafter.
#[derive(Default, Serialize, Deserialize)]
pub struct Kit {
    core: ShellCore,
    /// Built by the mount activation; every later activation has it.
    furniture: Option<Furniture>,
}

impl Kit {
    /// The core, for a shell's host-side reading of the states the kit keeps.
    pub fn core(&self) -> &ShellCore {
        &self.core
    }
}

/// The elements the kit builds once and writes into thereafter.
#[derive(Serialize, Deserialize)]
struct Furniture {
    /// The surface root, where the takeover and overlay flags are stamped.
    page_root: Node,
    /// The document body, where the theme is stamped.
    body: Node,
    banner: Node,
    toast_container: Node,
    /// The live toast elements, by the core's toast id.
    ///
    /// Ordered rather than hashed: a retained-state write is skipped by
    /// comparing serialized bytes, and a hashed map would re-serialize an
    /// unchanged map in a different order.
    toasts: BTreeMap<u64, Node>,
}

/// What a shell supplies.
pub trait Shell {
    /// The mount activation: build whatever the shell builds once, and return
    /// the node the banner and the toast container become the last children of.
    fn mount(&mut self) -> Node;

    /// Which of the shell's ports `window` arrived on.
    fn route(&self, window: &PortWindow) -> Result<Route, Error>;

    /// The roster, the holder or the viewport changed: place the instances.
    /// `root` is the surface root, the node `page_dom::root` names.
    fn arrange(&mut self, core: &ShellCore, root: Node);

    /// A window `route` called [`Route::Own`]. `root` is as for
    /// [`Shell::arrange`].
    ///
    /// An `Err` is logged as an error and the activation goes on without this
    /// window. It does not fail the activation: earlier windows may already
    /// have changed the page, and a failed activation keeps those changes
    /// while discarding the state that describes them.
    ///
    /// The default traps, for a shell with no port of its own: a port routed
    /// `Own` and not handled is a defect in the shell's glue, and the trap
    /// gives the shell its error card.
    fn own(
        &mut self,
        core: &ShellCore,
        root: Node,
        window: &PortWindow,
        now_ms: u64,
    ) -> Result<(), Error> {
        let _ = (core, root, now_ms);
        panic!(
            "the shell routed port {:?} as its own and handles no port of its own",
            window.port()
        )
    }

    /// A sync activation that is neither the mount nor the toast dismiss. `root`
    /// is as for [`Shell::arrange`]. It runs before any window is folded, so an
    /// `Err` fails the activation with nothing of the kit's applied.
    ///
    /// The default traps, for a shell that listens for nothing else, for the
    /// reason [`Shell::own`]'s does.
    fn sync(&mut self, core: &ShellCore, root: Node, activation: &Activation) -> Result<(), Error> {
        let _ = (core, root);
        panic!(
            "the shell listens on no sync port but the toast dismiss, and was called on {:?}",
            activation.sync()
        )
    }
}

/// One activation, whole. A shell's `receive` calls this and nothing else of
/// the kit's.
///
/// In order: the wall clock; every delivered window routed by
/// [`Shell::route`]; on the mount, the shell's own mount and then the
/// furniture; a toast dismiss, or any other sync call handed to
/// [`Shell::sync`]; each window in turn, a plane folded and its steps applied
/// as they come, the shell's own handed to [`Shell::own`], the toast tick's
/// wake skipped; and last, on every activation, the expired toasts swept and
/// the next expiry wake parked.
///
/// Every fallible step comes before the first change to the page. A failed
/// activation stores no state while the page keeps every DOM call already
/// made, so a failure after one would leave the page ahead of the state.
///
/// The sweep runs on every activation and not only on the wake's: it is an
/// idempotent recompute from the clock, so a toast that outlived its wake by a
/// delivery still goes.
pub fn activate<P: ListenPort, S: Shell>(
    kit: &mut Kit,
    shell: &mut S,
    activation: &Activation,
    ports: Ports<P>,
) -> Result<(), Error> {
    let now_ms = activation
        .now()
        .ok_or_else(|| Error::failed("the shell: the host stamped no wall clock"))?;
    let routed = activation
        .delivered_windows()
        .map(|window| Ok((shell.route(window)?, window)))
        .collect::<Result<Vec<_>, Error>>()?;

    if activation.sync_is(brenn_guest::MOUNT) {
        let parent = shell.mount();
        kit.core.set_self_instance(dom::instance());
        kit.furniture = Some(build_furniture(parent, ports.toast_dismiss));
    } else if kit.furniture.is_none() {
        return Err(Error::failed(
            "the shell was activated before its mount built the furniture",
        ));
    } else if activation.sync_is(ports.toast_dismiss) {
        on_dismiss(kit, activation, &ports)?;
    } else if activation.sync().is_some() {
        shell.sync(&kit.core, furniture(kit).page_root, activation)?;
    }

    let root = furniture(kit).page_root;

    for (route, window) in routed {
        match route {
            Route::Plane(plane) => {
                let new = bodies(window);
                let new: Vec<Option<&str>> = new.iter().map(Option::as_deref).collect();
                let steps = kit.core.fold_window(plane, window.port(), &new, now_ms);
                for step in steps {
                    match step {
                        Step::Do(effect) => apply(kit, &effect, &ports),
                        Step::Arrange => shell.arrange(&kit.core, root),
                    }
                }
            }
            Route::Own => {
                if let Err(err) = shell.own(&kit.core, root, window, now_ms) {
                    log::error(format!(
                        "the shell dropped a window on port {:?}: {err}",
                        window.port()
                    ));
                }
            }
            Route::Wake => {}
        }
    }

    let expired = kit.core.tick(now_ms);
    for effect in &expired {
        apply(kit, effect, &ports);
    }
    repark(
        activation,
        ports.toast_tick,
        TICK_BODY,
        kit.core.next_wake(now_ms),
    );
    Ok(())
}

/// A window's new bodies as text, oldest first, with `None` for a body that is
/// not text. Retained context is not returned: the folds are not idempotent.
///
/// An entry that does not read as an envelope is host/guest skew rather than
/// untrusted content, but a shell renders the page, so it is logged and
/// skipped rather than failing the activation and taking the furniture down
/// with it.
pub fn bodies(window: &PortWindow) -> Vec<Option<String>> {
    window
        .new_envelopes()
        .filter_map(|entry| match entry {
            Ok(envelope) => Some(envelope.body.as_text().map(str::to_string)),
            Err(err) => {
                log::error(format!(
                    "the shell could not read a delivery on port {:?}: {err}",
                    window.port()
                ));
                None
            }
        })
        .collect()
}

/// One container per instance, created once under a parent the shell names
/// and stamped [`markers::SECTION_INSTANCE`]. Rides the shell's retained state.
///
/// A section is never dropped: an instance that leaves the roster keeps its
/// section.
#[derive(Default, Serialize, Deserialize)]
pub struct Sections {
    /// Ordered for the same reason as the toast map: stable serialized bytes.
    by_instance: BTreeMap<String, Node>,
}

impl Sections {
    /// `instance`'s section, appended to `parent` the first time it is asked
    /// for.
    pub fn section(&mut self, parent: Node, instance: &str) -> Node {
        if let Some(section) = self.by_instance.get(instance) {
            return *section;
        }
        let section = dom::create_element("section");
        dom::set_attribute(section, markers::SECTION_INSTANCE, instance);
        dom::append(parent, section);
        self.by_instance.insert(instance.to_string(), section);
        section
    }

    /// `instance`'s section, if one was created.
    pub fn get(&self, instance: &str) -> Option<Node> {
        self.by_instance.get(instance).copied()
    }
}

/// Reparent `instance`'s wrapper into `container` unless it is already there,
/// so an arrangement that changes nothing moves no node. `false` when the
/// instance has not registered yet: registration emits a surface-state
/// message, so the arrangement that follows finds it.
///
/// Reparenting keeps the element, so the kernel's registry and its
/// per-element dispatch are untouched.
pub fn adopt(container: Node, instance: &str) -> bool {
    let Some(wrapper) = page_dom::instance_wrapper(instance) else {
        return false;
    };
    if page_dom::parent(wrapper) != Some(container) {
        dom::append(container, wrapper);
    }
    true
}

/// Build the banner, hidden, and the toast container as the last children of
/// `parent`, and listen for a click on the container.
///
/// The container's one delegated listener covers every toast and is
/// page-lifetime, so a long-lived kiosk does not accumulate a listener per
/// notice it ever showed.
fn build_furniture<P: ListenPort>(parent: Node, toast_dismiss: P) -> Furniture {
    let page_root = page_dom::root();
    let banner = dom::marked("div", markers::BANNER);
    dom::set_attribute(banner, HIDDEN, "");
    let toast_container = dom::marked("div", markers::TOAST_CONTAINER);
    dom::append(parent, banner);
    dom::append(parent, toast_container);
    dom::listen(toast_container, "click", toast_dismiss);
    Furniture {
        page_root,
        body: page_dom::body(),
        banner,
        toast_container,
        toasts: BTreeMap::new(),
    }
}

/// Dismiss the toast a click on the container landed on. A click between
/// toasts dismisses nothing.
fn on_dismiss<P: ListenPort>(
    kit: &mut Kit,
    activation: &Activation,
    ports: &Ports<P>,
) -> Result<(), Error> {
    let gesture = activation.gesture().ok_or_else(|| {
        Error::failed(format!(
            "the shell: the sync call on {:?} carried no request",
            ports.toast_dismiss.name()
        ))
    })??;
    let Some(id) = furniture(kit)
        .toasts
        .iter()
        .find(|(_, node)| **node == gesture.target)
        .map(|(id, _)| *id)
    else {
        return Ok(());
    };
    for effect in kit.core.dismiss_toast(id) {
        apply(kit, &effect, ports);
    }
    Ok(())
}

fn furniture(kit: &Kit) -> &Furniture {
    kit.furniture
        .as_ref()
        .expect("the mount activation builds the furniture before any other call")
}

fn apply<P: ListenPort>(kit: &mut Kit, effect: &Effect, ports: &Ports<P>) {
    let furniture = kit
        .furniture
        .as_mut()
        .expect("the mount activation builds the furniture before any other call");
    match effect {
        Effect::SetTheme(theme) => {
            dom::set_attribute(furniture.body, markers::THEME, theme.as_wire_str());
        }
        Effect::SetBanner(state) => render_banner(furniture.banner, *state),
        Effect::SetTakeover(on) => {
            dom::set_attribute_present(furniture.page_root, markers::TAKEOVER, *on);
        }
        Effect::SetOverlay(on) => {
            dom::set_attribute_present(furniture.page_root, markers::OVERLAY, *on);
        }
        Effect::ShowToast {
            id,
            severity,
            text,
            source,
        } => show_toast(furniture, *id, *severity, text, *source),
        Effect::DismissToast { id } => {
            if let Some(node) = furniture.toasts.remove(id) {
                dom::remove(node);
            }
        }
        Effect::PublishOverlayState { body } => publish_overlay_state(ports.overlay_state, body),
        Effect::Log { level, message } => log_at(*level, message),
    }
}

/// Write `message` to the guest log at `level`: how a shell writes the reports
/// a fold of its own port returns, as the kit writes its own.
pub fn log_at(level: LogLevel, message: &str) {
    match level {
        LogLevel::Debug => log::debug(message),
        LogLevel::Warn => log::warn(message),
        LogLevel::Error => log::error(message),
    }
}

/// Show the banner in `state`, or hide it. `Hidden` hides the node without
/// removing it, so a later state shows the same element again.
fn render_banner(banner: Node, state: BannerState) {
    match banner_text(state) {
        Some(text) => {
            dom::remove_attribute(banner, HIDDEN);
            dom::set_text(banner, text);
        }
        None => {
            dom::set_attribute(banner, HIDDEN, "");
            dom::set_text(banner, "");
        }
    }
    dom::set_attribute(banner, markers::BANNER_STATE, banner_state_name(state));
}

/// Render a toast into the container and record its element under the core's
/// id. Its text is inert.
fn show_toast(
    furniture: &mut Furniture,
    id: u64,
    severity: ToastSeverity,
    text: &str,
    source: ToastSource,
) {
    let toast = dom::marked("div", markers::TOAST);
    dom::set_attribute(toast, markers::TOAST_ID, &id.to_string());
    dom::set_attribute(toast, markers::TOAST_SEVERITY, severity.as_wire_str());
    dom::set_attribute(toast, markers::TOAST_SOURCE, source.as_wire_str());
    dom::set_text(toast, text);
    dom::append(furniture.toast_container, toast);
    furniture.toasts.insert(id, toast);
}

/// Publish the holder on the shell's overlay-state port.
///
/// Not `?`: failing the activation would discard the whole buffer, the wake's
/// re-park with it, and stop the page expiring toasts. A structural refusal is
/// a deployment fault and traps; a quota refusal is transient, and the next
/// change of holder publishes again. A shell that routes the takeover plane
/// and names no overlay-state port has bound one half of the pair, which is
/// the same deployment fault.
fn publish_overlay_state(port: Option<&'static str>, body: &str) {
    let port = port.expect(
        "the shell routes the takeover plane but named no overlay-state port in its `Ports`",
    );
    if let Err(err) = publish(port, body) {
        assert!(
            err.is_quota(),
            "the shell: the overlay-state publish on {port:?} was refused: {err:?}"
        );
        log::error(format!(
            "overlay-state publish on {port:?} refused: quota exceeded"
        ));
    }
}
