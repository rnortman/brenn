//! The chrome component's page glue.
//!
//! Chrome is a shell built on the shell kit: its activation is one
//! [`kit::activate`] call, and the kit builds the connection banner and the
//! toast container, folds the control planes and stamps the theme and the
//! takeover and overlay flags. What this module adds is chrome's layout: it
//! implements [`Shell`] by routing its ports, folding the layout channel, and
//! arranging every *other* instance's kernel-owned wrapper into a layout
//! section under the surface root, with the layout attributes on the root and
//! on the sections. Nothing it renders lives inside its own host element,
//! which stays empty — that is what lets a takeover overlay fill the surface
//! without covering the banner.
//!
//! Every text run reaches the page through [`dom::set_text`], which writes inert
//! text and never parses markup, so a layout label is inert regardless of
//! content.

use std::collections::BTreeMap;

use brenn_guest::{
    Activation, Body, Error, PortWindow, Processor, RetainedState, StateLoss, dom, page_dom,
};
use brenn_shell_kit::{Route, ShellCore, markers};
use brenn_shell_kit_page::{self as kit, Kit, Ports, Sections, Shell};
use serde::{Deserialize, Serialize};

use crate::logic::{ApplyLayout, ChromeLayout, route};
use crate::spec::{
    InPort, SyncPort,
    port::{OVERLAY_STATE, TOAST_TICK},
};

/// The surface-root attribute naming the active layout, targeted by the grid
/// templates in chrome's own stylesheet.
const LAYOUT_ATTR: &str = "data-layout";
/// The per-section attribute naming the layout slot a section fills
/// (`a`/`b`/`c`); absent on an unassigned section, which chrome's stylesheet
/// hides.
const PANEL_ATTR: &str = "data-panel";
/// The surface-root CSS custom property carrying the layout split fraction.
const RATIO_PROP: &str = "--surface-ratio";
/// The marker attribute on a section's chrome-rendered panel-label `<header>`.
const PANEL_LABEL_ATTR: &str = "data-panel-label";

impl crate::spec::StatePayload for Chrome {}

/// Everything chrome carries between activations, which rides its retained
/// `state` port because linear memory does not survive one.
///
/// The handles in it do survive: a handle is owned by the mount, so the element
/// one named when it was stored is the element it names when it is read back —
/// which is what lets the layout sections be built once and written into
/// thereafter.
#[derive(Default, Serialize, Deserialize)]
struct Chrome {
    /// The shell kit's core and furniture.
    kit: Kit,
    /// Chrome's layout, and the elements it arranges into.
    arrangement: Arrangement,
}

#[derive(Default, Serialize, Deserialize)]
struct Arrangement {
    layout: ChromeLayout,
    /// One layout section per instance on the roster, built on first arrange.
    sections: Sections,
    /// A section's panel-label header, where one is rendered.
    ///
    /// Ordered rather than hashed: the state write is skipped by comparing
    /// serialized bytes, and a hashed map iterates in an order seeded per
    /// instance, so a body that had not changed would re-serialize differently
    /// and be written anyway.
    labels: BTreeMap<String, dom::Node>,
}

struct ChromeComponent;

impl Processor for ChromeComponent {
    fn receive(activation: Activation) -> Result<Option<Body>, Error> {
        // Starting from a default state would lose the page furniture and build
        // a second banner over the first, so an unreadable body fails the
        // activation and chrome takes its error card.
        RetainedState::around(
            activation,
            crate::spec::state::<Chrome>(),
            StateLoss::FailActivation,
            |activation, chrome| {
                let ports = Ports {
                    toast_dismiss: SyncPort::ToastDismiss,
                    toast_tick: TOAST_TICK,
                    overlay_state: Some(OVERLAY_STATE),
                };
                kit::activate(&mut chrome.kit, &mut chrome.arrangement, activation, ports)?;
                // Mount is answered with nothing, and a click on a toast cancels
                // no default action worth cancelling.
                Ok(None)
            },
        )
    }
}

brenn_guest::export_processor!(ChromeComponent);

impl Shell for Arrangement {
    /// Chrome builds nothing at mount; the furniture hangs under the surface
    /// root, beside the sections.
    fn mount(&mut self) -> dom::Node {
        page_dom::root()
    }

    fn route(&self, window: &PortWindow) -> Result<Route, Error> {
        route(InPort::of(window)?).map_err(Error::failed)
    }

    // TODO(chrome-stale-sections-on-shrink): a section (and the base layout's
    // panel) for an instance that leaves the roster is never cleaned up.
    // Latent — the roster is fixed within a page lifetime and a config change
    // forces a reload — until dynamic instance add/remove lands.
    fn arrange(&mut self, core: &ShellCore, root: dom::Node) {
        if let Some(applied) = self.layout.effective(core) {
            self.apply_layout(root, &applied);
        }
    }

    /// The layout window: folded latest-wins against the roster, its reports
    /// logged, and the layout applied only when the fold says so — a rejected
    /// document and one deferred under a takeover holder touch nothing on the
    /// page.
    fn own(
        &mut self,
        core: &ShellCore,
        root: dom::Node,
        window: &PortWindow,
        _now_ms: u64,
    ) -> Result<(), Error> {
        let new = kit::bodies(window);
        let new: Vec<Option<&str>> = new.iter().map(Option::as_deref).collect();
        let folded = self.layout.fold_layout(core, &new);
        for (level, message) in &folded.logs {
            kit::log_at(*level, message);
        }
        if folded.apply {
            self.arrange(core, root);
        }
        Ok(())
    }
}

impl Arrangement {
    /// Apply a layout atomically under `page_root`: set its layout attribute (and the
    /// ratio custom property when present, else clear it), then place each of
    /// the roster's instances — one named in `panels` gets its slot and label
    /// header; the overlay holder gets the overlay marker and neither; every
    /// other has all three cleared.
    ///
    /// The one place that exercises chrome's page-DOM authority: it reparents
    /// each instance's kernel-owned wrapper into that instance's layout section
    /// and stamps layout attributes on the section — never inside the wrapper.
    fn apply_layout(&mut self, page_root: dom::Node, applied: &ApplyLayout) {
        dom::set_attribute(page_root, LAYOUT_ATTR, applied.kind.as_wire_str());
        match applied.ratio.as_deref() {
            Some(value) => dom::set_style_property(page_root, RATIO_PROP, value),
            None => dom::remove_style_property(page_root, RATIO_PROP),
        }

        for instance in &applied.instances {
            let section = self.sections.section(page_root, instance);
            dom::set_attribute_present(
                section,
                markers::OVERLAY,
                applied.overlay.as_deref() == Some(instance.as_str()),
            );
            match applied.panels.iter().find(|p| &p.instance == instance) {
                Some(placement) => {
                    dom::set_attribute(section, PANEL_ATTR, &placement.slot);
                    self.set_panel_label(instance, section, placement.label.as_deref());
                }
                None => {
                    dom::remove_attribute(section, PANEL_ATTR);
                    self.set_panel_label(instance, section, None);
                }
            }
            kit::adopt(section, instance);
        }
    }

    /// Render (or clear) a section's panel-label header. Label text is inert
    /// text only — operator/LLM-supplied text never renders as markup.
    ///
    /// A new header is inserted before the instance's wrapper where the wrapper
    /// is already adopted, so the label always sits above the panel it names.
    /// The capability has no child traversal by design; the wrapper is the only
    /// other child the section can have, and `page-dom` names it directly.
    fn set_panel_label(&mut self, instance: &str, section: dom::Node, label: Option<&str>) {
        match label {
            Some(text) => {
                let header = match self.labels.get(instance) {
                    Some(header) => *header,
                    None => {
                        let header = dom::marked("header", PANEL_LABEL_ATTR);
                        dom::insert_before(section, header, page_dom::instance_wrapper(instance));
                        self.labels.insert(instance.to_string(), header);
                        header
                    }
                };
                dom::set_text(header, text);
            }
            None => {
                if let Some(header) = self.labels.remove(instance) {
                    dom::remove(header);
                }
            }
        }
    }
}
