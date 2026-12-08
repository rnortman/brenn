//! A second page shell, built on the shell kit: what a shell writes when the
//! kit does the rest.
//!
//! The shell names which of its ports is which control plane, where its
//! furniture hangs, and how it arranges the page's instances. The kit folds the
//! planes, builds and drives the banner and the toasts, stamps the theme and
//! the two flags, and owns the order of every activation.
//!
//! The arrangement is the least a shell can do with what the kit hands it: one
//! section per instance on the roster under the page root, in roster order,
//! each instance's wrapper adopted into its own. Under a takeover-mode holder
//! every other section is hidden; an overlay-mode holder's section carries the
//! kit's overlay marker. While the kit holds a viewport reading, the page root
//! carries it in [`VIEWPORT`], and carries no such attribute otherwise.

mod spec;

use brenn_guest::{
    Activation, Body, Error, PortWindow, Processor, RetainedState, StateLoss, dom, page_dom,
};
use brenn_shell_kit::{Plane, Route, ShellCore, markers, section_marks};
use brenn_shell_kit_page::{self as kit, Kit, Ports, Sections, Shell};
use serde::{Deserialize, Serialize};

use crate::spec::{
    InPort, SyncPort,
    port::{OVERLAY_STATE, TOAST_TICK},
};

/// The attribute that takes a section out of the page while another instance
/// holds a takeover.
const HIDDEN: &str = "hidden";

/// The page-root attribute carrying the kit's viewport reading as
/// `<width>x<height>`.
const VIEWPORT: &str = "data-shell-test-viewport";

impl crate::spec::StatePayload for Stack {}

/// Everything the shell carries between activations, on its retained `state`
/// port.
#[derive(Default, Serialize, Deserialize)]
struct Stack {
    kit: Kit,
    arrangement: Arrangement,
}

#[derive(Default, Serialize, Deserialize)]
struct Arrangement {
    sections: Sections,
}

struct ShellTest;

impl Processor for ShellTest {
    fn receive(activation: Activation) -> Result<Option<Body>, Error> {
        // A default state would build a second banner over the first, so an
        // unreadable body fails the activation.
        RetainedState::around(
            activation,
            crate::spec::state::<Stack>(),
            StateLoss::FailActivation,
            |activation, stack| {
                let ports = Ports {
                    toast_dismiss: SyncPort::ToastDismiss,
                    toast_tick: TOAST_TICK,
                    overlay_state: Some(OVERLAY_STATE),
                };
                kit::activate(&mut stack.kit, &mut stack.arrangement, activation, ports)?;
                Ok(None)
            },
        )
    }
}

brenn_guest::export_processor!(ShellTest);

impl Shell for Arrangement {
    fn mount(&mut self) -> dom::Node {
        page_dom::root()
    }

    fn route(&self, window: &PortWindow) -> Result<Route, Error> {
        Ok(match InPort::of(window)? {
            InPort::Theme => Route::Plane(Plane::Theme),
            InPort::Takeover => Route::Plane(Plane::Takeover),
            InPort::LinkState => Route::Plane(Plane::LinkState),
            InPort::SurfaceState => Route::Plane(Plane::SurfaceState),
            InPort::Toast => Route::Plane(Plane::Toast),
            InPort::Viewport => Route::Plane(Plane::Viewport),
            InPort::ToastTick => Route::Wake,
            InPort::State => return Err(Error::failed("the state window reached the fold")),
        })
    }

    fn arrange(&mut self, core: &ShellCore, page_root: dom::Node) {
        // The kit never returns to `None` once it holds a reading, so an
        // unstamped root is one that has never had a reading.
        if let Some(viewport) = core.viewport() {
            dom::set_attribute(
                page_root,
                VIEWPORT,
                &format!("{}x{}", viewport.width, viewport.height),
            );
        }
        let holder = core.holder();
        for row in core.roster() {
            let section = self.sections.section(page_root, &row.instance);
            let marks = section_marks(holder, &row.instance);
            dom::set_attribute_present(section, HIDDEN, marks.taken_over);
            dom::set_attribute_present(section, markers::OVERLAY, marks.overlay);
            kit::adopt(section, &row.instance);
        }
    }
}
