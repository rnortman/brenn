//! The bar's styling seams, pinned across the two languages that spell them.
//!
//! The glue stamps a marker attribute on the message subtree's root and another
//! on the status line, and the kind's own sheet and both skins select on them.
//! The two sides are independent literals in independent files, and a
//! disagreement fails silently: a message renders unwrapped and undressed, or
//! an empty status line keeps its space, with every gate green.
//!
//! So the glue and the stylesheets are both data of this test, the needles are
//! read out of the glue rather than restated here, and every search runs over
//! a sheet with its comments removed.

use brenn_surface_test_fixtures::{SKIN_SHEETS, glue_marker, read_sheet};

const GLUE: &str = include_str!("component.rs");

const PROTOBAR_CSS: &str = "surface/components/protobar/protobar.css";

#[test]
fn the_kind_sheet_selects_on_both_markers_the_bar_stamps() {
    let (path, css) = read_sheet(PROTOBAR_CSS);
    for name in ["MESSAGE_MARKER", "STATUS_MARKER"] {
        let marker = glue_marker(GLUE, name);
        let selector = format!("[{marker}");
        assert!(
            css.contains(&selector),
            "{path} selects nothing on `{marker}`, which is what the bar stamps \
             as `{name}`"
        );
    }
}

#[test]
fn every_skin_dresses_the_message_by_the_marker_the_bar_stamps() {
    let marker = glue_marker(GLUE, "MESSAGE_MARKER");
    let selector = format!("[{marker}");
    for (path, css) in SKIN_SHEETS.map(read_sheet) {
        assert!(
            css.contains(&selector),
            "{path} selects nothing on `{marker}`, which is what the bar stamps \
             on its message subtree; the message would render undressed"
        );
    }
}
