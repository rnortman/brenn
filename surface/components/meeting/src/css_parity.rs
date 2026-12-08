//! The panel's styling seam, pinned across the two languages that spell it.
//!
//! The glue stamps one marker attribute on this instance's host element and
//! every meeting rule in the kind's own sheet and both skins descends from it.
//! The two sides are independent literals in independent files, and a
//! disagreement fails silently: the selectors match nothing and an escalated
//! meeting takeover renders unstyled, with every gate green.
//!
//! So the glue and the stylesheets are both data of this test, the needle is
//! read out of the glue rather than restated here, and the search runs over
//! each sheet with its comments removed.

use brenn_surface_test_fixtures::{SKIN_SHEETS, glue_marker, read_sheet};

const GLUE: &str = include_str!("component.rs");

const MEETING_CSS: &str = "surface/components/meeting/meeting.css";

/// The kind's sheet and the skins, read from the test's own data tree,
/// comments removed.
fn stylesheets() -> Vec<(&'static str, String)> {
    std::iter::once(MEETING_CSS)
        .chain(SKIN_SHEETS)
        .map(read_sheet)
        .collect()
}

#[test]
fn every_stylesheet_descends_from_the_marker_the_panel_stamps() {
    let marker = glue_marker(GLUE, "ROOT_MARKER");
    let selector = format!("[{marker}]");
    for (path, css) in stylesheets() {
        assert!(
            css.contains(&selector),
            "{path} selects nothing on `{marker}`, which is what the panel \
             stamps on its host element; every meeting rule there is dead"
        );
    }
}
