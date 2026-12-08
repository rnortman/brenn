//! Chrome's styling seams — its layout markers, the shell kit's furniture
//! markers and the takeover and overlay flags — pinned across the two languages
//! that spell them, and the kernel's sheet held free of chrome's layout and of
//! any rule beyond its fixed four.
//!
//! Chrome stamps its grid root, sections and label headers with marker
//! attributes, the shell kit stamps the connection banner and the flags, and
//! chrome's own sheet and both skins select on them. The two are independent
//! literals in independent files, and a disagreement fails silently: the
//! selector matches nothing, the page loses its grid or the banner renders
//! unstyled — full width and fixed over the top of a kiosk on the fatal path,
//! the one moment the page most needs to be legible — and every gate stays
//! green.
//!
//! So the markers and the stylesheets are both data of these tests. The
//! layout markers are read out of the glue and the furniture markers are the
//! kit's items, rather than restated here, because a copy of the attribute
//! name in this file would be a third literal to drift. Every search runs over
//! a sheet with its comments removed, so a marker named only in prose
//! satisfies nothing.

use brenn_shell_kit::markers;
use brenn_surface_test_fixtures::{
    SKIN_SHEETS, StyleRule, assert_copies_no_rule_of, assert_sheet_opens_with, declarations,
    glue_marker, read_sheet, sole_rule, style_rules,
};

use crate::layout::ALL_KINDS;

const GLUE: &str = include_str!("component.rs");

const CHROME_CSS: &str = "surface/chrome/chrome.css";
/// The sheet `chrome` ships and a page links: the kit's furniture sheet, then
/// `chrome.css`.
const CHROME_STAGED: &str = "surface/chrome/chrome_sheet.css";
const FURNITURE_CSS: &str = "surface/shell-kit/furniture.css";
const KERNEL_CSS: &str = "frontend/src/surface.css";

/// The skins that dress chrome's structure.
fn skins() -> Vec<(&'static str, String)> {
    SKIN_SHEETS.into_iter().map(read_sheet).collect()
}

/// Chrome's own sheet, the kit's furniture sheet and the skins.
fn stylesheets() -> Vec<(&'static str, String)> {
    let mut sheets = vec![read_sheet(CHROME_CSS), read_sheet(FURNITURE_CSS)];
    sheets.extend(skins());
    sheets
}

/// The layout markers and the section marker are chrome's own sheet's; the
/// banner and the overlay holder are placed by the kit's rules, which reach
/// the page in the staged sheet.
#[test]
fn chrome_css_selects_on_every_marker_chrome_lays_out_by() {
    let own = ["LAYOUT_ATTR", "PANEL_ATTR", "PANEL_LABEL_ATTR"]
        .map(|name| (name.to_string(), glue_marker(GLUE, name)))
        .into_iter()
        .chain([(
            "markers::SECTION_INSTANCE".to_string(),
            markers::SECTION_INSTANCE.to_string(),
        )])
        .map(|marker| (CHROME_CSS, marker));
    let furniture = [
        ("markers::BANNER", markers::BANNER),
        ("markers::OVERLAY", markers::OVERLAY),
    ]
    .map(|(name, marker)| (CHROME_STAGED, (name.to_string(), marker.to_string())));
    for (sheet, (name, marker)) in own.chain(furniture) {
        let (path, css) = read_sheet(sheet);
        let selector = format!("[{marker}");
        assert!(
            css.contains(&selector),
            "{path} selects nothing on `{marker}`, which is what is stamped \
             as `{name}`; the structure it lays out would render unplaced"
        );
    }
}

/// The sheet a page links under `Chrome` is the kit's furniture sheet followed
/// by `chrome.css`, so the furniture's placement is the kit's and nothing of
/// `Chrome`'s own comes before it.
#[test]
fn chrome_opts_into_the_kits_furniture() {
    assert_sheet_opens_with(CHROME_STAGED, FURNITURE_CSS);
}

/// The furniture is placed in one brenn-owned place.
#[test]
fn chrome_css_carries_no_copy_of_the_kits_furniture() {
    assert_copies_no_rule_of(CHROME_CSS, FURNITURE_CSS);
}

/// The one rule of chrome's own sheet whose whole selector list is `selector`.
fn chrome_rule(selector: &str) -> StyleRule {
    sole_rule(CHROME_CSS, &read_sheet(CHROME_CSS).1, selector)
}

/// The kernel declares `contain: paint` inline on every wrapper; a wrapper
/// with no box gives it nothing to act on.
#[test]
fn chrome_boxes_the_wrapper_it_places() {
    let rule = chrome_rule("#surface-root > section[data-instance] > [data-kind]");
    let declarations = declarations(&rule.body);
    assert!(
        declarations.contains(&("display".to_string(), "flex".to_string())),
        "{CHROME_CSS}'s wrapper rule is not `display: flex`: {declarations:?}"
    );
    assert!(
        !declarations
            .iter()
            .any(|(_, value)| value.contains("contents")),
        "{CHROME_CSS}'s wrapper rule takes the wrapper's box away, which voids the \
         kernel's paint containment: {declarations:?}"
    );
}

/// The unassigned-hide rule outranks the kit's overlay rule by specificity and
/// matches an overlay holder's section, which carries no panel; without the
/// exclusion a playing scene would be hidden.
#[test]
fn chrome_never_hides_an_overlay_holder() {
    let unassigned = format!(":not([{}])", glue_marker(GLUE, "PANEL_ATTR"));
    let hide = style_rules(&read_sheet(CHROME_CSS).1)
        .into_iter()
        .filter(|rule| {
            declarations(&rule.body).contains(&("display".to_string(), "none".to_string()))
                && rule
                    .selectors
                    .iter()
                    .any(|selector| selector.contains(&unassigned))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        hide.len(),
        1,
        "{CHROME_CSS} holds {} unassigned-hide rules, not one",
        hide.len()
    );
    let not_overlay = format!(":not([{}])", markers::OVERLAY);
    for selector in &hide[0].selectors {
        assert!(
            selector.contains(&not_overlay),
            "{CHROME_CSS}'s unassigned-hide rule `{selector}` does not exclude \
             `{not_overlay}`, so it hides an overlay holder's section"
        );
    }
}

#[test]
fn chrome_css_holds_a_grid_for_every_layout_a_page_can_select() {
    let (path, css) = read_sheet(CHROME_CSS);
    let layout = glue_marker(GLUE, "LAYOUT_ATTR");
    for kind in ALL_KINDS {
        let selector = format!("[{layout}=\"{}\"]", kind.as_wire_str());
        assert!(
            css.contains(&selector),
            "{path} has no `{selector}` rule; a layout document selecting \
             `{}` would lay its panels out with no grid template",
            kind.as_wire_str()
        );
    }
}

/// The skins select on the kit's names with no shell in the selector, so a
/// skin dresses the banner of any shell built on the kit.
#[test]
fn every_skin_dresses_the_banner_by_the_markers_the_kit_stamps() {
    for (name, marker) in [
        ("BANNER", markers::BANNER),
        ("BANNER_STATE", markers::BANNER_STATE),
    ] {
        let selector = format!("[{marker}");
        for (path, css) in skins() {
            assert!(
                css.contains(&selector),
                "{path} selects nothing on `{marker}`, which is what the shell \
                 kit stamps as `markers::{name}`; the banner would render undressed"
            );
        }
    }
}

/// The toasts' twin of the banner's: a skin dresses a toast and its severity by
/// the kit's names, so a toast under any shell on the kit is dressed.
///
/// `markers::TOAST` is a prefix of `markers::TOAST_CONTAINER`, and a severity
/// rule names it qualified, so neither an open- nor a closed-bracket needle
/// tells the plate from those. The plate is a rule whose selector ends on the
/// bare marker, which reaches a toast of every severity.
#[test]
fn every_skin_dresses_the_toasts_by_the_markers_the_kit_stamps() {
    let plate = format!("[{}]", markers::TOAST);
    let severity = format!("[{}", markers::TOAST_SEVERITY);
    for (path, css) in skins() {
        let ends_a_selector = css
            .match_indices(&plate)
            .any(|(at, _)| css[at + plate.len()..].trim_start().starts_with(['{', ',']));
        assert!(
            ends_a_selector,
            "{path} has no rule whose selector ends on `{plate}`, which is what \
             the shell kit stamps as `markers::TOAST`; an info or warning toast \
             would render undressed"
        );
        assert!(
            css.contains(&severity),
            "{path} selects nothing on `{}`, which is what the shell kit stamps \
             as `markers::TOAST_SEVERITY`; an error toast would look like any other",
            markers::TOAST_SEVERITY
        );
    }
}

/// The surface-root and section flags stamped with `set_attribute_present`,
/// whose value is the empty string: only a presence selector matches one, so a
/// stylesheet that writes `[data-takeover="true"]` selects nothing while still
/// containing the open-bracket needle above.
#[test]
fn every_presence_flag_is_selected_by_presence() {
    for (name, marker) in [
        ("markers::TAKEOVER", markers::TAKEOVER),
        ("markers::OVERLAY", markers::OVERLAY),
    ] {
        let open = format!("[{marker}");
        let closed = format!("[{marker}]");
        let mut selected = false;
        for (path, css) in stylesheets() {
            let opens = css.matches(&open).count();
            let closes = css.matches(&closed).count();
            assert_eq!(
                opens, closes,
                "{path} selects `{marker}` by value; chrome stamps it as `{name}` \
                 with an empty value, so only `{closed}` matches"
            );
            selected |= closes > 0;
        }
        assert!(
            selected,
            "no stylesheet selects `{closed}`, which chrome stamps as `{name}`"
        );
    }
}

#[test]
fn the_banner_is_reached_by_attribute_and_never_by_id() {
    // The marker replaced an id hook: an id is not on the `dom` capability's
    // attribute allow-list, so a stylesheet that went back to one would select
    // an element nothing can name.
    for (path, css) in stylesheets() {
        assert!(
            !css.contains("#brenn-surface-banner"),
            "{path} still selects the banner by id"
        );
    }
}

/// The kernel's sheet is linked on every page whatever its shell, so a page
/// whose shell is not chrome must get none of chrome's layout from it — the
/// non-scrolling viewport included. Sections, the grid, and the viewport lock
/// (`overflow: hidden` on the body, `height: 100%` and `100vh`) are what that
/// layout is made of; the kernel's sheet names none of them, in a selector or
/// a declaration.
#[test]
fn the_kernel_sheet_carries_none_of_chromes_layout() {
    let (path, css) = read_sheet(KERNEL_CSS);
    let markers =
        ["LAYOUT_ATTR", "PANEL_ATTR", "PANEL_LABEL_ATTR"].map(|name| glue_marker(GLUE, name));
    let needles = markers
        .iter()
        .map(String::as_str)
        .chain(["section", "grid", "overflow", "height"]);
    for needle in needles {
        assert!(
            !css.contains(needle),
            "{path} contains `{needle}`, which is chrome's layout and belongs in \
             {CHROME_CSS}. A kernel rule that needs it is a decision to put size \
             or scrolling on every shell's page; make it deliberately and edit \
             this test with it"
        );
    }
}

/// What the kernel's sheet selects, in order: the page-wide reset, the page's
/// token fill, the staging pen and a wrapper's error card.
const KERNEL_SELECTORS: [&str; 4] = [
    "*",
    "body",
    "#brenn-surface-staging",
    "[data-surface-error]",
];

/// The kernel's sheet reaches every page whatever its shell, so a rule there is
/// one every shell inherits and none can opt out of. It holds the cascade-layer
/// order and one `@layer base` block of exactly the four rules above. An exact
/// list needs no account of which selectors could reach a wrapper or a host
/// element: any new rule fails here.
#[test]
fn the_kernel_sheet_holds_exactly_its_four_rules_in_the_base_layer() {
    let (path, css) = read_sheet(KERNEL_CSS);
    let rest = css
        .trim()
        .strip_prefix("@layer base, shell, skin;")
        .unwrap_or_else(|| panic!("{path} does not open with the cascade-layer order"));
    let block = rest
        .trim_start()
        .strip_prefix("@layer base")
        .and_then(|rest| rest.trim_start().strip_prefix('{'))
        .and_then(|rest| rest.trim_end().strip_suffix('}'))
        .unwrap_or_else(|| {
            panic!("{path} holds something other than one `@layer base` block after the order")
        });

    let mut selectors = Vec::new();
    let mut rest = block;
    while let Some(open) = rest.find('{') {
        let close = rest[open..]
            .find('}')
            .map(|at| open + at)
            .unwrap_or_else(|| panic!("{path}: a rule in the base layer never closes"));
        assert!(
            !rest[open + 1..close].contains('{'),
            "{path} nests a block inside its base layer"
        );
        selectors.push(rest[..open].trim());
        rest = &rest[close + 1..];
    }
    assert!(
        rest.trim().is_empty(),
        "{path} holds text after its last rule: {:?}",
        rest.trim()
    );
    assert_eq!(
        selectors, KERNEL_SELECTORS,
        "{path}'s selectors changed. A kernel rule reaches every shell's page and \
         no shell can opt out of it; a wrapper's place, size and box are the \
         shell's, in its own sheet. Change this list only as a deliberate \
         decision to give every shell the rule"
    );
}
