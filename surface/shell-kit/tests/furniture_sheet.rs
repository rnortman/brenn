//! The kit's furniture sheet held to the markers the kit stamps, to the
//! `shell` layer, and to the neutrality that lets any shell on the kit take it.
//!
//! The sheet reaches a page only inside the kind sheet of a shell that built
//! its sheet with `shell_kit_stylesheet`. Two things keep that opt-in honest:
//! the sheet names nothing that belongs to one shell, so taking it costs a
//! shell nothing of its own layout; and the kernel's sheet, which every page
//! links, names none of the sheet's selectors, so a shell that does not opt in
//! gets none of the furniture's placement from anywhere.

use brenn_shell_kit::markers;
use brenn_surface_test_fixtures::{StyleRule, declarations, read_sheet, sole_rule, style_rules};

const FURNITURE_CSS: &str = "surface/shell-kit/furniture.css";
const KERNEL_CSS: &str = "frontend/src/surface.css";

fn rules() -> Vec<StyleRule> {
    style_rules(&read_sheet(FURNITURE_CSS).1)
}

/// The declarations of the one rule whose whole selector list is `selector`.
fn rule(selector: &str) -> Vec<(String, String)> {
    let (path, css) = read_sheet(FURNITURE_CSS);
    declarations(&sole_rule(path, &css, selector).body)
}

fn value<'a>(declarations: &'a [(String, String)], property: &str) -> Option<&'a str> {
    declarations
        .iter()
        .find(|(name, _)| name == property)
        .map(|(_, value)| value.as_str())
}

#[test]
fn the_sheet_selects_on_every_marker_the_kit_stamps_on_its_furniture() {
    let (path, css) = read_sheet(FURNITURE_CSS);
    for (name, needle) in [
        ("markers::BANNER", format!("[{}]", markers::BANNER)),
        (
            "markers::TOAST_CONTAINER",
            format!("[{}]", markers::TOAST_CONTAINER),
        ),
        ("markers::TOAST", format!("[{}]", markers::TOAST)),
        ("markers::OVERLAY", format!("[{}]", markers::OVERLAY)),
        (
            "markers::SECTION_INSTANCE",
            format!("[{}]", markers::SECTION_INSTANCE),
        ),
    ] {
        assert!(
            css.contains(&needle),
            "{path} selects nothing on `{needle}`, which the kit stamps as `{name}`; \
             that furniture would render unplaced under every shell that opts in"
        );
    }
    // The overlay flag is stamped with an empty value, so only a presence
    // selector matches it.
    let open = format!("[{}", markers::OVERLAY);
    let closed = format!("[{}]", markers::OVERLAY);
    assert_eq!(
        css.matches(&open).count(),
        css.matches(&closed).count(),
        "{path} selects `{}` by value",
        markers::OVERLAY
    );
}

#[test]
fn every_rule_sits_in_the_shell_layer() {
    let rules = rules();
    assert!(!rules.is_empty(), "{FURNITURE_CSS} holds no rule");
    for rule in rules {
        assert_eq!(
            rule.conditions,
            ["@layer shell"],
            "{FURNITURE_CSS}: `{}` is not in the `shell` layer alone; outside it \
             the rule would beat the worn skin, or lose to the kernel's base",
            rule.selectors.join(", ")
        );
    }
}

#[test]
fn the_banner_and_the_toasts_clear_a_phones_unsafe_areas() {
    let banner = rule(&format!("[{}]", markers::BANNER));
    assert_eq!(value(&banner, "position"), Some("fixed"));
    assert!(
        value(&banner, "top").is_some_and(|top| top.contains("env(safe-area-inset-top)")),
        "the banner's `top` reads no top inset: {banner:?}"
    );

    let toasts = rule(&format!("[{}]", markers::TOAST_CONTAINER));
    for (property, inset) in [
        ("right", "env(safe-area-inset-right)"),
        ("bottom", "env(safe-area-inset-bottom)"),
    ] {
        assert!(
            value(&toasts, property).is_some_and(|v| v.contains(inset)),
            "the toast container's `{property}` reads no `{inset}`: {toasts:?}"
        );
    }
}

/// The container is out of every shell's flow and never takes a tap; a toast
/// does, and its click bubbles to the kit's listener on the container.
#[test]
fn the_toast_container_floats_and_only_a_toast_takes_a_tap() {
    let toasts = rule(&format!("[{}]", markers::TOAST_CONTAINER));
    assert_eq!(value(&toasts, "position"), Some("fixed"), "{toasts:?}");
    assert_eq!(value(&toasts, "pointer-events"), Some("none"), "{toasts:?}");

    let toast = rule(&format!("[{}]", markers::TOAST));
    assert_eq!(value(&toast, "pointer-events"), Some("auto"), "{toast:?}");
}

#[test]
fn an_overlay_holder_is_drawn_full_viewport_and_inert_to_the_pointer() {
    let section = rule(&format!(
        "section[{}][{}]",
        markers::SECTION_INSTANCE,
        markers::OVERLAY
    ));
    for (property, expected) in [
        ("position", "fixed"),
        ("inset", "0"),
        ("pointer-events", "none"),
        ("background", "transparent"),
    ] {
        assert_eq!(value(&section, property), Some(expected), "{section:?}");
    }
}

/// The page's own status sits over everything a page draws: the banner over
/// the toasts, and the toasts over an overlay holder, so a toast raised while a
/// scene plays is seen and takes its tap.
#[test]
fn the_banner_and_the_toasts_stack_above_an_overlay_holder() {
    let z_index = |selector: &str| -> i32 {
        let declarations = rule(selector);
        value(&declarations, "z-index")
            .and_then(|z| z.parse().ok())
            .unwrap_or_else(|| panic!("`{selector}` sets no integer z-index: {declarations:?}"))
    };
    let banner = z_index(&format!("[{}]", markers::BANNER));
    let toasts = z_index(&format!("[{}]", markers::TOAST_CONTAINER));
    let overlay = z_index(&format!(
        "section[{}][{}]",
        markers::SECTION_INSTANCE,
        markers::OVERLAY
    ));
    assert!(
        banner > toasts && toasts > overlay,
        "the stacking is banner {banner}, toasts {toasts}, overlay {overlay}; the \
         banner must sit over the toasts and the toasts over an overlay holder"
    );
}

/// Nothing one shell owns: not the page root, which a shell lays out by its
/// own markers, nor a layout's or a shell's own attributes, nor a toast's
/// severity, which is the skin's to dress.
#[test]
fn the_sheet_names_nothing_that_belongs_to_one_shell_or_to_the_skin() {
    let (path, css) = read_sheet(FURNITURE_CSS);
    for needle in [
        markers::TOAST_SEVERITY,
        "#surface-root",
        "data-panel",
        "data-layout",
        "data-fleet-",
    ] {
        assert!(
            !css.contains(needle),
            "{path} names `{needle}`; the kit's sheet is taken by every shell \
             that opts in and must place only the kit's furniture"
        );
    }
}

/// Every page links the kernel's sheet whatever its shell. A furniture
/// selector there would force the kit's placement on a shell that did not
/// opt in.
#[test]
fn the_kernel_sheet_names_none_of_the_furniture_selectors() {
    let (kernel_path, kernel) = read_sheet(KERNEL_CSS);
    for rule in rules() {
        for selector in rule.selectors {
            assert!(
                !kernel.contains(&selector),
                "{kernel_path} names `{selector}`, a rule of {FURNITURE_CSS}; it \
                 would reach a page whose shell did not opt into the kit's sheet"
            );
        }
    }
    for marker in [
        markers::BANNER,
        markers::TOAST_CONTAINER,
        markers::TOAST,
        markers::OVERLAY,
    ] {
        assert!(
            !kernel.contains(marker),
            "{kernel_path} names `{marker}`, the kit's furniture marker"
        );
    }
}
