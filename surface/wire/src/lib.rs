//! The reserved `local:brenn/*` control-plane bodies.
//!
//! One spelling, built twice: once against the host crate graph, where the
//! kernel and the server reach it through `brenn-surface-schema`'s re-exports,
//! and once against the guest graph as `wire_guest`, where a page-hosted
//! component's wasm32 half and an out-of-tree crate's host tests link it. The
//! two graphs resolve serde independently, so a body carrying one graph's
//! derive satisfies nothing in the other; compiling the same source in each is
//! what lets every party read and write the same items rather than a copy.
//!
//! The plane addresses and the reserved-channel table are not here: no guest
//! binds a plane by address, and the table is boot's. They stay in
//! `brenn-surface-schema`.
//!
//! Serde representation: JSON objects, `snake_case` fields and lowercase enum
//! wire strings. The only dependency is `serde`.

use serde::{Deserialize, Serialize};

/// Mount state of one component instance, serialized lowercase
/// (`"mounted"`/`"failed"`/`"pending"`).
///
/// Read by both planes the kernel's one instance table feeds: the retained
/// `telemetry::StatusDocument` an operator reads and the page-local
/// [`SurfaceStateBody`] chrome arranges from. One vocabulary, because the two
/// are renderings of the same fact and a divergence would be a second source of
/// truth about what is mounted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InstanceState {
    /// The instance is wired and delivering. For a `dom` instance that means its
    /// element mounted; for a headless `processor` instance, which has no element,
    /// it means its activation entry is registered — there is nothing else
    /// "mounted" could mean for a component with no DOM.
    Mounted,
    /// The instance is dead: it never loaded, its registration was refused, or it
    /// trapped. Delivery to it has stopped and `reason` says why.
    Failed,
    /// The instance is declared and not yet wired. Reached by a `processor`
    /// instance between the bindings table being built and the bootstrap loader's
    /// registration being admitted; a `dom` instance resolves straight to
    /// `Mounted` or `Failed` at mount-plan time.
    Pending,
}

/// The payload version every reserved control plane's body carries as `v`.
///
/// One constant for every plane: they are one contract, versioned together per
/// the self-description discipline. A consumer that does not recognize `v` must
/// not guess at the rest of the body.
// TODO(plane-version-check): every control-plane body carries `v`, but the
// consumers (chrome's on_theme/on_takeover, and the link-state/surface-state/
// toast folds) deserialize it and never check it, so a future v2 body is folded
// under v1 semantics instead of dropped-and-reported. Decide the cross-plane
// versioning rule (check `v == CONTROL_PLANE_VERSION` and drop-and-warn on
// mismatch, or drop the field) and apply it uniformly across the planes.
pub const CONTROL_PLANE_VERSION: u8 = 1;

/// The link state the kernel reports on `LOCAL_LINK_STATE_CHANNEL`.
///
/// The connection's state as the *page* experiences it, which is why it is a
/// plane rather than a component-visible transport detail: a consumer renders it
/// (the banner) and must not reason about sockets to do so.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LinkState {
    Connecting,
    Connected,
    Reconnecting,
    Reloading,
    /// Terminal. The plane payload is `{v, state}` only, so a server-supplied
    /// fatal *detail* never reaches this plane or the on-screen banner; the
    /// kernel keeps that detail in the console/error-report path instead (see
    /// the kernel's `Event::Fatal` handling).
    Fatal,
}

/// The body published on `LOCAL_LINK_STATE_CHANNEL`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinkStateBody {
    pub v: u8,
    pub state: LinkState,
}

/// The body published on `LOCAL_SURFACE_STATE_CHANNEL`: the page-local mirror
/// of the mount/failure facts the kernel reports on the status channel.
///
/// The mirror, not a second source: both are rendered from the kernel's one
/// instance table. It carries no `ports_attached` — that column answers "is the
/// wall working?" for an operator reading the retained status document, whereas
/// this plane exists so a consumer can arrange what is mounted, and a pump count
/// is not an arrangement fact.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SurfaceStateBody {
    pub v: u8,
    pub instances: Vec<SurfaceStateInstance>,
}

/// One instance's mount state on `LOCAL_SURFACE_STATE_CHANNEL`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SurfaceStateInstance {
    pub instance: String,
    pub kind: String,
    pub state: InstanceState,
    /// Short failure reason when `state` is `Failed`; `None` otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// How loud a [`ToastBody`] is. Serialized lowercase, as every wire enum here is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ToastSeverity {
    Info,
    Warning,
    Error,
}

impl ToastSeverity {
    /// The wire-protocol string for this severity.
    pub fn as_wire_str(self) -> &'static str {
        match self {
            ToastSeverity::Info => "info",
            ToastSeverity::Warning => "warning",
            ToastSeverity::Error => "error",
        }
    }
}

/// Who raised a toast. The kernel's own notices are distinguishable from a
/// component's, because a consumer renders them differently and an operator
/// reading one needs to know whose voice it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ToastSource {
    Kernel,
}

impl ToastSource {
    /// The wire-protocol string for this source.
    pub fn as_wire_str(self) -> &'static str {
        match self {
            ToastSource::Kernel => "kernel",
        }
    }
}

/// The body published on `LOCAL_TOAST_CHANNEL`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToastBody {
    pub v: u8,
    pub severity: ToastSeverity,
    pub text: String,
    pub source: ToastSource,
}

/// The two legal [`ThemeBody`] `theme` values, and the two `data-theme`
/// attribute values chrome writes. Chrome and any theme-driving component share
/// these constants so the wire vocabulary has a single home rather than
/// hand-copied string literals kept in lockstep by comment.
pub const THEME_DARK: &str = "dark";
/// See [`THEME_DARK`].
pub const THEME_LIGHT: &str = "light";

/// The runtime theme axis — a device-local cosmetic override orthogonal to the
/// config-time skin. A shell writes it as `data-theme` on `<body>`; skins that
/// opt in compose per-theme token overrides against it.
///
/// Its wire strings are [`THEME_DARK`] and [`THEME_LIGHT`]. Its own serde form
/// is the variant name, for the component state that keeps one; the plane
/// carries the wire string in [`ThemeBody::theme`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Theme {
    /// Primary for every skin; the page default and the value a surface with no
    /// theme-driving component holds forever.
    Dark,
    /// Opt-in per skin; a skin shipping no light block is unaffected.
    Light,
}

impl Theme {
    /// The wire string: the `ThemeBody.theme` value and the `data-theme`
    /// attribute value.
    pub fn as_wire_str(self) -> &'static str {
        match self {
            Theme::Dark => THEME_DARK,
            Theme::Light => THEME_LIGHT,
        }
    }

    /// Parse the untrusted theme wire string. `None` for any other value, so a
    /// malformed theme is dropped-and-reported, never coerced.
    pub fn from_wire_str(s: &str) -> Option<Self> {
        match s {
            THEME_DARK => Some(Theme::Dark),
            THEME_LIGHT => Some(Theme::Light),
            _ => None,
        }
    }
}

/// The body published on `LOCAL_THEME_CHANNEL`: the runtime theme axis a
/// producer asks chrome to apply.
///
/// `theme` stays a string here so the chrome component owns wire-string parsing:
/// an unrecognized value is dropped-and-reported by the consumer, never rejected
/// at deserialize time (a bad theme must not brick delivery of a well-formed
/// envelope).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThemeBody {
    pub v: u8,
    pub theme: String,
}

/// The action a [`TakeoverBody`] asks chrome to take on the takeover overlay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TakeoverAction {
    Request,
    Release,
}

/// How a [`TakeoverBody`] request asks to be drawn.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TakeoverMode {
    /// Replace the layout with the holder alone.
    #[default]
    Takeover,
    /// Draw the holder full-viewport above the base layout, which stays applied
    /// and visible underneath. A `Takeover` request from another instance
    /// preempts it.
    Overlay,
}

impl TakeoverMode {
    /// The wire word, for warnings that name a holder's mode.
    pub fn as_wire_str(self) -> &'static str {
        match self {
            TakeoverMode::Takeover => "takeover",
            TakeoverMode::Overlay => "overlay",
        }
    }
}

/// The body published on `LOCAL_TAKEOVER_CHANNEL`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TakeoverBody {
    pub v: u8,
    pub action: TakeoverAction,
    /// The drawing mode a request asks for; chrome ignores it on a release,
    /// where a holder releases in whichever mode it holds. Absent means
    /// `takeover`. Serialization always writes it, so the router's stamp
    /// carries an absent `mode` onto the plane as `"takeover"`.
    #[serde(default)]
    pub mode: TakeoverMode,
    /// The requesting instance. The kernel's local router injects it from its own
    /// port wiring, overwriting any value the publisher supplied, so a component
    /// cannot name another instance as the takeover holder; chrome's `on_takeover`
    /// then trusts this field as the sole request/deny/release identity.
    pub instance: String,
}

/// The body published on `LOCAL_OVERLAY_STATE_CHANNEL`: chrome's overlay
/// holdership after the fold that changed it.
///
/// Published on every transition and only on a transition — there is no
/// heartbeat, and the plane's depth-1 ring is what hands the current value to
/// anything attaching later.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverlayStateBody {
    pub v: u8,
    /// The instance holding the fullscreen overlay, or `None` when none is held.
    pub holder: Option<String>,
    /// The page-monotonic millisecond reading at the transition. Page-local by
    /// nature (a monotonic clock means nothing off the page), so a consumer that
    /// needs wall-clock time takes it from the envelope instead.
    pub since_stamp: u64,
}

/// The body published on `LOCAL_VIEWPORT_CHANNEL`: this tab's viewport, in CSS
/// pixels (`window.innerWidth` / `innerHeight`).
///
/// Both dimensions are at least 1: the kernel publishes no reading it could not
/// take, and leaves the plane empty instead. It carries only what the kernel's
/// one `resize` listener keeps true; facts that change without a `resize`
/// (pointer, hover, pixel ratio) are a sheet's media queries' to answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewportBody {
    pub v: u8,
    pub width: u32,
    pub height: u32,
}

#[cfg(test)]
mod tests {
    use serde::Serialize;
    use serde::de::DeserializeOwned;
    use serde_json::json;

    use super::*;

    /// `literal` reads as `body` and `body` writes back as `literal`, so the
    /// field names and the enum words are pinned once, here.
    fn pins<T>(body: &T, literal: &str)
    where
        T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
    {
        let read: T = serde_json::from_str(literal).expect("the literal reads as the body");
        assert_eq!(&read, body, "reading {literal}");
        assert_eq!(
            serde_json::to_string(body).expect("the body serializes"),
            literal,
            "writing {body:?}"
        );
    }

    #[test]
    fn the_link_state_body_round_trips_a_literal() {
        for (state, word) in [
            (LinkState::Connecting, "connecting"),
            (LinkState::Connected, "connected"),
            (LinkState::Reconnecting, "reconnecting"),
            (LinkState::Reloading, "reloading"),
            (LinkState::Fatal, "fatal"),
        ] {
            pins(
                &LinkStateBody {
                    v: CONTROL_PLANE_VERSION,
                    state,
                },
                &format!(r#"{{"v":1,"state":"{word}"}}"#),
            );
        }
    }

    #[test]
    fn the_surface_state_body_round_trips_a_literal() {
        pins(
            &SurfaceStateBody {
                v: CONTROL_PLANE_VERSION,
                instances: vec![
                    SurfaceStateInstance {
                        instance: "a".into(),
                        kind: "k".into(),
                        state: InstanceState::Mounted,
                        reason: None,
                    },
                    SurfaceStateInstance {
                        instance: "b".into(),
                        kind: "k".into(),
                        state: InstanceState::Failed,
                        reason: Some("boom".into()),
                    },
                    SurfaceStateInstance {
                        instance: "c".into(),
                        kind: "k".into(),
                        state: InstanceState::Pending,
                        reason: None,
                    },
                ],
            },
            r#"{"v":1,"instances":[{"instance":"a","kind":"k","state":"mounted"},{"instance":"b","kind":"k","state":"failed","reason":"boom"},{"instance":"c","kind":"k","state":"pending"}]}"#,
        );
    }

    #[test]
    fn the_toast_body_round_trips_a_literal() {
        for (severity, word) in [
            (ToastSeverity::Info, "info"),
            (ToastSeverity::Warning, "warning"),
            (ToastSeverity::Error, "error"),
        ] {
            pins(
                &ToastBody {
                    v: CONTROL_PLANE_VERSION,
                    severity,
                    text: "a notice".into(),
                    source: ToastSource::Kernel,
                },
                &format!(r#"{{"v":1,"severity":"{word}","text":"a notice","source":"kernel"}}"#),
            );
        }
    }

    /// The `data-toast-severity` / `data-toast-source` attribute words are the
    /// serde words. The styling hook is a rendered attribute, so a divergence
    /// here is an unstyled toast and no error anywhere.
    #[test]
    fn the_toast_wire_strings_are_what_serde_emits() {
        for severity in [
            ToastSeverity::Info,
            ToastSeverity::Warning,
            ToastSeverity::Error,
        ] {
            assert_eq!(
                serde_json::to_value(severity).expect("a severity serializes"),
                json!(severity.as_wire_str()),
            );
        }
        let source = ToastSource::Kernel;
        assert_eq!(
            serde_json::to_value(source).expect("a source serializes"),
            json!(source.as_wire_str()),
        );
    }

    #[test]
    fn the_theme_body_round_trips_a_literal() {
        pins(
            &ThemeBody {
                v: CONTROL_PLANE_VERSION,
                theme: THEME_LIGHT.into(),
            },
            r#"{"v":1,"theme":"light"}"#,
        );
    }

    #[test]
    fn the_theme_words_are_the_wire_constants() {
        assert_eq!(Theme::Dark.as_wire_str(), THEME_DARK);
        assert_eq!(Theme::Light.as_wire_str(), THEME_LIGHT);
        assert_eq!(THEME_DARK, "dark");
        assert_eq!(THEME_LIGHT, "light");
    }

    #[test]
    fn theme_from_wire_str_inverts_as_wire_str_and_refuses_the_rest() {
        for theme in [Theme::Dark, Theme::Light] {
            assert_eq!(Theme::from_wire_str(theme.as_wire_str()), Some(theme));
        }
        for other in ["Dark", "LIGHT", "sepia", ""] {
            assert_eq!(Theme::from_wire_str(other), None, "{other:?}");
        }
    }

    #[test]
    fn the_takeover_body_round_trips_a_literal() {
        for (action, action_word) in [
            (TakeoverAction::Request, "request"),
            (TakeoverAction::Release, "release"),
        ] {
            for (mode, mode_word) in [
                (TakeoverMode::Takeover, "takeover"),
                (TakeoverMode::Overlay, "overlay"),
            ] {
                pins(
                    &TakeoverBody {
                        v: CONTROL_PLANE_VERSION,
                        action,
                        mode,
                        instance: "panel".into(),
                    },
                    &format!(
                        r#"{{"v":1,"action":"{action_word}","mode":"{mode_word}","instance":"panel"}}"#
                    ),
                );
            }
        }
    }

    /// A body without `mode` reads as a takeover.
    #[test]
    fn a_mode_less_takeover_body_reads_as_a_takeover() {
        let body: TakeoverBody =
            serde_json::from_str(r#"{"v":1,"action":"request","instance":"panel"}"#)
                .expect("a mode-less body reads");
        assert_eq!(body.mode, TakeoverMode::Takeover);
    }

    /// The warning words are the serde words.
    #[test]
    fn the_takeover_mode_wire_strings_are_what_serde_emits() {
        for mode in [TakeoverMode::Takeover, TakeoverMode::Overlay] {
            assert_eq!(
                serde_json::to_value(mode).expect("a mode serializes"),
                json!(mode.as_wire_str()),
            );
        }
    }

    #[test]
    fn the_overlay_state_body_round_trips_a_literal() {
        pins(
            &OverlayStateBody {
                v: CONTROL_PLANE_VERSION,
                holder: None,
                since_stamp: 1_234,
            },
            r#"{"v":1,"holder":null,"since_stamp":1234}"#,
        );
        pins(
            &OverlayStateBody {
                v: CONTROL_PLANE_VERSION,
                holder: Some("panel".into()),
                since_stamp: 1_234,
            },
            r#"{"v":1,"holder":"panel","since_stamp":1234}"#,
        );
    }

    #[test]
    fn the_viewport_body_round_trips_a_literal() {
        pins(
            &ViewportBody {
                v: CONTROL_PLANE_VERSION,
                width: 390,
                height: 844,
            },
            r#"{"v":1,"width":390,"height":844}"#,
        );
    }

    /// A field added later at the same `v` is ignored by a guest built before it.
    #[test]
    fn a_viewport_body_with_an_unknown_field_still_reads() {
        let body: ViewportBody =
            serde_json::from_str(r#"{"v":1,"width":390,"height":844,"pointer":"coarse"}"#)
                .expect("an extra field is ignored");
        assert_eq!(
            body,
            ViewportBody {
                v: CONTROL_PLANE_VERSION,
                width: 390,
                height: 844,
            }
        );
    }
}
