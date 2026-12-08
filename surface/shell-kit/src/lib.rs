//! The decisions every page shell makes the same way, DOM-free.
//!
//! A page's shell is the one instance stamped `chrome = true`. Whatever it
//! looks like, it reads the kernel's control planes and keeps the same six
//! states from them: the connection banner, the toasts, the theme, the roster
//! of the page's other instances, which of them holds the takeover plane, and
//! the tab's viewport.
//! [`ShellCore`] holds those states and folds the planes into them; it returns
//! [`Step`]s, each either an [`Effect`] on the page's furniture or
//! [`Step::Arrange`], the point at which the shell places its instances.
//!
//! What a shell decides for itself is where its instances go and where its
//! furniture hangs. Everything here is fixed: the cap of five toasts and their
//! eight-second lifetime, the error-sparing eviction, the depth-one holder with
//! takeover preempting overlay, and the rule that a takeover from an instance
//! not on the roster is dropped.
//!
//! The crate compiles for both crate graphs and holds no DOM handle, so its
//! folds are tested on the host, by brenn and by an out-of-tree shell alike.
//! [`markers`] names the attributes the furniture is stamped with.

pub mod markers;

mod state;

pub use crate::state::ShellCore;
pub use brenn_surface_wire::Theme;

use brenn_surface_wire::{InstanceState, TakeoverMode, ToastSeverity, ToastSource};
use serde::{Deserialize, Serialize};

/// One of the kernel's control planes a shell reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Plane {
    /// `local:brenn/theme`: the runtime theme axis.
    Theme,
    /// `local:brenn/takeover`: a component's request for, or release of, the
    /// screen.
    Takeover,
    /// `local:brenn/link-state`: the page's connection.
    LinkState,
    /// `local:brenn/surface-state`: the page's instances and their states.
    SurfaceState,
    /// `local:brenn/toast`: transient notices.
    Toast,
    /// `local:brenn/viewport`: this tab's viewport.
    Viewport,
}

impl Plane {
    /// How a window of this plane's messages is folded.
    ///
    /// Theme, link-state, surface-state and viewport each carry a complete
    /// current value, so folding an older one before the newest changes nothing
    /// but the number of re-renders. A takeover request or release and a toast
    /// are each their own fact, and dropping one loses an event.
    pub fn fold_class(self) -> FoldClass {
        match self {
            Plane::Theme | Plane::LinkState | Plane::SurfaceState | Plane::Viewport => {
                FoldClass::LatestWins
            }
            Plane::Takeover | Plane::Toast => FoldClass::EventStream,
        }
    }
}

/// How a port's window of new messages is folded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FoldClass {
    /// The newest message fully describes the state, so only it is folded, and
    /// a window carrying more than one new message is an operator
    /// misconfiguration ([`latest_wins`]).
    LatestWins,
    /// Each message is its own fact, so every new one is folded in order.
    EventStream,
}

/// What one of a shell's delivered windows is, as the shell tells the page
/// half's activation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    /// One of the six control planes the kit folds.
    Plane(Plane),
    /// A port of the shell's own: the kit hands the window back to the shell.
    Own,
    /// The toast tick's wake: the wake is the message, and nothing is folded.
    Wake,
}

// TODO(surface-fault-report): the latest-wins report below is one of the
// copies that entry gathers; this crate links in both crate graphs, so it is a
// candidate home for the others.

/// The newest of a latest-wins port's new entries, and the operator report
/// when the window carried more than one.
///
/// More than one new message on a latest-wins port means the binding's
/// `push_depth` exceeds 1: coalescing to the latest is the subscription's job,
/// and a binding that declines to do it makes every consumer redo it. The
/// newest is still the one to fold, so the report is an error for the operator
/// and not a refusal. `port` is the shell's own port name.
pub fn latest_wins<'a, T>(port: &str, new: &'a [T]) -> (Option<&'a T>, Option<String>) {
    let report = (new.len() > 1).then(|| {
        format!(
            "latest-wins port {port:?} presented {} new messages; its binding's \
             push_depth should be 1 — coalescing to the latest is the \
             subscription's job, not the component's",
            new.len()
        )
    });
    (new.last(), report)
}

/// The newest of a latest-wins port's new bodies when it is text, and the
/// reports, each at its level: the [`latest_wins`] burst report, then, when
/// the newest body is not text, that it could not be read.
///
/// `new` is the window's new bodies, oldest first, with `None` for a body that
/// is not text. The core reads its latest-wins planes through this, so a
/// shell's own latest-wins port read through it reports a bad delivery in the
/// same words.
pub fn latest_text<'a>(
    port: &str,
    new: &[Option<&'a str>],
) -> (Option<&'a str>, Vec<(LogLevel, String)>) {
    let (newest, report) = latest_wins(port, new);
    let mut reports: Vec<(LogLevel, String)> = report
        .map(|message| (LogLevel::Error, message))
        .into_iter()
        .collect();
    let text = match newest {
        Some(Some(body)) => Some(*body),
        Some(None) => {
            reports.push((LogLevel::Error, not_text_report(port)));
            None
        }
        None => None,
    };
    (text, reports)
}

/// The report for a delivery on `port` whose body is not text.
pub(crate) fn not_text_report(port: &str) -> String {
    format!("the shell could not read a delivery on port {port:?}: body is not text")
}

/// What the connection banner shows.
///
/// Derived from the link-state plane, whose payload is fixed at `{v, state}`,
/// so `Fatal` carries no detail: the banner's text is the kit's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BannerState {
    /// The initial connection attempt is in flight.
    Connecting,
    /// A live connection dropped; the kernel is reconnecting via backoff.
    Reconnecting,
    /// A newer server build was detected; the page is reloading.
    Reloading,
    /// A terminal protocol failure. No auto-reload.
    Fatal,
    /// The connection is live; no banner is shown.
    Hidden,
}

/// The banner's text for `state`, as inert text, or `None` for
/// [`BannerState::Hidden`], which shows none.
pub fn banner_text(state: BannerState) -> Option<&'static str> {
    match state {
        BannerState::Connecting => Some("Connecting…"),
        BannerState::Reconnecting => Some("Reconnecting…"),
        BannerState::Reloading => Some("Update available — reloading"),
        BannerState::Fatal => Some("Connection failed — reload to retry"),
        BannerState::Hidden => None,
    }
}

/// The state's name as [`markers::BANNER_STATE`] carries it.
pub fn banner_state_name(state: BannerState) -> &'static str {
    match state {
        BannerState::Connecting => "connecting",
        BannerState::Reconnecting => "reconnecting",
        BannerState::Reloading => "reloading",
        BannerState::Fatal => "fatal",
        BannerState::Hidden => "hidden",
    }
}

/// One of the page's instances other than the shell, as the surface-state
/// plane last reported it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RosterRow {
    /// The instance's name, the one its wrapper is found by.
    pub instance: String,
    /// The instance's kind, for a shell that chooses what a page shows by it.
    pub kind: String,
    /// Whether the instance is mounted, failed or not yet wired.
    pub state: InstanceState,
}

/// The instance holding the takeover plane and the mode it holds it in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Holder<'a> {
    pub instance: &'a str,
    pub mode: TakeoverMode,
}

/// What the takeover plane's holder makes of one instance's section, for a
/// shell that shows its instances without a layout document.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SectionMarks {
    /// The instance holds the plane, in either mode.
    pub held: bool,
    /// Another instance holds the plane in takeover mode, so this section is
    /// hidden.
    pub taken_over: bool,
    /// The instance holds the plane in overlay mode, so its section carries
    /// [`markers::OVERLAY`].
    pub overlay: bool,
}

/// The kit's holder-to-section rule: what `holder` makes of `instance`'s
/// section.
///
/// The kit keeps a holder on the roster — a request from an instance not on it
/// is dropped, and a holder that leaves the roster or fails is popped — so a
/// shell calls this once per roster row and needs no case for a holder with no
/// section. A shell layers its own rules over the marks: one that hides idle
/// instances shows a row that is `held` and hides one that is `taken_over`.
pub fn section_marks(holder: Option<Holder<'_>>, instance: &str) -> SectionMarks {
    let Some(holder) = holder else {
        return SectionMarks::default();
    };
    let held = holder.instance == instance;
    SectionMarks {
        held,
        taken_over: !held && holder.mode == TakeoverMode::Takeover,
        overlay: held && holder.mode == TakeoverMode::Overlay,
    }
}

/// The level of a [`Effect::Log`] line: the guest log call it is written with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LogLevel {
    Debug,
    Warn,
    Error,
}

/// A change the page half applies to the furniture, or a line it logs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    /// Write the theme on `<body>`'s [`markers::THEME`].
    SetTheme(Theme),
    /// Show the banner in this state, or hide it.
    SetBanner(BannerState),
    /// Set or clear [`markers::TAKEOVER`] on the page root.
    SetTakeover(bool),
    /// Set or clear [`markers::OVERLAY`] on the page root.
    SetOverlay(bool),
    /// Render a toast. `id` is the core's handle for a later
    /// [`Effect::DismissToast`].
    ShowToast {
        id: u64,
        severity: ToastSeverity,
        text: String,
        source: ToastSource,
    },
    /// Remove the toast with this `id`.
    DismissToast { id: u64 },
    /// Publish `body`, a serialized `OverlayStateBody`, on the shell's
    /// overlay-state port. Produced on every change of holder and on nothing
    /// else, so the plane carries no heartbeat.
    PublishOverlayState { body: String },
    /// Log a line. A bad plane payload is reported this way and never panics.
    Log { level: LogLevel, message: String },
}

/// This tab's viewport in CSS pixels, as the viewport plane last reported it.
/// Both dimensions are at least 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Viewport {
    pub width: u32,
    pub height: u32,
}

/// One step of a fold's outcome, in the order the page applies them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    Do(Effect),
    /// The roster, the holder or the viewport changed: the shell runs its
    /// arrangement here, reading [`ShellCore::roster`], [`ShellCore::holder`]
    /// and [`ShellCore::viewport`].
    Arrange,
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;

    #[test]
    fn each_plane_is_classified_by_what_its_messages_mean() {
        // An arm moved to the latest-wins side silently drops every message of
        // a burst but the newest; one moved off it costs re-renders. Neither
        // shows up anywhere else.
        for (plane, class) in [
            (Plane::Theme, FoldClass::LatestWins),
            (Plane::LinkState, FoldClass::LatestWins),
            (Plane::SurfaceState, FoldClass::LatestWins),
            (Plane::Viewport, FoldClass::LatestWins),
            (Plane::Takeover, FoldClass::EventStream),
            (Plane::Toast, FoldClass::EventStream),
        ] {
            assert_eq!(plane.fold_class(), class, "{plane:?}");
        }
    }

    #[test]
    fn latest_wins_takes_the_newest_and_reports_only_a_burst() {
        assert_eq!(latest_wins::<u8>("p", &[]), (None, None));
        assert_eq!(latest_wins("p", &[1]), (Some(&1), None));

        let (newest, report) = latest_wins("layout", &[1, 2, 3]);
        assert_eq!(newest, Some(&3));
        let report = report.expect("a burst is reported");
        assert!(report.contains("\"layout\""), "{report}");
        assert!(report.contains('3'), "{report}");
        assert!(report.contains("push_depth"), "{report}");
    }

    #[test]
    fn latest_text_reads_the_newest_and_reports_a_burst_then_a_body_not_text() {
        assert_eq!(latest_text("p", &[]), (None, vec![]));
        assert_eq!(latest_text("p", &[Some("a")]), (Some("a"), vec![]));

        let (text, reports) = latest_text("layout", &[Some("a"), Some("b")]);
        assert_eq!(text, Some("b"));
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].0, LogLevel::Error);
        assert!(reports[0].1.contains("push_depth"), "{}", reports[0].1);

        let (text, reports) = latest_text("layout", &[Some("a"), None]);
        assert_eq!(text, None);
        assert_eq!(reports.len(), 2);
        assert!(reports[0].1.contains("push_depth"), "{}", reports[0].1);
        assert_eq!(
            reports[1],
            (
                LogLevel::Error,
                "the shell could not read a delivery on port \"layout\": body is not text"
                    .to_string()
            )
        );
    }

    #[test]
    fn no_holder_marks_no_section() {
        assert_eq!(section_marks(None, "a"), SectionMarks::default());
    }

    #[test]
    fn a_takeover_holder_is_held_and_hides_every_other_section() {
        let holder = Some(Holder {
            instance: "a",
            mode: TakeoverMode::Takeover,
        });
        assert_eq!(
            section_marks(holder, "a"),
            SectionMarks {
                held: true,
                taken_over: false,
                overlay: false,
            }
        );
        assert_eq!(
            section_marks(holder, "b"),
            SectionMarks {
                held: false,
                taken_over: true,
                overlay: false,
            }
        );
    }

    #[test]
    fn an_overlay_holder_is_held_and_marked_and_leaves_the_rest_alone() {
        let holder = Some(Holder {
            instance: "a",
            mode: TakeoverMode::Overlay,
        });
        assert_eq!(
            section_marks(holder, "a"),
            SectionMarks {
                held: true,
                taken_over: false,
                overlay: true,
            }
        );
        assert_eq!(section_marks(holder, "b"), SectionMarks::default());
    }

    #[test]
    fn every_shown_banner_has_text_and_every_state_a_name() {
        for state in [
            BannerState::Connecting,
            BannerState::Reconnecting,
            BannerState::Reloading,
            BannerState::Fatal,
        ] {
            assert!(banner_text(state).is_some(), "{state:?}");
        }
        assert_eq!(banner_text(BannerState::Hidden), None);

        let names = [
            BannerState::Connecting,
            BannerState::Reconnecting,
            BannerState::Reloading,
            BannerState::Fatal,
            BannerState::Hidden,
        ]
        .map(banner_state_name);
        assert_eq!(
            names,
            ["connecting", "reconnecting", "reloading", "fatal", "hidden"]
        );
    }
}
