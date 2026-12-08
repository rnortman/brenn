//! [`ShellCore`]: the six states a shell keeps and the folds that move them.

use brenn_surface_wire::{
    CONTROL_PLANE_VERSION, InstanceState, LinkState, LinkStateBody, OverlayStateBody,
    SurfaceStateBody, TakeoverAction, TakeoverBody, TakeoverMode, ThemeBody, ToastBody,
    ToastSeverity, ViewportBody,
};
use serde::{Deserialize, Serialize};

use crate::{
    BannerState, Effect, FoldClass, Holder, LogLevel, Plane, RosterRow, Step, Theme, Viewport,
    latest_text, not_text_report,
};

/// The most toasts shown at once. A new toast at the cap evicts one, so a
/// recurring producer on an unattended kiosk can never grow the live set
/// without bound.
const MAX_TOASTS: usize = 5;

/// How long a non-`error` toast stays before it is dismissed, in wall-clock
/// milliseconds. `error` toasts are exempt: an operator-attention event must
/// not evaporate, so it stays until dismissed by hand.
const TOAST_TTL_MS: u64 = 8_000;

/// The banner a link state shows. `Connected` hides it.
fn banner_of(state: LinkState) -> BannerState {
    match state {
        LinkState::Connecting => BannerState::Connecting,
        LinkState::Connected => BannerState::Hidden,
        LinkState::Reconnecting => BannerState::Reconnecting,
        LinkState::Reloading => BannerState::Reloading,
        LinkState::Fatal => BannerState::Fatal,
    }
}

/// The flag that marks a holder's mode on the page root.
fn mode_flag(mode: TakeoverMode, on: bool) -> Effect {
    match mode {
        TakeoverMode::Takeover => Effect::SetTakeover(on),
        TakeoverMode::Overlay => Effect::SetOverlay(on),
    }
}

fn warn(message: String) -> Step {
    Step::Do(Effect::Log {
        level: LogLevel::Warn,
        message,
    })
}

/// The instance holding the takeover plane and the mode it holds it in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Held {
    instance: String,
    mode: TakeoverMode,
}

/// A live toast: the core's handle for it and, for a non-`error` toast, the
/// wall-clock instant it is dismissed at.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ActiveToast {
    id: u64,
    /// `None` for an `error` toast, which stays until dismissed by hand.
    expires_at: Option<u64>,
}

/// The states every shell keeps — banner, theme, toasts, roster, takeover
/// holder and viewport — and the folds of the control planes into them.
///
/// Serializable so it rides a shell's retained state across activations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShellCore {
    /// The shell's own instance name, left off the roster. Empty until the page
    /// half names it at mount, which precedes every surface-state delivery.
    self_instance: String,
    /// Every instance but the shell's own, in configured order, from the last
    /// surface-state delivery.
    roster: Vec<RosterRow>,
    /// The takeover plane's holder. Depth one: a second request from another
    /// instance is denied, except that a takeover-mode request preempts an
    /// overlay-mode holder.
    holder: Option<Held>,
    /// The banner, `Connecting` before any link-state delivery: the same
    /// starting point the kernel's own indicator paints before a shell
    /// registers.
    banner: BannerState,
    /// The theme, the page default until one is published.
    theme: Theme,
    /// Live toasts, oldest first, which is the eviction end.
    toasts: Vec<ActiveToast>,
    /// The next toast id to mint.
    next_toast_id: u64,
    /// The tab's viewport, `None` until a reading is delivered. A shell that
    /// routes no port to [`Plane::Viewport`] keeps `None`.
    viewport: Option<Viewport>,
}

impl Default for ShellCore {
    fn default() -> Self {
        Self::new()
    }
}

impl ShellCore {
    /// A core that does not yet know its own instance; the page half names it
    /// at mount.
    pub fn new() -> Self {
        Self {
            self_instance: String::new(),
            roster: Vec::new(),
            holder: None,
            banner: BannerState::Connecting,
            theme: Theme::Dark,
            toasts: Vec::new(),
            next_toast_id: 0,
            viewport: None,
        }
    }

    /// Name the instance this core runs as, which the roster leaves out.
    pub fn set_self_instance(&mut self, instance: String) {
        self.self_instance = instance;
    }

    /// The current banner.
    pub fn banner(&self) -> BannerState {
        self.banner
    }

    /// The current theme.
    pub fn theme(&self) -> Theme {
        self.theme
    }

    /// Every instance but the shell's own, in configured order.
    pub fn roster(&self) -> &[RosterRow] {
        &self.roster
    }

    /// Whether `instance` is on the roster: one the shell may place, and never
    /// the shell itself.
    pub fn is_placeable(&self, instance: &str) -> bool {
        self.roster.iter().any(|row| row.instance == instance)
    }

    /// The takeover plane's holder, if any.
    pub fn holder(&self) -> Option<Holder<'_>> {
        self.holder.as_ref().map(|held| Holder {
            instance: &held.instance,
            mode: held.mode,
        })
    }

    /// The tab's viewport as last delivered, or `None` before any reading. A
    /// shell treats `None` as its default arrangement.
    pub fn viewport(&self) -> Option<Viewport> {
        self.viewport
    }

    /// Fold one body delivered on `plane`.
    pub fn fold(&mut self, plane: Plane, body: &str, now_ms: u64) -> Vec<Step> {
        match plane {
            Plane::Theme => self.on_theme(body),
            Plane::LinkState => self.on_link_state(body),
            Plane::SurfaceState => self.on_surface_state(body, now_ms),
            Plane::Takeover => self.on_takeover(body, now_ms),
            Plane::Toast => self.on_toast(body, now_ms),
            Plane::Viewport => self.on_viewport(body),
        }
    }

    /// Fold one window's new bodies on `plane`, by the plane's [`FoldClass`].
    ///
    /// `new` is the window's new bodies, oldest first, with `None` for a body
    /// that is not text; retained context is never handed here, because the
    /// folds are not idempotent. `port` is the shell's own name for the port,
    /// for the reports. A latest-wins plane folds only the newest and reports a
    /// window carrying more than one; an event-stream plane folds every one in
    /// order. A body that is not text is reported and the fold carries on: a
    /// shell renders the page, and trapping would take the page's furniture
    /// down with it.
    pub fn fold_window(
        &mut self,
        plane: Plane,
        port: &str,
        new: &[Option<&str>],
        now_ms: u64,
    ) -> Vec<Step> {
        let mut steps = Vec::new();
        match plane.fold_class() {
            FoldClass::LatestWins => {
                let (newest, reports) = latest_text(port, new);
                steps.extend(
                    reports
                        .into_iter()
                        .map(|(level, message)| Step::Do(Effect::Log { level, message })),
                );
                if let Some(text) = newest {
                    steps.extend(self.fold(plane, text, now_ms));
                }
            }
            FoldClass::EventStream => {
                for body in new {
                    self.fold_delivery(plane, port, *body, now_ms, &mut steps);
                }
            }
        }
        steps
    }

    fn fold_delivery(
        &mut self,
        plane: Plane,
        port: &str,
        body: Option<&str>,
        now_ms: u64,
        steps: &mut Vec<Step>,
    ) {
        match body {
            Some(text) => steps.extend(self.fold(plane, text, now_ms)),
            None => steps.push(Step::Do(Effect::Log {
                level: LogLevel::Error,
                message: not_text_report(port),
            })),
        }
    }

    /// A theme body: set on a real change, nothing on a restatement. A
    /// malformed body or an unknown theme is reported and never coerced.
    fn on_theme(&mut self, body: &str) -> Vec<Step> {
        let parsed: ThemeBody = match serde_json::from_str(body) {
            Ok(b) => b,
            Err(err) => return vec![warn(format!("rejected theme payload: {err}"))],
        };
        let Some(theme) = Theme::from_wire_str(&parsed.theme) else {
            return vec![warn(format!(
                "rejected theme payload: unknown theme {:?}",
                parsed.theme
            ))];
        };
        if self.theme == theme {
            return Vec::new();
        }
        self.theme = theme;
        vec![Step::Do(Effect::SetTheme(theme))]
    }

    /// A link-state body: the banner, on a real change only.
    fn on_link_state(&mut self, body: &str) -> Vec<Step> {
        let parsed: LinkStateBody = match serde_json::from_str(body) {
            Ok(b) => b,
            Err(err) => return vec![warn(format!("rejected link-state payload: {err}"))],
        };
        let banner = banner_of(parsed.state);
        if self.banner == banner {
            return Vec::new();
        }
        self.banner = banner;
        vec![Step::Do(Effect::SetBanner(banner))]
    }

    /// A viewport body: the reading, and an arrangement when it changed. A
    /// restatement of the held reading arranges nothing.
    fn on_viewport(&mut self, body: &str) -> Vec<Step> {
        let parsed: ViewportBody = match serde_json::from_str(body) {
            Ok(b) => b,
            Err(err) => return vec![warn(format!("rejected viewport payload: {err}"))],
        };
        let next = Viewport {
            width: parsed.width,
            height: parsed.height,
        };
        if self.viewport == Some(next) {
            return Vec::new();
        }
        self.viewport = Some(next);
        vec![Step::Arrange]
    }

    /// A surface-state body: the roster, and an arrangement when it changed.
    ///
    /// A holder that is gone from the roster or failed is popped first: a dead
    /// instance can never publish its release, and without the pop the page
    /// would stay covered by its error card.
    fn on_surface_state(&mut self, body: &str, now_ms: u64) -> Vec<Step> {
        let parsed: SurfaceStateBody = match serde_json::from_str(body) {
            Ok(b) => b,
            Err(err) => return vec![warn(format!("rejected surface-state payload: {err}"))],
        };
        let next: Vec<RosterRow> = parsed
            .instances
            .into_iter()
            .filter(|row| row.instance != self.self_instance)
            .map(|row| RosterRow {
                instance: row.instance,
                kind: row.kind,
                state: row.state,
            })
            .collect();
        if next == self.roster {
            return Vec::new();
        }
        self.roster = next;
        let mut steps = Vec::new();
        if let Some(current) = self.holder.clone() {
            let alive = self
                .roster
                .iter()
                .any(|row| row.instance == current.instance && row.state != InstanceState::Failed);
            if !alive {
                self.holder = None;
                steps.push(Step::Do(mode_flag(current.mode, false)));
                steps.push(Step::Do(self.overlay_state(now_ms)));
            }
        }
        steps.push(Step::Arrange);
        steps
    }

    /// A takeover body.
    ///
    /// The kernel's router gates the binding against the surface's takeover
    /// grant, so an ungranted surface never delivers here. A request on a free
    /// plane takes it in the mode asked for. A re-request from the holder in
    /// its own mode is idempotent; in the other mode it is reported and
    /// ignored, since a holder changes mode by releasing first. A takeover
    /// request while another instance holds the plane in overlay mode preempts
    /// it, with one overlay-state publish naming the new holder; every other
    /// request while another instance holds the plane is denied. A release
    /// from the holder pops either mode, and one from anyone else is reported.
    /// A body naming an instance not on the roster is dropped and reported.
    fn on_takeover(&mut self, body: &str, now_ms: u64) -> Vec<Step> {
        let parsed: TakeoverBody = match serde_json::from_str(body) {
            Ok(b) => b,
            Err(err) => return vec![warn(format!("rejected takeover payload: {err}"))],
        };
        let instance = parsed.instance;
        if !self.is_placeable(&instance) {
            return vec![warn(format!(
                "dropped takeover {:?} from unknown instance {instance}",
                parsed.action
            ))];
        }
        match parsed.action {
            TakeoverAction::Request => self.on_request(instance, parsed.mode, now_ms),
            TakeoverAction::Release => match &self.holder {
                Some(current) if current.instance == instance => self.pop_holder(now_ms),
                _ => vec![warn(format!(
                    "dropped takeover release from {instance}: it does not hold the overlay"
                ))],
            },
        }
    }

    fn on_request(&mut self, instance: String, mode: TakeoverMode, now_ms: u64) -> Vec<Step> {
        let mut steps = Vec::new();
        match self.holder.clone() {
            None => {}
            Some(current) if current.instance == instance => {
                if current.mode == mode {
                    return Vec::new();
                }
                return vec![warn(format!(
                    "ignored {} request from {instance}: it holds the plane in {} mode; \
                     release first to change mode",
                    mode.as_wire_str(),
                    current.mode.as_wire_str()
                ))];
            }
            Some(current)
                if mode == TakeoverMode::Takeover && current.mode == TakeoverMode::Overlay =>
            {
                steps.push(Step::Do(Effect::Log {
                    level: LogLevel::Debug,
                    message: format!(
                        "takeover request from {instance} preempted {}'s overlay",
                        current.instance
                    ),
                }));
                steps.push(Step::Do(Effect::SetOverlay(false)));
            }
            Some(current) => {
                return vec![warn(format!(
                    "denied {} request from {instance}: {} already holds the overlay in {} mode",
                    mode.as_wire_str(),
                    current.instance,
                    current.mode.as_wire_str()
                ))];
            }
        }
        self.holder = Some(Held { instance, mode });
        steps.push(Step::Do(mode_flag(mode, true)));
        steps.push(Step::Do(self.overlay_state(now_ms)));
        steps.push(Step::Arrange);
        steps
    }

    fn pop_holder(&mut self, now_ms: u64) -> Vec<Step> {
        let Some(held) = self.holder.take() else {
            return Vec::new();
        };
        vec![
            Step::Do(mode_flag(held.mode, false)),
            Step::Do(self.overlay_state(now_ms)),
            Step::Arrange,
        ]
    }

    /// A toast body: mint a handle and show it.
    ///
    /// At [`MAX_TOASTS`] the oldest expiring toast is dismissed first, and the
    /// oldest overall only when every live toast is an `error`. A non-`error`
    /// toast expires [`TOAST_TTL_MS`] after `now_ms`.
    fn on_toast(&mut self, body: &str, now_ms: u64) -> Vec<Step> {
        let parsed: ToastBody = match serde_json::from_str(body) {
            Ok(b) => b,
            Err(err) => return vec![warn(format!("rejected toast payload: {err}"))],
        };
        let id = self.next_toast_id;
        self.next_toast_id += 1;
        let expires_at = match parsed.severity {
            ToastSeverity::Error => None,
            _ => Some(now_ms.saturating_add(TOAST_TTL_MS)),
        };
        let mut steps = Vec::new();
        while self.toasts.len() >= MAX_TOASTS {
            // An `error` toast is exempt from the lifetime because it demands
            // attention; evicting it to admit a warning would destroy that.
            let pos = self
                .toasts
                .iter()
                .position(|t| t.expires_at.is_some())
                .unwrap_or(0);
            let evicted = self.toasts.remove(pos);
            steps.push(Step::Do(Effect::DismissToast { id: evicted.id }));
        }
        self.toasts.push(ActiveToast { id, expires_at });
        steps.push(Step::Do(Effect::ShowToast {
            id,
            severity: parsed.severity,
            text: parsed.text,
            source: parsed.source,
        }));
        steps
    }

    /// Dismiss every non-`error` toast whose expiry is at or before `now_ms`.
    pub fn tick(&mut self, now_ms: u64) -> Vec<Effect> {
        let mut effects = Vec::new();
        self.toasts.retain(|t| match t.expires_at {
            Some(expires_at) if expires_at <= now_ms => {
                effects.push(Effect::DismissToast { id: t.id });
                false
            }
            _ => true,
        });
        effects
    }

    /// Dismiss the toast with this `id`, as a click does. Nothing for an id
    /// that is not live.
    pub fn dismiss_toast(&mut self, id: u64) -> Vec<Effect> {
        let Some(pos) = self.toasts.iter().position(|t| t.id == id) else {
            return Vec::new();
        };
        self.toasts.remove(pos);
        vec![Effect::DismissToast { id }]
    }

    /// The instant to park the next expiry wake at: the soonest live expiry,
    /// never earlier than `now_ms`, or `None` when nothing live expires, which
    /// is why a page with no expiring toast never wakes.
    ///
    /// The soonest rather than any: a later toast's wake is re-parked by the
    /// activation the earlier one's causes.
    pub fn next_wake(&self, now_ms: u64) -> Option<u64> {
        self.toasts
            .iter()
            .filter_map(|t| t.expires_at)
            .min()
            .map(|expires_at| expires_at.max(now_ms))
    }

    /// The overlay-state publish for the transition just folded, stamped with
    /// the fold's clock reading.
    fn overlay_state(&self, now_ms: u64) -> Effect {
        let body = OverlayStateBody {
            v: CONTROL_PLANE_VERSION,
            holder: self.holder.as_ref().map(|held| held.instance.clone()),
            since_stamp: now_ms,
        };
        Effect::PublishOverlayState {
            body: serde_json::to_string(&body).expect("an OverlayStateBody serializes to JSON"),
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
