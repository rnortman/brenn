//! DOM-free meeting escalation state machine.
//!
//! Every branch here is host-tested. The wasm glue converts each `Err` into a
//! panic (operator misconfig or shell/proto skew), which the module's panic hook
//! turns into an error card. A well-formed delivery whose *body* violates the
//! agenda/ack convention is a semi-trusted publisher fault: it keeps the current
//! state, bumps a page-lifetime counter, and is reported to the operator log —
//! never a panic. Same posture as protobar and mode-clock.
//!
//! The escalation phase is a pure function of `(snapshot, acks, now)`: no stored
//! escalation state can diverge from the wall clock, so a reboot, suspend/resume,
//! or clock step self-corrects on the next recompute. The agenda channel is a
//! full snapshot, latest-wins; the ack channel accumulates dismiss/snooze acks
//! keyed by `meeting_id`, latest-wins per meeting by publish timestamp.
//!
//! Acks are scoped to an occurrence: an ack carries the acked meeting's `start`
//! and suppresses only a meeting whose `start` matches it, so a publisher that
//! reuses one `meeting_id` across days does not inherit yesterday's dismissal.

use std::collections::BTreeMap;

use brenn_envelope::MessageEnvelope;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

use crate::spec::port::{ACKS, AGENDA, CONFIG};

// TODO(surface-fault-report): the malformed-body log line below is spelled here
// because every kind spells its own copy. The home for it is guest-side.

/// A rejected port delivery: the wire boundary itself was violated. Either is
/// host/guest skew or operator misconfig, and the glue fails the activation on
/// it rather than carrying on.
#[derive(Debug, Clone, PartialEq)]
pub enum ContractViolation {
    /// A window arrived on a port this component does not bind.
    WrongPort { port: String },
}

/// Everything the glue needs to emit the operator-visible malformed-body log
/// line, extracted from the envelope so all formatting stays host-tested.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FaultReport {
    pub channel: String,
    pub sender: String,
    pub message_id: String,
    pub reason: String,
}

impl FaultReport {
    /// Build a report from the delivering envelope and a validation reason.
    pub fn new(envelope: &MessageEnvelope, reason: String) -> Self {
        FaultReport {
            channel: envelope.channel.clone(),
            sender: envelope.sender.clone(),
            message_id: envelope.message_id.to_string(),
            reason,
        }
    }

    /// The operator log line. `context` names what was malformed, so a buggy
    /// publisher is identifiable.
    pub fn log_message(&self, context: &str) -> String {
        format!(
            "malformed {} on {} from {} (message_id {}): {}",
            context, self.channel, self.sender, self.message_id, self.reason
        )
    }
}

/// One activation window on a bound input port, in the terms this state machine
/// reads it by: the port it arrived on, the new envelopes it carries (oldest
/// first, parsed by the glue), and how many passed unserved.
///
/// A borrowed view rather than either host's own window type: this module
/// compiles for the host, where it is unit-tested, and for wasm32 against the
/// guest SDK, whose window is a different type in a different crate universe.
/// The glue borrows one into the other.
pub struct ActivationWindow<'a> {
    pub port: &'a str,
    pub new: &'a [MessageEnvelope],
    pub dropped: u64,
}

/// Escalation ladder defaults (seconds), used when a meeting carries no
/// `escalation` override or an invalid one. `takeover > critical` is the ordering
/// the phase ladder depends on.
pub(crate) const DEFAULT_TAKEOVER_SECS: i64 = 120;
pub(crate) const DEFAULT_CRITICAL_SECS: i64 = 60;
pub(crate) const DEFAULT_OVERDUE_SECS: i64 = 60;

/// A meeting is retired (stops escalating) once it is this many seconds past its
/// start with no dismissal — the "overdue forever" cap.
pub(crate) const RETIRE_AFTER_SECS: i64 = 60 * 60;

/// An ack whose `(meeting_id, start)` occurrence is absent from the current
/// snapshot is pruned once it is this stale (judged on the delivered envelope's
/// publish timestamp, so a reconnect replay of an old ack still counts as stale).
const ACK_STALE_SECS: i64 = 24 * 60 * 60;

/// The default snooze duration the Snooze button applies (5 minutes).
pub const SNOOZE_SECS: i64 = 5 * 60;

/// The countdown shows seconds while the time to or past the start is below
/// this many minutes, unless a `config` snapshot sets otherwise.
pub(crate) const DEFAULT_SHOW_SECONDS_BELOW_MINS: u32 = 10;

/// The longest a panel goes between wakes when nothing it shows changes with
/// the clock sooner. It bounds the lateness of changes that are not a function
/// of a meeting's start, such as an ack ageing out of the prune window.
const WAKE_CEILING_MS: i64 = 60 * 1_000;

/// The rendered escalation state — the `data-state` hook the skins dress.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DisplayState {
    /// No active meeting: idle "no meetings" panel.
    Idle,
    /// A future meeting outside its takeover window.
    Ambient,
    /// Inside the takeover window (fullscreen overlay requested).
    Takeover,
    /// Inside the critical window (at/near start).
    Critical,
    /// Past start, undismissed.
    Overdue,
}

/// The escalating states in the order a meeting passes through them, ascending.
/// `Idle` is excluded: it is the no-meeting state, not a rung.
///
/// Read by the help generator, which the guest universe does not carry.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) const ESCALATION_LADDER: [DisplayState; 4] = [
    DisplayState::Ambient,
    DisplayState::Takeover,
    DisplayState::Critical,
    DisplayState::Overdue,
];

impl DisplayState {
    /// The `data-state` attribute value.
    pub fn as_wire_str(self) -> &'static str {
        match self {
            DisplayState::Idle => "idle",
            DisplayState::Ambient => "ambient",
            DisplayState::Takeover => "takeover",
            DisplayState::Critical => "critical",
            DisplayState::Overdue => "overdue",
        }
    }
}

/// The severity the glue logs an [`IngestWarning`] at. Two levels, not proto's
/// four: `LogLevel` lives in a wasm-only dependency and this module is
/// host-tested, so the glue maps this across.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WarningLevel {
    /// Expected under a well-behaved publisher; noted, not blamed.
    Warn,
    /// A publisher fault the operator should see on the error channel.
    Error,
}

/// A body-level warning from a delivery that was otherwise accepted, and the
/// level it deserves. Level travels with the text because the two sources differ
/// in kind: an invalid escalation override is a publisher fault, a startless ack
/// is the designed drop of a pre-occurrence-scoping body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestWarning {
    pub level: WarningLevel,
    pub message: String,
}

impl IngestWarning {
    fn warn(message: String) -> Self {
        IngestWarning {
            level: WarningLevel::Warn,
            message,
        }
    }

    fn error(message: String) -> Self {
        IngestWarning {
            level: WarningLevel::Error,
            message,
        }
    }
}

/// The outcome of an accepted delivery on a known port.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IngestOutcome {
    /// Body parsed and updated state. `warnings` are per-body notes the glue
    /// logs at each one's own level.
    Accepted { warnings: Vec<IngestWarning> },
    /// Body violated the convention. State untouched; the report carries what the
    /// DOM glue needs for a `COMPONENT_LOG` error.
    Malformed(FaultReport),
}

/// Per-meeting escalation thresholds (seconds before/after start).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Escalation {
    takeover_secs: i64,
    critical_secs: i64,
    overdue_secs: i64,
}

impl Default for Escalation {
    fn default() -> Self {
        Escalation {
            takeover_secs: DEFAULT_TAKEOVER_SECS,
            critical_secs: DEFAULT_CRITICAL_SECS,
            overdue_secs: DEFAULT_OVERDUE_SECS,
        }
    }
}

/// One meeting from the current snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Meeting {
    id: String,
    start: DateTime<Utc>,
    title: String,
    escalation: Escalation,
}

/// The escalation phase of a meeting relative to `now`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Ambient,
    Takeover,
    Critical,
    Overdue,
}

impl Meeting {
    /// The phase at `now`:
    /// `Ambient` (t < start − takeover) → `Takeover` → `Critical`
    /// (t ≥ start − critical) → `Overdue` (t ≥ start + overdue).
    fn phase(&self, now: DateTime<Utc>) -> Phase {
        let secs_to_start = (self.start - now).num_seconds();
        if secs_to_start > self.escalation.takeover_secs {
            Phase::Ambient
        } else if secs_to_start > self.escalation.critical_secs {
            Phase::Takeover
        } else if -secs_to_start < self.escalation.overdue_secs {
            Phase::Critical
        } else {
            Phase::Overdue
        }
    }

    /// Whether this meeting is escalating (in its takeover window or later) at
    /// `now` — the supersession trigger: a later escalating meeting retires an
    /// earlier one so the nearest alarm owns the screen.
    fn is_escalating(&self, now: DateTime<Utc>) -> bool {
        !matches!(self.phase(now), Phase::Ambient)
    }

    /// Retired by the 1 h overdue cap: undismissed meetings stop escalating so a
    /// bar does not flash all afternoon for a 9 AM meeting nobody dismissed.
    fn past_retire_cap(&self, now: DateTime<Utc>) -> bool {
        (now - self.start).num_seconds() >= RETIRE_AFTER_SECS
    }
}

/// A stored ack for one meeting: the latest action seen for its `meeting_id`,
/// the occurrence it acked, and the publish timestamp that ordered it (and bounds
/// its pruning).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct AckRecord {
    action: AckAction,
    start: DateTime<Utc>,
    publish_ts: DateTime<Utc>,
}

/// The occurrence a Dismiss/Snooze button acks: the active meeting's id and its
/// `start`. Both travel on the wire so an ack binds to one occurrence rather than
/// to a reusable id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AckTarget {
    pub meeting_id: String,
    pub start: DateTime<Utc>,
}

/// A dismiss/snooze action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AckAction {
    /// Permanent removal.
    Dismiss,
    /// Suppress until this instant, then re-manifest at whatever phase applies.
    Snooze { until: DateTime<Utc> },
}

impl AckRecord {
    /// Whether this ack suppresses the occurrence starting at `start` at `now`.
    /// The occurrence must match: a rescheduled or day-reused id starts clean.
    /// Dismiss is permanent; a snooze suppresses only until its `until`.
    fn suppresses(&self, start: DateTime<Utc>, now: DateTime<Utc>) -> bool {
        if self.start != start {
            return false;
        }
        match self.action {
            AckAction::Dismiss => true,
            AckAction::Snooze { until } => now < until,
        }
    }
}

/// The result of a recompute: the full desired view plus the takeover intent and
/// the instant the view next changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recompute {
    pub state: DisplayState,
    /// Phase label (e.g. "NEXT MEETING", "OVERDUE", "NO MEETINGS").
    pub label: String,
    /// The active meeting's title, or empty in the idle state.
    pub title: String,
    /// The big countdown value (e.g. "1h33m", "45m", "9m07s", "+1m30s"), or
    /// empty in idle.
    pub countdown: String,
    /// A coarse human sub-line (e.g. "in 3 min", "1 min ago"), or empty in idle.
    pub subline: String,
    /// Whether the Dismiss/Snooze buttons should be interactive (takeover+).
    pub show_buttons: bool,
    /// Whether a fullscreen takeover overlay should be active (takeover+).
    pub want_takeover: bool,
    /// The active meeting's occurrence — the target for a Dismiss/Snooze press.
    pub active: Option<AckTarget>,
    /// The earliest instant within the wake ceiling at which any other field
    /// changes, or the ceiling itself when none does.
    pub next_wake: DateTime<Utc>,
}

/// The panel's display settings, replaced wholesale by each accepted `config`
/// snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MeetingSettings {
    /// The countdown shows seconds while the time to or past the start is
    /// strictly below this many minutes. `0` never shows seconds.
    pub show_seconds_below_mins: u32,
}

// Written by hand, not derived: a derived default is `0`, which never shows
// seconds, and both a fresh state and a state stored before settings existed
// take this value.
impl Default for MeetingSettings {
    fn default() -> Self {
        MeetingSettings {
            show_seconds_below_mins: DEFAULT_SHOW_SECONDS_BELOW_MINS,
        }
    }
}

/// Raw `config` snapshot as serde sees it. Unknown fields are ignored (additive
/// external contract); an absent `show_seconds_below_mins` is the default. A
/// negative or fractional value fails `u32` and so the whole body.
///
/// `Serialize` is here for the same reason as on [`RawSnapshot`]: the help
/// generator emits the documented body by serializing one.
#[derive(Deserialize, Serialize)]
pub(crate) struct RawConfig {
    #[serde(default)]
    #[allow(dead_code)]
    pub(crate) v: Option<u32>,
    #[serde(default)]
    pub(crate) show_seconds_below_mins: Option<u32>,
}

/// Raw agenda snapshot as serde sees it. Unknown fields are ignored (additive
/// external contract). `meetings` may be empty (valid idle state).
///
/// `Serialize` is here so the help generator can emit the documented body shape
/// by serializing a placeholder-filled value: the field names in the published
/// doc are then the ones this deserializer accepts, not a second copy of them.
#[derive(Deserialize, Serialize)]
pub(crate) struct RawSnapshot {
    #[serde(default)]
    #[allow(dead_code)]
    pub(crate) v: Option<u32>,
    pub(crate) meetings: Vec<RawMeeting>,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct RawMeeting {
    pub(crate) id: String,
    pub(crate) start: String,
    pub(crate) title: String,
    #[serde(default)]
    #[allow(dead_code)]
    pub(crate) end: Option<String>,
    #[serde(default)]
    pub(crate) escalation: Option<RawEscalation>,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct RawEscalation {
    pub(crate) takeover_secs: i64,
    pub(crate) critical_secs: i64,
    pub(crate) overdue_secs: i64,
}

/// Raw ack as serde sees it. `start` is the acked occurrence; `until` is required
/// for `snooze`, absent for `dismiss`.
#[derive(Deserialize)]
struct RawAck {
    #[serde(default)]
    #[allow(dead_code)]
    v: Option<u32>,
    meeting_id: String,
    action: String,
    #[serde(default)]
    start: Option<String>,
    #[serde(default)]
    until: Option<String>,
}

/// What an ack body turned out to be.
enum AckParse {
    /// A well-formed occurrence-scoped ack.
    Ack(AckTarget, AckAction),
    /// An ack carrying no parseable `start`: it names no occurrence, so it is
    /// dropped and the reason reported as a warning.
    Startless(String),
}

/// Meeting escalation state: the last-good snapshot, the ack map, the display
/// settings, and a page-lifetime fault counter.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct MeetingState {
    meetings: Vec<Meeting>,
    acks: BTreeMap<String, AckRecord>,
    #[serde(default)]
    settings: MeetingSettings,
    faults: u64,
}

impl MeetingState {
    pub fn new() -> Self {
        Self::default()
    }

    /// The number of malformed bodies seen this page lifetime.
    pub fn faults(&self) -> u64 {
        self.faults
    }

    /// The display settings in effect.
    pub fn settings(&self) -> MeetingSettings {
        self.settings
    }

    /// Handle a delivery on the `agenda`, `acks` or `config` port. Rejects a
    /// wrong port (a `ContractViolation`, panic-worthy skew). An envelope whose
    /// body violates the convention returns `IngestOutcome::Malformed` — state
    /// untouched, counter bumped — so one buggy publisher cannot brick the panel.
    pub fn on_message(
        &mut self,
        port: &str,
        envelope: &MessageEnvelope,
        now: DateTime<Utc>,
    ) -> Result<IngestOutcome, ContractViolation> {
        if !is_bound_port(port) {
            return Err(ContractViolation::WrongPort {
                port: port.to_string(),
            });
        }

        let outcome = if port == CONFIG {
            match body_text(envelope).and_then(parse_config) {
                Ok(settings) => {
                    self.settings = settings;
                    IngestOutcome::Accepted { warnings: vec![] }
                }
                Err(reason) => self.fault(envelope, reason),
            }
        } else if port == AGENDA {
            match body_text(envelope).and_then(parse_snapshot) {
                Ok((meetings, warnings)) => {
                    self.meetings = meetings;
                    IngestOutcome::Accepted { warnings }
                }
                Err(reason) => self.fault(envelope, reason),
            }
        } else {
            match body_text(envelope).and_then(parse_ack) {
                Ok(AckParse::Ack(target, action)) => {
                    self.store_ack(&target, action, envelope.publish_ts);
                    IngestOutcome::Accepted { warnings: vec![] }
                }
                // Warn, not error: an ack naming no occurrence is what every
                // body minted before occurrence scoping looks like, and the
                // acks ring replays those on each attach until they age out.
                // Reporting the expected as a fault would flood the error
                // channel the operator watches for real ones.
                Ok(AckParse::Startless(warning)) => IngestOutcome::Accepted {
                    warnings: vec![IngestWarning::warn(warning)],
                },
                Err(reason) => self.fault(envelope, reason),
            }
        };
        self.prune_acks(now);
        Ok(outcome)
    }

    /// Fold one activation window, returning the notes the glue logs at each
    /// one's own level.
    ///
    /// The ports fold differently because they *are* different: `agenda` and
    /// `config` are latest-wins — each snapshot replaces the meeting set or the
    /// settings wholesale, so only the newest new one is applied and a window
    /// carrying more than one is a binding whose `push_depth` exceeds 1 — while
    /// `acks` accumulates, keyed by meeting id, so every new ack matters and one
    /// lost to overflow is a dismissal made on another device that this one will
    /// keep escalating past.
    /// Hence the `dropped` warning on `acks` and none on the latest-wins ports,
    /// where a superseded snapshot passing unserved is coalescing working as
    /// intended.
    ///
    /// The port is checked first, so a window from a port this component does not
    /// bind is the contract violation it is whether or not it happens to carry a
    /// new message — an idle turn must not be the turn that lets the skew through.
    pub fn on_window(
        &mut self,
        window: ActivationWindow<'_>,
        now: DateTime<Utc>,
    ) -> Result<Vec<IngestWarning>, ContractViolation> {
        if !is_bound_port(window.port) {
            return Err(ContractViolation::WrongPort {
                port: window.port.to_string(),
            });
        }
        let mut notes = Vec::new();
        if window.port == AGENDA || window.port == CONFIG {
            if window.new.len() > 1 {
                notes.push(IngestWarning::error(format!(
                    "latest-wins port {:?} presented {} new messages; its binding's push_depth \
                     should be 1 — coalescing to the latest is the subscription's job, not the \
                     component's",
                    window.port,
                    window.new.len(),
                )));
            }
            if let Some(envelope) = window.new.last() {
                notes.extend(self.ingest(window.port, envelope, now)?);
            }
            return Ok(notes);
        }
        if window.dropped > 0 {
            notes.push(IngestWarning::warn(format!(
                "meeting port {:?} dropped {} ack(s); a dismissal or snooze made \
                 elsewhere may keep escalating here until its meeting leaves the \
                 snapshot",
                window.port, window.dropped
            )));
        }
        for envelope in window.new {
            notes.extend(self.ingest(window.port, envelope, now)?);
        }
        Ok(notes)
    }

    /// Fold one delivered envelope, flattening its outcome into log notes.
    fn ingest(
        &mut self,
        port: &str,
        envelope: &MessageEnvelope,
        now: DateTime<Utc>,
    ) -> Result<Vec<IngestWarning>, ContractViolation> {
        Ok(match self.on_message(port, envelope, now)? {
            IngestOutcome::Accepted { warnings } => warnings,
            IngestOutcome::Malformed(report) => {
                vec![IngestWarning::error(report.log_message("meeting body"))]
            }
        })
    }

    /// Apply a Dismiss/Snooze locally (immediately, before the ack echoes back),
    /// stamped with `now` as its publish time. Idempotent with the echoed ack.
    pub fn apply_local_ack(&mut self, target: &AckTarget, action: AckAction, now: DateTime<Utc>) {
        self.store_ack(target, action, now);
        self.prune_acks(now);
    }

    /// Record `report` and bump the counter.
    fn fault(&mut self, envelope: &MessageEnvelope, reason: String) -> IngestOutcome {
        self.faults += 1;
        IngestOutcome::Malformed(FaultReport::new(envelope, reason))
    }

    /// Store an ack, latest-wins per meeting by publish timestamp — an older
    /// replayed ack never overwrites a newer decision. One record per id is
    /// enough: ids are unique within a snapshot, so two occurrences of one id
    /// never coexist as candidates.
    fn store_ack(&mut self, target: &AckTarget, action: AckAction, publish_ts: DateTime<Utc>) {
        let record = AckRecord {
            action,
            start: target.start,
            publish_ts,
        };
        match self.acks.get(&target.meeting_id) {
            Some(existing) if existing.publish_ts >= publish_ts => {}
            _ => {
                self.acks.insert(target.meeting_id.clone(), record);
            }
        }
    }

    /// Drop acks whose occurrence — `(meeting_id, start)` — is absent from the
    /// current snapshot **and** whose publish timestamp is stale (> 24 h before
    /// `now`): the map's bound under a chatty publisher, and what stops an ack for
    /// a daily-reused id from living forever. Staleness is judged on the publish
    /// timestamp, not local receipt, so a reconnect replay of an old ack still
    /// counts as stale.
    fn prune_acks(&mut self, now: DateTime<Utc>) {
        let stale_before = now - Duration::seconds(ACK_STALE_SECS);
        self.acks.retain(|id, record| {
            let current = self
                .meetings
                .iter()
                .any(|m| &m.id == id && m.start == record.start);
            current || record.publish_ts >= stale_before
        });
    }

    /// Whether a meeting is suppressed at `now` by a dismiss or an active snooze
    /// of that same occurrence.
    fn suppressed(&self, meeting: &Meeting, now: DateTime<Utc>) -> bool {
        self.acks
            .get(&meeting.id)
            .is_some_and(|record| record.suppresses(meeting.start, now))
    }

    /// The active meeting at `now`: the earliest-start candidate not superseded by
    /// a later escalating one. Candidates exclude suppressed and retire-capped
    /// meetings.
    fn active(&self, now: DateTime<Utc>) -> Option<&Meeting> {
        let candidates: Vec<&Meeting> = self
            .meetings
            .iter()
            .filter(|m| !self.suppressed(m, now) && !m.past_retire_cap(now))
            .collect();
        candidates
            .iter()
            .copied()
            .filter(|m| {
                // Superseded when a later-starting candidate is already escalating
                // — nearest alarm wins the screen.
                !candidates
                    .iter()
                    .any(|other| other.start > m.start && other.is_escalating(now))
            })
            .min_by_key(|m| m.start)
    }

    /// Compute the full desired view at `now` and the instant it next changes.
    ///
    /// `next_wake` is the earliest instant in `(now, now + ceiling]` whose view
    /// differs from the view at `now`, or the ceiling when none does. Every
    /// clock-driven input to the view is a meeting's `secs_to_start` or a
    /// snooze's `until`, so the only instants that can differ are the ones at
    /// which one of those changes. A wake that fires late renders from its own
    /// clock and aims at the next change after it, so lateness never accumulates.
    pub fn recompute(&self, now: DateTime<Utc>) -> Recompute {
        let ceiling = now
            .checked_add_signed(Duration::milliseconds(WAKE_CEILING_MS))
            .unwrap_or(DateTime::<Utc>::MAX_UTC);
        let view = self.view_at(now, ceiling);
        let now_ms = now.timestamp_millis();
        let ceiling_ms = ceiling.timestamp_millis();
        let mut candidates = Vec::new();
        for meeting in self.meetings.iter().filter(|m| !m.past_retire_cap(now)) {
            push_change_instants(meeting.start, now_ms, ceiling_ms, &mut candidates);
        }
        for record in self.acks.values() {
            if let AckAction::Snooze { until } = record.action {
                let at = ceil_millis(until);
                if at > now_ms && at <= ceiling_ms {
                    candidates.push(at);
                }
            }
        }
        candidates.sort_unstable();
        candidates.dedup();
        let next_wake = candidates
            .into_iter()
            .filter_map(DateTime::from_timestamp_millis)
            .find(|&at| self.view_at(at, ceiling) != view)
            .unwrap_or(ceiling);
        Recompute { next_wake, ..view }
    }

    /// The view at `now`, carrying `next_wake` as given. Two views built with
    /// the same `next_wake` are equal exactly when they show the same panel.
    fn view_at(&self, now: DateTime<Utc>, next_wake: DateTime<Utc>) -> Recompute {
        let Some(meeting) = self.active(now) else {
            return Recompute {
                state: DisplayState::Idle,
                label: "NO MEETINGS".to_string(),
                title: String::new(),
                countdown: String::new(),
                subline: String::new(),
                show_buttons: false,
                want_takeover: false,
                active: None,
                next_wake,
            };
        };
        let phase = meeting.phase(now);
        let state = match phase {
            Phase::Ambient => DisplayState::Ambient,
            Phase::Takeover => DisplayState::Takeover,
            Phase::Critical => DisplayState::Critical,
            Phase::Overdue => DisplayState::Overdue,
        };
        let escalating = !matches!(phase, Phase::Ambient);
        let secs_to_start = (meeting.start - now).num_seconds();
        let threshold = self.settings.show_seconds_below_mins;
        Recompute {
            state,
            label: label_for(phase).to_string(),
            title: meeting.title.clone(),
            countdown: format_countdown(secs_to_start, threshold),
            subline: format_subline(secs_to_start, threshold),
            show_buttons: escalating,
            want_takeover: escalating,
            active: Some(AckTarget {
                meeting_id: meeting.id.clone(),
                start: meeting.start,
            }),
            // TODO(meeting-tick-visibility): a headless (no-layout-slot) meeting
            // wakes every second while its countdown shows seconds even though
            // nothing is drawn. Gating that on visibility is not a plain glue
            // check: a hidden meeting must still fire its takeover request on
            // the boundary, and the request is what makes it visible.
            next_wake,
        }
    }
}

fn is_bound_port(port: &str) -> bool {
    port == AGENDA || port == ACKS || port == CONFIG
}

/// `at` in epoch milliseconds, rounded up to the next whole millisecond.
fn ceil_millis(at: DateTime<Utc>) -> i64 {
    at.timestamp_millis() + i64::from(!at.timestamp_subsec_nanos().is_multiple_of(1_000_000))
}

/// Push every millisecond in `(now_ms, ceiling_ms]` at which a meeting starting
/// at `start` first shows a new `secs_to_start`.
///
/// `secs_to_start` truncates toward zero, so a value `v >= 1` is first taken
/// 1 ms after `start - (v + 1) s`, `0` spans the two seconds around the start
/// and is first taken 1 ms after `start - 1 s`, and `v <= -1` is first taken
/// exactly at `start + |v| s`. The first family is `start + 1 ms - k s` for
/// `k >= 1`, the second `start + j s` for `j >= 1`; a start with a sub-
/// millisecond part rounds down in the first and up in the second, which is the
/// first whole millisecond on the new value in both.
fn push_change_instants(start: DateTime<Utc>, now_ms: i64, ceiling_ms: i64, out: &mut Vec<i64>) {
    let floor = start.timestamp_millis();
    let ceil = ceil_millis(start);
    // Before the start: the smallest `k` (the latest instant) at or before the
    // ceiling, then back in time until the instant is no longer after now.
    let mut k = (floor + 1 - ceiling_ms).div_euclid(1_000);
    if floor + 1 - k * 1_000 > ceiling_ms {
        k += 1;
    }
    k = k.max(1);
    loop {
        let at = floor + 1 - k * 1_000;
        if at <= now_ms {
            break;
        }
        out.push(at);
        k += 1;
    }
    // From the start on: the smallest `j` whose instant is after now, then up
    // in time until the instant passes the ceiling.
    let mut j = ((now_ms - ceil).div_euclid(1_000) + 1).max(1);
    loop {
        let at = ceil + j * 1_000;
        if at > ceiling_ms {
            break;
        }
        out.push(at);
        j += 1;
    }
}

/// The phase label shown above the countdown.
fn label_for(phase: Phase) -> &'static str {
    match phase {
        Phase::Ambient => "NEXT MEETING",
        Phase::Takeover => "STARTING SOON",
        Phase::Critical => "STARTING NOW",
        Phase::Overdue => "OVERDUE",
    }
}

/// The seconds threshold for `show_seconds_below_mins`: seconds show while the
/// time to or past the start is strictly below it.
fn seconds_threshold(show_seconds_below_mins: u32) -> u64 {
    60 * u64::from(show_seconds_below_mins)
}

/// The big countdown value from `secs_to_start` (positive = future). Overdue
/// (past start) carries a leading `+`. Units are spelled out so hours and
/// minutes cannot be confused: `1h33m` or `45m` while the time to or past the
/// start is at or above the threshold, `1h33m07s` or `9m07s` below it. The
/// leading unit is unpadded and the trailing ones two digits.
fn format_countdown(secs_to_start: i64, show_seconds_below_mins: u32) -> String {
    let overdue = secs_to_start < 0;
    let total = secs_to_start.unsigned_abs();
    let hours = total / 3600;
    let minutes = (total % 3600) / 60;
    let seconds = total % 60;
    let with_seconds = total < seconds_threshold(show_seconds_below_mins);
    let body = match (hours > 0, with_seconds) {
        (true, false) => format!("{hours}h{minutes:02}m"),
        (true, true) => format!("{hours}h{minutes:02}m{seconds:02}s"),
        (false, false) => format!("{minutes}m"),
        (false, true) => format!("{minutes}m{seconds:02}s"),
    };
    if overdue { format!("+{body}") } else { body }
}

/// A human sub-line: whole minutes to or from the start. Where the countdown
/// shows minutes only, the count is the countdown's own (truncated), so the two
/// never disagree; where it shows seconds, the count is rounded up, a gloss of
/// the exact value that never reads `in 0 min` before the start. Because the
/// threshold is a whole number of minutes `M`, the two rules give the same `M`
/// either side of it, so the count never rises as the start approaches and
/// never falls once overdue.
fn format_subline(secs_to_start: i64, show_seconds_below_mins: u32) -> String {
    let total = secs_to_start.unsigned_abs();
    let minutes = if total >= seconds_threshold(show_seconds_below_mins) {
        total / 60
    } else {
        total.div_ceil(60)
    };
    if secs_to_start >= 0 {
        format!("in {minutes} min")
    } else {
        format!("{minutes} min ago")
    }
}

/// Parse an RFC3339 timestamp to UTC, or a precise reason string.
fn parse_ts(field: &str, s: &str) -> Result<DateTime<Utc>, String> {
    DateTime::parse_from_rfc3339(s)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|e| format!("invalid {field} {s:?}: {e}"))
}

/// Validate an agenda snapshot into meetings plus per-meeting override warnings
/// (the meeting is kept with defaults), or a precise whole-snapshot fault reason.
/// The body's text; a body that is not text is malformed like one that does
/// not parse.
fn body_text(envelope: &MessageEnvelope) -> Result<&str, String> {
    envelope
        .body
        .as_text()
        .ok_or_else(|| "body is not text".to_string())
}

/// Validate a `config` snapshot into the settings it sets, or a precise fault
/// reason. An absent field takes its default.
fn parse_config(body: &str) -> Result<MeetingSettings, String> {
    let raw: RawConfig =
        serde_json::from_str(body).map_err(|e| format!("unparseable config: {e}"))?;
    let defaults = MeetingSettings::default();
    Ok(MeetingSettings {
        show_seconds_below_mins: raw
            .show_seconds_below_mins
            .unwrap_or(defaults.show_seconds_below_mins),
    })
}

fn parse_snapshot(body: &str) -> Result<(Vec<Meeting>, Vec<IngestWarning>), String> {
    let raw: RawSnapshot =
        serde_json::from_str(body).map_err(|e| format!("unparseable agenda: {e}"))?;
    let mut meetings = Vec::with_capacity(raw.meetings.len());
    let mut warnings = Vec::new();
    for rm in raw.meetings {
        if rm.id.is_empty() {
            return Err("meeting id must be non-empty".to_string());
        }
        if meetings.iter().any(|m: &Meeting| m.id == rm.id) {
            return Err(format!("duplicate meeting id {:?}", rm.id));
        }
        let start = parse_ts("start", &rm.start)?;
        let escalation = match rm.escalation {
            None => Escalation::default(),
            Some(raw) => match validate_escalation(&raw) {
                Some(esc) => esc,
                None => {
                    warnings.push(IngestWarning::error(format!(
                        "meeting {:?} has an invalid escalation override \
                         (takeover_secs={}, critical_secs={}, overdue_secs={}); using defaults",
                        rm.id, raw.takeover_secs, raw.critical_secs, raw.overdue_secs
                    )));
                    Escalation::default()
                }
            },
        };
        meetings.push(Meeting {
            id: rm.id,
            start,
            title: rm.title,
            escalation,
        });
    }
    Ok((meetings, warnings))
}

/// An override is valid only when all three thresholds are ≥ 0,
/// `takeover_secs > critical_secs` (the phase ladder's ordering invariant), and
/// `overdue_secs < RETIRE_AFTER_SECS`. An `overdue_secs` at or beyond the 1 h
/// retire cap would retire the meeting while it is still Critical — the Overdue
/// phase the publisher configured could never manifest — so it is rejected to
/// defaults rather than silently swallowed.
fn validate_escalation(raw: &RawEscalation) -> Option<Escalation> {
    if raw.takeover_secs < 0
        || raw.critical_secs < 0
        || raw.overdue_secs < 0
        || raw.takeover_secs <= raw.critical_secs
        || raw.overdue_secs >= RETIRE_AFTER_SECS
    {
        return None;
    }
    Some(Escalation {
        takeover_secs: raw.takeover_secs,
        critical_secs: raw.critical_secs,
        overdue_secs: raw.overdue_secs,
    })
}

/// Validate an ack into its occurrence and action, or a precise fault reason. An
/// otherwise well-formed ack whose `start` is missing or unparseable names no
/// occurrence and cannot be scoped, so it is reported as `Startless` and dropped
/// rather than faulted — the shape a publisher predating occurrence scoping
/// emits. A bad id or action is still a fault, judged first.
fn parse_ack(body: &str) -> Result<AckParse, String> {
    let raw: RawAck = serde_json::from_str(body).map_err(|e| format!("unparseable ack: {e}"))?;
    if raw.meeting_id.is_empty() {
        return Err("ack meeting_id must be non-empty".to_string());
    }
    let action = match AckKind::parse(&raw.action) {
        Some(AckKind::Dismiss) => AckAction::Dismiss,
        Some(AckKind::Snooze) => {
            let until = raw
                .until
                .as_deref()
                .ok_or_else(|| "snooze ack requires until".to_string())?;
            AckAction::Snooze {
                until: parse_ts("until", until)?,
            }
        }
        None => return Err(format!("unknown ack action {:?}", raw.action)),
    };
    let start = match raw.start.as_deref().map(|s| parse_ts("start", s)) {
        Some(Ok(start)) => start,
        Some(Err(reason)) => {
            return Ok(AckParse::Startless(format!(
                "ack for meeting {:?} dropped: {reason}",
                raw.meeting_id
            )));
        }
        None => {
            return Ok(AckParse::Startless(format!(
                "ack for meeting {:?} dropped: no start, so it names no occurrence",
                raw.meeting_id
            )));
        }
    };
    Ok(AckParse::Ack(
        AckTarget {
            meeting_id: raw.meeting_id,
            start,
        },
        action,
    ))
}

/// Which button a press came from, and the ack vocabulary that press publishes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckKind {
    Dismiss,
    Snooze,
}

impl AckKind {
    /// The whole vocabulary, for the doc generator and round-trip tests.
    pub const ALL: [AckKind; 2] = [AckKind::Dismiss, AckKind::Snooze];

    /// The wire value this button spells, in both a request body's `kind` and an
    /// ack body's `action`.
    pub fn as_str(self) -> &'static str {
        match self {
            AckKind::Dismiss => "dismiss",
            AckKind::Snooze => "snooze",
        }
    }

    /// The kind a wire value names, or `None` for a value outside the vocabulary.
    pub fn parse(s: &str) -> Option<AckKind> {
        AckKind::ALL.into_iter().find(|k| k.as_str() == s)
    }
}

impl AckAction {
    /// The `action` value this decision publishes.
    pub fn as_str(self) -> &'static str {
        self.kind().as_str()
    }

    /// The button this action came from, dropping the snooze deadline.
    pub fn kind(self) -> AckKind {
        match self {
            AckAction::Dismiss => AckKind::Dismiss,
            AckAction::Snooze { .. } => AckKind::Snooze,
        }
    }
}

/// The ack body a Dismiss button publishes for `target`.
pub fn dismiss_body(target: &AckTarget) -> String {
    serde_json::json!({
        "v": 1,
        "meeting_id": target.meeting_id,
        "start": target.start.to_rfc3339(),
        "action": AckAction::Dismiss.as_str(),
    })
    .to_string()
}

/// The ack body a Snooze button publishes for `target`, suppressed until `until`.
pub fn snooze_body(target: &AckTarget, until: DateTime<Utc>) -> String {
    serde_json::json!({
        "v": 1,
        "meeting_id": target.meeting_id,
        "start": target.start.to_rfc3339(),
        "action": AckAction::Snooze { until }.as_str(),
        "until": until.to_rfc3339(),
    })
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    use brenn_surface_test_fixtures::sample_envelope_at;

    fn at(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    /// A one-meeting snapshot body starting at `start`, default thresholds.
    fn snapshot(start: &str, title: &str) -> String {
        serde_json::json!({
            "v": 1,
            "meetings": [{ "id": "m1", "start": start, "title": title }],
        })
        .to_string()
    }

    /// The occurrence a button press would ack.
    fn target(meeting_id: &str, start: &str) -> AckTarget {
        AckTarget {
            meeting_id: meeting_id.to_string(),
            start: at(start),
        }
    }

    /// The active meeting's id at `now`.
    fn active_id(state: &MeetingState, now: DateTime<Utc>) -> Option<String> {
        state.recompute(now).active.map(|t| t.meeting_id)
    }

    fn feed_agenda(state: &mut MeetingState, body: &str, now: DateTime<Utc>) -> IngestOutcome {
        state
            .on_message(
                "agenda",
                &sample_envelope_at(body, "2026-07-12T00:00:00Z"),
                now,
            )
            .unwrap()
    }

    fn feed_ack(
        state: &mut MeetingState,
        body: &str,
        publish_ts: &str,
        now: DateTime<Utc>,
    ) -> IngestOutcome {
        state
            .on_message("acks", &sample_envelope_at(body, publish_ts), now)
            .unwrap()
    }

    #[test]
    fn empty_snapshot_is_idle() {
        let mut state = MeetingState::new();
        feed_agenda(
            &mut state,
            &serde_json::json!({ "v": 1, "meetings": [] }).to_string(),
            at("2026-07-12T15:00:00Z"),
        );
        let view = state.recompute(at("2026-07-12T15:00:00Z"));
        assert_eq!(view.state, DisplayState::Idle);
        assert_eq!(view.active, None);
        assert!(!view.want_takeover);
    }

    #[test]
    fn no_snapshot_ever_is_idle() {
        let state = MeetingState::new();
        assert_eq!(
            state.recompute(at("2026-07-12T15:00:00Z")).state,
            DisplayState::Idle
        );
    }

    #[test]
    fn phase_ladder_thresholds() {
        let mut state = MeetingState::new();
        // Start 15:00; defaults takeover 120 s, critical 60 s, overdue 60 s.
        let now0 = at("2026-07-12T14:00:00Z");
        feed_agenda(
            &mut state,
            &snapshot("2026-07-12T15:00:00Z", "Design"),
            now0,
        );

        // 10 min before: ambient.
        assert_eq!(
            state.recompute(at("2026-07-12T14:50:00Z")).state,
            DisplayState::Ambient
        );
        // 120 s before: just entered takeover (t == start - takeover is takeover).
        assert_eq!(
            state.recompute(at("2026-07-12T14:58:00Z")).state,
            DisplayState::Takeover
        );
        // 90 s before: still takeover.
        assert_eq!(
            state.recompute(at("2026-07-12T14:58:30Z")).state,
            DisplayState::Takeover
        );
        // 60 s before: critical.
        assert_eq!(
            state.recompute(at("2026-07-12T14:59:00Z")).state,
            DisplayState::Critical
        );
        // At start: critical.
        assert_eq!(
            state.recompute(at("2026-07-12T15:00:00Z")).state,
            DisplayState::Critical
        );
        // 59 s after start: still critical (overdue at +60 s).
        assert_eq!(
            state.recompute(at("2026-07-12T15:00:59Z")).state,
            DisplayState::Critical
        );
        // 60 s after start: overdue.
        assert_eq!(
            state.recompute(at("2026-07-12T15:01:00Z")).state,
            DisplayState::Overdue
        );
    }

    #[test]
    fn takeover_wanted_from_takeover_phase_on() {
        let mut state = MeetingState::new();
        feed_agenda(
            &mut state,
            &snapshot("2026-07-12T15:00:00Z", "Design"),
            at("2026-07-12T14:00:00Z"),
        );
        assert!(!state.recompute(at("2026-07-12T14:50:00Z")).want_takeover); // ambient
        assert!(state.recompute(at("2026-07-12T14:58:00Z")).want_takeover); // takeover
        assert!(state.recompute(at("2026-07-12T14:59:30Z")).want_takeover); // critical
        assert!(state.recompute(at("2026-07-12T15:05:00Z")).want_takeover); // overdue
    }

    #[test]
    fn valid_per_meeting_override_applies() {
        let mut state = MeetingState::new();
        let body = serde_json::json!({
            "v": 1,
            "meetings": [{
                "id": "m1", "start": "2026-07-12T15:00:00Z", "title": "Quick",
                "escalation": { "takeover_secs": 30, "critical_secs": 10, "overdue_secs": 20 },
            }],
        })
        .to_string();
        feed_agenda(&mut state, &body, at("2026-07-12T14:59:00Z"));
        // 40 s before: still ambient under a 30 s takeover.
        assert_eq!(
            state.recompute(at("2026-07-12T14:59:20Z")).state,
            DisplayState::Ambient
        );
        // 25 s before: takeover.
        assert_eq!(
            state.recompute(at("2026-07-12T14:59:35Z")).state,
            DisplayState::Takeover
        );
    }

    #[test]
    fn invalid_override_uses_defaults_and_warns_but_keeps_meeting() {
        let mut state = MeetingState::new();
        // takeover_secs <= critical_secs is invalid.
        let body = serde_json::json!({
            "v": 1,
            "meetings": [{
                "id": "m1", "start": "2026-07-12T15:00:00Z", "title": "Bad",
                "escalation": { "takeover_secs": 30, "critical_secs": 60, "overdue_secs": 60 },
            }],
        })
        .to_string();
        let outcome = feed_agenda(&mut state, &body, at("2026-07-12T14:00:00Z"));
        match outcome {
            IngestOutcome::Accepted { warnings } => {
                assert_eq!(warnings.len(), 1);
                assert!(warnings[0].message.contains("invalid escalation"));
                assert_eq!(warnings[0].level, WarningLevel::Error);
            }
            other => panic!("expected accepted-with-warning, got {other:?}"),
        }
        // Meeting kept; default 120 s takeover applies.
        assert_eq!(
            state.recompute(at("2026-07-12T14:58:00Z")).state,
            DisplayState::Takeover
        );
    }

    #[test]
    fn overdue_override_at_or_past_retire_cap_falls_back_to_defaults() {
        let mut state = MeetingState::new();
        // overdue_secs == RETIRE_AFTER_SECS (3600) would retire the meeting while
        // still Critical, so it is rejected to defaults with a warning.
        let body = serde_json::json!({
            "v": 1,
            "meetings": [{
                "id": "m1", "start": "2026-07-12T15:00:00Z", "title": "Long",
                "escalation": { "takeover_secs": 120, "critical_secs": 60, "overdue_secs": 3600 },
            }],
        })
        .to_string();
        let outcome = feed_agenda(&mut state, &body, at("2026-07-12T14:00:00Z"));
        match outcome {
            IngestOutcome::Accepted { warnings } => assert_eq!(warnings.len(), 1),
            other => panic!("expected accepted-with-warning, got {other:?}"),
        }
        // Default 60 s overdue applies: overdue by 15:01:00, well before the cap.
        assert_eq!(
            state.recompute(at("2026-07-12T15:01:00Z")).state,
            DisplayState::Overdue
        );
    }

    #[test]
    fn dismiss_removes_the_meeting() {
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:59:00Z");
        feed_agenda(&mut state, &snapshot("2026-07-12T15:00:00Z", "Design"), now);
        assert_eq!(state.recompute(now).state, DisplayState::Critical);
        feed_ack(
            &mut state,
            &dismiss_body(&target("m1", "2026-07-12T15:00:00Z")),
            "2026-07-12T14:59:01Z",
            now,
        );
        assert_eq!(state.recompute(now).state, DisplayState::Idle);
    }

    #[test]
    fn snooze_suppresses_then_re_enters() {
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:59:00Z"); // 60 s before start
        feed_agenda(&mut state, &snapshot("2026-07-12T15:00:00Z", "Design"), now);
        // Snooze for 5 min → until 15:04:00.
        let until = at("2026-07-12T15:04:00Z");
        feed_ack(
            &mut state,
            &snooze_body(&target("m1", "2026-07-12T15:00:00Z"), until),
            "2026-07-12T14:59:01Z",
            now,
        );
        // Suppressed during the snooze window.
        assert_eq!(
            state.recompute(at("2026-07-12T15:02:00Z")).state,
            DisplayState::Idle
        );
        // After `until` the meeting re-manifests — directly in overdue (started
        // meanwhile).
        assert_eq!(
            state.recompute(at("2026-07-12T15:04:30Z")).state,
            DisplayState::Overdue
        );
    }

    #[test]
    fn local_dismiss_matches_a_received_ack() {
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:59:00Z");
        feed_agenda(&mut state, &snapshot("2026-07-12T15:00:00Z", "Design"), now);
        state.apply_local_ack(
            &target("m1", "2026-07-12T15:00:00Z"),
            AckAction::Dismiss,
            now,
        );
        assert_eq!(state.recompute(now).state, DisplayState::Idle);
    }

    #[test]
    fn later_escalating_meeting_supersedes_an_overdue_one() {
        let mut state = MeetingState::new();
        let body = serde_json::json!({
            "v": 1,
            "meetings": [
                { "id": "early", "start": "2026-07-12T09:00:00Z", "title": "Standup" },
                { "id": "late", "start": "2026-07-12T15:00:00Z", "title": "Review" },
            ],
        })
        .to_string();
        // 09:30 — early is overdue but within the 1 h cap; late is far away.
        let t1 = at("2026-07-12T09:30:00Z");
        feed_agenda(&mut state, &body, t1);
        assert_eq!(active_id(&state, t1).as_deref(), Some("early"));
        // 14:58 — late has entered its takeover window; it supersedes the overdue
        // early one. (early is also past its 1 h cap here, but supersession alone
        // suffices.)
        let t2 = at("2026-07-12T14:58:00Z");
        assert_eq!(active_id(&state, t2).as_deref(), Some("late"));
        assert_eq!(state.recompute(t2).state, DisplayState::Takeover);
    }

    #[test]
    fn overdue_1h_cap_retires_the_meeting() {
        let mut state = MeetingState::new();
        let now0 = at("2026-07-12T15:00:00Z");
        feed_agenda(
            &mut state,
            &snapshot("2026-07-12T15:00:00Z", "Design"),
            now0,
        );
        // 59 min after start: still overdue.
        assert_eq!(
            state.recompute(at("2026-07-12T15:59:00Z")).state,
            DisplayState::Overdue
        );
        // Exactly 1 h after: retired → idle.
        assert_eq!(
            state.recompute(at("2026-07-12T16:00:00Z")).state,
            DisplayState::Idle
        );
    }

    #[test]
    fn earliest_of_two_future_meetings_is_active() {
        let mut state = MeetingState::new();
        let body = serde_json::json!({
            "v": 1,
            "meetings": [
                { "id": "b", "start": "2026-07-12T16:00:00Z", "title": "Later" },
                { "id": "a", "start": "2026-07-12T15:00:00Z", "title": "Sooner" },
            ],
        })
        .to_string();
        let now = at("2026-07-12T13:00:00Z");
        feed_agenda(&mut state, &body, now);
        assert_eq!(active_id(&state, now).as_deref(), Some("a"));
    }

    #[test]
    fn malformed_snapshot_keeps_last_good() {
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:00:00Z");
        feed_agenda(&mut state, &snapshot("2026-07-12T15:00:00Z", "Design"), now);
        // Bad JSON.
        let outcome = feed_agenda(&mut state, "{not json", now);
        assert!(matches!(outcome, IngestOutcome::Malformed(_)));
        assert_eq!(state.faults(), 1);
        // Last-good snapshot survives.
        assert_eq!(
            state.recompute(at("2026-07-12T14:58:00Z")).state,
            DisplayState::Takeover
        );
    }

    #[test]
    fn duplicate_id_is_a_fault() {
        let mut state = MeetingState::new();
        let body = serde_json::json!({
            "v": 1,
            "meetings": [
                { "id": "dup", "start": "2026-07-12T15:00:00Z", "title": "A" },
                { "id": "dup", "start": "2026-07-12T16:00:00Z", "title": "B" },
            ],
        })
        .to_string();
        let outcome = feed_agenda(&mut state, &body, at("2026-07-12T14:00:00Z"));
        match outcome {
            IngestOutcome::Malformed(r) => assert!(r.reason.contains("duplicate")),
            other => panic!("expected malformed, got {other:?}"),
        }
    }

    #[test]
    fn missing_required_field_is_a_fault() {
        let mut state = MeetingState::new();
        // Missing title.
        let body = serde_json::json!({
            "v": 1,
            "meetings": [{ "id": "m1", "start": "2026-07-12T15:00:00Z" }],
        })
        .to_string();
        assert!(matches!(
            feed_agenda(&mut state, &body, at("2026-07-12T14:00:00Z")),
            IngestOutcome::Malformed(_)
        ));
    }

    #[test]
    fn unparseable_start_is_a_fault() {
        let mut state = MeetingState::new();
        let body = serde_json::json!({
            "v": 1,
            "meetings": [{ "id": "m1", "start": "soon", "title": "X" }],
        })
        .to_string();
        assert!(matches!(
            feed_agenda(&mut state, &body, at("2026-07-12T14:00:00Z")),
            IngestOutcome::Malformed(_)
        ));
    }

    #[test]
    fn unknown_snapshot_fields_ignored() {
        let mut state = MeetingState::new();
        let body = serde_json::json!({
            "v": 1,
            "future": "field",
            "meetings": [{
                "id": "m1", "start": "2026-07-12T15:00:00Z", "title": "X", "room": "3B",
            }],
        })
        .to_string();
        assert!(matches!(
            feed_agenda(&mut state, &body, at("2026-07-12T14:00:00Z")),
            IngestOutcome::Accepted { .. }
        ));
    }

    #[test]
    fn malformed_ack_is_a_fault() {
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:00:00Z");
        // snooze without until.
        let body =
            serde_json::json!({ "v": 1, "meeting_id": "m1", "action": "snooze" }).to_string();
        let outcome = feed_ack(&mut state, &body, "2026-07-12T14:00:00Z", now);
        assert!(matches!(outcome, IngestOutcome::Malformed(_)));
        // unknown action.
        let body = serde_json::json!({ "meeting_id": "m1", "action": "poke" }).to_string();
        assert!(matches!(
            feed_ack(&mut state, &body, "2026-07-12T14:00:00Z", now),
            IngestOutcome::Malformed(_)
        ));
    }

    #[test]
    fn ack_before_its_meeting_still_suppresses_when_the_snapshot_arrives() {
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:59:00Z");
        // Ack arrives first (cross-channel replay order).
        feed_ack(
            &mut state,
            &dismiss_body(&target("m1", "2026-07-12T15:00:00Z")),
            "2026-07-12T14:58:00Z",
            now,
        );
        // Then the snapshot naming m1.
        feed_agenda(&mut state, &snapshot("2026-07-12T15:00:00Z", "Design"), now);
        assert_eq!(state.recompute(now).state, DisplayState::Idle);
    }

    #[test]
    fn latest_ack_wins_by_publish_ts() {
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:59:00Z");
        feed_agenda(&mut state, &snapshot("2026-07-12T15:00:00Z", "Design"), now);
        // A newer dismiss, then an older snooze replayed — the dismiss must win.
        feed_ack(
            &mut state,
            &dismiss_body(&target("m1", "2026-07-12T15:00:00Z")),
            "2026-07-12T14:59:10Z",
            now,
        );
        feed_ack(
            &mut state,
            &snooze_body(
                &target("m1", "2026-07-12T15:00:00Z"),
                at("2026-07-12T15:10:00Z"),
            ),
            "2026-07-12T14:59:05Z",
            now,
        );
        assert_eq!(state.recompute(now).state, DisplayState::Idle);
    }

    #[test]
    fn stale_ack_for_absent_meeting_is_pruned() {
        let mut state = MeetingState::new();
        let now = at("2026-07-13T15:00:00Z");
        // A dismiss for a meeting not in any snapshot, published > 24 h ago.
        feed_ack(
            &mut state,
            &dismiss_body(&target("ghost", "2026-07-12T10:30:00Z")),
            "2026-07-12T10:00:00Z",
            now,
        );
        // Now a snapshot with the same id and a fresh start — the stale ghost ack
        // was pruned, so the meeting is not suppressed.
        feed_agenda(&mut state, &snapshot("2026-07-13T15:00:30Z", "Ghost"), now);
        assert_ne!(state.recompute(now).state, DisplayState::Idle);
    }

    #[test]
    fn recent_ack_for_absent_meeting_is_retained() {
        let mut state = MeetingState::new();
        let now = at("2026-07-12T15:00:00Z");
        // A dismiss for a not-yet-seen meeting, published just now.
        feed_ack(
            &mut state,
            &dismiss_body(&target("m1", "2026-07-12T15:00:30Z")),
            "2026-07-12T14:59:00Z",
            now,
        );
        // The snapshot arrives later — the recent ack still suppresses.
        feed_agenda(&mut state, &snapshot("2026-07-12T15:00:30Z", "M"), now);
        assert_eq!(state.recompute(now).state, DisplayState::Idle);
    }

    #[test]
    fn a_reused_id_with_a_new_start_is_not_suppressed_by_the_earlier_dismissal() {
        let mut state = MeetingState::new();
        let day1 = at("2026-07-12T14:59:00Z");
        feed_agenda(
            &mut state,
            &snapshot("2026-07-12T15:00:00Z", "Standup"),
            day1,
        );
        feed_ack(
            &mut state,
            &dismiss_body(&target("m1", "2026-07-12T15:00:00Z")),
            "2026-07-12T14:59:01Z",
            day1,
        );
        assert_eq!(state.recompute(day1).state, DisplayState::Idle);

        // Tomorrow's occurrence of the same id, still inside the 24 h window so the
        // ack is stored — occurrence scoping alone must let the meeting through.
        let day2 = at("2026-07-13T14:58:00Z");
        feed_agenda(
            &mut state,
            &snapshot("2026-07-13T15:00:00Z", "Standup"),
            day2,
        );
        let view = state.recompute(day2);
        assert_eq!(view.state, DisplayState::Takeover);
        assert!(view.want_takeover);
        assert_eq!(active_id(&state, day2).as_deref(), Some("m1"));
    }

    #[test]
    fn the_acked_occurrence_stays_suppressed_across_re_delivery() {
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:59:00Z");
        feed_agenda(&mut state, &snapshot("2026-07-12T15:00:00Z", "Design"), now);
        let body = dismiss_body(&target("m1", "2026-07-12T15:00:00Z"));
        feed_ack(&mut state, &body, "2026-07-12T14:59:01Z", now);
        // The ack channel replays it; the same occurrence stays suppressed.
        feed_ack(&mut state, &body, "2026-07-12T14:59:01Z", now);
        feed_agenda(&mut state, &snapshot("2026-07-12T15:00:00Z", "Design"), now);
        assert_eq!(state.recompute(now).state, DisplayState::Idle);
    }

    #[test]
    fn snooze_is_occurrence_scoped_too() {
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:59:00Z");
        feed_agenda(&mut state, &snapshot("2026-07-12T15:00:00Z", "Design"), now);
        feed_ack(
            &mut state,
            &snooze_body(
                &target("m1", "2026-07-12T15:00:00Z"),
                at("2026-07-12T15:30:00Z"),
            ),
            "2026-07-12T14:59:01Z",
            now,
        );
        assert_eq!(state.recompute(now).state, DisplayState::Idle);
        // The meeting is rescheduled inside the snooze window: a new occurrence, so
        // the snooze does not carry over.
        feed_agenda(&mut state, &snapshot("2026-07-12T15:20:00Z", "Design"), now);
        assert_eq!(state.recompute(now).state, DisplayState::Ambient);
    }

    #[test]
    fn an_ack_without_a_parseable_start_is_dropped_with_a_warning() {
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:59:00Z");
        feed_agenda(&mut state, &snapshot("2026-07-12T15:00:00Z", "Design"), now);

        // No start at all — the shape published before occurrence scoping.
        let body =
            serde_json::json!({ "v": 1, "meeting_id": "m1", "action": "dismiss" }).to_string();
        match feed_ack(&mut state, &body, "2026-07-12T14:59:01Z", now) {
            IngestOutcome::Accepted { warnings } => {
                assert_eq!(warnings.len(), 1);
                assert!(
                    warnings[0].message.contains("no start"),
                    "{}",
                    warnings[0].message
                );
                // Warn, not error: the expected shape of every pre-scoping ack
                // the ring still replays, and the error channel stays clean.
                assert_eq!(warnings[0].level, WarningLevel::Warn);
            }
            other => panic!("expected accepted-with-warning, got {other:?}"),
        }
        // An unparseable start is dropped the same way.
        let body = serde_json::json!({
            "v": 1, "meeting_id": "m1", "start": "soon", "action": "dismiss",
        })
        .to_string();
        match feed_ack(&mut state, &body, "2026-07-12T14:59:02Z", now) {
            IngestOutcome::Accepted { warnings } => {
                assert_eq!(warnings.len(), 1);
                assert!(
                    warnings[0].message.contains("invalid start"),
                    "{}",
                    warnings[0].message
                );
                assert_eq!(warnings[0].level, WarningLevel::Warn);
            }
            other => panic!("expected accepted-with-warning, got {other:?}"),
        }
        // Neither is a publisher fault, and neither suppresses anything.
        assert_eq!(state.faults(), 0);
        assert_eq!(state.recompute(now).state, DisplayState::Critical);
    }

    #[test]
    fn a_newer_ack_evicts_the_earlier_occurrences_dismissal() {
        // The load-bearing simplification of occurrence scoping: acks stay keyed
        // by id, one record each, because two occurrences of one id never coexist
        // as candidates. The cost, pinned here so it is a decision rather than a
        // surprise: dismiss 15:00, watch it move to 16:00, dismiss that too, and
        // the 15:00 dismissal is gone — a move back to 15:00 alarms again.
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:00:00Z");
        feed_agenda(
            &mut state,
            &snapshot("2026-07-12T15:00:00Z", "Standup"),
            now,
        );
        feed_ack(
            &mut state,
            &dismiss_body(&target("m1", "2026-07-12T15:00:00Z")),
            "2026-07-12T14:00:01Z",
            now,
        );
        feed_agenda(
            &mut state,
            &snapshot("2026-07-12T16:00:00Z", "Standup"),
            now,
        );
        feed_ack(
            &mut state,
            &dismiss_body(&target("m1", "2026-07-12T16:00:00Z")),
            "2026-07-12T14:00:02Z",
            now,
        );
        assert_eq!(state.recompute(now).state, DisplayState::Idle);

        // Moved back: the record now names 16:00, so the returning 15:00
        // occurrence is unsuppressed and escalates on its own schedule.
        let back = at("2026-07-12T14:58:00Z");
        feed_agenda(
            &mut state,
            &snapshot("2026-07-12T15:00:00Z", "Standup"),
            back,
        );
        assert_eq!(state.recompute(back).state, DisplayState::Takeover);
    }

    #[test]
    fn an_occurrence_mismatched_ack_ages_out_while_its_id_stays_present() {
        // Inside 24 h the ack survives snapshots of other occurrences: returning to
        // the acked occurrence is still suppressed.
        let mut fresh = MeetingState::new();
        feed_ack(
            &mut fresh,
            &dismiss_body(&target("m1", "2026-07-20T15:00:00Z")),
            "2026-07-12T10:00:00Z",
            at("2026-07-12T10:00:00Z"),
        );
        feed_agenda(
            &mut fresh,
            &snapshot("2026-07-21T15:00:00Z", "Standup"),
            at("2026-07-12T20:00:00Z"),
        );
        feed_agenda(
            &mut fresh,
            &snapshot("2026-07-20T15:00:00Z", "Standup"),
            at("2026-07-12T21:00:00Z"),
        );
        assert_eq!(
            fresh.recompute(at("2026-07-12T21:00:00Z")).state,
            DisplayState::Idle
        );

        // Past 24 h, a snapshot carrying only other occurrences of the same id no
        // longer exempts the ack from the staleness cap.
        let mut aged = MeetingState::new();
        feed_ack(
            &mut aged,
            &dismiss_body(&target("m1", "2026-07-20T15:00:00Z")),
            "2026-07-12T10:00:00Z",
            at("2026-07-12T10:00:00Z"),
        );
        feed_agenda(
            &mut aged,
            &snapshot("2026-07-21T15:00:00Z", "Standup"),
            at("2026-07-13T11:00:00Z"),
        );
        feed_agenda(
            &mut aged,
            &snapshot("2026-07-20T15:00:00Z", "Standup"),
            at("2026-07-13T12:00:00Z"),
        );
        assert_eq!(
            aged.recompute(at("2026-07-13T12:00:00Z")).state,
            DisplayState::Ambient
        );
    }

    #[test]
    fn a_matching_occurrence_ack_is_retained_past_the_stale_cap() {
        let mut state = MeetingState::new();
        feed_agenda(
            &mut state,
            &snapshot("2026-07-20T15:00:00Z", "Standup"),
            at("2026-07-12T10:00:00Z"),
        );
        feed_ack(
            &mut state,
            &dismiss_body(&target("m1", "2026-07-20T15:00:00Z")),
            "2026-07-12T10:00:00Z",
            at("2026-07-12T10:00:00Z"),
        );
        // Two days on, the same occurrence is still in the snapshot: a legitimately
        // long-lived dismissal survives.
        let later = at("2026-07-14T10:00:00Z");
        feed_agenda(
            &mut state,
            &snapshot("2026-07-20T15:00:00Z", "Standup"),
            later,
        );
        assert_eq!(state.recompute(later).state, DisplayState::Idle);
    }

    const DEFAULT_MINS: u32 = DEFAULT_SHOW_SECONDS_BELOW_MINS;

    #[test]
    fn countdown_formatting() {
        for (secs, want) in [
            (5, "0m05s"),
            (120, "2m00s"),
            (599, "9m59s"),
            (600, "10m"),
            (3661, "1h01m"),
            (93 * 3600 + 300, "93h05m"),
            (0, "0m00s"),
            (-90, "+1m30s"),
            (-720, "+12m"),
        ] {
            assert_eq!(format_countdown(secs, DEFAULT_MINS), want, "at {secs} s");
        }
    }

    #[test]
    fn subline_formatting() {
        for (secs, countdown, subline) in [
            (2730, "45m", "in 45 min"),
            (-750, "+12m", "12 min ago"),
            (5580, "1h33m", "in 93 min"),
            (600, "10m", "in 10 min"),
            (599, "9m59s", "in 10 min"),
            (120, "2m00s", "in 2 min"),
            (1, "0m01s", "in 1 min"),
            (-90, "+1m30s", "2 min ago"),
        ] {
            assert_eq!(
                format_countdown(secs, DEFAULT_MINS),
                countdown,
                "at {secs} s"
            );
            assert_eq!(format_subline(secs, DEFAULT_MINS), subline, "at {secs} s");
        }
    }

    #[test]
    fn a_fresh_state_shows_seconds_below_the_default_threshold() {
        let mut state = MeetingState::new();
        assert_eq!(state.settings(), MeetingSettings::default());
        assert_eq!(
            state.settings().show_seconds_below_mins,
            DEFAULT_SHOW_SECONDS_BELOW_MINS
        );
        feed_agenda(
            &mut state,
            &snapshot("2026-07-12T15:00:00Z", "Design"),
            at("2026-07-12T14:00:00Z"),
        );
        assert_eq!(
            state.recompute(at("2026-07-12T14:50:01Z")).countdown,
            "9m59s"
        );
    }

    #[test]
    fn non_default_thresholds() {
        assert_eq!(format_countdown(5, 0), "0m");
        assert_eq!(format_countdown(-30, 0), "+0m");
        assert_eq!(format_subline(5, 0), "in 0 min");
        assert_eq!(format_subline(-30, 0), "0 min ago");

        assert_eq!(format_countdown(3661, 67), "1h01m01s");
        assert_eq!(format_countdown(4020, 67), "1h07m");
        assert_eq!(format_subline(4020, 67), "in 67 min");
        assert_eq!(format_countdown(4019, 67), "1h06m59s");
        assert_eq!(format_subline(4019, 67), "in 67 min");

        assert_eq!(format_countdown(5, u32::MAX), "0m05s");
        assert_eq!(format_countdown(93 * 3600, u32::MAX), "93h00m00s");
    }

    fn subline_minutes(secs_to_start: i64, mins: u32) -> u64 {
        format_subline(secs_to_start, mins)
            .split(' ')
            .find_map(|word| word.parse().ok())
            .expect("a sub-line carries its minute count")
    }

    #[test]
    fn the_subline_is_monotone_at_every_threshold() {
        for mins in 0..=120 {
            for secs in -7300..=7300_i64 {
                let here = subline_minutes(secs, mins);
                let next = subline_minutes(secs - 1, mins);
                if secs >= 1 {
                    assert!(
                        next <= here,
                        "threshold {mins}: {secs} s → {here}, then {next}"
                    );
                } else if secs <= -1 {
                    assert!(
                        next >= here,
                        "threshold {mins}: {secs} s → {here}, then {next}"
                    );
                }
            }
        }
        for (secs, countdown, subline) in [
            (120, "2m", "in 2 min"),
            (119, "1m59s", "in 2 min"),
            (-119, "+1m59s", "2 min ago"),
            (-120, "+2m", "2 min ago"),
        ] {
            assert_eq!(format_countdown(secs, 2), countdown, "at {secs} s");
            assert_eq!(format_subline(secs, 2), subline, "at {secs} s");
        }
    }

    // ── The wake schedule ───────────────────────────────────────────────────

    /// A state holding the one-meeting snapshot starting at `start`.
    fn with_meeting(start: &str) -> MeetingState {
        let mut state = MeetingState::new();
        feed_agenda(
            &mut state,
            &snapshot(start, "Design"),
            at("2026-07-12T00:00:00Z"),
        );
        state
    }

    #[test]
    fn with_seconds_shown_the_wake_lands_just_past_the_next_whole_second() {
        let state = with_meeting("2026-07-12T15:00:00Z");
        // 5 m 30.250 s before the start.
        let view = state.recompute(at("2026-07-12T14:54:29.750Z"));
        assert_eq!(view.countdown, "5m30s");
        assert_eq!(view.next_wake, at("2026-07-12T14:54:30.001Z"));
        assert_eq!(state.recompute(view.next_wake).countdown, "5m29s");
    }

    #[test]
    fn a_late_activation_keeps_the_phase() {
        let state = with_meeting("2026-07-12T15:00:00Z");
        // Aimed at 14:54:30.001, released 400 ms late.
        let view = state.recompute(at("2026-07-12T14:54:30.401Z"));
        assert_eq!(view.countdown, "5m29s");
        assert_eq!(view.next_wake, at("2026-07-12T14:54:31.001Z"));
    }

    #[test]
    fn an_early_fire_re_aims_at_the_same_instant() {
        let state = with_meeting("2026-07-12T15:00:00Z");
        let aimed = state.recompute(at("2026-07-12T14:54:29.750Z")).next_wake;
        let early = state.recompute(at("2026-07-12T14:54:29.900Z"));
        assert_eq!(early.countdown, "5m30s");
        assert_eq!(early.next_wake, aimed);
    }

    #[test]
    fn with_minutes_shown_the_wake_is_the_minute_change() {
        let state = with_meeting("2026-07-12T15:00:00Z");
        // 30 m 20 s out: the countdown reads 30m until 30 m 0 s.
        let now = at("2026-07-12T14:29:40Z");
        let view = state.recompute(now);
        assert_eq!(
            (view.countdown.as_str(), view.subline.as_str()),
            ("30m", "in 30 min")
        );
        assert_eq!(view.next_wake, at("2026-07-12T14:30:00.001Z"));
        let there = state.recompute(view.next_wake);
        assert_eq!(
            (there.countdown.as_str(), there.subline.as_str()),
            ("29m", "in 29 min")
        );
        // Both changed at that instant, not a second later.
        let before = state.recompute(at("2026-07-12T14:30:00Z"));
        assert_eq!(
            (before.countdown.as_str(), before.subline.as_str()),
            ("30m", "in 30 min")
        );
    }

    #[test]
    fn a_takeover_outside_the_seconds_window_wakes_on_its_second() {
        let mut state = MeetingState::new();
        let body = serde_json::json!({
            "v": 1,
            "meetings": [{
                "id": "m1", "start": "2026-07-12T15:00:00Z", "title": "Long lead",
                "escalation": { "takeover_secs": 900, "critical_secs": 60, "overdue_secs": 60 },
            }],
        })
        .to_string();
        feed_agenda(&mut state, &body, at("2026-07-12T14:00:00Z"));
        // 15 m 20 s out: ambient, showing 15m.
        let view = state.recompute(at("2026-07-12T14:44:40Z"));
        assert_eq!(view.state, DisplayState::Ambient);
        // The phase compares whole seconds, so it turns as `secs_to_start` reaches 900.
        assert_eq!(view.next_wake, at("2026-07-12T14:44:59.001Z"));
        let there = state.recompute(view.next_wake);
        assert!(there.want_takeover);
        assert_eq!(there.state, DisplayState::Takeover);
        assert_eq!(there.countdown, "15m");
    }

    #[test]
    fn a_later_meeting_escalating_supersedes_on_its_instant() {
        let mut state = MeetingState::new();
        let body = serde_json::json!({
            "v": 1,
            "meetings": [
                { "id": "early", "start": "2026-07-12T14:30:00Z", "title": "Standup" },
                { "id": "late", "start": "2026-07-12T15:00:00Z", "title": "Review" },
            ],
        })
        .to_string();
        feed_agenda(&mut state, &body, at("2026-07-12T14:00:00Z"));
        // early is overdue and shows minutes; late enters takeover at 120 s.
        let now = at("2026-07-12T14:57:30Z");
        let view = state.recompute(now);
        assert_eq!(view.active.unwrap().meeting_id, "early");
        assert_eq!(view.next_wake, at("2026-07-12T14:57:59.001Z"));
        let there = state.recompute(view.next_wake);
        assert_eq!(there.active.unwrap().meeting_id, "late");
        assert_eq!(there.state, DisplayState::Takeover);
    }

    #[test]
    fn a_snooze_expiry_is_the_wake_when_idle() {
        let mut state = with_meeting("2026-07-12T15:00:00Z");
        let now = at("2026-07-12T14:59:00Z");
        state.apply_local_ack(
            &target("m1", "2026-07-12T15:00:00Z"),
            AckAction::Snooze {
                until: at("2026-07-12T14:59:42.5Z"),
            },
            now,
        );
        let view = state.recompute(at("2026-07-12T14:59:20Z"));
        assert_eq!(view.state, DisplayState::Idle);
        assert_eq!(view.next_wake, at("2026-07-12T14:59:42.5Z"));
        assert_ne!(state.recompute(view.next_wake).state, DisplayState::Idle);
    }

    #[test]
    fn idle_with_nothing_pending_wakes_at_the_ceiling() {
        let state = MeetingState::new();
        let now = at("2026-07-12T14:50:00.123Z");
        assert_eq!(
            state.recompute(now).next_wake,
            at("2026-07-12T14:51:00.123Z")
        );
        // A meeting a day away wakes on its own minute, not the wall clock's.
        let far = with_meeting("2026-07-13T15:00:00.500Z");
        let view = far.recompute(at("2026-07-12T14:50:00Z"));
        assert_eq!(view.countdown, "24h10m");
        assert_eq!(view.next_wake, at("2026-07-12T14:50:00.501Z"));
    }

    #[test]
    fn the_retire_cap_is_the_wake() {
        let state = with_meeting("2026-07-12T15:00:00Z");
        let view = state.recompute(at("2026-07-12T15:59:30Z"));
        assert_eq!(view.countdown, "+59m");
        assert_eq!(view.next_wake, at("2026-07-12T16:00:00Z"));
        assert_eq!(state.recompute(view.next_wake).state, DisplayState::Idle);
    }

    #[test]
    fn overdue_at_the_threshold_edge() {
        let state = with_meeting("2026-07-12T15:00:00Z");
        // −599 s: seconds shown, the wake is the next start-relative second.
        let view = state.recompute(at("2026-07-12T15:09:59Z"));
        assert_eq!(view.countdown, "+9m59s");
        assert_eq!(view.next_wake, at("2026-07-12T15:10:00Z"));
        // −600 s: minutes shown, the wake is the next minute change.
        let view = state.recompute(view.next_wake);
        assert_eq!(view.countdown, "+10m");
        assert_eq!(view.subline, "10 min ago");
        assert_eq!(view.next_wake, at("2026-07-12T15:11:00Z"));
    }

    #[test]
    fn overdue_wakes_land_exactly_on_start_relative_seconds() {
        let state = with_meeting("2026-07-12T15:00:00.250Z");
        let mut now = at("2026-07-12T15:00:03.900Z");
        for want in [
            "2026-07-12T15:00:04.250Z",
            "2026-07-12T15:00:05.250Z",
            "2026-07-12T15:00:06.250Z",
        ] {
            now = state.recompute(now).next_wake;
            assert_eq!(now, at(want));
        }
    }

    #[test]
    fn the_start_second_spans_two_wall_seconds() {
        // `secs_to_start` truncates toward zero, so 0 runs from 1 ms past
        // start − 1 s to just before start + 1 s.
        let state = with_meeting("2026-07-12T15:00:00Z");
        let view = state.recompute(at("2026-07-12T14:59:58.500Z"));
        assert_eq!(view.countdown, "0m01s");
        assert_eq!(view.next_wake, at("2026-07-12T14:59:59.001Z"));
        let view = state.recompute(view.next_wake);
        assert_eq!(view.countdown, "0m00s");
        assert_eq!(view.next_wake, at("2026-07-12T15:00:01Z"));
        assert_eq!(state.recompute(view.next_wake).countdown, "+0m01s");
    }

    #[test]
    fn a_sub_millisecond_start_wakes_on_the_first_whole_millisecond_of_each_value() {
        let state = with_meeting("2026-07-12T15:00:00.000500Z");
        // Before the start the change instant rounds down: 329 is first read
        // 0.5 ms past 14:54:30.000, so 14:54:30.001 is its first whole ms.
        let view = state.recompute(at("2026-07-12T14:54:29.750Z"));
        assert_eq!(view.countdown, "5m30s");
        assert_eq!(view.next_wake, at("2026-07-12T14:54:30.001Z"));
        assert_eq!(
            state.recompute(at("2026-07-12T14:54:30Z")).countdown,
            "5m30s"
        );
        assert_eq!(state.recompute(view.next_wake).countdown, "5m29s");
        // From the start on it rounds up: −4 is first read at 15:00:04.0005.
        let view = state.recompute(at("2026-07-12T15:00:03.900Z"));
        assert_eq!(view.countdown, "+0m03s");
        assert_eq!(view.next_wake, at("2026-07-12T15:00:04.001Z"));
        assert_eq!(
            state.recompute(at("2026-07-12T15:00:04Z")).countdown,
            "+0m03s"
        );
        assert_eq!(state.recompute(view.next_wake).countdown, "+0m04s");
    }

    #[test]
    fn a_sub_millisecond_snooze_expiry_wakes_on_its_first_whole_millisecond() {
        let mut state = with_meeting("2026-07-12T15:00:00Z");
        state.apply_local_ack(
            &target("m1", "2026-07-12T15:00:00Z"),
            AckAction::Snooze {
                until: at("2026-07-12T14:59:42.500300Z"),
            },
            at("2026-07-12T14:59:00Z"),
        );
        let view = state.recompute(at("2026-07-12T14:59:20Z"));
        assert_eq!(view.state, DisplayState::Idle);
        assert_eq!(view.next_wake, at("2026-07-12T14:59:42.501Z"));
        assert_eq!(
            state.recompute(at("2026-07-12T14:59:42.500Z")).state,
            DisplayState::Idle
        );
        assert_ne!(state.recompute(view.next_wake).state, DisplayState::Idle);
    }

    fn feed_config(state: &mut MeetingState, body: &str) -> IngestOutcome {
        state
            .on_message(
                "config",
                &sample_envelope_at(body, "2026-07-12T00:00:00Z"),
                at("2026-07-12T14:00:00Z"),
            )
            .unwrap()
    }

    #[test]
    fn a_config_snapshot_changes_the_format() {
        let mut state = with_meeting("2026-07-12T15:00:00Z");
        let now = at("2026-07-12T14:45:30Z");
        assert_eq!(state.recompute(now).countdown, "14m");
        let outcome = feed_config(&mut state, r#"{"v":1,"show_seconds_below_mins":20}"#);
        assert_eq!(outcome, IngestOutcome::Accepted { warnings: vec![] });
        assert_eq!(state.recompute(now).countdown, "14m30s");
    }

    #[test]
    fn an_absent_field_restores_the_default() {
        let mut state = MeetingState::new();
        feed_config(&mut state, r#"{"show_seconds_below_mins":0}"#);
        assert_eq!(state.settings().show_seconds_below_mins, 0);
        let outcome = feed_config(&mut state, r#"{"v":1,"future":"field"}"#);
        assert_eq!(outcome, IngestOutcome::Accepted { warnings: vec![] });
        assert_eq!(state.settings(), MeetingSettings::default());
    }

    #[test]
    fn a_malformed_config_faults_and_keeps_the_setting() {
        let mut state = MeetingState::new();
        feed_config(&mut state, r#"{"show_seconds_below_mins":3}"#);
        for bad in [
            r#"{"show_seconds_below_mins":-1}"#,
            r#"{"show_seconds_below_mins":2.5}"#,
            r#"{"show_seconds_below_mins":"5"}"#,
            "not json",
        ] {
            assert!(
                matches!(feed_config(&mut state, bad), IngestOutcome::Malformed(_)),
                "{bad} is accepted"
            );
        }
        let mut envelope = sample_envelope_at("", "2026-07-12T00:00:00Z");
        envelope.body = brenn_envelope::MessageBody::from_parts(
            Some("application/octet-stream"),
            br#"{"show_seconds_below_mins":7}"#,
        )
        .expect("a binary body builds");
        assert!(matches!(
            state.on_message("config", &envelope, at("2026-07-12T14:00:00Z")),
            Ok(IngestOutcome::Malformed(_))
        ));
        assert_eq!(state.faults(), 5);
        assert_eq!(state.settings().show_seconds_below_mins, 3);
    }

    #[test]
    fn a_config_window_with_two_new_messages_notes_the_push_depth() {
        let mut state = MeetingState::new();
        let notes = state
            .on_window(
                window(
                    "config",
                    &new_envelopes(&[
                        r#"{"show_seconds_below_mins":1}"#.to_string(),
                        r#"{"show_seconds_below_mins":2}"#.to_string(),
                    ]),
                ),
                at("2026-07-12T14:00:00Z"),
            )
            .expect("the config port satisfies the contract");
        match notes.as_slice() {
            [note] => {
                assert_eq!(note.level, WarningLevel::Error);
                assert!(note.message.contains("\"config\""), "{}", note.message);
                assert!(note.message.contains("push_depth"), "{}", note.message);
            }
            other => panic!("expected one misconfiguration note, got {other:?}"),
        }
        assert_eq!(state.settings().show_seconds_below_mins, 2);
    }

    #[test]
    fn the_setting_survives_a_state_round_trip() {
        let mut state = MeetingState::new();
        feed_config(&mut state, r#"{"show_seconds_below_mins":42}"#);
        let stored = serde_json::to_string(&state).expect("the state serializes");
        let back: MeetingState = serde_json::from_str(&stored).expect("and reads back");
        assert_eq!(back.settings().show_seconds_below_mins, 42);
    }

    #[test]
    fn a_state_stored_without_settings_reads_back_at_the_default() {
        let stored = r#"{"meetings":[],"acks":{},"faults":0}"#;
        let back: MeetingState = serde_json::from_str(stored).expect("an older state reads");
        assert_eq!(back.settings().show_seconds_below_mins, 10);
    }

    #[test]
    fn wrong_port_is_a_contract_violation() {
        let mut state = MeetingState::new();
        assert_eq!(
            state.on_message(
                "messages",
                &sample_envelope_at(
                    &snapshot("2026-07-12T15:00:00Z", "X"),
                    "2026-07-12T00:00:00Z"
                ),
                at("2026-07-12T14:00:00Z"),
            ),
            Err(ContractViolation::WrongPort {
                port: "messages".to_string()
            })
        );
    }

    #[test]
    fn a_non_text_body_is_a_publisher_fault() {
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:00:00Z");
        feed_agenda(
            &mut state,
            &snapshot("2026-07-12T15:00:00Z", "Standup"),
            now,
        );
        let mut envelope = sample_envelope_at("", "2026-07-12T00:00:00Z");
        envelope.body = brenn_envelope::MessageBody::from_parts(
            Some("application/octet-stream"),
            snapshot("2026-07-12T16:00:00Z", "Other").as_bytes(),
        )
        .expect("a binary body builds");
        assert!(matches!(
            state.on_message("agenda", &envelope, now),
            Ok(IngestOutcome::Malformed(_))
        ));
        assert_eq!(state.faults(), 1);
        assert_eq!(active_id(&state, now), Some("m1".to_string()));
    }

    // ── The activation-window fold ──────────────────────────────────────────

    /// The delivered envelope for each of `bodies` — a window's new entries.
    fn new_envelopes(bodies: &[String]) -> Vec<MessageEnvelope> {
        bodies
            .iter()
            .map(|body| sample_envelope_at(body, "2026-07-12T00:00:00Z"))
            .collect()
    }

    /// A window on `port` carrying `new` and no drops.
    fn window<'a>(port: &'a str, new: &'a [MessageEnvelope]) -> ActivationWindow<'a> {
        ActivationWindow {
            port,
            new,
            dropped: 0,
        }
    }

    /// A dismiss ack body for one occurrence.
    fn ack_body(meeting_id: &str, start: &str) -> String {
        serde_json::json!({
            "v": 1, "meeting_id": meeting_id, "action": "dismiss", "start": start,
        })
        .to_string()
    }

    #[test]
    fn an_agenda_window_applies_only_the_newest_snapshot() {
        // A snapshot is the whole meeting set, so the older two are already
        // superseded on arrival: applying them is two discarded replacements of
        // the same state. The window carrying three of them is itself the
        // evidence that the binding's push_depth is not 1.
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:00:00Z");
        let notes = state
            .on_window(
                window(
                    "agenda",
                    &new_envelopes(&[
                        snapshot("2026-07-12T15:00:00Z", "First"),
                        snapshot("2026-07-12T16:00:00Z", "Second"),
                        snapshot("2026-07-12T17:00:00Z", "Third"),
                    ]),
                ),
                now,
            )
            .expect("the agenda port satisfies the contract");
        match notes.as_slice() {
            [note] => {
                assert_eq!(note.level, WarningLevel::Error);
                assert!(note.message.contains("\"agenda\""), "{}", note.message);
                assert!(note.message.contains('3'), "{}", note.message);
                assert!(note.message.contains("push_depth"), "{}", note.message);
            }
            other => panic!("expected one misconfiguration note, got {other:?}"),
        }
        assert_eq!(state.recompute(now).title, "Third");
    }

    #[test]
    fn a_single_new_snapshot_is_applied_silently() {
        // The healthy shape under `push_depth = 1`: one new snapshot. Applied,
        // with nothing reported.
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:00:00Z");
        let notes = state
            .on_window(
                window(
                    "agenda",
                    &new_envelopes(&[snapshot("2026-07-12T16:00:00Z", "Current")]),
                ),
                now,
            )
            .expect("the agenda port satisfies the contract");
        assert_eq!(notes, Vec::new());
        assert_eq!(state.recompute(now).title, "Current");
    }

    #[test]
    fn a_malformed_newest_snapshot_keeps_last_good_over_a_valid_older_one() {
        // Take-latest applies the newest and only the newest: an older valid
        // snapshot in the same window is not a fallback, because showing a
        // superseded agenda as current is the worse failure.
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:00:00Z");
        feed_agenda(&mut state, &snapshot("2026-07-12T15:00:00Z", "Good"), now);
        let notes = state
            .on_window(
                window(
                    "agenda",
                    &new_envelopes(&[
                        snapshot("2026-07-12T16:00:00Z", "Older"),
                        "{ not a snapshot }".to_string(),
                    ]),
                ),
                now,
            )
            .expect("the agenda port satisfies the contract");
        assert_eq!(notes.len(), 2, "{notes:?}");
        assert!(notes.iter().all(|n| n.level == WarningLevel::Error));
        assert!(notes[1].message.contains("malformed meeting body"));
        assert_eq!(state.faults(), 1);
        assert_eq!(state.recompute(now).title, "Good");
    }

    #[test]
    fn a_dropped_snapshot_is_not_reported() {
        // Coalescing on a retained latest-wins channel is the subscription
        // doing its job: the snapshot that passed the position unserved is one
        // this very window supersedes.
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:00:00Z");
        let new = new_envelopes(&[snapshot("2026-07-12T15:00:00Z", "Only")]);
        let notes = state
            .on_window(
                ActivationWindow {
                    port: "agenda",
                    new: &new,
                    dropped: 4,
                },
                now,
            )
            .expect("the agenda port satisfies the contract");
        assert_eq!(notes, Vec::new());
    }

    #[test]
    fn an_acks_window_folds_every_new_ack() {
        // Acks accumulate per meeting id, so two acks for two meetings in one
        // window are two distinct facts and both must land — this is the port
        // where latest-wins would silently lose a dismissal.
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:00:00Z");
        let body = serde_json::json!({
            "v": 1,
            "meetings": [
                { "id": "m1", "start": "2026-07-12T15:00:00Z", "title": "One" },
                { "id": "m2", "start": "2026-07-12T16:00:00Z", "title": "Two" },
            ],
        })
        .to_string();
        feed_agenda(&mut state, &body, now);
        assert_eq!(active_id(&state, now).as_deref(), Some("m1"));

        let notes = state
            .on_window(
                window(
                    "acks",
                    &new_envelopes(&[
                        ack_body("m1", "2026-07-12T15:00:00Z"),
                        ack_body("m2", "2026-07-12T16:00:00Z"),
                    ]),
                ),
                now,
            )
            .expect("the acks port satisfies the contract");
        assert_eq!(notes, Vec::new());
        // Both dismissals landed: nothing is left to escalate.
        assert_eq!(active_id(&state, now), None);
    }

    #[test]
    fn a_dropped_ack_is_reported() {
        // The one port where a message passing unserved is a real loss: an ack
        // is a decision made on another device, and nothing later restates it,
        // so the meeting keeps escalating here with no other evidence.
        let mut state = MeetingState::new();
        let now = at("2026-07-12T14:00:00Z");
        let new = new_envelopes(&[ack_body("m1", "2026-07-12T15:00:00Z")]);
        let notes = state
            .on_window(
                ActivationWindow {
                    port: "acks",
                    new: &new,
                    dropped: 2,
                },
                now,
            )
            .expect("the acks port satisfies the contract");
        match notes.as_slice() {
            [note] => {
                assert_eq!(note.level, WarningLevel::Warn);
                assert!(note.message.contains("dropped 2 ack"), "{}", note.message);
            }
            other => panic!("expected one dropped-ack warning, got {other:?}"),
        }
    }

    #[test]
    fn a_window_on_a_wrong_port_is_a_contract_violation() {
        let mut state = MeetingState::new();
        assert_eq!(
            state.on_window(
                window(
                    "messages",
                    &new_envelopes(&[snapshot("2026-07-12T15:00:00Z", "X")]),
                ),
                at("2026-07-12T14:00:00Z"),
            ),
            Err(ContractViolation::WrongPort {
                port: "messages".to_string()
            })
        );
    }

    #[test]
    fn a_wrong_port_window_carrying_nothing_new_is_still_a_contract_violation() {
        // The port is the contract, not the traffic on it. A window routed here
        // from a port this component does not bind is skew whichever turn it
        // lands on, and most turns are idle ones: a check that only fires when
        // the window happens to carry a new message is a check that lets the
        // skew through until it does.
        let mut state = MeetingState::new();
        assert_eq!(
            state.on_window(window("messages", &[]), at("2026-07-12T14:00:00Z"),),
            Err(ContractViolation::WrongPort {
                port: "messages".to_string()
            })
        );
    }

    /// [`ESCALATION_LADDER`] must hold every state except `Idle`: it is what the
    /// help generator publishes as the escalation order, so a rung missing from
    /// it is a rung missing from the doc. The walk is a declaration chain rather
    /// than a literal list, which buys a compile error *at the match below* when
    /// a `DisplayState` variant is added — no more: the arm you write must link
    /// the new variant into the chain, because an arm that merely `break`s
    /// compiles and leaves the walk never reaching it, and this check then
    /// passes with the rung absent from both the chain and the ladder. Stable
    /// Rust cannot enumerate variants, so that step is on the author; the match
    /// is where the compiler asks for it.
    #[test]
    fn the_escalation_ladder_is_every_non_idle_state() {
        let rungs: Vec<&str> = ESCALATION_LADDER
            .iter()
            .map(|state| state.as_wire_str())
            .collect();
        assert!(!rungs.contains(&DisplayState::Idle.as_wire_str()));
        let mut sorted = rungs.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), rungs.len(), "duplicate rung in the ladder");

        let mut state = DisplayState::Idle;
        loop {
            let next = match state {
                DisplayState::Idle => DisplayState::Ambient,
                DisplayState::Ambient => DisplayState::Takeover,
                DisplayState::Takeover => DisplayState::Critical,
                DisplayState::Critical => DisplayState::Overdue,
                DisplayState::Overdue => break,
            };
            assert!(
                rungs.contains(&next.as_wire_str()),
                "state {} is not on the escalation ladder",
                next.as_wire_str()
            );
            state = next;
        }
    }

    /// The ack kind declared after `kind`, or `None` for the last one.
    ///
    /// The one enumeration of the variants that does not read [`AckKind::ALL`], so
    /// it can be used to check it. What the exhaustive match buys is a compile
    /// error *at this site* when a variant is added — no more: the arm you write
    /// must link the new variant into the chain, because an arm that merely
    /// terminates it compiles and leaves the walk never reaching the new kind, and
    /// the check below then passes with it missing from both. Stable Rust cannot
    /// enumerate variants, so that step is on the author; this chain is where the
    /// compiler asks for it.
    fn next_ack_kind(kind: AckKind) -> Option<AckKind> {
        match kind {
            AckKind::Dismiss => Some(AckKind::Snooze),
            AckKind::Snooze => None,
        }
    }

    /// `ALL` must list every variant exactly once: it is the accepted vocabulary
    /// (`parse` searches it), the published one, and the iteration order for
    /// every other test — so a gap here is a silent gap everywhere.
    #[test]
    fn ack_kind_all_lists_every_declared_kind_exactly_once() {
        let declared: Vec<AckKind> =
            std::iter::successors(Some(AckKind::Dismiss), |kind| next_ack_kind(*kind)).collect();
        for kind in &declared {
            let count = AckKind::ALL.iter().filter(|k| *k == kind).count();
            assert_eq!(
                count,
                1,
                "AckKind::ALL must list {} exactly once, found it {count} times",
                kind.as_str()
            );
        }
        assert_eq!(
            AckKind::ALL.len(),
            declared.len(),
            "AckKind::ALL holds a kind the declaration chain does not"
        );
    }

    /// Every action in the published vocabulary round-trips through both parsers,
    /// and one outside it is rejected by both — the doc vocabulary and the
    /// accepted vocabulary are provably the same set.
    #[test]
    fn the_ack_vocabulary_round_trips_through_both_parsers() {
        let start = at("2026-07-12T15:00:00Z");
        let until = at("2026-07-12T15:05:00Z");
        for kind in AckKind::ALL {
            assert_eq!(AckKind::parse(kind.as_str()), Some(kind));
            let body = match kind {
                AckKind::Dismiss => dismiss_body(&target("m1", "2026-07-12T15:00:00Z")),
                AckKind::Snooze => snooze_body(&target("m1", "2026-07-12T15:00:00Z"), until),
            };
            let parsed = parse_ack(&body).expect("a minted ack body parses");
            let AckParse::Ack(got_target, action) = parsed else {
                panic!("a minted ack body names its occurrence");
            };
            assert_eq!(got_target.start, start);
            assert_eq!(action.kind(), kind);
            assert_eq!(action.as_str(), kind.as_str());
        }
        assert_eq!(AckKind::parse("postpone"), None);
        let bogus = serde_json::json!({
            "v": 1, "meeting_id": "m1", "start": start.to_rfc3339(), "action": "postpone",
        })
        .to_string();
        assert!(parse_ack(&bogus).is_err());
    }

    /// The malformed-body log line, pinned where it is spelled.
    ///
    /// The spelling is duplicated across the surface components on purpose and
    /// for now (`TODO(surface-fault-report)`), so each copy carries its own
    /// assertion: an operator greps one vocabulary, and a copy that drifts
    /// silently drops its kind out of that grep.
    #[test]
    fn the_fault_line_names_the_publisher_the_message_and_the_context() {
        let envelope = sample_envelope_at("{}", "2026-07-12T00:00:00Z");
        let line =
            FaultReport::new(&envelope, "trailing garbage".to_string()).log_message("meeting body");
        assert!(line.contains("malformed meeting body"), "{line}");
        assert!(line.contains(&envelope.channel), "{line}");
        assert!(line.contains(&envelope.sender), "{line}");
        assert!(line.contains(&envelope.message_id.to_string()), "{line}");
        assert!(line.contains("trailing garbage"), "{line}");
    }
}
