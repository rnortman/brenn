use super::*;
use brenn_surface_wire::{SurfaceStateInstance, ToastSource};
use serde_json::json;

/// The clock reading the folds are given where no test reads elapsed time.
const NOW: u64 = 1_000;

fn core() -> ShellCore {
    let mut core = ShellCore::new();
    core.set_self_instance("shell".to_string());
    core
}

/// A surface-state body with the given (instance, state) rows, each of kind
/// `k-<instance>`.
fn surface_state(rows: &[(&str, InstanceState)]) -> String {
    let body = SurfaceStateBody {
        v: CONTROL_PLANE_VERSION,
        instances: rows
            .iter()
            .map(|(instance, state)| SurfaceStateInstance {
                instance: (*instance).to_string(),
                kind: format!("k-{instance}"),
                state: *state,
                reason: None,
            })
            .collect(),
    };
    serde_json::to_string(&body).unwrap()
}

/// Put mounted p1, p2 and p3 on the roster.
fn seed_three(core: &mut ShellCore) {
    core.fold(
        Plane::SurfaceState,
        &surface_state(&[
            ("p1", InstanceState::Mounted),
            ("p2", InstanceState::Mounted),
            ("p3", InstanceState::Mounted),
        ]),
        NOW,
    );
}

fn takeover(action: TakeoverAction, instance: &str) -> String {
    takeover_in(action, TakeoverMode::Takeover, instance)
}

fn takeover_in(action: TakeoverAction, mode: TakeoverMode, instance: &str) -> String {
    serde_json::to_string(&TakeoverBody {
        v: CONTROL_PLANE_VERSION,
        action,
        mode,
        instance: instance.to_string(),
    })
    .unwrap()
}

fn toast_body(severity: ToastSeverity, text: &str) -> String {
    serde_json::to_string(&ToastBody {
        v: CONTROL_PLANE_VERSION,
        severity,
        text: text.to_string(),
        source: ToastSource::Kernel,
    })
    .unwrap()
}

fn request(core: &mut ShellCore, mode: TakeoverMode, instance: &str, now: u64) -> Vec<Step> {
    core.fold(
        Plane::Takeover,
        &takeover_in(TakeoverAction::Request, mode, instance),
        now,
    )
}

fn release(core: &mut ShellCore, instance: &str, now: u64) -> Vec<Step> {
    core.fold(
        Plane::Takeover,
        &takeover(TakeoverAction::Release, instance),
        now,
    )
}

fn show(core: &mut ShellCore, severity: ToastSeverity, text: &str, now: u64) -> Vec<Step> {
    core.fold(Plane::Toast, &toast_body(severity, text), now)
}

/// The id of the one toast `steps` shows.
fn shown_id(steps: &[Step]) -> u64 {
    match steps {
        [Step::Do(Effect::ShowToast { id, .. })] => *id,
        other => panic!("expected one ShowToast, got {other:?}"),
    }
}

fn active_toasts(core: &ShellCore) -> Vec<u64> {
    core.toasts.iter().map(|t| t.id).collect()
}

/// The messages of the logs at `want` in `steps`.
fn logs_at(steps: &[Step], want: LogLevel) -> Vec<String> {
    steps
        .iter()
        .filter_map(|step| match step {
            Step::Do(Effect::Log { level, message }) if *level == want => Some(message.clone()),
            _ => None,
        })
        .collect()
}

/// Whether `steps` is exactly one log at `want`.
fn is_one_log(steps: &[Step], want: LogLevel) -> bool {
    matches!(steps, [Step::Do(Effect::Log { level, .. })] if *level == want)
}

/// The overlay-state bodies `steps` publishes, parsed.
fn overlay_states(steps: &[Step]) -> Vec<OverlayStateBody> {
    steps
        .iter()
        .filter_map(|step| match step {
            Step::Do(Effect::PublishOverlayState { body }) => {
                Some(serde_json::from_str(body).expect("a published body parses"))
            }
            _ => None,
        })
        .collect()
}

/// `steps` with each publish reduced to a marker, so a sequence reads whole.
#[derive(Debug, PartialEq, Eq)]
enum Shape {
    Takeover(bool),
    Overlay(bool),
    Publish,
    Arrange,
    Log(LogLevel),
    Other,
}

fn shape(steps: &[Step]) -> Vec<Shape> {
    steps
        .iter()
        .map(|step| match step {
            Step::Arrange => Shape::Arrange,
            Step::Do(Effect::SetTakeover(on)) => Shape::Takeover(*on),
            Step::Do(Effect::SetOverlay(on)) => Shape::Overlay(*on),
            Step::Do(Effect::PublishOverlayState { .. }) => Shape::Publish,
            Step::Do(Effect::Log { level, .. }) => Shape::Log(*level),
            Step::Do(_) => Shape::Other,
        })
        .collect()
}

fn viewport_body(width: u32, height: u32) -> String {
    serde_json::to_string(&ViewportBody {
        v: CONTROL_PLANE_VERSION,
        width,
        height,
    })
    .unwrap()
}

fn holder_of(core: &ShellCore) -> Option<(String, TakeoverMode)> {
    core.holder()
        .map(|held| (held.instance.to_string(), held.mode))
}

#[test]
fn theme_parses_and_changes_once() {
    let mut c = core();
    let body = json!({ "v": 1, "theme": "light" }).to_string();
    assert_eq!(
        c.fold(Plane::Theme, &body, NOW),
        vec![Step::Do(Effect::SetTheme(Theme::Light))]
    );
    assert_eq!(c.fold(Plane::Theme, &body, NOW), Vec::new());
    assert_eq!(c.theme(), Theme::Light);
}

#[test]
fn unknown_theme_is_reported_not_applied() {
    let mut c = core();
    let body = json!({ "v": 1, "theme": "chartreuse" }).to_string();
    assert!(is_one_log(
        &c.fold(Plane::Theme, &body, NOW),
        LogLevel::Warn
    ));
    assert_eq!(c.theme(), Theme::Dark);
}

#[test]
fn malformed_theme_payload_is_reported() {
    let mut c = core();
    assert!(is_one_log(
        &c.fold(Plane::Theme, "not json", NOW),
        LogLevel::Warn
    ));
}

#[test]
fn a_body_is_folded_by_the_plane_it_is_handed_on() {
    // A theme body on the link-state plane sets no theme: it is a malformed
    // link-state payload.
    let mut c = core();
    let theme = json!({ "v": 1, "theme": "light" }).to_string();
    assert!(is_one_log(
        &c.fold(Plane::LinkState, &theme, NOW),
        LogLevel::Warn
    ));
    assert_eq!(c.theme(), Theme::Dark);
}

#[test]
fn link_state_maps_to_banner_and_dedups() {
    let mut c = core();
    assert_eq!(c.banner(), BannerState::Connecting);
    for (state, banner) in [
        (LinkState::Connected, BannerState::Hidden),
        (LinkState::Reconnecting, BannerState::Reconnecting),
        (LinkState::Reloading, BannerState::Reloading),
        (LinkState::Fatal, BannerState::Fatal),
        (LinkState::Connecting, BannerState::Connecting),
    ] {
        let body = serde_json::to_string(&LinkStateBody {
            v: CONTROL_PLANE_VERSION,
            state,
        })
        .unwrap();
        assert_eq!(
            c.fold(Plane::LinkState, &body, NOW),
            vec![Step::Do(Effect::SetBanner(banner))]
        );
        assert_eq!(c.fold(Plane::LinkState, &body, NOW), Vec::new());
        assert_eq!(c.banner(), banner);
    }
}

#[test]
fn the_roster_leaves_the_shell_out_and_keeps_each_kind() {
    let mut c = core();
    let steps = c.fold(
        Plane::SurfaceState,
        &surface_state(&[
            ("p1", InstanceState::Mounted),
            ("shell", InstanceState::Mounted),
            ("p2", InstanceState::Pending),
        ]),
        NOW,
    );
    assert_eq!(steps, vec![Step::Arrange]);
    assert_eq!(
        c.roster(),
        &[
            RosterRow {
                instance: "p1".to_string(),
                kind: "k-p1".to_string(),
                state: InstanceState::Mounted,
            },
            RosterRow {
                instance: "p2".to_string(),
                kind: "k-p2".to_string(),
                state: InstanceState::Pending,
            },
        ]
    );
    assert!(c.is_placeable("p2"));
    assert!(!c.is_placeable("shell"));
}

#[test]
fn an_unchanged_roster_arranges_nothing() {
    let mut c = core();
    let body = surface_state(&[("p1", InstanceState::Mounted)]);
    assert_eq!(c.fold(Plane::SurfaceState, &body, NOW), vec![Step::Arrange]);
    assert_eq!(c.fold(Plane::SurfaceState, &body, NOW), Vec::new());
}

#[test]
fn an_empty_roster_change_still_arranges() {
    // The shell decides what nothing to arrange looks like; the core only says
    // the roster moved.
    let mut c = core();
    seed_three(&mut c);
    assert_eq!(
        c.fold(Plane::SurfaceState, &surface_state(&[]), NOW),
        vec![Step::Arrange]
    );
    assert!(c.roster().is_empty());
}

#[test]
fn malformed_surface_state_is_reported_and_the_roster_kept() {
    let mut c = core();
    seed_three(&mut c);
    assert!(is_one_log(
        &c.fold(Plane::SurfaceState, "{", NOW),
        LogLevel::Warn
    ));
    assert_eq!(c.roster().len(), 3);
}

#[test]
fn a_request_on_a_free_plane_flags_publishes_then_arranges() {
    for (mode, flag) in [
        (TakeoverMode::Takeover, Shape::Takeover(true)),
        (TakeoverMode::Overlay, Shape::Overlay(true)),
    ] {
        let mut c = core();
        seed_three(&mut c);
        let steps = request(&mut c, mode, "p2", NOW);
        assert_eq!(shape(&steps), vec![flag, Shape::Publish, Shape::Arrange]);
        assert_eq!(holder_of(&c), Some(("p2".to_string(), mode)));
        let published = overlay_states(&steps);
        assert_eq!(published[0].holder.as_deref(), Some("p2"));
        assert_eq!(published[0].v, CONTROL_PLANE_VERSION);
        assert_eq!(published[0].since_stamp, NOW);
    }
}

#[test]
fn a_release_by_the_holder_pops_either_mode() {
    for (mode, flag) in [
        (TakeoverMode::Takeover, Shape::Takeover(false)),
        (TakeoverMode::Overlay, Shape::Overlay(false)),
    ] {
        let mut c = core();
        seed_three(&mut c);
        request(&mut c, mode, "p2", NOW);
        // The release's own mode is not read: the holder pops what it holds.
        let steps = release(&mut c, "p2", NOW + 5);
        assert_eq!(shape(&steps), vec![flag, Shape::Publish, Shape::Arrange]);
        let published = overlay_states(&steps);
        assert_eq!(published[0].holder, None);
        assert_eq!(published[0].since_stamp, NOW + 5);
        assert_eq!(c.holder(), None);
    }
}

#[test]
fn a_release_by_another_instance_changes_nothing() {
    let mut c = core();
    seed_three(&mut c);
    request(&mut c, TakeoverMode::Overlay, "p2", NOW);
    let steps = release(&mut c, "p1", NOW);
    assert!(is_one_log(&steps, LogLevel::Warn), "{steps:?}");
    assert_eq!(
        holder_of(&c),
        Some(("p2".to_string(), TakeoverMode::Overlay))
    );
}

#[test]
fn a_re_request_is_idempotent_and_a_mode_change_refused() {
    for (held, asked) in [
        (TakeoverMode::Takeover, TakeoverMode::Overlay),
        (TakeoverMode::Overlay, TakeoverMode::Takeover),
    ] {
        let mut c = core();
        seed_three(&mut c);
        request(&mut c, held, "p2", NOW);
        assert!(is_one_log(
            &request(&mut c, asked, "p2", NOW),
            LogLevel::Warn
        ));
        assert_eq!(request(&mut c, held, "p2", NOW), Vec::new());
        assert_eq!(holder_of(&c), Some(("p2".to_string(), held)));
    }
}

#[test]
fn a_request_while_another_holds_is_denied_unless_it_preempts() {
    // Every pairing but takeover-over-overlay is a denial.
    for (held, asked) in [
        (TakeoverMode::Takeover, TakeoverMode::Takeover),
        (TakeoverMode::Takeover, TakeoverMode::Overlay),
        (TakeoverMode::Overlay, TakeoverMode::Overlay),
    ] {
        let mut c = core();
        seed_three(&mut c);
        request(&mut c, held, "p1", NOW);
        let steps = request(&mut c, asked, "p2", NOW);
        let warns = logs_at(&steps, LogLevel::Warn);
        assert_eq!(steps.len(), 1, "{steps:?}");
        assert_eq!(warns.len(), 1, "{steps:?}");
        assert!(warns[0].contains("p1"), "{}", warns[0]);
        assert!(warns[0].contains(held.as_wire_str()), "{}", warns[0]);
        assert_eq!(holder_of(&c), Some(("p1".to_string(), held)));
    }
}

#[test]
fn a_takeover_request_preempts_an_overlay_holder_in_one_transition() {
    let mut c = core();
    seed_three(&mut c);
    request(&mut c, TakeoverMode::Overlay, "p2", NOW);
    let steps = request(&mut c, TakeoverMode::Takeover, "p3", NOW + 1);
    assert_eq!(
        shape(&steps),
        vec![
            Shape::Log(LogLevel::Debug),
            Shape::Overlay(false),
            Shape::Takeover(true),
            Shape::Publish,
            Shape::Arrange,
        ]
    );
    let published = overlay_states(&steps);
    assert_eq!(published.len(), 1, "one transition: {steps:?}");
    assert_eq!(published[0].holder.as_deref(), Some("p3"));
    assert_eq!(published[0].since_stamp, NOW + 1);
    assert_eq!(
        holder_of(&c),
        Some(("p3".to_string(), TakeoverMode::Takeover))
    );
}

#[test]
fn a_takeover_from_an_instance_off_the_roster_is_dropped() {
    let mut c = core();
    seed_three(&mut c);
    for instance in ["ghost", "shell"] {
        assert!(is_one_log(
            &request(&mut c, TakeoverMode::Takeover, instance, NOW),
            LogLevel::Warn
        ));
    }
    assert_eq!(c.holder(), None);
}

#[test]
fn a_takeover_before_the_first_roster_is_dropped() {
    let mut c = core();
    assert!(is_one_log(
        &request(&mut c, TakeoverMode::Takeover, "p1", NOW),
        LogLevel::Warn
    ));
    assert_eq!(c.holder(), None);
}

#[test]
fn a_dead_holder_is_popped_before_the_arrangement() {
    for (mode, flag, state) in [
        (
            TakeoverMode::Takeover,
            Shape::Takeover(false),
            Some(InstanceState::Failed),
        ),
        (TakeoverMode::Overlay, Shape::Overlay(false), None),
    ] {
        let mut c = core();
        seed_three(&mut c);
        request(&mut c, mode, "p2", NOW);
        let mut rows = vec![("p1", InstanceState::Mounted)];
        if let Some(state) = state {
            rows.push(("p2", state));
        }
        rows.push(("p3", InstanceState::Mounted));
        let steps = c.fold(Plane::SurfaceState, &surface_state(&rows), NOW + 9);
        assert_eq!(shape(&steps), vec![flag, Shape::Publish, Shape::Arrange]);
        let published = overlay_states(&steps);
        assert_eq!(published[0].holder, None);
        assert_eq!(published[0].since_stamp, NOW + 9);
        assert_eq!(c.holder(), None);
    }
}

#[test]
fn a_non_transition_publishes_nothing() {
    // No heartbeat: a re-request, a denial, a release by another and a roster
    // change that leaves the holder alive each leave the holder where it was.
    let mut c = core();
    seed_three(&mut c);
    request(&mut c, TakeoverMode::Takeover, "p2", NOW);
    for steps in [
        request(&mut c, TakeoverMode::Takeover, "p2", NOW),
        request(&mut c, TakeoverMode::Takeover, "p1", NOW),
        release(&mut c, "p3", NOW),
    ] {
        assert!(overlay_states(&steps).is_empty(), "{steps:?}");
    }
    let steps = c.fold(
        Plane::SurfaceState,
        &surface_state(&[
            ("p1", InstanceState::Mounted),
            ("p2", InstanceState::Mounted),
        ]),
        NOW,
    );
    assert_eq!(steps, vec![Step::Arrange]);
    assert_eq!(
        holder_of(&c),
        Some(("p2".to_string(), TakeoverMode::Takeover))
    );
}

#[test]
fn arrange_comes_only_with_a_roster_or_holder_change() {
    let mut c = core();
    seed_three(&mut c);
    let theme = json!({ "v": 1, "theme": "light" }).to_string();
    let link = json!({ "v": 1, "state": "connected" }).to_string();
    for steps in [
        c.fold(Plane::Theme, &theme, NOW),
        c.fold(Plane::LinkState, &link, NOW),
        show(&mut c, ToastSeverity::Info, "t", NOW),
        release(&mut c, "p1", NOW),
    ] {
        assert!(!steps.contains(&Step::Arrange), "{steps:?}");
    }
}

#[test]
fn a_latest_wins_window_folds_only_the_newest_and_reports_the_burst() {
    // Starting dark, a fold-all would flip the page light and back.
    let mut c = core();
    let light = json!({ "v": 1, "theme": "light" }).to_string();
    let dark = json!({ "v": 1, "theme": "dark" }).to_string();
    let steps = c.fold_window(Plane::Theme, "theme", &[Some(&light), Some(&dark)], NOW);
    assert!(
        !steps
            .iter()
            .any(|s| matches!(s, Step::Do(Effect::SetTheme(_)))),
        "{steps:?}"
    );
    let errors = logs_at(&steps, LogLevel::Error);
    assert_eq!(errors.len(), 1, "{steps:?}");
    assert!(errors[0].contains("\"theme\""), "{}", errors[0]);
    assert!(errors[0].contains("push_depth"), "{}", errors[0]);
    assert_eq!(c.theme(), Theme::Dark);
}

#[test]
fn a_single_new_latest_wins_body_reports_nothing() {
    let mut c = core();
    let light = json!({ "v": 1, "theme": "light" }).to_string();
    assert_eq!(
        c.fold_window(Plane::Theme, "theme", &[Some(&light)], NOW),
        vec![Step::Do(Effect::SetTheme(Theme::Light))]
    );
}

#[test]
fn an_empty_window_folds_nothing() {
    let mut c = core();
    seed_three(&mut c);
    for plane in [
        Plane::Theme,
        Plane::Takeover,
        Plane::LinkState,
        Plane::SurfaceState,
        Plane::Toast,
    ] {
        assert_eq!(c.fold_window(plane, "p", &[], NOW), Vec::new());
    }
}

#[test]
fn an_event_stream_window_folds_every_body_in_order() {
    let mut c = core();
    seed_three(&mut c);
    let req = takeover(TakeoverAction::Request, "p2");
    let rel = takeover(TakeoverAction::Release, "p2");
    let steps = c.fold_window(Plane::Takeover, "takeover", &[Some(&req), Some(&rel)], NOW);
    assert_eq!(
        shape(&steps),
        vec![
            Shape::Takeover(true),
            Shape::Publish,
            Shape::Arrange,
            Shape::Takeover(false),
            Shape::Publish,
            Shape::Arrange,
        ]
    );
    assert!(logs_at(&steps, LogLevel::Error).is_empty(), "{steps:?}");
    assert_eq!(c.holder(), None);
}

#[test]
fn an_event_stream_burst_loses_nothing_to_the_newest() {
    let mut c = core();
    let first = toast_body(ToastSeverity::Info, "first");
    let second = toast_body(ToastSeverity::Info, "second");
    let steps = c.fold_window(Plane::Toast, "toast", &[Some(&first), Some(&second)], NOW);
    let shown: Vec<&str> = steps
        .iter()
        .filter_map(|s| match s {
            Step::Do(Effect::ShowToast { text, .. }) => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(shown, vec!["first", "second"]);
    assert!(logs_at(&steps, LogLevel::Error).is_empty(), "{steps:?}");
}

#[test]
fn a_latest_wins_body_that_is_not_text_is_reported_and_folds_nothing() {
    let mut c = core();
    let steps = c.fold_window(Plane::Theme, "theme", &[None], NOW);
    let errors = logs_at(&steps, LogLevel::Error);
    assert_eq!(steps.len(), 1, "{steps:?}");
    assert!(errors[0].contains("\"theme\""), "{}", errors[0]);
    assert!(errors[0].contains("the shell"), "{}", errors[0]);
    assert!(errors[0].contains("body is not text"), "{}", errors[0]);
    assert_eq!(c.theme(), Theme::Dark);
}

#[test]
fn an_unreadable_body_does_not_stop_its_siblings_in_the_same_window() {
    let mut c = core();
    let good = toast_body(ToastSeverity::Warning, "still shown");
    let steps = c.fold_window(Plane::Toast, "toast", &[None, Some(&good)], NOW);
    assert_eq!(logs_at(&steps, LogLevel::Error).len(), 1, "{steps:?}");
    assert!(
        steps.iter().any(
            |s| matches!(s, Step::Do(Effect::ShowToast { text, .. }) if text == "still shown")
        ),
        "{steps:?}"
    );
}

#[test]
fn a_toast_shows_then_dismisses() {
    let mut c = core();
    let steps = show(&mut c, ToastSeverity::Warning, "heads up", 0);
    assert_eq!(
        steps,
        vec![Step::Do(Effect::ShowToast {
            id: 0,
            severity: ToastSeverity::Warning,
            text: "heads up".to_string(),
            source: ToastSource::Kernel,
        })]
    );
    assert_eq!(active_toasts(&c), vec![0]);
    assert_eq!(c.dismiss_toast(0), vec![Effect::DismissToast { id: 0 }]);
    assert!(active_toasts(&c).is_empty());
    assert_eq!(c.dismiss_toast(0), Vec::new());
}

#[test]
fn toast_ids_are_distinct_and_ordered() {
    let mut c = core();
    show(&mut c, ToastSeverity::Info, "a", 0);
    show(&mut c, ToastSeverity::Info, "a", 0);
    assert_eq!(active_toasts(&c), vec![0, 1]);
}

#[test]
fn a_malformed_toast_is_reported() {
    let mut c = core();
    assert!(is_one_log(&c.fold(Plane::Toast, "nope", 0), LogLevel::Warn));
    assert!(active_toasts(&c).is_empty());
}

#[test]
fn a_toast_at_the_cap_evicts_the_oldest() {
    let mut c = core();
    for _ in 0..MAX_TOASTS {
        show(&mut c, ToastSeverity::Info, "x", 0);
    }
    let steps = show(&mut c, ToastSeverity::Info, "x", 0);
    assert!(matches!(
        steps.as_slice(),
        [
            Step::Do(Effect::DismissToast { id: 0 }),
            Step::Do(Effect::ShowToast { id, .. }),
        ] if *id == MAX_TOASTS as u64
    ));
    assert_eq!(
        active_toasts(&c),
        (1..=MAX_TOASTS as u64).collect::<Vec<_>>()
    );
}

/// A storm of warnings must not evict a live `error`: the error is exempt from
/// the lifetime because it must not evaporate.
#[test]
fn a_toast_at_the_cap_spares_error_toasts() {
    let mut c = core();
    let err = shown_id(&show(&mut c, ToastSeverity::Error, "e", 0));
    for _ in 0..MAX_TOASTS - 1 {
        show(&mut c, ToastSeverity::Warning, "w", 0);
    }
    let steps = show(&mut c, ToastSeverity::Warning, "w", 0);
    assert!(matches!(
        steps.as_slice(),
        [
            Step::Do(Effect::DismissToast { id: 1 }),
            Step::Do(Effect::ShowToast { .. })
        ]
    ));
    for _ in 0..MAX_TOASTS * 3 {
        show(&mut c, ToastSeverity::Warning, "w", 0);
    }
    assert!(active_toasts(&c).contains(&err));
    assert_eq!(active_toasts(&c).len(), MAX_TOASTS);
}

#[test]
fn a_toast_at_a_cap_of_all_errors_evicts_the_oldest() {
    let mut c = core();
    for _ in 0..MAX_TOASTS {
        show(&mut c, ToastSeverity::Error, "e", 0);
    }
    let steps = show(&mut c, ToastSeverity::Error, "e", 0);
    assert!(matches!(
        steps.as_slice(),
        [
            Step::Do(Effect::DismissToast { id: 0 }),
            Step::Do(Effect::ShowToast { .. })
        ]
    ));
    assert_eq!(active_toasts(&c).len(), MAX_TOASTS);
}

#[test]
fn tick_dismisses_expired_non_error_toasts_and_keeps_errors() {
    let mut c = core();
    let warn_id = shown_id(&show(&mut c, ToastSeverity::Warning, "w", 0));
    let err_id = shown_id(&show(&mut c, ToastSeverity::Error, "e", 0));
    assert_eq!(c.tick(TOAST_TTL_MS - 1), Vec::new());
    assert_eq!(
        c.tick(TOAST_TTL_MS),
        vec![Effect::DismissToast { id: warn_id }]
    );
    assert_eq!(active_toasts(&c), vec![err_id]);
    assert_eq!(c.tick(TOAST_TTL_MS * 100), Vec::new());
    assert_eq!(active_toasts(&c), vec![err_id]);
}

/// The wake is the soonest live expiry, and absent while nothing live expires,
/// which is why an idle page never wakes.
#[test]
fn the_wake_is_the_soonest_live_expiry() {
    let mut c = core();
    assert_eq!(c.next_wake(0), None);
    show(&mut c, ToastSeverity::Error, "e", 0);
    assert_eq!(c.next_wake(0), None);
    let warn_id = shown_id(&show(&mut c, ToastSeverity::Warning, "w", 100));
    assert_eq!(c.next_wake(100), Some(100 + TOAST_TTL_MS));
    show(&mut c, ToastSeverity::Info, "i", 500);
    assert_eq!(c.next_wake(500), Some(100 + TOAST_TTL_MS));
    c.dismiss_toast(warn_id);
    assert_eq!(c.next_wake(500), Some(500 + TOAST_TTL_MS));
}

#[test]
fn an_overdue_expiry_wakes_now_rather_than_in_the_past() {
    let mut c = core();
    let wall = 1_770_000_000_000;
    show(&mut c, ToastSeverity::Info, "i", wall);
    assert_eq!(c.next_wake(wall + 1_000), Some(wall + TOAST_TTL_MS));
    assert_eq!(
        c.next_wake(wall + TOAST_TTL_MS * 2),
        Some(wall + TOAST_TTL_MS * 2)
    );
}

#[test]
fn an_expired_toast_leaves_no_wake_behind() {
    let mut c = core();
    show(&mut c, ToastSeverity::Warning, "w", 0);
    assert_eq!(c.next_wake(0), Some(TOAST_TTL_MS));
    c.tick(TOAST_TTL_MS);
    assert_eq!(c.next_wake(TOAST_TTL_MS), None);
}

#[test]
fn a_first_viewport_reading_is_held_and_arranges() {
    let mut c = core();
    assert_eq!(c.viewport(), None);
    assert_eq!(
        c.fold(Plane::Viewport, &viewport_body(390, 844), NOW),
        vec![Step::Arrange]
    );
    assert_eq!(
        c.viewport(),
        Some(Viewport {
            width: 390,
            height: 844
        })
    );
}

#[test]
fn an_equal_viewport_reading_arranges_nothing_and_a_changed_one_arranges() {
    let mut c = core();
    c.fold(Plane::Viewport, &viewport_body(390, 844), NOW);
    assert_eq!(
        c.fold(Plane::Viewport, &viewport_body(390, 844), NOW),
        Vec::new()
    );
    // A height-only change is a change.
    assert_eq!(
        c.fold(Plane::Viewport, &viewport_body(390, 700), NOW),
        vec![Step::Arrange]
    );
    assert_eq!(
        c.fold(Plane::Viewport, &viewport_body(1280, 700), NOW),
        vec![Step::Arrange]
    );
    assert_eq!(
        c.viewport(),
        Some(Viewport {
            width: 1280,
            height: 700
        })
    );
}

#[test]
fn an_unreadable_viewport_body_is_reported_and_the_reading_kept() {
    let mut c = core();
    c.fold(Plane::Viewport, &viewport_body(390, 844), NOW);
    let theme = json!({ "v": 1, "theme": "light" }).to_string();
    for body in ["not json", theme.as_str()] {
        let steps = c.fold(Plane::Viewport, body, NOW);
        assert!(is_one_log(&steps, LogLevel::Warn), "{steps:?}");
        assert!(
            logs_at(&steps, LogLevel::Warn)[0].contains("viewport"),
            "{steps:?}"
        );
    }
    assert_eq!(
        c.viewport(),
        Some(Viewport {
            width: 390,
            height: 844
        })
    );
}

#[test]
fn a_viewport_body_with_an_unknown_field_still_reads() {
    let mut c = core();
    let body = json!({ "v": 1, "width": 390, "height": 844, "pointer": "coarse" }).to_string();
    assert_eq!(c.fold(Plane::Viewport, &body, NOW), vec![Step::Arrange]);
    assert_eq!(
        c.viewport(),
        Some(Viewport {
            width: 390,
            height: 844
        })
    );
}

#[test]
fn a_viewport_window_of_two_folds_the_newest_and_reports() {
    let mut c = core();
    let first = viewport_body(390, 844);
    let second = viewport_body(844, 390);
    let steps = c.fold_window(
        Plane::Viewport,
        "viewport",
        &[Some(&first), Some(&second)],
        NOW,
    );
    assert_eq!(
        shape(&steps),
        vec![Shape::Log(LogLevel::Error), Shape::Arrange]
    );
    let errors = logs_at(&steps, LogLevel::Error);
    assert!(errors[0].contains("\"viewport\""), "{}", errors[0]);
    assert!(errors[0].contains("push_depth"), "{}", errors[0]);
    assert_eq!(
        c.viewport(),
        Some(Viewport {
            width: 844,
            height: 390
        })
    );
}

#[test]
fn a_viewport_reading_touches_no_other_state() {
    let mut c = core();
    seed_three(&mut c);
    request(&mut c, TakeoverMode::Overlay, "p3", NOW);
    let before = (c.banner(), c.theme(), c.roster().to_vec(), holder_of(&c));
    assert_eq!(
        c.fold(Plane::Viewport, &viewport_body(390, 844), NOW),
        vec![Step::Arrange]
    );
    assert_eq!(
        (c.banner(), c.theme(), c.roster().to_vec(), holder_of(&c)),
        before
    );
}

#[test]
fn the_core_survives_a_round_trip_through_its_serialized_form() {
    let mut c = core();
    seed_three(&mut c);
    c.fold(Plane::Viewport, &viewport_body(390, 844), NOW);
    request(&mut c, TakeoverMode::Overlay, "p3", NOW);
    show(&mut c, ToastSeverity::Warning, "w", NOW);
    let json = serde_json::to_string(&c).unwrap();
    let back: ShellCore = serde_json::from_str(&json).unwrap();
    assert_eq!(back, c);
}
