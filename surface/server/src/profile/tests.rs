use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use brenn_lib::access::AppPolicy;
use brenn_lib::messaging::config::{Depth, ResolvedSurface};
use brenn_messaging::testutils::empty_directory_messenger;
use brenn_surface_schema::LOCAL_THEME_CHANNEL;

use super::*;
use crate::SurfaceRuntime;
use crate::fixtures_config::{SurfaceFixture, description_params};
use crate::test_fixtures::TEST_MAX_BODY_BYTES;

const ERROR_CHANNEL: &str = "brenn:surface-errors";

/// The fixture's per-connection publish bucket. Deliberately not
/// `DEFAULT_SURFACE_PUBLISH_BURST`/`_PER_SEC`, so an assertion about the
/// lowering can tell the operator's numbers from a default substituted for them.
const FIXTURE_PUBLISH_BURST: u32 = 7;
const FIXTURE_PUBLISH_PER_SEC: u32 = 3;

/// A surface with two components: chrome, which binds one durable channel and
/// publishes on two ports (one of them sharing a channel with its other port),
/// and a headless processor that binds the same durable channel at wider depths
/// and publishes nowhere. Enough shape for the fold, the per-attribution sets,
/// and the parked-view dedupe to have something to say.
fn two_component_surface() -> ResolvedSurface {
    SurfaceFixture::new("deskbar", "chrome")
        .publish_rate(FIXTURE_PUBLISH_BURST, FIXTURE_PUBLISH_PER_SEC)
        .processor("mode", "mode-clock", Default::default())
        .subscribe_at_depths("brenn:shared", "chrome", "content", 4, 2)
        .subscribe_at_depths("brenn:shared", "mode", "content", 2, 9)
        .subscribe_at_depths("ephemeral:solo", "chrome", "ticks", 8, 0)
        .subscribe(LOCAL_THEME_CHANNEL, "chrome", "theme")
        .output("brenn:chrome-out", "chrome", "out")
        .output("brenn:chrome-out", "chrome", "alt")
        .output("ephemeral:chrome-eph", "chrome", "eph")
        .output(LOCAL_THEME_CHANNEL, "chrome", "theme-out")
        .build()
}

fn runtime(resolved: ResolvedSurface) -> SurfaceRuntime {
    SurfaceRuntime::build(
        resolved,
        Some(empty_directory_messenger("test")),
        TEST_MAX_BODY_BYTES,
        description_params(),
    )
}

fn profile() -> SurfaceProfile {
    build_profile(&two_component_surface())
}

/// **One channel, one subscription, both knobs at their widest.** Two instances
/// bind `brenn:shared` at different depths; the attachment sees the channel once,
/// so what arrives must satisfy the hungriest of them — the max of each knob
/// independently, not the pair belonging to whichever instance won.
#[test]
fn per_channel_facts_fold_by_max_across_instances() {
    assert_eq!(
        profile().subscribable("brenn:shared"),
        Some(SubscriptionFacts {
            push_depth: 4,
            retain_depth: 9,
        })
    );
}

/// A channel one instance alone binds folds to that instance's own depths.
#[test]
fn a_single_binding_folds_to_itself() {
    assert_eq!(
        profile().subscribable("ephemeral:solo"),
        Some(SubscriptionFacts {
            push_depth: 8,
            retain_depth: 0,
        })
    );
}

/// **The config channel is subscribable without an operator writing it.** The
/// surface cannot be configured without reading its own bindings document, so the
/// right is substrate, and the document is latest-wins state: one row is the whole
/// window.
#[test]
fn the_config_channel_is_subscribable_at_depth_one() {
    let rt = runtime(two_component_surface());
    assert_eq!(
        rt.profile.subscribable(&rt.description.config_channel),
        Some(SubscriptionFacts {
            push_depth: 1,
            retain_depth: 1,
        })
    );
}

/// A channel this surface binds nowhere is not subscribable — and neither is one
/// it binds page-locally. Page-local traffic never crosses the wire, so its
/// channels are as unbound as a stranger's as far as an attachment is concerned.
#[test]
fn unbound_and_page_local_channels_are_alike_unsubscribable() {
    let profile = profile();
    assert_eq!(profile.subscribable("brenn:somebody-elses"), None);
    assert_eq!(profile.subscribable(LOCAL_THEME_CHANNEL), None);
}

/// **An attribution publishes onto its own channels and nowhere else.** The
/// operator wired chrome's ports; the processor declares no output, and a
/// declared attribution with no outputs may publish nothing at all.
#[test]
fn each_attribution_publishes_only_its_own_channels() {
    let profile = profile();
    assert!(profile.publishable(Some("chrome"), "brenn:chrome-out"));
    assert!(profile.publishable(Some("chrome"), "ephemeral:chrome-eph"));
    assert!(!profile.publishable(Some("mode"), "brenn:chrome-out"));
    assert!(!profile.publishable(Some("chrome"), "brenn:somebody-elses"));
    // A page-local output is the page router's business and never reaches the
    // bus, so it is not publishable over the wire either.
    assert!(!profile.publishable(Some("chrome"), LOCAL_THEME_CHANNEL));
}

/// An undeclared attribution has no set of its own, so it publishes nothing —
/// including onto a channel some declared sibling may write.
#[test]
fn an_undeclared_attribution_publishes_nothing() {
    assert!(!profile().publishable(Some("ghost"), "brenn:chrome-out"));
}

/// **The telemetry pair belongs to the bare identity alone.** Boot's single-writer
/// sweep keeps every other principal off these channels; this set is what keeps
/// the surface's own components off them, so the documents have exactly one
/// author at runtime as well as at boot.
#[test]
fn the_telemetry_pair_is_the_bare_identitys_alone() {
    let rt = runtime(two_component_surface());
    for channel in [
        &rt.description.geometry_channel,
        &rt.description.status_channel,
    ] {
        assert!(rt.profile.publishable(None, channel));
        assert!(!rt.profile.publishable(Some("chrome"), channel));
        assert!(!rt.profile.publishable(Some("mode"), channel));
    }
}

/// The bare identity's set is the platform's, not a superset of every
/// component's: the kernel publishes telemetry and its own reports, not a
/// component's output.
#[test]
fn the_bare_identity_does_not_inherit_component_outputs() {
    assert!(!profile().publishable(None, "brenn:chrome-out"));
}

/// **A port's form is its instance's declaration, per channel.** Chrome's two
/// ports sharing `brenn:chrome-out` answer two forms there — one declaring
/// `room` and typed, one declaring nothing — and its ephemeral output its own.
/// The bare identity, an instance with no output, a channel no port is bound
/// to, and the error channel answer none.
#[test]
fn each_output_answers_its_ports_form() {
    let mut resolved = two_component_surface();
    let chrome = resolved
        .components
        .iter_mut()
        .find(|c| c.instance == "chrome")
        .expect("the fixture's chrome");
    chrome.port_parameters =
        BTreeMap::from([("out".to_string(), BTreeSet::from(["room".to_string()]))]);
    chrome.mqtt_typed_ports = BTreeMap::from([("out".to_string(), None)]);
    chrome.grants.insert(ComponentGrant::MqttPort);
    let mut profile = build_profile(&resolved);
    profile.bind_error_channel(ERROR_CHANNEL);

    let mut forms = profile
        .port_forms(Some("chrome"), "brenn:chrome-out")
        .expect("chrome's ports are bound there")
        .to_vec();
    forms.sort_by_key(|form| form.typed);
    assert_eq!(
        forms,
        vec![
            PortForm {
                parameters: BTreeSet::new(),
                typed: false,
            },
            PortForm {
                parameters: BTreeSet::from(["room".to_string()]),
                typed: true,
            },
        ]
    );
    assert_eq!(
        profile.port_forms(Some("chrome"), "ephemeral:chrome-eph"),
        Some(
            &[PortForm {
                parameters: BTreeSet::new(),
                typed: false,
            }][..]
        )
    );
    assert!(profile.port_forms(None, "brenn:chrome-out").is_none());
    assert!(
        profile
            .port_forms(Some("mode"), "brenn:chrome-out")
            .is_none()
    );
    assert!(profile.port_forms(Some("chrome"), "brenn:shared").is_none());
    assert!(profile.port_forms(Some("chrome"), ERROR_CHANNEL).is_none());
}

/// **Options are the grant's.** A port the class declares typed, on an
/// instance not granted `mqtt-port`, is an untyped form: the page may state no
/// option there whatever its kernel does.
#[test]
fn a_typed_port_without_the_mqtt_port_grant_admits_no_options() {
    let mut resolved = two_component_surface();
    let chrome = resolved
        .components
        .iter_mut()
        .find(|c| c.instance == "chrome")
        .expect("the fixture's chrome");
    chrome.mqtt_typed_ports = BTreeMap::from([("eph".to_string(), None)]);
    assert!(!chrome.grants.contains(&ComponentGrant::MqttPort));
    let profile = build_profile(&resolved);
    assert_eq!(
        profile.port_forms(Some("chrome"), "ephemeral:chrome-eph"),
        Some(
            &[PortForm {
                parameters: BTreeSet::new(),
                typed: false,
            }][..]
        )
    );
}

/// **A port bound to the error channel keeps the instance's reports.** A
/// report carries no publish members, so where the instance's only port on
/// the error channel declares parameters, binding the error channel adds a
/// parameterless form beside it; an instance with no port there still has no
/// forms on it.
#[test]
fn a_parameterized_port_on_the_error_channel_admits_the_instances_reports() {
    let mut resolved = SurfaceFixture::new("deskbar", "chrome")
        .processor("mode", "mode-clock", Default::default())
        .output(ERROR_CHANNEL, "chrome", "out")
        .build();
    let chrome = resolved
        .components
        .iter_mut()
        .find(|c| c.instance == "chrome")
        .expect("the fixture's chrome");
    chrome.port_parameters =
        BTreeMap::from([("out".to_string(), BTreeSet::from(["room".to_string()]))]);
    let mut profile = build_profile(&resolved);
    assert_eq!(
        profile.port_forms(Some("chrome"), ERROR_CHANNEL),
        Some(
            &[PortForm {
                parameters: BTreeSet::from(["room".to_string()]),
                typed: false,
            }][..]
        )
    );

    profile.bind_error_channel(ERROR_CHANNEL);
    assert_eq!(
        profile.port_forms(Some("chrome"), ERROR_CHANNEL),
        Some(
            &[
                PortForm {
                    parameters: BTreeSet::from(["room".to_string()]),
                    typed: false,
                },
                PortForm {
                    parameters: BTreeSet::new(),
                    typed: false,
                },
            ][..]
        )
    );
    assert!(profile.port_forms(Some("mode"), ERROR_CHANNEL).is_none());
}

/// **The error channel widens every set.** It is many-writer by design — a
/// component's report carries that component's sender and the kernel's carries
/// the bare identity — so binding it admits every declared attribution and the
/// attacher itself.
#[test]
fn the_error_channel_admits_every_attribution() {
    let mut profile = profile();
    assert!(!profile.publishable(None, ERROR_CHANNEL));
    profile.bind_error_channel(ERROR_CHANNEL);
    assert!(profile.publishable(None, ERROR_CHANNEL));
    assert!(profile.publishable(Some("chrome"), ERROR_CHANNEL));
    assert!(profile.publishable(Some("mode"), ERROR_CHANNEL));
    // Still not a way in for an attribution the operator never wrote.
    assert!(!profile.publishable(Some("ghost"), ERROR_CHANNEL));
}

/// **The error channel is the one channel a publish may fail on without killing
/// the process.** Everywhere else boot proved reachability and coverage, so a
/// refusal is a broken server; on the shell's own diagnostics path a refusal must
/// survive as a log line instead. A surface with no error channel configured has
/// no diagnostics posture at all.
#[test]
fn only_the_error_channel_carries_the_diagnostics_posture() {
    let mut profile = profile();
    assert_eq!(
        profile.publish_posture(ERROR_CHANNEL),
        PublishPosture::Invariant,
        "unbound, the error address is just another channel"
    );

    profile.bind_error_channel(ERROR_CHANNEL);
    assert_eq!(
        profile.publish_posture(ERROR_CHANNEL),
        PublishPosture::Diagnostic
    );
    assert_eq!(
        profile.publish_posture("brenn:chrome-out"),
        PublishPosture::Invariant
    );
    assert_eq!(
        profile.publish_posture("ephemeral:chrome-eph"),
        PublishPosture::Invariant
    );
}

/// **Minting is admission, not spelling.** The absent attribution is the bare
/// identity, a declared one is its own sub-identity, and anything else mints
/// nothing — the caller's cue that the frame is a violation rather than a
/// publish under a fallback identity.
#[test]
fn attribution_admission_mints_only_declared_identities() {
    let profile = profile();
    assert_eq!(
        profile
            .admit_attribution(None)
            .map(|p| p.as_str().to_string()),
        Some("surface:deskbar".to_string())
    );
    assert_eq!(
        profile
            .admit_attribution(Some("mode"))
            .map(|p| p.as_str().to_string()),
        Some("surface:deskbar#mode".to_string())
    );
    assert_eq!(profile.admit_attribution(Some("ghost")), None);
}

/// An attribution carrying the characters the identity grammar reserves is
/// refused by the declared-set check, which runs before any minting — the
/// minting guards panic on such a string, and this one came off the wire.
#[test]
fn a_malformed_attribution_is_refused_before_minting() {
    assert_eq!(profile().admit_attribution(Some("surface:x#y")), None);
    assert_eq!(profile().admit_attribution(Some("")), None);
}

/// The budget scope is the surface slug; the attribution half of a bucket key is
/// the caller's, so a sub-identity's retry loop drains only its own bucket.
#[test]
fn the_send_budget_scope_is_the_slug() {
    assert_eq!(
        profile().attach_scope(),
        brenn_lib::messaging::AttachScope::surface("deskbar")
    );
}

/// A surface publishes only onto boot-declared outputs that boot validation
/// proved exist, so a flush entry the server cannot write is the server
/// disagreeing with itself and must stay fatal. Silently softening this to the
/// remote's `Race` would swallow a broken boot invariant as a dropped entry.
#[test]
fn a_missing_output_stays_a_broken_invariant_for_a_surface() {
    assert_eq!(
        profile().missing_channel_posture(),
        brenn_messaging::MissingChannelPosture::Invariant
    );
}

/// A page is told every channel's `non_text` declaration before it may publish,
/// so a non-text body offered to a text-only channel came from no conforming
/// page: a protocol violation that closes the session and feeds fail2ban.
/// Answering it with the remote's `Outcome` would leave a hostile page a
/// metered, silent probe.
#[test]
fn a_non_text_body_on_a_text_only_channel_is_a_violation_for_a_surface() {
    assert_eq!(profile().text_only_posture(), TextOnlyPosture::Violation);
}

/// The route's capacity policy reaches the registry through the profile, at the
/// compiled-in surface caps. Asserted against the constants rather than the
/// numbers so the test pins the wiring, not a value the operator may retune.
#[test]
fn the_session_caps_are_the_surface_caps() {
    let caps = profile().session_caps();
    assert_eq!(caps.per_attacher, MAX_SESSIONS_PER_SURFACE);
    assert_eq!(caps.per_account, MAX_SESSIONS_PER_USER_PER_SURFACE);
}

/// **The per-connection publish bucket is the operator's own numbers.** The
/// fixture tunes both knobs away from the config defaults, so a lowering that
/// substituted a default — leaving an operator who tightened the bucket with the
/// stock one on every attachment — fails here.
#[test]
fn the_publish_rate_is_the_operators_own_numbers_not_a_default() {
    use brenn_lib::messaging::config::{
        DEFAULT_SURFACE_PUBLISH_BURST, DEFAULT_SURFACE_PUBLISH_PER_SEC,
    };
    assert_ne!(FIXTURE_PUBLISH_BURST, DEFAULT_SURFACE_PUBLISH_BURST);
    assert_ne!(FIXTURE_PUBLISH_PER_SEC, DEFAULT_SURFACE_PUBLISH_PER_SEC);
    assert_eq!(
        profile().publish_rate(),
        PublishRate {
            burst: FIXTURE_PUBLISH_BURST,
            per_sec: FIXTURE_PUBLISH_PER_SEC,
        }
    );
}

/// A surface whose operator-written policy grants the alert plane.
fn alert_granted_surface() -> ResolvedSurface {
    let mut policy = AppPolicy::default();
    policy.grants.insert(AppCapability::SurfaceAlert);
    SurfaceFixture::new("deskbar", "chrome")
        .policy(policy)
        .build()
}

/// **The alert grant is lowered, both ways.** An ungranted surface answers
/// `false` and a granted one `true`: a lowering stuck at `false` leaves a surface
/// the operator granted paging rights unable to page *and* — since the attachment
/// treats an ungranted `Alert` as a violation — killed and fail2ban-flagged every
/// time its shell tries.
#[test]
fn the_alert_grant_is_lowered_from_the_resolved_policy() {
    assert!(
        !profile().alert_granted(),
        "the default policy grants no alert"
    );
    let granted = runtime(alert_granted_surface());
    assert!(granted.profile.alert_granted());
}

/// **The two scopes of the alert plane are independent answers.** The surface's
/// grant is its transport right toward the backend; a component's is its right to
/// spend it. A profile that folded them would either let every component of an
/// alerting surface page (containment gone) or none of them (the grant dead),
/// and both read identically from the surface's own flag.
#[test]
fn only_the_instances_granted_alert_are_alertable() {
    let mut policy = AppPolicy::default();
    policy.grants.insert(AppCapability::SurfaceAlert);
    let resolved = SurfaceFixture::new("deskbar", "chrome")
        .processor("mode", "mode-clock", Default::default())
        .policy(policy)
        .grant("mode", ComponentGrant::Alert)
        .build();
    let profile = build_profile(&resolved);

    assert!(profile.alert_granted(), "the surface holds the plane");
    assert!(profile.attribution_may_alert("mode"));
    assert!(
        !profile.attribution_may_alert("chrome"),
        "a declared instance that was granted nothing may not page"
    );
    assert!(
        !profile.attribution_may_alert("ghost"),
        "an undeclared name holds nothing"
    );
}

/// **The blob door follows the instances' grants.** A surface with no instance
/// granted `blobs` admits no blob frame; one instance granted it opens the door
/// for the surface's sessions.
#[test]
fn the_blob_door_opens_when_an_instance_is_granted_blobs() {
    assert_eq!(profile().blob_grant(), None, "no instance holds `blobs`");

    let resolved = SurfaceFixture::new("deskbar", "chrome")
        .processor("viewer", "frame-viewer", Default::default())
        .grant("viewer", ComponentGrant::Alert)
        .build();
    assert_eq!(
        build_profile(&resolved).blob_grant(),
        None,
        "a grant other than `blobs` opens no door"
    );
}

/// A surface with one `blobs` reader (no outputs), one page-local-only
/// producer, and an ungranted instance with a wire output — every way to hold
/// `blobs` without a wire output, beside a wire output without `blobs`.
fn surface_without_a_blob_producer() -> ResolvedSurface {
    SurfaceFixture::new("deskbar", "chrome")
        .processor("viewer", "frame-viewer", Default::default())
        .grant("viewer", ComponentGrant::Blobs)
        .processor("local-maker", "frame-maker", Default::default())
        .grant("local-maker", ComponentGrant::Blobs)
        .output("local:frames", "local-maker", "out")
        .processor("plain", "mode-clock", Default::default())
        .output("brenn:plain-out", "plain", "out")
        .build()
}

/// [`surface_without_a_blob_producer`] plus a `blobs` instance with a declared
/// wire output.
fn surface_with_a_blob_producer() -> ResolvedSurface {
    SurfaceFixture::new("deskbar", "chrome")
        .processor("viewer", "frame-viewer", Default::default())
        .grant("viewer", ComponentGrant::Blobs)
        .processor("local-maker", "frame-maker", Default::default())
        .grant("local-maker", ComponentGrant::Blobs)
        .output("local:frames", "local-maker", "out")
        .processor("plain", "mode-clock", Default::default())
        .output("brenn:plain-out", "plain", "out")
        .processor("maker", "frame-maker", Default::default())
        .grant("maker", ComponentGrant::Blobs)
        .output("brenn:frames", "maker", "out")
        .build()
}

/// **The door uploads only for a surface with a `blobs` producer on the
/// wire.** Readers, page-local-only producers, and wire outputs of instances
/// without `blobs` leave the door read-only; one `blobs` instance with a
/// declared wire output makes it upload. Binding the error channel — which
/// every instance may publish on — changes neither answer.
#[test]
fn the_door_uploads_only_for_a_blobs_instance_with_a_declared_wire_output() {
    for bind_error in [false, true] {
        let mut reader = build_profile(&surface_without_a_blob_producer());
        let mut producer = build_profile(&surface_with_a_blob_producer());
        if bind_error {
            reader.bind_error_channel(ERROR_CHANNEL);
            producer.bind_error_channel(ERROR_CHANNEL);
        }
        assert_eq!(
            reader.blob_grant(),
            Some(BlobGrant { upload: false }),
            "no producer on the wire, error channel bound: {bind_error}"
        );
        assert_eq!(
            producer.blob_grant(),
            Some(BlobGrant { upload: true }),
            "a producer on the wire, error channel bound: {bind_error}"
        );
    }
}

/// **An instance attaches only on its own declared wire outputs, and only
/// with `blobs`.** Not on the error channel it may publish on, not on another
/// instance's output, not on a page-local channel, and never under the bare
/// identity or an undeclared name.
#[test]
fn only_a_granted_instance_attaches_and_only_on_its_declared_wire_outputs() {
    let mut profile = build_profile(&surface_with_a_blob_producer());
    profile.bind_error_channel(ERROR_CHANNEL);

    assert!(profile.attribution_may_attach(Some("maker"), "brenn:frames"));

    assert!(
        profile.publishable(Some("maker"), ERROR_CHANNEL),
        "the error channel is publishable"
    );
    assert!(
        !profile.attribution_may_attach(Some("maker"), ERROR_CHANNEL),
        "but takes no attachment"
    );
    assert!(
        !profile.attribution_may_attach(Some("maker"), "brenn:plain-out"),
        "another instance's output"
    );
    assert!(
        !profile.attribution_may_attach(Some("plain"), "brenn:plain-out"),
        "an ungranted instance on its own output"
    );
    assert!(
        !profile.attribution_may_attach(Some("local-maker"), "local:frames"),
        "a page-local output never crosses the wire"
    );
    assert!(!profile.attribution_may_attach(None, "brenn:frames"));
    assert!(!profile.attribution_may_attach(None, ERROR_CHANNEL));
    assert!(!profile.attribution_may_attach(Some("ghost"), "brenn:frames"));
}

/// **An output the operator bound to the error channel is a declared wire
/// output.** The channel takes that instance's attachments, and only its.
#[test]
fn an_output_bound_to_the_error_channel_is_attachable_by_its_instance() {
    let resolved = SurfaceFixture::new("deskbar", "chrome")
        .processor("maker", "frame-maker", Default::default())
        .grant("maker", ComponentGrant::Blobs)
        .output(ERROR_CHANNEL, "maker", "out")
        .processor("other", "frame-maker", Default::default())
        .grant("other", ComponentGrant::Blobs)
        .build();
    let mut profile = build_profile(&resolved);
    profile.bind_error_channel(ERROR_CHANNEL);
    assert_eq!(profile.blob_grant(), Some(BlobGrant { upload: true }));
    assert!(profile.attribution_may_attach(Some("maker"), ERROR_CHANNEL));
    assert!(!profile.attribution_may_attach(Some("other"), ERROR_CHANNEL));
}

/// The burst must cover a boot-valid maximum-size surface's first-connect
/// reconcile — one `Subscribe` per bound channel in one burst — or a legitimate
/// connect becomes a violation. Asserted against the binding maximum, so the
/// property survives a retune of either number.
#[test]
fn the_subscribe_burst_covers_a_maximum_size_reconcile() {
    let burst = profile().subscribe_burst();
    let max_bindings = brenn_surface_schema::MAX_SURFACE_SUBSCRIPTION_BINDINGS as u32;
    assert!(
        burst >= max_bindings,
        "a burst of {burst} refuses a {max_bindings}-binding surface's reconcile"
    );
    // Plus one full detach/re-attach cycle of that surface.
    assert_eq!(burst, 3 * max_bindings);
}

/// **Two ports on one channel share one parked set.** The mirror is cut at
/// `(attribution, channel)`, so chrome's two ports onto `brenn:chrome-out` seed
/// once; page-local outputs, which the backend parks nothing on, are absent
/// entirely.
#[test]
fn parked_view_targets_dedupe_shared_channels_and_exclude_local() {
    assert_eq!(
        profile().deferred_view_targets(),
        &[
            DeferredTarget {
                channel: "brenn:chrome-out".to_string(),
                attribution: Some("chrome".to_string()),
            },
            DeferredTarget {
                channel: "ephemeral:chrome-eph".to_string(),
                attribution: Some("chrome".to_string()),
            },
        ]
    );
}

/// Lower `resolved` against a well-formed surface's description runtime — the
/// build path on its own, for the guards that fire before a `SurfaceRuntime`
/// exists. The runtime path reaches its own copy of the depth guard first, so a
/// test about *this* one must call the builder directly.
fn build_profile(resolved: &ResolvedSurface) -> SurfaceProfile {
    let description = runtime(two_component_surface()).description;
    SurfaceProfile::build(resolved, &description)
}

/// **An unbounded wire depth is boot's bug, not a runtime shrug.** The number
/// becomes a replay clamp; accepting `Unbounded` here would serve a subscription
/// no config can ask for.
#[test]
#[should_panic(expected = "brenn:shared resolves an unbounded push_depth")]
fn an_unbounded_wire_push_depth_is_a_boot_panic() {
    let mut resolved = two_component_surface();
    resolved.wire_subscriptions[0].subscription.push_depth = Depth::Unbounded;
    build_profile(&resolved);
}

/// The retain twin, which also proves the guard names the knob it read rather
/// than interpolating whichever one the caller passed first.
#[test]
#[should_panic(expected = "brenn:shared resolves an unbounded retain_depth")]
fn an_unbounded_wire_retain_depth_is_a_boot_panic() {
    let mut resolved = two_component_surface();
    resolved.wire_subscriptions[0].subscription.retain_depth = Depth::Unbounded;
    build_profile(&resolved);
}

/// **The two boot resolvers must agree about which bindings cross the wire.** A
/// transportable binding with no wire subscription would reach the page in the
/// bindings document and be missing from the attachment's authority, so the page
/// subscribes what it was told to and is killed for a violation — the server
/// refuses to boot instead. Pinned so the fail-fast cannot be dropped in a later
/// refactor with the suite still green; nothing else reaches it, because the
/// fixture rigs derive the missing subscription.
#[test]
#[should_panic(expected = "has no resolved wire subscription")]
fn a_transportable_binding_with_no_wire_subscription_is_a_boot_panic() {
    let mut resolved = two_component_surface();
    resolved.wire_subscriptions.clear();
    build_profile(&resolved);
}

/// An output naming an instance the component set does not carry has no
/// attribution to be published under, so the lowering refuses it rather than
/// silently minting a key for it.
#[test]
#[should_panic(expected = "absent from the resolved component set")]
fn an_output_naming_an_undeclared_instance_is_a_boot_panic() {
    let resolved = SurfaceFixture::new("deskbar", "chrome")
        .output("brenn:ghost-out", "ghost", "out")
        .build();
    build_profile(&resolved);
}

/// Every address a built profile admits, for subscribe or for publish under any
/// attribution, the bare identity's included.
fn admitted_addresses(profile: &SurfaceProfile) -> BTreeSet<String> {
    profile
        .subscribable
        .keys()
        .chain(profile.kernel_publishable.iter())
        .chain(profile.component_publishable.values().flatten())
        .cloned()
        .collect()
}

/// Every transportable address a binding of `resolved` names.
fn bound_addresses(resolved: &ResolvedSurface) -> BTreeSet<String> {
    resolved
        .subscriptions
        .iter()
        .map(|b| &b.channel_address)
        .chain(resolved.outputs.iter().map(|b| &b.channel_address))
        .filter(|address| !brenn_envelope::is_local_channel(address))
        .cloned()
        .collect()
}

/// **`platform_channels` is exactly what the profile admits beyond the
/// bindings.** A reload reads the list to learn which entries an attached
/// page can name; an address the profile admits and the list omits is one a
/// reload could replace under an attached session. Asked with and without an
/// error channel, both directions.
#[test]
fn platform_channels_are_what_the_profile_admits_besides_the_bindings() {
    let resolved = two_component_surface();
    let prefix = description_params().prefix;
    for error_channel in [None, Some(ERROR_CHANNEL)] {
        let mut runtime = runtime(resolved.clone());
        if let Some(channel) = error_channel {
            Arc::get_mut(&mut runtime.profile)
                .expect("the profile is not shared yet")
                .bind_error_channel(channel);
        }
        let platform: BTreeSet<String> =
            crate::platform_channels(&prefix, error_channel, &resolved)
                .into_iter()
                .collect();
        let bound = bound_addresses(&resolved);
        assert!(
            platform.is_disjoint(&bound),
            "no platform channel is a binding's: {platform:?} / {bound:?}"
        );
        let expected: BTreeSet<String> = bound.union(&platform).cloned().collect();
        assert_eq!(
            admitted_addresses(&runtime.profile),
            expected,
            "error channel {error_channel:?}"
        );
    }
}
