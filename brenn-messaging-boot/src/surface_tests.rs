//! Unit tests for `resolve_surfaces`,
//! plus the directory-level `validate_static_subscriptions_deliverable`
//! surface- and system-participant-coverage checks.

use super::test_fixtures::{
    brenn_entry, brenn_entry_with, dir_of, local_sub_raw, make_brenn_dir, minimal_surface_raw,
    own_subscriptions, shell_planes, surface_sub_raw, with_shell_planes,
};
use super::*;
use brenn_lib::config::AppConfig;
use brenn_lib::messaging::ComponentGrant;
use brenn_lib::messaging::Urgency;
use brenn_lib::messaging::config::{
    DEFAULT_SURFACE_PUBLISH_BURST, DEFAULT_SURFACE_PUBLISH_PER_SEC, ResolvedComponent,
    ResolvedLocalChannel, SurfaceCall, SurfaceCallRaw, SurfaceSubscriptionRaw,
};
use brenn_lib::messaging::config::{Depth, SendRate};

/// Global messaging defaults for resolution tests. Depths are not among them: a
/// surface binding's page queue is sized on the binding or on the channel it
/// binds, never globally.
fn test_globals() -> brenn_lib::messaging::config::MessagingGlobalConfig {
    brenn_lib::messaging::config::MessagingGlobalConfig::default()
}

/// `resolve_surfaces` with an empty auto wiring: every binding in this module
/// carries its own channel address, so the lowering pass has nothing to supply.
/// Tests that exercise connection-bound ports call `super::resolve_surfaces`
/// with a lowered wiring directly.
fn resolve_surfaces(
    raw_surfaces: &[brenn_lib::messaging::config::SurfaceConfigRaw],
    directory: &messaging::MessagingDirectory,
    globals: &brenn_lib::messaging::config::MessagingGlobalConfig,
) -> Vec<ResolvedSurface> {
    // Each fixture's class is taken to declare exactly the out ports its
    // instance binds, which is what a hand-written fixture means when it says
    // nothing about the vocabulary. One that says something is left alone.
    let raw_surfaces: Vec<brenn_lib::messaging::config::SurfaceConfigRaw> = raw_surfaces
        .iter()
        .cloned()
        .map(brenn_lib::messaging::config::SurfaceConfigRaw::implying_component_vocabularies)
        .collect();
    super::resolve_surfaces(
        &raw_surfaces,
        directory,
        globals,
        &super::auto::AutoWiring::default(),
        &[],
        &crate::test_fixtures::home_mqtt_clients(),
    )
}

/// A one-channel directory carrying a single `Surface("deskbar")` subscriber
/// on `brenn:surface-boot`. Used by both surface deliverability tests below.
fn surface_boot_directory() -> messaging::MessagingDirectory {
    use brenn_lib::messaging::config::{Depth, NoiseLevel, ResolvedChannel, Sink};
    use brenn_lib::messaging::{
        ChannelEntry, ChannelScheme, MessagingDirectory, SubscriberEntry, SubscriberEntryKind,
    };
    let entry = ChannelEntry {
        uuid: uuid::Uuid::new_v4(),
        address: brenn_lib::messaging::canonical_address("surface-boot"),
        description: None,
        resolved_channel: ResolvedChannel {
            send_rate: Default::default(),
            push_depth: Depth::Unbounded,
            retain_depth: Depth::Unbounded,
            standing_retain_depth: Depth::Unbounded,
            noise: NoiseLevel::Silent,
            sink: Sink::Drop,
            wake_min: brenn_lib::messaging::WakeMin::Normal,
            non_text: false,
            untyped_content_type: None,
        },
        subscribers: vec![SubscriberEntry {
            kind: SubscriberEntryKind::Surface("deskbar".to_string()),
            push_depth: Depth::Unbounded,
            retain_depth: Depth::Unbounded,
            noise: NoiseLevel::Silent,
            wake_min: None,
        }],
        transport_type: ChannelScheme::Brenn,
        mount: None,
    };
    MessagingDirectory::with_entries(vec![entry])
}

/// Build a `ResolvedSurface` named `deskbar` carrying `policy`; the other
/// fields are inert for the deliverability check.
fn surface_with_policy(policy: brenn_lib::access::AppPolicy) -> ResolvedSurface {
    brenn_surface_server::fixtures_config::SurfaceFixture::new("deskbar", "protobar")
        .policy(policy)
        .build()
}

/// The boot subscription-coverage check treats a `Surface` subscriber exactly
/// like App/Wasm: a Surface whose resolved surface policy covers the channel is
/// deliverable, so the validator accepts it without panic.
#[test]
fn validate_static_subscriptions_surface_covered_passes() {
    use brenn_lib::access::raw::ChannelMatcherRaw;
    use brenn_lib::messaging::AttachGrant;
    use indexmap::IndexMap as IM;

    let directory = surface_boot_directory();
    let apps: IM<String, AppConfig> = IM::new();
    let policy = brenn_lib::access::resolve::build_attach_policy(
        brenn_lib::access::resolve::AttachOwner::Surface("deskbar"),
        [AttachGrant::Subscribe],
        brenn_lib::access::raw::AttachAclsRaw {
            subscribe: &[ChannelMatcherRaw::Exact("surface-boot".to_string())],
            ..Default::default()
        },
    );
    // No panic: the surface policy authorizes delivery on brenn:surface-boot.
    validate_static_subscriptions_deliverable(
        &directory,
        &apps,
        &[],
        &[surface_with_policy(policy)],
        &[],
    );
}

/// A `Surface` subscriber whose resolved surface policy does not cover its
/// channel (empty `subscribe_acl`, so no covering matcher) is a dead
/// subscription — boot refuses to start, byte-for-byte the App/Wasm floor
/// parity behavior.
#[test]
#[should_panic(expected = "can never deliver on")]
fn validate_static_subscriptions_surface_uncovered_panics() {
    use brenn_lib::messaging::AttachGrant;
    use indexmap::IndexMap as IM;

    let directory = surface_boot_directory();
    let apps: IM<String, AppConfig> = IM::new();
    // Subscribe grant but no ACL matcher ⇒ allows_channel_access is false.
    let policy = brenn_lib::access::resolve::build_attach_policy(
        brenn_lib::access::resolve::AttachOwner::Surface("deskbar"),
        [AttachGrant::Subscribe],
        brenn_lib::access::raw::AttachAclsRaw::default(),
    );
    validate_static_subscriptions_deliverable(
        &directory,
        &apps,
        &[],
        &[surface_with_policy(policy)],
        &[],
    );
}

/// A one-channel directory carrying a single `System("relay")` subscriber on
/// `brenn:system-boot`, as `fold_spec_subscriptions` would produce. Used by
/// both system deliverability tests below.
fn system_boot_directory() -> messaging::MessagingDirectory {
    use brenn_lib::messaging::config::{Depth, NoiseLevel, ResolvedChannel, Sink};
    use brenn_lib::messaging::{
        ChannelEntry, ChannelScheme, MessagingDirectory, SubscriberEntry, SubscriberEntryKind,
    };
    let entry = ChannelEntry {
        uuid: uuid::Uuid::new_v4(),
        address: brenn_lib::messaging::canonical_address("system-boot"),
        description: None,
        resolved_channel: ResolvedChannel {
            send_rate: Default::default(),
            push_depth: Depth::Unbounded,
            retain_depth: Depth::Unbounded,
            standing_retain_depth: Depth::Unbounded,
            noise: NoiseLevel::Silent,
            sink: Sink::Drop,
            wake_min: brenn_lib::messaging::WakeMin::Normal,
            non_text: false,
            untyped_content_type: None,
        },
        subscribers: vec![SubscriberEntry {
            kind: SubscriberEntryKind::System("relay".to_string()),
            push_depth: Depth::Unbounded,
            retain_depth: Depth::Unbounded,
            noise: NoiseLevel::Silent,
            wake_min: None,
        }],
        transport_type: ChannelScheme::Brenn,
        mount: None,
    };
    MessagingDirectory::with_entries(vec![entry])
}

/// A `SystemParticipantSpec` named `relay` carrying `policy`.
fn system_spec_with_policy(
    policy: brenn_lib::access::AppPolicy,
) -> brenn_messaging::system::SystemParticipantSpec {
    brenn_messaging::system::SystemParticipantSpec {
        component: "relay",
        policy,
        subscriptions: vec!["brenn:system-boot".to_string()],
        noise: brenn_lib::messaging::config::NoiseLevel::Silent,
    }
}

/// A code-built policy with `MessagingSubscribe` and one exact `brenn_subscribe`
/// matcher on `channel`.
fn system_subscribe_policy(channel: &str) -> brenn_lib::access::AppPolicy {
    use brenn_envelope::grants::AppCapability;
    use brenn_lib::access::acl::{AclSet, ChannelMatcher};
    use brenn_lib::access::{AppPolicy, GrantSet};
    let mut grants = GrantSet::default();
    grants.insert(AppCapability::MessagingSubscribe);
    let mut acls = AclSet::default();
    acls.brenn_subscribe
        .push(ChannelMatcher::Exact(channel.to_string()));
    AppPolicy {
        grants,
        acls,
        tool_grants: std::collections::BTreeMap::new(),
    }
}

/// A `System` subscriber whose spec policy covers its subscribed channel passes
/// the deliverability check — the former skip arm is gone; system participants
/// are validated like every other static subscriber.
#[test]
fn validate_static_subscriptions_system_covered_passes() {
    use indexmap::IndexMap as IM;
    let directory = system_boot_directory();
    let apps: IM<String, AppConfig> = IM::new();
    validate_static_subscriptions_deliverable(
        &directory,
        &apps,
        &[],
        &[],
        &[system_spec_with_policy(system_subscribe_policy(
            "system-boot",
        ))],
    );
}

/// A `System` subscriber whose code-built policy cannot deliver on its own
/// subscribed channel is a host wiring bug — boot refuses to start (the old
/// skip arm's test inverse).
#[test]
#[should_panic(expected = "can never deliver on")]
fn validate_static_subscriptions_system_uncovered_panics() {
    use indexmap::IndexMap as IM;
    let directory = system_boot_directory();
    let apps: IM<String, AppConfig> = IM::new();
    // Policy covers a different channel, so allows_channel_access is false.
    validate_static_subscriptions_deliverable(
        &directory,
        &apps,
        &[],
        &[],
        &[system_spec_with_policy(system_subscribe_policy(
            "elsewhere",
        ))],
    );
}

// --- resolve_surfaces fixtures ---

/// An `ephemeral:` `ChannelEntry` carrying a bounded `push_depth`, so a binding
/// that states none resolves off this rung to a legal page-queue depth.
fn ephem(name: &str) -> brenn_lib::messaging::ChannelEntry {
    use brenn_lib::messaging::config::{Depth, NoiseLevel};
    ephem_with(name, Depth::Bounded(8), 1, NoiseLevel::Silent)
}

/// Like [`ephem`] but with an explicit channel-rung `push_depth`, `retain_depth`,
/// and `noise` — for the binding → channel inheritance tests.
fn ephem_with(
    name: &str,
    push_depth: brenn_lib::messaging::config::Depth,
    retain_depth: u64,
    noise: brenn_lib::messaging::config::NoiseLevel,
) -> brenn_lib::messaging::ChannelEntry {
    use brenn_lib::messaging::config::{Depth, ResolvedChannel, Sink};
    brenn_lib::messaging::ChannelEntry {
        uuid: brenn_lib::messaging::ephemeral_channel_uuid_from_name(name),
        address: format!("ephemeral:{name}"),
        description: None,
        resolved_channel: ResolvedChannel {
            send_rate: Default::default(),
            push_depth,
            retain_depth: Depth::Bounded(retain_depth),
            standing_retain_depth: Depth::Bounded(retain_depth),
            noise,
            sink: Sink::Drop,
            wake_min: brenn_lib::messaging::WakeMin::Normal,
            non_text: false,
            untyped_content_type: None,
        },
        subscribers: vec![],
        transport_type: brenn_lib::messaging::ChannelScheme::Ephemeral,
        mount: None,
    }
}

/// A stand-in class-file hash for `kind`. Hashing per-kind bytes keeps the
/// whole-value pin honest and two kinds distinguishable.
fn spec_hash(kind: &str) -> String {
    brenn_lib::util::sha256_hex(format!("// specification for {kind}\n").as_bytes())
}

/// A valid `[[surface]]` raw block: one bound component (`protobar`) with an
/// ephemeral input + a brenn output, one presentational component (`sidecar`,
/// no bindings — pins the allowed "component with no ports" case), the required
/// `chrome` singleton, and grants + ACLs that cover both bindings.
fn valid_surface_raw() -> brenn_lib::messaging::config::SurfaceConfigRaw {
    use brenn_lib::access::raw::ChannelMatcherRaw;
    use brenn_lib::messaging::AttachGrant;
    use brenn_lib::messaging::config::{SurfaceComponentRaw, SurfaceConfigRaw, SurfaceOutputRaw};
    SurfaceConfigRaw {
        grants: vec![AttachGrant::EphemeralSubscribe, AttachGrant::Publish],
        publish_acl: vec![ChannelMatcherRaw::Exact("alerts".to_string())],
        ephemeral_subscribe_acl: vec![ChannelMatcherRaw::Exact("protobar-demo".to_string())],
        components: vec![
            SurfaceComponentRaw {
                spec_sha256: spec_hash("protobar"),
                grants: vec![ComponentGrant::Ports],
                ..SurfaceComponentRaw::minimal("protobar")
            },
            SurfaceComponentRaw {
                spec_sha256: spec_hash("sidecar"),
                grants: vec![ComponentGrant::Ports],
                ..SurfaceComponentRaw::minimal("sidecar")
            },
            SurfaceComponentRaw {
                spec_sha256: spec_hash("chrome"),
                grants: vec![
                    ComponentGrant::Ports,
                    ComponentGrant::Dom,
                    ComponentGrant::PageDom,
                ],
                chrome: true,
                ..SurfaceComponentRaw::minimal("chrome")
            },
        ],
        subscriptions: [
            vec![surface_sub_raw(
                "ephemeral:protobar-demo",
                "protobar",
                "messages",
            )],
            shell_planes("chrome"),
        ]
        .concat(),
        outputs: vec![SurfaceOutputRaw {
            instance: "protobar".to_string(),
            port: "out".to_string(),
            channel: Some("brenn:alerts".to_string()),
            urgency: None,
            publish_per_activation: None,
            publish_capacity: None,
            non_text: false,
            mqtt: Default::default(),
        }],
        ..minimal_surface_raw()
    }
}

/// The channels the valid surface binds — `brenn:alerts` and
/// `ephemeral:protobar-demo` — in one directory, the shape boot hands
/// `resolve_surfaces`.
fn surface_dir() -> MessagingDirectory {
    dir_of(vec![brenn_entry("brenn:alerts"), ephem("protobar-demo")])
}

/// [`surface_dir`] with the ephemeral channel replaced by the caller's own
/// entry — for the tests about what a binding inherits from its channel rung.
fn surface_dir_with(ephemeral: brenn_lib::messaging::ChannelEntry) -> MessagingDirectory {
    dir_of(vec![brenn_entry("brenn:alerts"), ephemeral])
}

/// A surface with one `brenn:alerts` durable subscription, granted Subscribe
/// plus a covering `subscribe_acl`. The bound `brenn:alerts` channel comes
/// from `make_brenn_dir` (push/retain Unbounded, noise Silent, wake_min
/// Normal), so the subscription sets explicit **bounded** push/retain depths —
/// a durable surface binding whose resolved depths are unbounded is a boot
/// panic (the per-subscribe replay must be bounded).
fn durable_surface_raw() -> brenn_lib::messaging::config::SurfaceConfigRaw {
    use brenn_lib::access::raw::ChannelMatcherRaw;
    use brenn_lib::messaging::AttachGrant;
    use brenn_lib::messaging::config::{Depth, SurfaceConfigRaw, SurfaceSubscriptionRaw};
    with_shell_planes(SurfaceConfigRaw {
        grants: vec![AttachGrant::Subscribe],
        subscribe_acl: vec![ChannelMatcherRaw::Exact("alerts".to_string())],
        subscriptions: vec![SurfaceSubscriptionRaw {
            push_depth: Some(Depth::Bounded(8)),
            retain_depth: Some(Depth::Bounded(4)),
            ..surface_sub_raw("brenn:alerts", "protobar", "messages")
        }],
        ..minimal_surface_raw()
    })
}

/// A declared component instance whose `instance` id is stated explicitly, so a
/// test can add a *sibling* of an existing kind — the multi-instance shape the
/// per-instance principal exists for.
fn component_raw(instance: &str) -> brenn_lib::messaging::config::SurfaceComponentRaw {
    brenn_lib::messaging::config::SurfaceComponentRaw {
        instance: Some(instance.to_string()),
        spec_sha256: spec_hash("agenda"),
        grants: vec![ComponentGrant::Ports],
        ..brenn_lib::messaging::config::SurfaceComponentRaw::minimal("agenda")
    }
}

/// A `MessagingDirectory` holding one `brenn:` channel with **bounded** push
/// and retain depths — the inheritance target for a durable surface binding
/// that leaves its own knobs unset (unbounded channel defaults are rejected at
/// boot, so the inherit test cannot use `make_brenn_dir`).
fn make_bounded_brenn_dir(chan_addr: &str) -> MessagingDirectory {
    dir_of(vec![brenn_entry_with(
        chan_addr,
        Depth::Bounded(16),
        Depth::Bounded(8),
        NoiseLevel::Silent,
    )])
}

// --- resolve_surfaces tests ---

/// The operator's per-output `urgency` survives boot resolution.
///
/// The one link in the config knob's chain nothing else pins: every other
/// fixture leaves `urgency` unset and every downstream assertion expects
/// `Normal`, so replacing the resolution with a bare `Urgency::Normal` constant
/// passes them all — the knob would be silently dead, config accepted and
/// parsed and then thrown away. `High` (not `Normal`) is the point: at `Normal`
/// the assertion cannot tell resolution from a hard-coded constant.
#[test]
fn a_configured_output_urgency_resolves_onto_the_output() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.outputs[0].urgency = Some(Urgency::High);
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(resolved[0].outputs[0].default_urgency, Urgency::High);
}

/// The `chrome` flag on a `[[surface.component]]` survives boot resolution onto
/// its `ResolvedComponent`, so the server can advertise the chrome instance.
/// Default false leaves siblings unmarked; setting it on one carries through.
#[test]
fn the_chrome_flag_resolves_onto_its_component() {
    let dir = surface_dir();
    let raw = valid_surface_raw();
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    // The fixture's chrome component is the third one; the two application
    // components must resolve unmarked.
    assert!(
        resolved[0].components[2].chrome,
        "chrome flag lost in resolution"
    );
    assert!(
        !resolved[0].components[0].chrome && !resolved[0].components[1].chrome,
        "sibling wrongly marked chrome"
    );
}

/// The unset twin: no configured urgency falls to `normal`, the same one-step
/// port → global ladder `[[wasm_consumer]] [[output]]` uses.
#[test]
fn an_unset_output_urgency_falls_back_to_normal() {
    let dir = surface_dir();
    let raw = valid_surface_raw();
    assert_eq!(raw.outputs[0].urgency, None, "fixture leaves it unset");
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(resolved[0].outputs[0].default_urgency, Urgency::Normal);
}

/// Every rung of the ladder round-trips, not just the two the other tests
/// happen to name — an `unwrap_or` that mapped some rung to a neighbour would
/// otherwise survive.
#[test]
fn every_urgency_rung_resolves_onto_the_output() {
    let dir = surface_dir();
    for urgency in Urgency::ALL {
        let mut raw = valid_surface_raw();
        raw.outputs[0].urgency = Some(urgency);
        let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
        assert_eq!(
            resolved[0].outputs[0].default_urgency, urgency,
            "output urgency {urgency:?} must survive resolution"
        );
    }
}

/// Happy path: bindings resolve, the presentational component is allowed, and
/// the carried policy enforces the same two-factor decision the coverage
/// checks used.
#[test]
fn surface_resolves_happy_path() {
    let dir = surface_dir();
    let resolved = resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
    assert_eq!(resolved.len(), 1);
    let s = &resolved[0];
    assert_eq!(s.slug, "deskbar");
    assert_eq!(
        s.components,
        vec![
            ResolvedComponent {
                spec_sha256: spec_hash("protobar"),
                declared_out_ports: ["out".to_string()].into(),
                grants: [ComponentGrant::Ports].into(),
                ..ResolvedComponent::minimal("protobar", "protobar")
            },
            ResolvedComponent {
                spec_sha256: spec_hash("sidecar"),
                grants: [ComponentGrant::Ports].into(),
                ..ResolvedComponent::minimal("sidecar", "sidecar")
            },
            ResolvedComponent {
                spec_sha256: spec_hash("chrome"),
                grants: [
                    ComponentGrant::Ports,
                    ComponentGrant::Dom,
                    ComponentGrant::PageDom,
                ]
                .into(),
                chrome: true,
                ..ResolvedComponent::minimal("chrome", "chrome")
            },
        ]
    );
    assert_eq!(own_subscriptions(s).len(), 1);
    assert_eq!(
        s.subscriptions[0].channel_address,
        "ephemeral:protobar-demo"
    );
    assert_eq!(s.subscriptions[0].instance, "protobar");
    assert_eq!(s.subscriptions[0].port, "messages");
    assert_eq!(s.outputs.len(), 1);
    assert_eq!(s.outputs[0].channel_address, "brenn:alerts");
    assert_eq!(s.outputs[0].instance, "protobar");
    assert_eq!(s.outputs[0].port, "out");
    // Policy carried; it must authorize exactly what the bindings need.
    assert!(s.policy.allows_channel_access("ephemeral:protobar-demo"));
    assert!(s.policy.allows_brenn_publish("alerts"));
    // Access + budget defaults when the fields are unset.
    assert!(s.allowed_users.is_empty());
    assert!(s.user_has_access("anyone"));
    assert_eq!(s.publish_burst, DEFAULT_SURFACE_PUBLISH_BURST);
    assert_eq!(s.publish_per_sec, DEFAULT_SURFACE_PUBLISH_PER_SEC);
}

/// The wire table names every transportable channel the bindings do, once, in
/// first-binding order — subscriptions, then outputs — with the directory's
/// declaration of each; a page-local binding adds nothing to it.
#[test]
fn the_wire_table_holds_each_bound_transportable_channel_once_in_binding_order() {
    use brenn_lib::messaging::config::{ResolvedWireChannel, SurfaceOutputRaw};
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    // A second reader of the ephemeral channel, and a second writer of the
    // durable one: neither adds an entry.
    raw.subscriptions.push(surface_sub_raw(
        "ephemeral:protobar-demo",
        "sidecar",
        "messages",
    ));
    raw.outputs.push(SurfaceOutputRaw {
        instance: "sidecar".to_string(),
        port: "out".to_string(),
        ..raw.outputs[0].clone()
    });
    raw.components[1].declared_out_ports = vec!["out".to_string()];
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(
        resolved[0].wire_channels,
        vec![
            ResolvedWireChannel {
                address: "ephemeral:protobar-demo".to_string(),
                non_text: false,
                fetch_bytes: 0,
            },
            ResolvedWireChannel {
                address: "brenn:alerts".to_string(),
                non_text: false,
                fetch_bytes: 0,
            },
        ]
    );
}

/// [`valid_surface_raw`] with `instance` granted `blobs` beside its `ports`.
fn with_blobs(
    mut raw: brenn_lib::messaging::config::SurfaceConfigRaw,
    instance: &str,
) -> brenn_lib::messaging::config::SurfaceConfigRaw {
    raw.components
        .iter_mut()
        .find(|c| c.kind == instance)
        .expect("the fixture declares the instance")
        .grants
        .push(ComponentGrant::Blobs);
    raw
}

/// The fetch bound each wire entry carries: an unstated binding of an instance
/// granted `blobs` takes the default, one of any other instance fetches
/// nothing, and an output contributes nothing.
#[test]
fn an_unstated_fetch_bound_defaults_by_the_instances_blobs_grant() {
    let fetch_of = |raw| {
        let resolved = resolve_surfaces(&[raw], &surface_dir(), &test_globals());
        resolved[0]
            .wire_channels
            .iter()
            .map(|w| (w.address.clone(), w.fetch_bytes))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        fetch_of(valid_surface_raw()),
        vec![
            ("ephemeral:protobar-demo".to_string(), 0),
            ("brenn:alerts".to_string(), 0),
        ],
        "no instance is granted blobs"
    );
    assert_eq!(
        fetch_of(with_blobs(valid_surface_raw(), "protobar")),
        vec![
            (
                "ephemeral:protobar-demo".to_string(),
                brenn_surface_schema::DEFAULT_FETCH_BYTES
            ),
            ("brenn:alerts".to_string(), 0),
        ],
        "the granted reader takes the default; its output fetches nothing"
    );
}

/// The channel's bound is the largest among its bindings on the surface, in
/// either order of statement; an explicit `0` fetches nothing for its own
/// binding and lowers nothing another binding asked for.
#[test]
fn the_channels_fetch_bound_folds_its_bindings_by_max() {
    let resolve = |first: Option<u64>, second: Option<u64>| {
        let mut raw = with_blobs(with_blobs(valid_surface_raw(), "protobar"), "sidecar");
        raw.subscriptions[0].fetch_bytes = first;
        raw.subscriptions.push(SurfaceSubscriptionRaw {
            fetch_bytes: second,
            ..surface_sub_raw("ephemeral:protobar-demo", "sidecar", "messages")
        });
        resolve_surfaces(&[raw], &surface_dir(), &test_globals())[0].wire_channels[0].fetch_bytes
    };
    assert_eq!(resolve(Some(4096), Some(8 << 20)), 8 << 20);
    assert_eq!(resolve(Some(8 << 20), Some(4096)), 8 << 20);
    assert_eq!(resolve(Some(0), Some(4096)), 4096);
    assert_eq!(resolve(Some(0), Some(0)), 0);
    assert_eq!(
        resolve(Some(4096), None),
        brenn_surface_schema::DEFAULT_FETCH_BYTES,
        "an unstated binding of a granted instance counts at the default"
    );
}

/// The cap itself is legal: a single attachment always fits the page.
#[test]
fn a_fetch_bound_at_the_page_cap_is_admitted() {
    let mut raw = with_blobs(valid_surface_raw(), "protobar");
    raw.subscriptions[0].fetch_bytes = Some(brenn_surface_schema::PAGE_BLOB_BYTES);
    let resolved = resolve_surfaces(&[raw], &surface_dir(), &test_globals());
    assert_eq!(
        resolved[0].wire_channels[0].fetch_bytes,
        brenn_surface_schema::PAGE_BLOB_BYTES
    );
}

#[test]
#[should_panic(expected = "sets fetch_bytes to 67108865, over the 67108864 bytes a page holds")]
fn a_fetch_bound_over_the_page_cap_is_refused() {
    let mut raw = with_blobs(valid_surface_raw(), "protobar");
    raw.subscriptions[0].fetch_bytes = Some(brenn_surface_schema::PAGE_BLOB_BYTES + 1);
    resolve_surfaces(&[raw], &surface_dir(), &test_globals());
}

/// Only an instance granted `blobs` can read what the page fetches, so a bound
/// stated on any other instance's binding is dead config — `0` included.
#[test]
#[should_panic(
    expected = "port \"messages\" on channel \"ephemeral:protobar-demo\" sets \
                           fetch_bytes, but the instance is not granted `blobs`"
)]
fn a_fetch_bound_on_an_instance_without_the_blobs_grant_is_refused() {
    let mut raw = valid_surface_raw();
    raw.subscriptions[0].fetch_bytes = Some(0);
    resolve_surfaces(&[raw], &surface_dir(), &test_globals());
}

/// A page-local message never crosses the wire, so it names nothing the page
/// could fetch.
#[test]
#[should_panic(
    expected = "on channel \"local:page-bus\" sets fetch_bytes, but a page-local \
                           channel never crosses the wire"
)]
fn a_fetch_bound_on_a_page_local_binding_is_refused() {
    let mut raw = with_blobs(local_surface_raw(), "protobar");
    raw.subscriptions[0].fetch_bytes = Some(4096);
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

/// A page-local binding of an instance granted `blobs` fetches nothing and
/// adds no wire entry.
#[test]
fn an_unstated_fetch_bound_on_a_page_local_binding_is_zero() {
    let raw = with_blobs(local_surface_raw(), "protobar");
    let resolved = resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
    assert!(resolved[0].wire_channels.is_empty());
}

/// A surface bound only to page-local channels has an empty wire table.
#[test]
fn a_page_local_surface_has_an_empty_wire_table() {
    let resolved = resolve_surfaces(&[local_surface_raw()], &dir_of(vec![]), &test_globals());
    assert!(!resolved[0].local_channels.is_empty());
    assert!(resolved[0].wire_channels.is_empty());
}

/// A component's declared out-port vocabulary reaches the resolved instance
/// whole: the bound port and the ports the surface leaves unwired alike.
///
/// The unwired half is the point. An unbound port appears in no
/// `[[surface.output]]`, so before this the kernel had no way to tell a port
/// the author declared and the deployer left unheard from a name no
/// specification mentions.
#[test]
fn a_resolved_component_carries_the_ports_its_class_declares_but_binds_none_of() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].declared_out_ports =
        vec!["out".to_string(), "tick".to_string(), "unheard".to_string()];
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    let component = &resolved[0].components[0];
    assert_eq!(
        component
            .declared_out_ports
            .iter()
            .cloned()
            .collect::<Vec<_>>(),
        ["out", "tick", "unheard"],
    );
    assert_eq!(
        resolved[0].outputs.len(),
        1,
        "only the bound port has a sink; the other two are vocabulary and nothing else",
    );
}

/// A bound output the class does not declare is the two halves of lowering
/// disagreeing about which class the instance is an instance of — the compiler
/// refuses the binding, so reaching resolution with one means something above
/// is broken.
#[test]
#[should_panic(expected = "is not in its class's declared out-port vocabulary")]
fn a_surface_output_outside_the_declared_vocabulary_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].declared_out_ports = vec!["unheard".to_string()];
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// A sync port that names a bound port is a vocabulary the kernel cannot serve:
/// the fabricated request window would carry the bound port's name. Belt and
/// suspenders over the compiler's duplicate-declaration rule.
#[test]
#[should_panic(expected = "is also a bound input or output port")]
fn a_surface_sync_port_naming_a_bound_port_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].sync_ports = vec!["messages".to_string()];
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// A declared name is held to the charset every port name is held to: it is
/// what the kernel compares a component's publish against, and what a trap
/// diagnostic prints.
#[test]
#[should_panic(expected = "declared out-port name \"bad port\"")]
fn a_declared_surface_out_port_outside_the_charset_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].declared_out_ports = vec!["bad port".to_string(), "out".to_string()];
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// A vocabulary that names one port twice is a lowered set that is not a set.
/// Refused rather than deduplicated: the two halves of lowering disagree, and
/// which one is right is not this code's guess to make.
#[test]
#[should_panic(expected = "declared out-port name \"out\" appears twice")]
fn a_declared_surface_out_port_named_twice_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].declared_out_ports = vec!["out".to_string(), "out".to_string()];
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "declared out-port name must be non-empty")]
fn an_empty_declared_surface_out_port_name_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].declared_out_ports = vec![String::new(), "out".to_string()];
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// A page-placed component subscribing to another consumer's result inbox would
/// reach a channel that exists in the directory — nothing else here would refuse
/// it. The namespace rule is the whole of the answer, and the same one a backend
/// consumer gets.
#[test]
#[should_panic(expected = "which is in a namespace the tool substrate owns")]
fn a_surface_subscription_on_a_tool_results_address_panics() {
    let dir = dir_of(vec![
        brenn_entry("brenn:alerts"),
        brenn_entry("brenn:tool-results/git-sync-consumer"),
    ]);
    let mut raw = valid_surface_raw();
    raw.subscriptions = vec![surface_sub_raw(
        "brenn:tool-results/git-sync-consumer",
        "protobar",
        "messages",
    )];
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// The publish arm of the same rule: an output onto a tool's request channel
/// would give a page direct publish access to a channel it must not reach.
#[test]
#[should_panic(expected = "which is in a namespace the tool substrate owns")]
fn a_surface_output_on_a_tools_address_panics() {
    let dir = dir_of(vec![
        brenn_entry("brenn:alerts"),
        brenn_entry("brenn:tools/git-repo-pull"),
        ephem("protobar-demo"),
    ]);
    let mut raw = valid_surface_raw();
    raw.outputs[0].channel = Some("brenn:tools/git-repo-pull".to_string());
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// An output onto an MQTT egress channel would let a page publish past the
/// host's admission, the only writer an egress channel has.
#[test]
#[should_panic(expected = "which is in the egress namespace")]
fn a_surface_output_on_an_mqtt_egress_channel_panics() {
    let dir = dir_of(vec![
        brenn_entry("brenn:alerts"),
        brenn_messaging::mqtt_outbound::mqtt_egress_entry(
            "home",
            &brenn_lib::messaging::config::SystemChannelTuning::default(),
            &test_globals(),
        ),
        ephem("protobar-demo"),
    ]);
    let mut raw = valid_surface_raw();
    raw.outputs[0].channel = Some("brenn:egress/mqtt/home".to_string());
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// A surface may be bound to a transportable `non_text` channel without its
/// ports stating it, in either direction; the resolved table carries each
/// channel's declaration in first-binding order.
#[test]
fn a_surface_bound_to_a_non_text_channel_resolves_with_its_declaration() {
    use brenn_lib::messaging::config::ResolvedWireChannel;
    let mut frames = ephem("protobar-demo");
    frames.resolved_channel.non_text = true;
    let resolved = resolve_surfaces(
        &[valid_surface_raw()],
        &surface_dir_with(frames),
        &test_globals(),
    );
    assert_eq!(
        resolved[0].wire_channels,
        vec![
            ResolvedWireChannel {
                address: "ephemeral:protobar-demo".to_string(),
                non_text: true,
                fetch_bytes: 0,
            },
            ResolvedWireChannel {
                address: "brenn:alerts".to_string(),
                non_text: false,
                fetch_bytes: 0,
            },
        ]
    );

    let mut alerts = brenn_entry("brenn:alerts");
    alerts.resolved_channel.non_text = true;
    let dir = dir_of(vec![alerts, ephem("protobar-demo")]);
    let resolved = resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
    assert_eq!(
        resolved[0]
            .wire_channels
            .iter()
            .map(|w| (w.address.as_str(), w.non_text))
            .collect::<Vec<_>>(),
        [("ephemeral:protobar-demo", false), ("brenn:alerts", true)]
    );
}

/// A port stating `non_text` on a channel declared `non_text` resolves, in
/// either direction.
#[test]
fn a_port_stating_non_text_on_a_declared_channel_resolves() {
    let mut frames = ephem("protobar-demo");
    frames.resolved_channel.non_text = true;
    let mut alerts = brenn_entry("brenn:alerts");
    alerts.resolved_channel.non_text = true;
    let dir = dir_of(vec![alerts, frames]);
    let mut raw = valid_surface_raw();
    raw.subscriptions[0].non_text = true;
    raw.outputs[0].non_text = true;
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert!(resolved[0].wire_channels.iter().all(|w| w.non_text));
}

/// The fixture surface with `sidecar` answering `protobar`'s call.
fn surface_raw_with_call(
    calls: Vec<SurfaceCallRaw>,
) -> brenn_lib::messaging::config::SurfaceConfigRaw {
    let mut raw = valid_surface_raw();
    raw.components[0].call_ports = vec!["lookup".to_string()];
    raw.components[1].sync_ports = vec!["resolve".to_string()];
    raw.calls = calls;
    raw
}

#[test]
fn a_surface_carries_the_call_bindings_the_document_wired() {
    let dir = surface_dir();
    let raw = surface_raw_with_call(vec![SurfaceCallRaw {
        instance: "protobar".to_string(),
        port: "lookup".to_string(),
        target_instance: "sidecar".to_string(),
        target_port: "resolve".to_string(),
    }]);
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(
        resolved[0].calls,
        vec![SurfaceCall {
            instance: "protobar".to_string(),
            port: "lookup".to_string(),
            target_instance: "sidecar".to_string(),
            target_port: "resolve".to_string(),
        }],
    );
}

#[test]
#[should_panic(expected = "vocabulary does not describe the lowered bindings")]
fn a_surface_call_binding_outside_the_declared_vocabulary_panics() {
    let dir = surface_dir();
    let mut raw = surface_raw_with_call(vec![SurfaceCallRaw {
        instance: "protobar".to_string(),
        port: "lookup".to_string(),
        target_instance: "sidecar".to_string(),
        target_port: "resolve".to_string(),
    }]);
    raw.components[0].call_ports.clear();
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// A call port that names a bound port is the sync twin's rule one rung over: a
/// call port names no channel, so one name standing for both is lowering and
/// resolution disagreeing about this class's vocabulary.
#[test]
#[should_panic(expected = "declares call port \"messages\", which is also a bound input")]
fn a_surface_call_port_naming_a_bound_port_panics() {
    let dir = surface_dir();
    let mut raw = surface_raw_with_call(vec![]);
    raw.components[0].call_ports = vec!["messages".to_string()];
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// The one rule that is this placement's alone: the caller is an instance this
/// surface declares. It is also how the caller's own vocabulary is found, so a
/// binding naming a stranger has no class to be held against at all.
#[test]
#[should_panic(expected = "names an instance this surface does not declare")]
fn a_surface_call_from_an_instance_the_surface_does_not_declare_panics() {
    let dir = surface_dir();
    let raw = surface_raw_with_call(vec![SurfaceCallRaw {
        instance: "stranger".to_string(),
        port: "lookup".to_string(),
        target_instance: "sidecar".to_string(),
        target_port: "resolve".to_string(),
    }]);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "both `call` and `sync`")]
fn a_surface_port_declared_both_call_and_sync_panics() {
    let dir = surface_dir();
    let mut raw = surface_raw_with_call(vec![]);
    raw.components[1].call_ports = vec!["resolve".to_string()];
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "does not declare — a call reaches a peer of the caller's own")]
fn a_surface_call_to_an_instance_of_another_placement_panics() {
    let dir = surface_dir();
    let raw = surface_raw_with_call(vec![SurfaceCallRaw {
        instance: "protobar".to_string(),
        port: "lookup".to_string(),
        target_instance: "stranger".to_string(),
        target_port: "resolve".to_string(),
    }]);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "declare `sync` (it declares")]
fn a_surface_call_to_an_undeclared_sync_port_panics() {
    let dir = surface_dir();
    let raw = surface_raw_with_call(vec![SurfaceCallRaw {
        instance: "protobar".to_string(),
        port: "lookup".to_string(),
        target_instance: "sidecar".to_string(),
        target_port: "messages".to_string(),
    }]);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// A cycle on the page is worse than on the backend: the gate's assert runs
/// inside the kernel on the browser's main thread, so a cycle that reaches it
/// kills the whole tab, at whatever moment a gesture first reaches the cycle.
/// Refusing the surface at boot is the same rule the consumer placement gets.
#[test]
#[should_panic(expected = "a caller waits for its callee, so a cycle of calls is a deadlock")]
fn a_surface_call_cycle_panics() {
    let dir = surface_dir();
    let mut raw = surface_raw_with_call(vec![SurfaceCallRaw {
        instance: "protobar".to_string(),
        port: "lookup".to_string(),
        target_instance: "sidecar".to_string(),
        target_port: "resolve".to_string(),
    }]);
    raw.components[0].sync_ports = vec!["answer".to_string()];
    raw.components[1].call_ports = vec!["back".to_string()];
    raw.calls.push(SurfaceCallRaw {
        instance: "sidecar".to_string(),
        port: "back".to_string(),
        target_instance: "protobar".to_string(),
        target_port: "answer".to_string(),
    });
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "is bound twice")]
fn a_surface_call_port_bound_twice_panics() {
    let dir = surface_dir();
    let call = SurfaceCallRaw {
        instance: "protobar".to_string(),
        port: "lookup".to_string(),
        target_instance: "sidecar".to_string(),
        target_port: "resolve".to_string(),
    };
    let raw = surface_raw_with_call(vec![call.clone(), call]);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// The field-by-field pin on what resolution puts on a `ResolvedComponent`.
///
/// [`surface_resolves_happy_path`] compares whole values, but every literal in
/// it is written as an override of `ResolvedComponent::minimal`, so a field
/// added to the struct would be filled by `minimal` everywhere and asserted by
/// nothing. This destructures the resolved value instead: a new field fails to
/// compile here until someone states what resolution is supposed to put in it.
#[test]
fn every_field_of_a_resolved_component_is_pinned() {
    let dir = surface_dir();
    let resolved = resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
    let ResolvedComponent {
        instance,
        kind,
        spec_sha256,
        declared_out_ports,
        port_parameters,
        mqtt_typed_ports,
        sync_ports,
        call_ports,
        send_budget,
        parked_batch_depth,
        chrome,
        config,
        grants,
    } = &resolved[0].components[0];

    assert!(call_ports.is_empty());
    assert_eq!(instance, "protobar");
    assert_eq!(kind, "protobar");
    assert_eq!(*spec_sha256, spec_hash("protobar"));
    // The class's whole outbound vocabulary, carried through lowering: this
    // instance declares one out port, and it is the one the surface binds.
    assert_eq!(
        declared_out_ports.iter().cloned().collect::<Vec<_>>(),
        ["out".to_string()]
    );
    // The class's port forms, carried through lowering: this class declares
    // no parameter and no typed port.
    assert!(port_parameters.is_empty());
    assert!(mqtt_typed_ports.is_empty());
    // `protobar` holds `dom` but never listens, so it declares no sync port.
    assert!(sync_ports.is_empty());
    assert_eq!(
        *send_budget,
        brenn_lib::messaging::config::AttachSendBudget::default()
    );
    assert_eq!(
        *parked_batch_depth,
        brenn_lib::messaging::config::DEFAULT_PARKED_BATCH_DEPTH
    );
    // The chrome singleton is the third component, not this one.
    assert!(!chrome);
    assert!(config.is_empty());
    assert_eq!(
        grants.iter().copied().collect::<Vec<_>>(),
        [ComponentGrant::Ports]
    );

    // The one field the first component cannot exercise.
    assert!(resolved[0].components[2].chrome);
}

/// Injection adds the substrate error-reporting grant to every surface policy:
/// `MessagingPublish` + a covering `brenn_publish` matcher on the bare error
/// channel, leaving the surface's own publish coverage intact.
#[test]
fn inject_surface_error_grant_adds_covering_publish_acl() {
    let dir = surface_dir();
    let mut resolved = resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
    // Before injection the surface has a publish grant (for brenn:alerts) but no
    // matcher covering the error channel, so it cannot publish there.
    assert!(!resolved[0].policy.allows_brenn_publish("surface-errors"));

    inject_surface_error_grant(&mut resolved, "surface-errors");

    let s = &resolved[0];
    assert!(
        s.policy.allows_brenn_publish("surface-errors"),
        "injected grant + exact ACL must authorize the error channel"
    );
    // The surface's own publish coverage is untouched.
    assert!(s.policy.allows_brenn_publish("alerts"));
}

/// Injection adds the surface self-description telemetry grant: a
/// `MessagingPublish` grant plus exact `brenn_publish` matchers on the surface's
/// own geometry and status channels only, leaving its own publish coverage intact.
#[test]
fn inject_surface_geometry_status_grants_adds_covering_publish_acls() {
    let dir = surface_dir();
    let mut resolved = resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
    let slug = resolved[0].slug.clone();
    assert!(
        !resolved[0]
            .policy
            .allows_brenn_publish(&format!("surface.surface.{slug}.geometry"))
    );

    inject_surface_geometry_status_grants(&mut resolved, "surface");

    let s = &resolved[0];
    assert!(
        s.policy
            .allows_brenn_publish(&format!("surface.surface.{slug}.geometry")),
        "injected grant must authorize the geometry channel"
    );
    assert!(
        s.policy
            .allows_brenn_publish(&format!("surface.surface.{slug}.status")),
        "injected grant must authorize the status channel"
    );
    // Scoped to exactly its own two channels, not a foreign surface's.
    assert!(
        !s.policy
            .allows_brenn_publish("surface.surface.other.geometry")
    );
    // The surface's own publish coverage is untouched.
    assert!(s.policy.allows_brenn_publish("alerts"));
}

/// Injection adds the config-channel subscribe grant: an `EphemeralSubscribe`
/// grant plus an exact `ephemeral_subscribe` matcher on the surface's own
/// bindings channel only, leaving its own subscribe coverage intact.
#[test]
fn inject_surface_config_subscribe_grants_adds_covering_subscribe_acl() {
    let dir = surface_dir();
    let mut resolved = resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
    let slug = resolved[0].slug.clone();
    let own = format!("surface.surface.{slug}.bindings");
    assert!(!resolved[0].policy.allows_ephemeral_delivery(&own));

    inject_surface_config_subscribe_grants(&mut resolved, "surface");

    let s = &resolved[0];
    assert!(
        s.policy.allows_ephemeral_delivery(&own),
        "injected grant must authorize the surface's own config channel"
    );
    // Scoped to exactly its own channel, not a sibling's.
    assert!(
        !s.policy
            .allows_ephemeral_delivery("surface.surface.other.bindings")
    );
    // A subscribe grant is not a publish grant: the config channel stays
    // single-writer under `system:surface-config`.
    assert!(!s.policy.allows_ephemeral_publish(&own));
}

#[test]
fn surface_access_and_budgets_carry_through() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.allowed_users = vec!["alice".to_string()];
    raw.publish_burst = Some(120);
    raw.publish_per_sec = Some(5);
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    let s = &resolved[0];
    assert_eq!(s.allowed_users, vec!["alice".to_string()]);
    assert!(s.user_has_access("alice"));
    assert!(!s.user_has_access("intruder"));
    assert_eq!(s.publish_burst, 120);
    assert_eq!(s.publish_per_sec, 5);
}

/// A `brenn:` binding resolves into `wire_subscriptions`, inheriting the
/// channel's push/retain/noise/wake defaults when the knobs are unset. The
/// `SurfaceBinding` list still carries it too (it serves the bindings
/// document).
#[test]
fn surface_durable_subscription_inherits_channel_defaults() {
    use brenn_lib::messaging::config::{Depth, NoiseLevel};
    let dir = make_bounded_brenn_dir("brenn:alerts");
    // Clear the fixture's explicit depths so the resolution inherits the
    // channel's (bounded) push/retain/noise/wake defaults.
    let mut raw = durable_surface_raw();
    raw.subscriptions[0].push_depth = None;
    raw.subscriptions[0].retain_depth = None;
    raw.subscriptions[0].noise = None;
    raw.subscriptions[0].wake_min = None;
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    let s = &resolved[0];
    assert_eq!(
        own_subscriptions(s).len(),
        1,
        "SurfaceBinding carries the binding"
    );
    assert_eq!(s.wire_subscriptions.len(), 1);
    let ds = &s.wire_subscriptions[0].subscription;
    assert_eq!(ds.channel_address, "brenn:alerts");
    assert_eq!(ds.push_depth, Depth::Bounded(16));
    assert_eq!(ds.retain_depth, Depth::Bounded(8));
    assert_eq!(ds.noise, NoiseLevel::Silent);
    assert_eq!(ds.wake_min, brenn_lib::messaging::WakeMin::Normal);
}

/// A durable binding whose resolved `push_depth` is unbounded (here: inherited
/// from an unbounded channel default) is a boot panic — the same one an
/// ephemeral binding meets, in the same words: the port queue is page memory.
#[test]
#[should_panic(expected = "must resolve to a bounded push_depth")]
fn surface_durable_push_depth_unbounded_panics() {
    use brenn_lib::messaging::config::Depth;
    let (dir, _addr) = make_brenn_dir("brenn:alerts");
    let mut raw = durable_surface_raw();
    // Leave push_depth to inherit the unbounded channel default; keep retain
    // bounded so the push check is what trips.
    raw.subscriptions[0].push_depth = None;
    raw.subscriptions[0].retain_depth = Some(Depth::Bounded(4));
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// A durable binding whose resolved `retain_depth` is unbounded (inherited from
/// an unbounded channel default) is a boot panic — the per-subscribe replay
/// must be bounded, in the one text every class meets.
#[test]
#[should_panic(expected = "retained context ring lives in page memory")]
fn surface_durable_retain_depth_unbounded_panics() {
    use brenn_lib::messaging::config::Depth;
    let (dir, _addr) = make_brenn_dir("brenn:alerts");
    let mut raw = durable_surface_raw();
    raw.subscriptions[0].push_depth = Some(Depth::Bounded(8));
    raw.subscriptions[0].retain_depth = None;
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// A bounded depth above the shared window ceiling is refused, on the same
/// binding and in the same shape as the unbounded refusal beside it.
#[test]
#[should_panic(expected = "resolves to push_depth = 1001, above the page depth ceiling of 1000")]
fn surface_push_depth_above_the_ceiling_panics() {
    use brenn_lib::messaging::config::Depth;
    let (dir, _addr) = make_brenn_dir("brenn:alerts");
    let mut raw = durable_surface_raw();
    raw.subscriptions[0].push_depth =
        Some(Depth::Bounded(brenn_activation::WINDOW_DEPTH_CEILING + 1));
    raw.subscriptions[0].retain_depth = Some(Depth::Bounded(4));
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// The retain side of the same ceiling.
#[test]
#[should_panic(expected = "resolves to retain_depth = 1001, above the page depth ceiling of 1000")]
fn surface_retain_depth_above_the_ceiling_panics() {
    use brenn_lib::messaging::config::Depth;
    let (dir, _addr) = make_brenn_dir("brenn:alerts");
    let mut raw = durable_surface_raw();
    raw.subscriptions[0].push_depth = Some(Depth::Bounded(8));
    raw.subscriptions[0].retain_depth =
        Some(Depth::Bounded(brenn_activation::WINDOW_DEPTH_CEILING + 1));
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// Exactly at the ceiling passes, on both depths — the refusal is above it, not
/// at it.
#[test]
fn surface_depths_at_the_ceiling_resolve() {
    use brenn_lib::messaging::config::Depth;
    let at = brenn_activation::WINDOW_DEPTH_CEILING;
    let (dir, _addr) = make_brenn_dir("brenn:alerts");
    let mut raw = durable_surface_raw();
    raw.subscriptions[0].push_depth = Some(Depth::Bounded(at));
    raw.subscriptions[0].retain_depth = Some(Depth::Bounded(at));
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(resolved[0].subscriptions[0].push_depth, at);
    assert_eq!(resolved[0].subscriptions[0].retain_depth, at);
}

/// Explicit per-subscription durable knobs override the channel defaults.
#[test]
fn surface_durable_subscription_explicit_knobs_carry() {
    use brenn_lib::messaging::AttachGrant;
    use brenn_lib::messaging::config::{Depth, NoiseLevel};
    let (dir, _addr) = make_brenn_dir("brenn:alerts");
    let mut raw = durable_surface_raw();
    raw.subscriptions[0].push_depth = Some(Depth::Bounded(4));
    raw.subscriptions[0].retain_depth = Some(Depth::Bounded(2));
    raw.subscriptions[0].noise = Some(NoiseLevel::Alarm);
    // `alarm` alerts on overflow, so the surface must hold the alert grant.
    raw.grants.push(AttachGrant::Alert);
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    let ds = &resolved[0].wire_subscriptions[0].subscription;
    assert_eq!(ds.push_depth, Depth::Bounded(4));
    assert_eq!(ds.retain_depth, Depth::Bounded(2));
    assert_eq!(ds.noise, NoiseLevel::Alarm);
    // The per-binding resolved noise is held on the `SurfaceBinding` too,
    // class-uniform — the same value the durable subscriber entry carries.
    assert_eq!(resolved[0].subscriptions[0].noise, NoiseLevel::Alarm);
}

/// An explicit `wake_min` on a durable surface subscription is a config error:
/// surfaces are always delivered eagerly, so the knob does nothing.
#[test]
#[should_panic(expected = "always delivered eagerly")]
fn surface_durable_subscription_explicit_wake_min_panics() {
    use brenn_lib::messaging::config::Depth;
    let (dir, _addr) = make_brenn_dir("brenn:alerts");
    let mut raw = durable_surface_raw();
    raw.subscriptions[0].push_depth = Some(Depth::Bounded(4));
    raw.subscriptions[0].retain_depth = Some(Depth::Bounded(2));
    raw.subscriptions[0].wake_min = Some(brenn_lib::messaging::WakeMin::Never);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// `push_depth` is not a durable knob: every class puts a page queue in front of
/// the port, so an ephemeral binding's value resolves onto its binding.
#[test]
fn surface_ephemeral_binding_honours_push_depth() {
    use brenn_lib::messaging::config::Depth;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.subscriptions[0].push_depth = Some(Depth::Bounded(3));
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(resolved[0].subscriptions[0].push_depth, 3);
}

/// An unset ephemeral binding inherits the `[[channel]]` rung's
/// `push_depth` — binding → channel, class-uniform with `brenn:`. The
/// `ephem` fixture's channel rung is 8.
#[test]
fn surface_ephemeral_binding_inherits_the_channel_push_depth() {
    let dir = surface_dir();
    let resolved = resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
    assert_eq!(resolved[0].subscriptions[0].push_depth, 8);
}

/// A distinct channel-rung `push_depth` (5, not the global 8) reaches an unset
/// binding — the middle rung is real, not a stand-in for the global.
#[test]
fn surface_ephemeral_binding_inherits_a_distinct_channel_push_depth() {
    use brenn_lib::messaging::config::{Depth, NoiseLevel};
    let dir = surface_dir_with(ephem_with(
        "protobar-demo",
        Depth::Bounded(5),
        1,
        NoiseLevel::Silent,
    ));
    let resolved = resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
    assert_eq!(resolved[0].subscriptions[0].push_depth, 5);
}

/// An ephemeral binding whose whole ladder resolves unbounded — channel rung
/// `Unbounded`, binding and global unset — is the class-uniform page-queue panic:
/// the port queue is page memory and cannot be a tab that grows until it dies.
#[test]
#[should_panic(expected = "must resolve to a bounded push_depth")]
fn surface_ephemeral_binding_with_an_unbounded_resolved_push_depth_panics() {
    use brenn_lib::messaging::config::{Depth, NoiseLevel};
    let dir = surface_dir_with(ephem_with(
        "protobar-demo",
        Depth::Unbounded,
        1,
        NoiseLevel::Silent,
    ));
    resolve_surfaces(&[valid_surface_raw()], &dir, &Default::default());
}

/// Depth 0 is the bus's sampled/context-only port, and it is legal on every
/// surface binding: every component rides activations, so every depth-0 port has
/// a window to be read as context on. The binding declares retained context, so
/// it carries something.
#[test]
fn surface_ephemeral_binding_push_depth_zero_resolves() {
    use brenn_lib::messaging::config::{Depth, SurfaceSubscriptionRaw};
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    // A sibling triggering port on the same instance: depth-0 ports are read as
    // context when some *other* port activates, so an instance needs one.
    raw.subscriptions.push(SurfaceSubscriptionRaw {
        push_depth: Some(Depth::Bounded(0)),
        retain_depth: Some(Depth::Bounded(4)),
        ..surface_sub_raw("ephemeral:protobar-demo", "protobar", "context")
    });
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    let ctx = resolved[0]
        .subscriptions
        .iter()
        .find(|b| b.port == "context")
        .expect("the depth-0 binding resolved");
    assert_eq!(ctx.push_depth, 0);
    assert_eq!(ctx.retain_depth, 4);
}

/// `retain_depth` on an ephemeral binding is meaningful: it is the depth of the
/// page's own context window on that subscription, and the binding's own value
/// overrides the channel rung.
#[test]
fn surface_ephemeral_binding_retain_depth_resolves() {
    use brenn_lib::messaging::config::Depth;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.subscriptions[0].retain_depth = Some(Depth::Bounded(3));
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(resolved[0].subscriptions[0].retain_depth, 3);
}

/// An ephemeral binding that states no `retain_depth` inherits the
/// `[[channel]]` rung — binding → channel, class-uniform with
/// `brenn:`. The `ephem` fixture's channel rung is 1.
#[test]
fn surface_ephemeral_binding_retain_depth_inherits_the_channel_rung() {
    use brenn_lib::messaging::config::{Depth, NoiseLevel};
    let dir = surface_dir_with(ephem_with(
        "protobar-demo",
        Depth::Bounded(8),
        6,
        NoiseLevel::Silent,
    ));
    let raw = valid_surface_raw();
    assert!(raw.subscriptions[0].retain_depth.is_none());
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(resolved[0].subscriptions[0].retain_depth, 6);
    // The wire subscription inherits the same rung. It is a bounded number, not
    // "unbounded, the ring is its own bound": in effect the same window — the
    // clamp is then at least the ring's capacity — but a resolved config value
    // the operator can read, and the same one `brenn:` resolves.
    assert_eq!(
        resolved[0].wire_subscriptions[0].subscription.retain_depth,
        Depth::Bounded(6),
    );
}

/// An unbounded `retain_depth` is a named panic on every class: the retained
/// ring is page memory, so "unbounded" is a tab that grows until it dies.
#[test]
#[should_panic(expected = "retained context ring lives in page memory")]
fn surface_ephemeral_binding_unbounded_retain_depth_panics() {
    use brenn_lib::messaging::config::Depth;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.subscriptions[0].retain_depth = Some(Depth::Unbounded);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// `noise` on an ephemeral binding resolves binding → channel and is held on the
/// binding, unread until the surface noise ladder lands, exactly as a durable
/// binding's noise is.
#[test]
fn surface_noise_on_ephemeral_binding_resolves_not_panics() {
    use brenn_lib::messaging::NoiseLevel;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.subscriptions[0].noise = Some(NoiseLevel::Metered);
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(resolved[0].subscriptions[0].noise, NoiseLevel::Metered);
}

/// An unset ephemeral binding inherits the channel rung's `noise` — the middle
/// rung is real. The `ephem_with` fixture's rung is `Alarm`.
#[test]
fn surface_ephemeral_binding_inherits_the_channel_noise() {
    use brenn_lib::messaging::AttachGrant;
    use brenn_lib::messaging::config::{Depth, NoiseLevel};
    let dir = surface_dir_with(ephem_with(
        "protobar-demo",
        Depth::Bounded(8),
        1,
        NoiseLevel::Alarm,
    ));
    // The inherited `alarm` alerts on overflow, so the surface must hold the
    // alert grant.
    let mut raw = valid_surface_raw();
    raw.grants.push(AttachGrant::Alert);
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(resolved[0].subscriptions[0].noise, NoiseLevel::Alarm);
}

/// `wake_min` is rejected on an ephemeral binding by the one class-blind
/// rejection every surface binding meets — surfaces are always delivered eagerly.
/// The same text answers `brenn:`, `ephemeral:`, and `local:` alike.
#[test]
#[should_panic(expected = "always delivered eagerly")]
fn surface_wake_min_on_ephemeral_binding_panics() {
    use brenn_lib::messaging::WakeMin;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.subscriptions[0].wake_min = Some(WakeMin::Normal);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// A `local:` binding's context depth is its read into the router's ring. An
/// operator-declared channel takes the binding's own number.
#[test]
fn surface_local_binding_retain_depth_resolves() {
    use brenn_lib::messaging::config::Depth;
    let mut raw = local_surface_raw();
    raw.subscriptions[0].retain_depth = Some(Depth::Bounded(4));
    let resolved = resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
    assert_eq!(resolved[0].subscriptions[0].retain_depth, 4);
    // The ring the binding reads is folded from the same number.
    assert_eq!(resolved[0].local_channels[0].ring_depth, 4);
}

/// A `local:` binding that states nothing reads 1, not 0 — where this class
/// parts from the others' default, and must: the router keeps a floor-1 ring for
/// every local channel whether or not a binding asks for it, so a 0 default
/// would leave the binding blind to a ring the kernel is already filling.
#[test]
fn surface_local_binding_retain_depth_defaults_to_the_rings_floor() {
    let raw = local_surface_raw();
    assert!(raw.subscriptions[0].retain_depth.is_none());
    let resolved = resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
    assert_eq!(resolved[0].subscriptions[0].retain_depth, 1);
    assert_eq!(resolved[0].local_channels[0].ring_depth, 1);
}

/// A `local:` binding's noise joins the ladder: binding → global (no channel
/// rung on this class). An explicit rung resolves onto the binding rather than
/// being rejected — the relaxation that lands with the surface noise ladder.
#[test]
fn surface_local_binding_explicit_noise_resolves() {
    use brenn_lib::messaging::AttachGrant;
    use brenn_lib::messaging::config::NoiseLevel;
    let mut raw = local_surface_raw();
    raw.subscriptions[0].noise = Some(NoiseLevel::Alarm);
    // `alarm` alerts on overflow, so the surface must hold the alert grant — even
    // on a `local:` binding, whose kernel-side overflow still rides the plane.
    raw.grants.push(AttachGrant::Alert);
    let resolved = resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
    assert_eq!(resolved[0].subscriptions[0].noise, NoiseLevel::Alarm);
}

/// `alarm`/`fatal` on a surface binding alert on overflow, so the surface must
/// hold the alert grant — a loud binding without it is dead config (the kernel's
/// overflow alert would be denied at the plane). Named boot panic.
#[test]
#[should_panic(expected = "requires the surface's `alert` grant")]
fn surface_loud_noise_without_alert_grant_panics() {
    use brenn_lib::messaging::config::NoiseLevel;
    let mut raw = local_surface_raw();
    raw.subscriptions[0].noise = Some(NoiseLevel::Alarm);
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

/// The grant gate is stated as covering `fatal` too, but it reaches the assert
/// only because `NoiseLevel: Ord` places `Fatal` above `Alarm` — a cross-crate
/// declaration-order assumption. Pinned directly so reordering the ladder cannot
/// let `fatal` boot as dead config.
#[test]
#[should_panic(expected = "requires the surface's `alert` grant")]
fn surface_fatal_noise_without_alert_grant_panics() {
    use brenn_lib::messaging::config::NoiseLevel;
    let mut raw = local_surface_raw();
    raw.subscriptions[0].noise = Some(NoiseLevel::Fatal);
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

/// `metered` and `silent` do not alert, so they need no grant — the check gates
/// the loud rungs only.
#[test]
fn surface_metered_noise_needs_no_alert_grant() {
    use brenn_lib::messaging::config::NoiseLevel;
    let mut raw = local_surface_raw();
    raw.subscriptions[0].noise = Some(NoiseLevel::Metered);
    let resolved = resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
    assert_eq!(resolved[0].subscriptions[0].noise, NoiseLevel::Metered);
}

/// A `local:` binding that states no noise inherits the global default (`Silent`
/// in the test globals) — binding → global with no channel rung.
#[test]
fn surface_local_binding_noise_defaults_to_global() {
    use brenn_lib::messaging::config::NoiseLevel;
    let raw = local_surface_raw();
    assert!(raw.subscriptions[0].noise.is_none());
    let resolved = resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
    assert_eq!(resolved[0].subscriptions[0].noise, NoiseLevel::Silent);
}

/// A reserved control plane's depth is contract-fixed, and a binding on one
/// reads exactly that — the depth-1 planes replay their last value to whoever
/// attaches, which is the whole point of the late-attach handoff.
#[test]
fn surface_reserved_plane_binding_reads_the_contract_fixed_depth() {
    let mut raw = local_surface_raw();
    raw.subscriptions[0] = local_sub_raw("local:brenn/theme", "protobar", "theme-in");
    let resolved = resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
    let fixed = brenn_surface_schema::reserved_local_channel("local:brenn/theme")
        .expect("theme is a reserved plane")
        .ring_depth;
    assert_eq!(resolved[0].subscriptions[0].retain_depth, fixed);
}

/// An output's sink budget resolves with the backend's spelling, semantics, and
/// defaults, to millitokens. The kernel enforces these numbers; the server
/// resolves them once and advertises them.
#[test]
fn surface_output_budget_resolves_to_millitokens() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.outputs[0].publish_per_activation = Some(2.5);
    raw.outputs[0].publish_capacity = Some(0.5);
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(resolved[0].outputs[0].budget.fill_mt, 2500);
    assert_eq!(resolved[0].outputs[0].budget.capacity_mt, 500);
}

/// Unstated budget knobs take the same defaults `[[wasm_consumer.output]]`
/// takes: one publish per activation, one carried over.
#[test]
fn surface_output_budget_defaults_match_the_backend_knobs() {
    use brenn_lib::messaging::config::{
        DEFAULT_WASM_PUBLISH_CAPACITY, DEFAULT_WASM_PUBLISH_PER_ACTIVATION, MILLITOKENS_PER_PUBLISH,
    };
    let dir = surface_dir();
    let raw = valid_surface_raw();
    assert!(raw.outputs[0].publish_per_activation.is_none());
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(
        resolved[0].outputs[0].budget.fill_mt,
        (DEFAULT_WASM_PUBLISH_PER_ACTIVATION * MILLITOKENS_PER_PUBLISH as f64) as u64,
    );
    assert_eq!(
        resolved[0].outputs[0].budget.capacity_mt,
        (DEFAULT_WASM_PUBLISH_CAPACITY * MILLITOKENS_PER_PUBLISH as f64) as u64,
    );
}

/// `0` fill is legal and means purely input-driven — the sink publishes only
/// what its inputs grant it. Distinct from a sink that may never publish.
#[test]
fn surface_output_zero_fill_is_input_driven_not_rejected() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.outputs[0].publish_per_activation = Some(0.0);
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(resolved[0].outputs[0].budget.fill_mt, 0);
}

/// The shared resolver's validation reaches the surface block: a knob that would
/// round to 0 millitokens is rejected rather than silently disabling the sink.
#[test]
#[should_panic(expected = "would round to 0")]
fn surface_output_budget_rounding_to_zero_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.outputs[0].publish_per_activation = Some(0.0001);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// …and a non-finite knob, on the same shared resolver.
#[test]
#[should_panic(expected = "must be finite")]
fn surface_output_budget_nan_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.outputs[0].publish_capacity = Some(f64::NAN);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// An unstated `parked_batch_depth` takes the stated default.
#[test]
fn surface_parked_batch_depth_defaults() {
    use brenn_lib::messaging::config::DEFAULT_PARKED_BATCH_DEPTH;
    let dir = surface_dir();
    let raw = valid_surface_raw();
    assert!(raw.components[0].parked_batch_depth.is_none());
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(
        resolved[0].components[0].parked_batch_depth,
        DEFAULT_PARKED_BATCH_DEPTH
    );
}

/// A stated `parked_batch_depth` overrides the default, per instance.
#[test]
fn surface_parked_batch_depth_override_resolves() {
    use brenn_lib::messaging::config::Depth;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].parked_batch_depth = Some(Depth::Bounded(3));
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(resolved[0].components[0].parked_batch_depth, 3);
    // Per instance: the sibling that stated nothing is untouched.
    assert_eq!(resolved[0].components[1].parked_batch_depth, 8);
}

/// Depth 0 drops every flush an activation makes while the link is down — dead
/// config, not a bound.
#[test]
#[should_panic(expected = "parked_batch_depth = 0")]
fn surface_parked_batch_depth_zero_panics() {
    use brenn_lib::messaging::config::Depth;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].parked_batch_depth = Some(Depth::Bounded(0));
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// Unbounded is a page queue that grows for the length of the outage.
#[test]
#[should_panic(expected = "parked_batch_depth = \"unbounded\"")]
fn surface_parked_batch_depth_unbounded_panics() {
    use brenn_lib::messaging::config::Depth;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].parked_batch_depth = Some(Depth::Unbounded);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// A durable binding's page-queue depth is the same number its subscription
/// resolved (binding → channel): one operator knob, applied at the
/// server's push rows and at the page's queue, so the two cannot drift.
#[test]
fn surface_durable_binding_carries_its_subscriptions_push_depth() {
    use brenn_lib::messaging::config::Depth;
    let (dir, _addr) = make_brenn_dir("brenn:alerts");
    let mut raw = durable_surface_raw();
    raw.subscriptions[0].push_depth = Some(Depth::Bounded(5));
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(resolved[0].subscriptions[0].push_depth, 5);
    assert_eq!(
        resolved[0].wire_subscriptions[0].subscription.push_depth,
        Depth::Bounded(5)
    );
}

/// One instance binding one durable channel on two ports is the only genuinely
/// shared surface subscription: one `ResolvedSubscription`, whose window folds
/// by **max** over the bindings' declared depths — while each port's page queue
/// keeps its own binding's number. Both bindings state a depth: neither is
/// ignored and neither wins by position.
#[test]
fn surface_one_instance_two_ports_share_a_subscription_folded_by_max() {
    use brenn_lib::messaging::config::Depth;
    let dir = make_bounded_brenn_dir("brenn:alerts");
    let mut raw = durable_surface_raw();
    raw.subscriptions[0].push_depth = Some(Depth::Bounded(6));
    raw.subscriptions[0].retain_depth = Some(Depth::Bounded(2));
    let mut alt = surface_sub_raw("brenn:alerts", "protobar", "alt");
    alt.push_depth = Some(Depth::Bounded(9));
    alt.retain_depth = Some(Depth::Bounded(5));
    raw.subscriptions.push(alt);
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());

    // Each port queue takes its own binding's depth — the queue is the port's.
    let ports = own_subscriptions(&resolved[0]);
    assert_eq!(ports[0].push_depth, 6);
    assert_eq!(ports[1].push_depth, 9);

    // One subscription, its window covering the hungriest port on it.
    assert_eq!(resolved[0].wire_subscriptions.len(), 1);
    let ds = &resolved[0].wire_subscriptions[0];
    assert_eq!(ds.instance, "protobar");
    assert_eq!(ds.subscription.push_depth, Depth::Bounded(9));
    // `retain_depth` folds by max alongside it — both are capacities on the one
    // shared window. Declared differently per binding so the fold is observable:
    // first-binding-wins would resolve 2 and shrink the hungrier port's replay
    // window to whichever block the operator happened to write first.
    assert_eq!(ds.subscription.retain_depth, Depth::Bounded(5));
}

/// The max-fold is order-independent: the same two bindings declared in the
/// other order resolve the same window. This is the property that makes the rule
/// not positional — the defect the first-binding-wins rule had.
#[test]
fn surface_shared_subscription_max_fold_is_order_independent() {
    use brenn_lib::messaging::config::Depth;
    // Both folded knobs, so neither can be positional. The two are varied in
    // opposite directions within each call, so a fold that read the wrong
    // binding for one of them could not pass by luck.
    let fold = |first: (u64, u64), second: (u64, u64)| {
        let dir = make_bounded_brenn_dir("brenn:alerts");
        let mut raw = durable_surface_raw();
        raw.subscriptions[0].push_depth = Some(Depth::Bounded(first.0));
        raw.subscriptions[0].retain_depth = Some(Depth::Bounded(first.1));
        let mut alt = surface_sub_raw("brenn:alerts", "protobar", "alt");
        alt.push_depth = Some(Depth::Bounded(second.0));
        alt.retain_depth = Some(Depth::Bounded(second.1));
        raw.subscriptions.push(alt);
        let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
        let ds = &resolved[0].wire_subscriptions[0].subscription;
        (ds.push_depth, ds.retain_depth)
    };
    let expected = (Depth::Bounded(9), Depth::Bounded(5));
    assert_eq!(fold((6, 5), (9, 2)), expected);
    assert_eq!(fold((9, 2), (6, 5)), expected);
}

/// `noise` is the one shared-subscription knob that does **not** fold: it is a
/// policy, not a capacity (`fatal` alters control flow), so two bindings of one
/// (instance, channel) declaring different loudness is an operator
/// contradiction about one event, and the answer is fail-fast rather than
/// picking a winner. Order-independent — it fires on the set disagreeing — so it
/// is not the positional semantics D-12 forbids.
#[test]
#[should_panic(expected = "conflicting noise")]
fn surface_shared_subscription_conflicting_noise_panics() {
    use brenn_lib::messaging::AttachGrant;
    use brenn_lib::messaging::config::{Depth, NoiseLevel};
    let dir = make_bounded_brenn_dir("brenn:alerts");
    let mut raw = durable_surface_raw();
    raw.grants.push(AttachGrant::Alert);
    raw.subscriptions[0].push_depth = Some(Depth::Bounded(6));
    raw.subscriptions[0].noise = Some(NoiseLevel::Alarm);
    let mut alt = surface_sub_raw("brenn:alerts", "protobar", "alt");
    alt.push_depth = Some(Depth::Bounded(9));
    alt.noise = Some(NoiseLevel::Silent);
    raw.subscriptions.push(alt);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// The passing twin: agreeing bindings resolve, and the agreed loudness carries
/// onto the shared subscription. Without this, the assert above could be
/// "fixed" by making it unconditional — a rule that rejects every shared
/// subscription would pass the panic test just as well.
#[test]
fn surface_shared_subscription_agreeing_noise_carries() {
    use brenn_lib::messaging::AttachGrant;
    use brenn_lib::messaging::config::{Depth, NoiseLevel};
    let dir = make_bounded_brenn_dir("brenn:alerts");
    let mut raw = durable_surface_raw();
    raw.grants.push(AttachGrant::Alert);
    raw.subscriptions[0].push_depth = Some(Depth::Bounded(6));
    raw.subscriptions[0].noise = Some(NoiseLevel::Alarm);
    let mut alt = surface_sub_raw("brenn:alerts", "protobar", "alt");
    alt.push_depth = Some(Depth::Bounded(9));
    alt.noise = Some(NoiseLevel::Alarm);
    raw.subscriptions.push(alt);
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());

    assert_eq!(resolved[0].wire_subscriptions.len(), 1);
    let ds = &resolved[0].wire_subscriptions[0];
    assert_eq!(ds.subscription.noise, NoiseLevel::Alarm);
}

/// Two *different* instances on one channel resolve two bindings, each keeping
/// its own declared depths — resolution folds nothing. The directory fold is
/// tested in [`surface_sibling_bindings_are_one_directory_subscriber`].
#[test]
fn surface_sibling_instances_on_one_channel_are_two_subscriptions() {
    use brenn_lib::messaging::config::Depth;
    let dir = make_bounded_brenn_dir("brenn:alerts");
    let mut raw = durable_surface_raw();
    raw.subscriptions[0].push_depth = Some(Depth::Bounded(6));
    raw.components.push(component_raw("agenda-bob"));
    let mut bob = surface_sub_raw("brenn:alerts", "agenda-bob", "in");
    bob.push_depth = Some(Depth::Bounded(9));
    raw.subscriptions.push(bob);
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());

    assert_eq!(
        resolved[0].wire_subscriptions.len(),
        2,
        "each instance owns its own subscription"
    );
    let mut by_instance: Vec<(&str, Depth)> = resolved[0]
        .wire_subscriptions
        .iter()
        .map(|d| (d.instance.as_str(), d.subscription.push_depth))
        .collect();
    by_instance.sort();
    assert_eq!(
        by_instance,
        vec![
            ("agenda-bob", Depth::Bounded(9)),
            ("protobar", Depth::Bounded(6)),
        ],
        "each keeps its own declared depth — sibling windows never fold together"
    );
}

/// The boot path's half of the collapse: two sibling bindings on one channel
/// reach the directory as the one subscriber entry the surface holds there, at
/// the widest depth either asked for. A second entry would be a second
/// server-side push window feeding the one socket the page attaches with, and
/// the router would hand that session every message twice.
#[test]
fn surface_sibling_bindings_are_one_directory_subscriber() {
    use brenn_lib::messaging::SubscriberEntryKind;
    use brenn_lib::messaging::config::{Depth, finalize_directory_with_subscribers};
    let dir = make_bounded_brenn_dir("brenn:alerts");
    let mut raw = durable_surface_raw();
    // The wider binding first, so a last-wins fold would land on 6.
    raw.subscriptions[0].push_depth = Some(Depth::Bounded(9));
    raw.components.push(component_raw("agenda-bob"));
    let mut bob = surface_sub_raw("brenn:alerts", "agenda-bob", "in");
    bob.push_depth = Some(Depth::Bounded(6));
    raw.subscriptions.push(bob);
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());

    let entries: Vec<ChannelEntry> = dir.list().iter().map(|e| (**e).clone()).collect();
    let finalized = finalize_directory_with_subscribers(
        entries,
        &[],
        &[],
        &[(
            resolved[0].slug.clone(),
            resolved[0].wire_subscriptions.clone(),
        )],
    );
    let channel = &finalized.list()[0];
    assert_eq!(
        channel.subscribers.len(),
        1,
        "two sibling bindings are one directory subscriber"
    );
    assert_eq!(
        channel.subscribers[0].kind,
        SubscriberEntryKind::Surface(resolved[0].slug.clone())
    );
    assert_eq!(channel.subscribers[0].push_depth, Depth::Bounded(9));
}

/// Depth 0 on a durable binding takes the same rule as every other class: legal,
/// sampled/context-only. The maxim's answer — the classes differ only in
/// persistence, never in what config is expressible.
#[test]
fn surface_durable_push_depth_zero_resolves() {
    use brenn_lib::messaging::config::{Depth, SurfaceSubscriptionRaw};
    let (dir, _addr) = make_brenn_dir("brenn:alerts");
    let mut raw = durable_surface_raw();
    raw.subscriptions.push(SurfaceSubscriptionRaw {
        push_depth: Some(Depth::Bounded(0)),
        retain_depth: Some(Depth::Bounded(4)),
        ..surface_sub_raw("brenn:alerts", "protobar", "context")
    });
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    let ctx = resolved[0]
        .subscriptions
        .iter()
        .find(|b| b.port == "context")
        .expect("the depth-0 binding resolved");
    assert_eq!(ctx.push_depth, 0);
    assert_eq!(ctx.retain_depth, 4);
}

/// An explicit non-default skin resolves through.
#[test]
fn surface_skin_carries_through() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.skin = Some("foundry".to_string());
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(resolved[0].skin, "foundry");
}

/// An absent skin resolves to the default, which brenn's own tree offers.
#[test]
fn surface_absent_skin_resolves_to_bench() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.skin = None;
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(resolved[0].skin, "bench");
}

/// Resolution holds the name to the grammar and nothing more: which skins
/// exist is a fact about the installed trees, asked by the asset pass.
#[test]
fn surface_skin_no_table_knows_resolves() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.skin = Some("nonesuch".to_string());
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(resolved[0].skin, "nonesuch");
}

/// The name becomes a URL path segment and an attribute value, so one outside
/// the grammar is refused at resolution, where an offline check still sees it.
#[test]
#[should_panic(expected = "is not a valid skin name")]
fn surface_skin_outside_the_grammar_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.skin = Some("../bench".to_string());
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "synchronous startup-subscribe bound")]
fn surface_subscription_count_over_startup_subscribe_bound_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    // One binding per distinct port on the covered ephemeral channel, one
    // past the shell's synchronous startup-subscribe bound.
    raw.subscriptions = (0..=brenn_surface_schema::MAX_SURFACE_SUBSCRIPTION_BINDINGS)
        .map(|i| surface_sub_raw("ephemeral:protobar-demo", "protobar", &format!("p{i}")))
        .collect();
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// A component count over the mount bound panics the kernel at first connect;
/// boot refuses it here instead.
#[test]
#[should_panic(expected = "synchronous startup-mount bound")]
fn surface_component_count_over_startup_mount_bound_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    let extra = brenn_surface_schema::MAX_SURFACE_COMPONENTS - raw.components.len() + 1;
    let template = raw.components[0].clone();
    for i in 0..extra {
        raw.components
            .push(brenn_lib::messaging::config::SurfaceComponentRaw {
                instance: Some(format!("filler{i}")),
                ..template.clone()
            });
    }
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "allowed_users entry must be non-empty")]
fn surface_empty_allowed_user_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.allowed_users = vec!["".to_string()];
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "duplicate allowed_users entry")]
fn surface_duplicate_allowed_user_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.allowed_users = vec!["alice".to_string(), "alice".to_string()];
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "publish_burst must be >= 1")]
fn surface_zero_publish_burst_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.publish_burst = Some(0);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "publish_per_sec must be >= 1")]
fn surface_zero_publish_per_sec_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.publish_per_sec = Some(0);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// At-ceiling budgets (exactly the bus per-sender constants) resolve: equal
/// sizes are safe because both buckets start full, so the connection bucket
/// trips no later than the bus gate.
#[test]
fn surface_at_ceiling_publish_budgets_resolve() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.publish_burst = Some(SendRate::default().burst);
    raw.publish_per_sec = Some(SendRate::default().refill);
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(resolved[0].publish_burst, SendRate::default().burst);
    assert_eq!(resolved[0].publish_per_sec, SendRate::default().refill);
}

#[test]
#[should_panic(expected = "exceeds the default send-rate burst")]
fn surface_over_ceiling_publish_burst_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.publish_burst = Some(SendRate::default().burst + 1);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "exceeds the default send rate")]
fn surface_over_ceiling_publish_per_sec_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.publish_per_sec = Some(SendRate::default().refill + 1);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "must consist of RFC 3986 unreserved")]
fn surface_bad_slug_charset_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.slug = "desk:bar".to_string();
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "duplicate [[surface]] slug")]
fn surface_duplicate_slug_panics() {
    let dir = surface_dir();
    resolve_surfaces(
        &[valid_surface_raw(), valid_surface_raw()],
        &dir,
        &test_globals(),
    );
}

// A second component of an already-present kind is fine (one wasm module, N
// elements) — what must be unique is the *instance* id. Pushing another
// `protobar` with a defaulted instance collides on instance "protobar".
#[test]
#[should_panic(expected = "duplicate component instance")]
fn surface_duplicate_component_instance_panics() {
    use brenn_lib::messaging::config::SurfaceComponentRaw;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components.push(SurfaceComponentRaw {
        spec_sha256: spec_hash("protobar"),
        grants: vec![ComponentGrant::Ports],
        ..SurfaceComponentRaw::minimal("protobar")
    });
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// Exactly one component per surface must carry `chrome = true`. The valid
/// fixture declares one, so it resolves — the exactly-one leg of the singleton
/// invariant.
#[test]
fn surface_exactly_one_chrome_resolves() {
    let dir = surface_dir();
    let resolved = resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
    let chrome: Vec<&str> = resolved[0]
        .components
        .iter()
        .filter(|c| c.chrome)
        .map(|c| c.instance.as_str())
        .collect();
    assert_eq!(chrome, vec!["chrome"], "exactly one chrome component");
}

/// Zero `chrome = true` components is a boot panic: the surface has no
/// privileged renderer and the wire's `chrome_instance` cannot be filled.
#[test]
#[should_panic(expected = "declares 0 components with `chrome = true`")]
fn surface_zero_chrome_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    for comp in &mut raw.components {
        comp.chrome = false;
        // Page authority travels with the designation, so dropping the flag
        // drops the grant with it — otherwise the uniqueness rule speaks first.
        comp.grants.retain(|g| *g != ComponentGrant::PageDom);
    }
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// Two `chrome = true` components is a boot panic: the designation is ambiguous
/// and the singleton `chrome_instance` wire field unrepresentable-right.
#[test]
#[should_panic(expected = "declares 2 components with `chrome = true`")]
fn surface_two_chrome_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    // The fixture already carries one chrome; mark a second, with the page
    // authority its designation requires.
    raw.components[0].chrome = true;
    raw.components[0].grants.push(ComponentGrant::Dom);
    raw.components[0].grants.push(ComponentGrant::PageDom);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// `page-dom` on any component but the chrome is a boot panic: page authority —
/// the body, the surface root, every sibling's wrapper — is the chrome's alone,
/// and the kernel's overlay handling assumes exactly one holder.
#[test]
#[should_panic(expected = "which only the surface's chrome may hold")]
fn surface_page_dom_on_a_non_chrome_component_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    let non_chrome = raw
        .components
        .iter_mut()
        .find(|c| !c.chrome)
        .expect("the fixture has a non-chrome component");
    non_chrome.grants.push(ComponentGrant::PageDom);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// The same grant on the designated chrome resolves — the other leg of the
/// uniqueness rule, so the refusal above cannot be read as a blanket ban.
#[test]
fn surface_page_dom_on_the_chrome_resolves() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    let chrome = raw
        .components
        .iter_mut()
        .find(|c| c.chrome)
        .expect("the fixture has a chrome component");
    assert!(chrome.grants.contains(&ComponentGrant::PageDom));
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    let holder = resolved[0]
        .components
        .iter()
        .find(|c| c.grants.contains(&ComponentGrant::PageDom))
        .expect("the chrome holds the grant it was given");
    assert!(holder.chrome, "only the chrome holds page authority");
}

/// A second component sharing a kind but with a distinct explicit instance id
/// resolves cleanly — the multi-instance case the whole cut exists for.
#[test]
fn surface_two_instances_of_one_kind_ok() {
    use brenn_lib::messaging::config::SurfaceComponentRaw;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components.push(SurfaceComponentRaw {
        instance: Some("p2".to_string()),
        spec_sha256: spec_hash("protobar"),
        grants: vec![ComponentGrant::Ports],
        ..SurfaceComponentRaw::minimal("protobar")
    });
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    let kinds: Vec<&str> = resolved[0]
        .components
        .iter()
        .map(|c| c.kind.as_str())
        .collect();
    assert_eq!(kinds, vec!["protobar", "sidecar", "chrome", "protobar"]);
    let instances: Vec<&str> = resolved[0]
        .components
        .iter()
        .map(|c| c.instance.as_str())
        .collect();
    assert_eq!(instances, vec!["protobar", "sidecar", "chrome", "p2"]);
}

/// A component declaring neither budget knob resolves to the defaults — the
/// per-surface constants, now bounding one instance rather than the whole page.
#[test]
fn surface_component_send_budget_defaults_when_undeclared() {
    use brenn_lib::messaging::config::AttachSendBudget;
    let dir = surface_dir();
    let resolved = resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
    for comp in &resolved[0].components {
        assert_eq!(comp.send_budget, AttachSendBudget::default());
    }
    assert_eq!(
        AttachSendBudget::default().burst,
        brenn_messaging::publish::SURFACE_SEND_BURST,
        "the default burst is the constant it replaces at the finer grain",
    );
    assert_eq!(
        AttachSendBudget::default().refill,
        brenn_messaging::publish::SURFACE_SEND_REFILL,
    );
}

/// Each knob overrides independently: a component may retune its burst, its
/// refill, or both, and an unstated knob keeps its default rather than dragging
/// the other one along.
#[test]
fn surface_component_send_budget_knobs_override_independently() {
    use brenn_lib::messaging::config::AttachSendBudget;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].send_burst = Some(300);
    raw.components[1].send_refill_secs = Some(90);
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    let default = AttachSendBudget::default();
    assert_eq!(
        resolved[0].components[0].send_budget,
        AttachSendBudget {
            burst: 300,
            refill: default.refill,
        },
    );
    assert_eq!(
        resolved[0].components[1].send_budget,
        AttachSendBudget {
            burst: default.burst,
            refill: std::time::Duration::from_secs(90),
        },
    );
}

/// Sibling instances of one kind carry their own budgets: the override is the
/// *instance's*, matching the principal it meters.
#[test]
fn surface_sibling_instances_carry_their_own_send_budgets() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components
        .push(brenn_lib::messaging::config::SurfaceComponentRaw {
            instance: Some("p2".to_string()),
            spec_sha256: spec_hash("protobar"),
            send_burst: Some(512),
            grants: vec![ComponentGrant::Ports],
            ..brenn_lib::messaging::config::SurfaceComponentRaw::minimal("protobar")
        });
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    let budgets: Vec<(&str, u32)> = resolved[0]
        .components
        .iter()
        .map(|c| (c.instance.as_str(), c.send_budget.burst))
        .collect();
    assert_eq!(
        budgets,
        vec![
            ("protobar", brenn_messaging::publish::SURFACE_SEND_BURST),
            ("sidecar", brenn_messaging::publish::SURFACE_SEND_BURST),
            ("chrome", brenn_messaging::publish::SURFACE_SEND_BURST),
            ("p2", 512),
        ],
    );
}

/// `principal_send_budgets` is what boot installs from: the kernel grain at the
/// defaults, then every declared instance with its own resolved parameters. It
/// must cover the kernel grain and every declared component — a drift leaves a
/// live principal unbudgeted, which the publish gate panics on.
#[test]
fn surface_principal_send_budgets_cover_every_principal() {
    use brenn_lib::messaging::config::AttachSendBudget;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].send_burst = Some(400);
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    let budgeted: Vec<(Option<String>, AttachSendBudget)> =
        resolved[0].principal_send_budgets().collect();
    let declared: Vec<Option<String>> = std::iter::once(None)
        .chain(
            resolved[0]
                .components
                .iter()
                .map(|c| Some(c.instance.clone())),
        )
        .collect();
    assert_eq!(
        budgeted.iter().map(|(p, _)| p.clone()).collect::<Vec<_>>(),
        declared,
    );
    assert_eq!(budgeted[0].1, AttachSendBudget::default(), "kernel grain");
    assert_eq!(budgeted[1].1.burst, 400, "the declared instance's override");
}

#[test]
#[should_panic(expected = "sets send_burst = 0, which admits no publish at all")]
fn surface_component_zero_send_burst_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].send_burst = Some(0);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// The sizing invariant: a declared burst below the per-activation cap is a
/// boot panic naming both numbers. This bucket is drawn whole against a flush's
/// entries, so a burst under the cap refuses every maximal conforming flush —
/// a backstop that binds on truthful traffic is mis-sized by definition.
#[test]
#[should_panic(expected = "burst of 255, below the 256-publish per-activation cap")]
fn surface_component_send_burst_below_the_activation_cap_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].send_burst =
        Some(u32::try_from(brenn_budget::MAX_PUBLISHES_PER_ACTIVATION).unwrap() - 1);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// The default satisfies the invariant it is asserted against — the value every
/// component gets without declaring anything, and the only value the kernel
/// grain can ever have (it has no override knob). A compile-time assert pins
/// the constant; this pins that *resolution* of an undeclared component yields
/// it and survives the boot assert.
#[test]
fn surface_component_default_send_burst_covers_a_maximal_flush() {
    let dir = surface_dir();
    let resolved = resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
    assert!(
        resolved[0].components[0].send_budget.burst as usize
            >= brenn_budget::MAX_PUBLISHES_PER_ACTIVATION,
        "the default burst must admit one maximal conforming flush"
    );
}

#[test]
#[should_panic(expected = "sets send_refill_secs = 0, which is a budget that never refills")]
fn surface_component_zero_send_refill_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].send_refill_secs = Some(0);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "is not declared as a [[surface.component]]")]
fn surface_unknown_component_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.subscriptions[0].instance = "ghost".to_string();
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "port name")]
fn surface_bad_port_charset_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.subscriptions[0].port = "bad:port".to_string();
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "must be one of brenn:, ephemeral:, local:, mqtt: — a surface binds")]
fn surface_wrong_scheme_channel_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.subscriptions[0].channel = Some("webhook:alice-inbox".to_string());
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// The `mqtt:` channel `derive_mqtt_ingress_channels` mints for
/// `mqtt:home:lamp/state`, as boot enters it in the directory: `non_text`, its
/// own transport, bounded depths.
fn mqtt_lamp_state_entry() -> brenn_lib::messaging::ChannelEntry {
    let mut entry = brenn_entry_with(
        "mqtt:home:lamp/state",
        Depth::Bounded(16),
        Depth::Bounded(8),
        NoiseLevel::Silent,
    );
    entry.uuid = brenn_lib::messaging::mqtt_channel_uuid_from_address("mqtt:home:lamp/state");
    entry.resolved_channel.non_text = true;
    entry.transport_type = brenn_lib::messaging::ChannelScheme::Mqtt;
    entry
}

/// [`valid_surface_raw`] with a second subscription, `protobar`'s `state` port
/// on `mqtt:home:lamp/state`, authorized by the `mqtt_subscribe` grant and a
/// covering matcher.
fn surface_raw_with_mqtt_input() -> brenn_lib::messaging::config::SurfaceConfigRaw {
    use brenn_lib::access::raw::MqttMatcherRaw;
    use brenn_lib::messaging::AttachGrant;
    let mut raw = valid_surface_raw();
    raw.grants.push(AttachGrant::MqttSubscribe);
    raw.mqtt_subscribe_acl = vec![MqttMatcherRaw {
        client: "home".to_string(),
        topic_filter: "lamp/state".to_string(),
    }];
    raw.subscriptions
        .push(surface_sub_raw("mqtt:home:lamp/state", "protobar", "state"));
    raw
}

/// A surface subscription on an `mqtt:` address resolves against the channel
/// boot minted for it: a wire subscription on that channel, and a wire-table
/// row carrying the channel's `non_text`.
#[test]
fn a_surface_mqtt_subscription_resolves_onto_its_ingress_channel() {
    let dir = dir_of(vec![
        brenn_entry("brenn:alerts"),
        ephem("protobar-demo"),
        mqtt_lamp_state_entry(),
    ]);
    let resolved = resolve_surfaces(&[surface_raw_with_mqtt_input()], &dir, &test_globals());
    assert!(
        resolved[0]
            .wire_subscriptions
            .iter()
            .any(|w| w.subscription.channel_address == "mqtt:home:lamp/state"),
        "the mqtt: binding resolves a wire subscription on its channel"
    );
    assert!(
        resolved[0]
            .wire_channels
            .iter()
            .any(|w| w.address == "mqtt:home:lamp/state" && w.non_text),
        "the wire table carries the mqtt: channel as non_text"
    );
}

/// Delivery on an `mqtt:` subscription is gated on the surface's
/// `mqtt_subscribe` list, so a list that does not cover the filter is dead
/// config.
#[test]
#[should_panic(expected = "does not authorize delivery there")]
fn a_surface_mqtt_subscription_its_list_does_not_cover_panics() {
    use brenn_lib::access::raw::MqttMatcherRaw;
    let dir = dir_of(vec![
        brenn_entry("brenn:alerts"),
        ephem("protobar-demo"),
        mqtt_lamp_state_entry(),
    ]);
    let mut raw = surface_raw_with_mqtt_input();
    raw.mqtt_subscribe_acl = vec![MqttMatcherRaw {
        client: "home".to_string(),
        topic_filter: "lamp/other".to_string(),
    }];
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// An `mqtt:` address that names no channel boot minted is refused, as any
/// undeclared channel is.
#[test]
#[should_panic(expected = "names no declared [[channel]]")]
fn a_surface_mqtt_subscription_with_no_channel_panics() {
    resolve_surfaces(
        &[surface_raw_with_mqtt_input()],
        &surface_dir(),
        &test_globals(),
    );
}

/// [`valid_surface_raw`] with `protobar`'s `out` port bound to the topic
/// `lamp/set` on the client `home`, stating `qos`, `lifetime_secs` and
/// `non_text` as given.
fn surface_raw_with_mqtt_output(non_text: bool) -> brenn_lib::messaging::config::SurfaceConfigRaw {
    let mut raw = valid_surface_raw();
    let out = &mut raw.outputs[0];
    out.channel = Some("mqtt:home:lamp/set".to_string());
    out.mqtt.qos = Some(1);
    out.mqtt.lifetime_secs = Some(brenn_lib::mqtt::outbound::MqttLifetime::Seconds(
        std::num::NonZeroU32::new(60).unwrap(),
    ));
    out.non_text = non_text;
    raw
}

const LAMP_PORT_CHANNEL: &str = "brenn:egress/mqtt/home/surface/deskbar/protobar/out";

/// Resolve `raw` as the plan does: its bound-output records built for the
/// declared client `home`, and the directory holding each record's port
/// channel beside [`surface_dir`]'s entries.
fn resolve_with_bound(raw: brenn_lib::messaging::config::SurfaceConfigRaw) -> ResolvedSurface {
    let raw = raw.implying_component_vocabularies();
    let clients = brenn_lib::mqtt::config::resolve_client_identities(&[
        crate::test_fixtures::minimal_mqtt_client("home"),
    ]);
    let records =
        crate::mqtt_bound::mqtt_bound_outputs(&[], std::slice::from_ref(&raw), &clients, 64 * 1024);
    let mut entries = vec![brenn_entry("brenn:alerts"), ephem("protobar-demo")];
    entries.extend(records.iter().map(|bound| {
        brenn_messaging::mqtt_outbound::mqtt_port_channel_entry(
            &bound.client,
            &bound.owner,
            &bound.port,
            &Default::default(),
            &test_globals(),
        )
    }));
    let mut resolved = super::resolve_surfaces(
        &[raw],
        &dir_of(entries),
        &test_globals(),
        &super::auto::AutoWiring::default(),
        &records,
        &clients,
    );
    resolved.remove(0)
}

/// A surface output bound to an MQTT topic resolves to its instance's port
/// channel, which the surface's policy admits by one exact entry and no
/// other surface's port channel by it.
#[test]
fn a_surface_mqtt_output_resolves_to_its_port_channel() {
    let surface = resolve_with_bound(surface_raw_with_mqtt_output(false));
    assert_eq!(surface.outputs[0].channel_address, LAMP_PORT_CHANNEL);
    assert!(
        surface
            .policy
            .acls
            .brenn_publish
            .contains(&brenn_lib::access::acl::ChannelMatcher::Exact(
                "egress/mqtt/home/surface/deskbar/protobar/out".to_string()
            )),
        "{:?}",
        surface.policy.acls.brenn_publish
    );
    assert!(
        surface
            .policy
            .grants
            .has(brenn_envelope::grants::AppCapability::MessagingPublish)
    );
    assert!(
        surface
            .policy
            .allows_brenn_publish("egress/mqtt/home/surface/deskbar/protobar/out")
    );
    assert!(
        !surface
            .policy
            .allows_brenn_publish("egress/mqtt/home/surface/other/protobar/out")
    );
    assert!(!surface.policy.allows_brenn_publish("egress/mqtt/home"));
}

/// A port channel is `non_text` in the directory; the wire table carries
/// what the output binding states, so the kernel holds the port to it.
#[test]
fn a_surface_port_channels_wire_row_carries_the_bindings_non_text() {
    for stated in [false, true] {
        let surface = resolve_with_bound(surface_raw_with_mqtt_output(stated));
        let row = surface
            .wire_channels
            .iter()
            .find(|w| w.address == LAMP_PORT_CHANNEL)
            .expect("the port channel is in the wire table");
        assert_eq!(row.non_text, stated);
    }
}

/// The resolved surface carries the port channel's address and nothing of
/// the binding's options, so a retune leaves it unchanged.
#[test]
fn a_surface_mqtt_outputs_options_are_not_in_the_resolved_surface() {
    let before = resolve_with_bound(surface_raw_with_mqtt_output(false));
    let mut retuned = surface_raw_with_mqtt_output(false);
    retuned.outputs[0].mqtt.qos = Some(2);
    retuned.outputs[0].mqtt.retain = Some(true);
    retuned.outputs[0].channel = Some("mqtt:home:lamp/other".to_string());
    retuned.outputs[0].mqtt.reply_topic = Some("lamp/reply".to_string());
    assert!(before == resolve_with_bound(retuned));
}

/// An `mqtt:` output with no record in the plan is a host bug.
#[test]
#[should_panic(expected = "the plan holds no record of the binding")]
fn a_surface_mqtt_output_with_no_record_panics() {
    let raw = surface_raw_with_mqtt_output(false).implying_component_vocabularies();
    super::resolve_surfaces(
        &[raw],
        &surface_dir(),
        &test_globals(),
        &super::auto::AutoWiring::default(),
        &[],
        &crate::test_fixtures::home_mqtt_clients(),
    );
}

/// [`surface_raw_with_mqtt_output`] with `protobar`'s `out` port declared `on
/// mqtt`, reporting outcomes to `outcomes`, and with each of `inputs` an input
/// port of `protobar` bound to `brenn:alerts`.
fn typed_lamp_raw(
    outcomes: Option<&str>,
    inputs: &[&str],
) -> brenn_lib::messaging::config::SurfaceConfigRaw {
    let mut raw = surface_raw_with_mqtt_output(false);
    raw.components[0].mqtt_typed_ports = BTreeSet::from(["out".to_string()]);
    raw.outputs[0].mqtt.outcomes = outcomes.map(str::to_string);
    raw.grants
        .push(brenn_lib::messaging::AttachGrant::Subscribe);
    raw.subscribe_acl = vec![brenn_lib::access::raw::ChannelMatcherRaw::Exact(
        "alerts".to_string(),
    )];
    for port in inputs {
        raw.subscriptions.push(SurfaceSubscriptionRaw {
            push_depth: Some(Depth::Bounded(8)),
            retain_depth: Some(Depth::Bounded(4)),
            ..surface_sub_raw("brenn:alerts", "protobar", port)
        });
    }
    raw
}

/// The typed ports of the resolved `protobar`, each with its outcome port.
fn lamp_outcome_ports(
    raw: brenn_lib::messaging::config::SurfaceConfigRaw,
) -> BTreeMap<String, Option<String>> {
    resolve_with_bound(raw).components[0]
        .mqtt_typed_ports
        .clone()
}

/// A typed port's outcome port is the first input of its own instance bound
/// to its `outcomes` channel, in the surface's subscription order, and `None`
/// wherever no report would reach the component.
#[test]
fn a_surface_typed_ports_outcome_port_is_its_instances_first_input_on_the_outcomes_channel() {
    let some = |port: &str| BTreeMap::from([("out".to_string(), Some(port.to_string()))]);
    let none = BTreeMap::from([("out".to_string(), None)]);
    assert_eq!(
        lamp_outcome_ports(typed_lamp_raw(Some("brenn:alerts"), &["acks"])),
        some("acks"),
        "one input on the outcomes channel",
    );
    assert_eq!(
        lamp_outcome_ports(typed_lamp_raw(Some("brenn:alerts"), &["reports", "acks"])),
        some("reports"),
        "two inputs on the outcomes channel: the first written",
    );
    assert_eq!(
        lamp_outcome_ports(typed_lamp_raw(Some("brenn:alerts"), &[])),
        none,
        "no input on the outcomes channel",
    );
    assert_eq!(
        lamp_outcome_ports(typed_lamp_raw(None, &["acks"])),
        none,
        "no outcomes",
    );
    let mut unwired = typed_lamp_raw(None, &[]);
    unwired.components[0].declared_out_ports = vec!["out".to_string(), "spare".to_string()];
    unwired.components[0].mqtt_typed_ports = BTreeSet::from(["spare".to_string()]);
    assert_eq!(
        lamp_outcome_ports(unwired),
        BTreeMap::from([("spare".to_string(), None)]),
        "an unwired typed port",
    );
    // A sibling instance's input on the channel is not this instance's.
    let mut sibling = typed_lamp_raw(Some("brenn:alerts"), &[]);
    sibling.subscriptions.push(SurfaceSubscriptionRaw {
        push_depth: Some(Depth::Bounded(8)),
        retain_depth: Some(Depth::Bounded(4)),
        ..surface_sub_raw("brenn:alerts", "sidecar", "acks")
    });
    assert_eq!(lamp_outcome_ports(sibling), none, "a sibling's input");
}

/// A placed instance's port parameters reach its resolved component and fill
/// its binding's template, as a consumer's do.
#[test]
fn a_surface_components_port_parameters_resolve_and_fill_its_template() {
    let mut raw = surface_raw_with_mqtt_output(false);
    raw.outputs[0].channel = Some("mqtt:home:lamp/{lamp}/set".to_string());
    let params = BTreeMap::from([("out".to_string(), BTreeSet::from(["lamp".to_string()]))]);
    raw.components[0].port_parameters = params.clone();
    let surface = resolve_with_bound(raw);
    assert_eq!(surface.components[0].port_parameters, params);
    assert!(surface.components[0].mqtt_typed_ports.is_empty());
}

/// Boot holds a hand-built surface component's port forms to the rules a
/// consumer's are held to, through the one shared routine.
#[test]
fn a_surface_components_illegal_port_forms_panic() {
    type Mutation = fn(&mut brenn_lib::messaging::config::SurfaceConfigRaw);
    let cases: Vec<(Mutation, &str)> = vec![
        (
            |raw| {
                raw.components[0]
                    .port_parameters
                    .insert("ghost".to_string(), BTreeSet::from(["a".to_string()]));
            },
            "port \"ghost\" declares parameters but is not in the class's declared out-port \
             vocabulary",
        ),
        (
            |raw| {
                raw.components[0]
                    .port_parameters
                    .insert("out".to_string(), BTreeSet::new());
            },
            "port \"out\" declares 0 parameters; a port that declares any declares 1 to 8",
        ),
        (
            |raw| {
                raw.components[0]
                    .port_parameters
                    .insert("out".to_string(), BTreeSet::from(["a/b".to_string()]));
            },
            "parameter of port \"out\" \"a/b\" must consist of RFC 3986 unreserved",
        ),
        (
            |raw| {
                raw.components[0].mqtt_typed_ports = BTreeSet::from(["ghost".to_string()]);
            },
            "port \"ghost\" is declared `on mqtt` but is not in the class's declared out-port \
             vocabulary",
        ),
        (
            |raw| {
                raw.components[0].declared_out_ports =
                    vec!["messages".to_string(), "out".to_string()];
                raw.components[0].mqtt_typed_ports = BTreeSet::from(["messages".to_string()]);
            },
            "port \"messages\" is declared `on mqtt` and is read as well as written",
        ),
    ];
    for (mutate, expected) in cases {
        let mut raw = valid_surface_raw();
        mutate(&mut raw);
        let refused =
            std::panic::catch_unwind(|| resolve_surfaces(&[raw], &surface_dir(), &test_globals()))
                .expect_err(expected);
        let message = refused.downcast::<String>().expect("a formatted panic");
        assert!(message.contains(expected), "{message}");
        assert!(
            message.contains("config: [[surface]] \"deskbar\": component \"protobar\""),
            "{message}"
        );
    }
}

/// One port bound to an MQTT filter and an MQTT topic is an `io` port on
/// `mqtt:`, which a topic published to cannot be.
#[test]
#[should_panic(expected = "in both directions")]
fn a_surface_port_bound_to_mqtt_both_ways_panics() {
    let mut raw = surface_raw_with_mqtt_output(false);
    raw.grants
        .push(brenn_lib::messaging::AttachGrant::MqttSubscribe);
    raw.mqtt_subscribe_acl = vec![brenn_lib::access::raw::MqttMatcherRaw {
        client: "home".to_string(),
        topic_filter: "lamp/state".to_string(),
    }];
    raw.subscriptions
        .push(surface_sub_raw("mqtt:home:lamp/state", "protobar", "out"));
    let raw = raw.implying_component_vocabularies();
    let clients = brenn_lib::mqtt::config::resolve_client_identities(&[
        crate::test_fixtures::minimal_mqtt_client("home"),
    ]);
    let records =
        crate::mqtt_bound::mqtt_bound_outputs(&[], std::slice::from_ref(&raw), &clients, 65536);
    let mut entries = vec![
        brenn_entry("brenn:alerts"),
        ephem("protobar-demo"),
        mqtt_lamp_state_entry(),
    ];
    entries.push(brenn_messaging::mqtt_outbound::mqtt_port_channel_entry(
        "home",
        &records[0].owner,
        "out",
        &Default::default(),
        &test_globals(),
    ));
    super::resolve_surfaces(
        &[raw],
        &dir_of(entries),
        &test_globals(),
        &super::auto::AutoWiring::default(),
        &records,
        &clients,
    );
}

/// A surface's `mqtt_subscribe` matcher names a declared client.
#[test]
#[should_panic(
    expected = "config: [[surface]] \"deskbar\": mqtt_subscribe ACL matcher names mqtt client \"away\""
)]
fn a_surface_mqtt_matcher_on_an_undeclared_client_panics() {
    use brenn_lib::access::raw::MqttMatcherRaw;
    let mut raw = surface_raw_with_mqtt_input();
    raw.mqtt_subscribe_acl.push(MqttMatcherRaw {
        client: "away".to_string(),
        topic_filter: "lamp/state".to_string(),
    });
    resolve_surfaces(&[raw], &surface_dir(), &test_globals());
}

#[test]
#[should_panic(expected = "names no declared [[channel]]")]
fn surface_unknown_ephemeral_channel_panics() {
    // The directory holds the output's channel but not the subscription's.
    let dir = dir_of(vec![brenn_entry("brenn:alerts")]);
    resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "names no declared [[channel]]")]
fn surface_unknown_brenn_channel_panics() {
    // Directory lacks brenn:alerts (the output's channel). One text answers
    // both schemes: the lookup that fails is the same lookup.
    let dir = dir_of(vec![brenn_entry("brenn:other"), ephem("protobar-demo")]);
    resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
}

/// The other half of the transportable arm: the address names a declared
/// channel, but that channel wears a transport its scheme does not name. Pinned
/// per scheme, on the one directory that holds every scheme's entries.
#[test]
#[should_panic(expected = "-transport channel")]
fn surface_ephemeral_channel_wearing_another_transport_panics() {
    let mut eph = ephem("protobar-demo");
    eph.transport_type = brenn_lib::messaging::ChannelScheme::Mqtt;
    let dir = dir_of(vec![brenn_entry("brenn:alerts"), eph]);
    resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "-transport channel")]
fn surface_mqtt_channel_wearing_another_transport_panics() {
    let mut state = mqtt_lamp_state_entry();
    state.transport_type = brenn_lib::messaging::ChannelScheme::Brenn;
    let dir = dir_of(vec![
        brenn_entry("brenn:alerts"),
        ephem("protobar-demo"),
        state,
    ]);
    resolve_surfaces(&[surface_raw_with_mqtt_input()], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "-transport channel")]
fn surface_brenn_channel_wearing_another_transport_panics() {
    let mut alerts = brenn_entry("brenn:alerts");
    alerts.transport_type = brenn_lib::messaging::ChannelScheme::Webhook;
    let dir = dir_of(vec![alerts, ephem("protobar-demo")]);
    resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "duplicate subscription binding")]
fn surface_duplicate_subscription_port_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.subscriptions.push(surface_sub_raw(
        "ephemeral:protobar-demo",
        "protobar",
        "messages",
    ));
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "does not authorize delivery there")]
fn surface_subscription_not_covered_panics() {
    use brenn_lib::messaging::AttachGrant;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    // Drop EphemeralSubscribe → the ephemeral sub's matcher is present but the
    // grant is gone, so allows_channel_access denies it (dead config).
    raw.grants = vec![AttachGrant::Publish];
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "does not authorize publishing there")]
fn surface_output_not_covered_panics() {
    use brenn_lib::messaging::AttachGrant;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    // Drop Publish → the brenn output's matcher is present but the grant is
    // gone, so allows_brenn_publish denies it. Coverage is asserted by the
    // post-pass (lifted out of resolve_surfaces so the error-report grant can be
    // injected first), so drive that here.
    raw.grants = vec![AttachGrant::EphemeralSubscribe];
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_output_bindings_covered(&resolved);
}

/// The design's many-writer shape: an operator binds a `[[surface.output]]` to
/// the configured error channel carrying *no* explicit `publish_acl` for it, and
/// relies on the substrate grant. Coverage must pass once the grant is injected —
/// the exact ordering the post-pass restores (before this fix, resolve_surfaces
/// panicked before the injection ran).
#[test]
fn surface_output_to_error_channel_covered_by_injected_grant() {
    use super::test_fixtures::brenn_entry;
    use brenn_lib::messaging::AttachGrant;
    use brenn_lib::messaging::config::SurfaceOutputRaw;
    // Directory carries both the surface's own output channel (brenn:alerts) and
    // the error channel it binds.
    let dir = dir_of(vec![
        brenn_entry("brenn:alerts"),
        brenn_entry("brenn:surface-errors"),
        ephem("protobar-demo"),
    ]);
    let mut raw = valid_surface_raw();
    // Only the surface's own publish coverage (brenn:alerts) is operator-granted;
    // the error channel has no publish_acl entry — it must be covered solely by
    // the injected substrate grant.
    raw.grants = vec![AttachGrant::EphemeralSubscribe, AttachGrant::Publish];
    raw.outputs.push(SurfaceOutputRaw {
        instance: "protobar".to_string(),
        port: "errors".to_string(),
        channel: Some("brenn:surface-errors".to_string()),
        urgency: None,
        publish_per_activation: None,
        publish_capacity: None,
        non_text: false,
        mqtt: Default::default(),
    });
    let mut resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    inject_surface_error_grant(&mut resolved, "surface-errors");
    // Must not panic: the injected grant covers the error-channel output.
    assert_output_bindings_covered(&resolved);
}

/// The shared post-pass `build_messaging` and `resolve_messaging_offline` both
/// call. Its whole content is an order: the three substrate injections, then the
/// coverage assert. An output on the configured error channel is covered by
/// nothing else, so it passes here only while that order holds.
#[test]
fn finish_surface_policies_injects_before_it_asserts_coverage() {
    use super::test_fixtures::brenn_entry;
    use brenn_lib::messaging::AttachGrant;
    use brenn_lib::messaging::config::SurfaceOutputRaw;
    let dir = dir_of(vec![
        brenn_entry("brenn:alerts"),
        brenn_entry("brenn:surface-errors"),
        ephem("protobar-demo"),
    ]);
    let mut raw = valid_surface_raw();
    raw.grants = vec![AttachGrant::EphemeralSubscribe, AttachGrant::Publish];
    raw.outputs.push(SurfaceOutputRaw {
        instance: "protobar".to_string(),
        port: "errors".to_string(),
        channel: Some("brenn:surface-errors".to_string()),
        urgency: None,
        publish_per_activation: None,
        publish_capacity: None,
        non_text: false,
        mqtt: Default::default(),
    });
    let mut resolved = resolve_surfaces(&[raw], &dir, &test_globals());

    let mut config = BrennConfig::default();
    config.observability.surface_error_channel = Some("brenn:surface-errors".to_string());
    // Must not panic.
    finish_surface_policies(&mut resolved, &config);

    let policy = &resolved[0].policy;
    assert!(policy.allows_brenn_publish("surface-errors"));
    let slug = &resolved[0].slug;
    assert!(policy.allows_brenn_publish(&format!("surface.surface.{slug}.geometry")));
    assert!(policy.allows_ephemeral_delivery(&format!("surface.surface.{slug}.bindings")));
}

#[test]
#[should_panic(expected = "declares no [[surface.component]] blocks")]
fn surface_zero_components_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components = vec![];
    raw.subscriptions = vec![];
    raw.outputs = vec![];
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// The output-side duplicate-`(component, port)` check is a separate code path
/// from the subscription side; pin it independently.
#[test]
#[should_panic(expected = "duplicate output binding")]
fn surface_duplicate_output_port_panics() {
    use brenn_lib::messaging::config::SurfaceOutputRaw;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.outputs.push(SurfaceOutputRaw {
        instance: "protobar".to_string(),
        port: "out".to_string(),
        channel: Some("brenn:alerts".to_string()),
        urgency: None,
        publish_per_activation: None,
        publish_capacity: None,
        non_text: false,
        mqtt: Default::default(),
    });
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "kind must be non-empty")]
fn surface_empty_component_kind_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].kind = String::new();
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "component kind")]
fn surface_bad_component_kind_charset_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].kind = "bad:kind".to_string();
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// Kinds the general unreserved charset (`A-Za-z0-9._~-`) permitted but the
/// tightened `^[a-z0-9][a-z0-9-]*$` rule rejects: uppercase, `_`, `.`, `~`,
/// and a leading `-`. Each must now panic at boot.
#[test]
#[should_panic(expected = "component kind")]
fn surface_uppercase_component_kind_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].kind = "Protobar".to_string();
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "component kind")]
fn surface_underscore_component_kind_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].kind = "echo_stub".to_string();
    resolve_surfaces(&[raw], &dir, &test_globals());
}

#[test]
#[should_panic(expected = "component kind")]
fn surface_leading_hyphen_component_kind_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].kind = "-protobar".to_string();
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// An `ephemeral:` `[[channel]]` no surface binding references is allowed
/// (a deliberate staged decision). Pins that no over-eager
/// "every channel must be read" cross-check is ever added.
#[test]
fn surface_unreferenced_ephemeral_channel_allowed() {
    let dir = dir_of(vec![
        brenn_entry("brenn:alerts"),
        ephem("protobar-demo"),
        ephem("unused"),
    ]);
    let resolved = resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
    assert_eq!(resolved.len(), 1);
    assert_eq!(own_subscriptions(&resolved[0]).len(), 1);
}

// --- `local:` bindings ---

/// A surface binding one operator-declared `local:` channel in each direction,
/// plus one reserved control plane. Deliberately grants nothing beyond what the
/// reserved binding needs: page-local traffic never reaches the bus, so no
/// transport grant or ACL can (or should) authorize it.
fn local_surface_raw() -> brenn_lib::messaging::config::SurfaceConfigRaw {
    use brenn_lib::messaging::config::{SurfaceConfigRaw, SurfaceOutputRaw};
    with_shell_planes(SurfaceConfigRaw {
        subscriptions: vec![local_sub_raw("local:page-bus", "protobar", "in")],
        outputs: vec![
            SurfaceOutputRaw {
                instance: "protobar".to_string(),
                port: "out".to_string(),
                channel: Some("local:page-bus".to_string()),
                urgency: None,
                publish_per_activation: None,
                publish_capacity: None,
                non_text: false,
                mqtt: Default::default(),
            },
            SurfaceOutputRaw {
                instance: "protobar".to_string(),
                port: "theme-out".to_string(),
                channel: Some("local:brenn/theme".to_string()),
                urgency: None,
                publish_per_activation: None,
                publish_capacity: None,
                non_text: false,
                mqtt: Default::default(),
            },
        ],
        ..minimal_surface_raw()
    })
}

/// A surface port stating `non_text` on a transportable channel declared
/// text-only is refused: the statement asks for a channel that admits non-text
/// bodies.
#[test]
#[should_panic(
    expected = "subscription instance \"protobar\" port \"messages\" states `non_text`, but its channel \"ephemeral:protobar-demo\" is \
                declared text-only — declare the channel `non_text`, or drop `non_text` from \
                the port"
)]
fn a_surface_input_stating_non_text_on_a_text_only_channel_panics() {
    let mut raw = valid_surface_raw();
    raw.subscriptions[0].non_text = true;
    resolve_surfaces(&[raw], &surface_dir(), &test_globals());
}

/// The output arm of the same refusal.
#[test]
#[should_panic(
    expected = "states `non_text`, but its channel \"brenn:alerts\" is declared \
                           text-only — declare the channel `non_text`, or drop `non_text` from \
                           the port"
)]
fn a_surface_output_stating_non_text_on_a_text_only_channel_panics() {
    let mut raw = valid_surface_raw();
    raw.outputs[0].non_text = true;
    resolve_surfaces(&[raw], &surface_dir(), &test_globals());
}

/// A `local:` binding resolves with no `[[channel]]` block, no
/// directory entry, and no ACL coverage — the per-surface binding *is* the
/// declaration. The empty directory here is the assertion: nothing about a local
/// channel is looked up server-side.
#[test]
fn local_bindings_resolve_without_a_directory_entry_or_acl() {
    let resolved = resolve_surfaces(&[local_surface_raw()], &dir_of(vec![]), &test_globals());
    let s = &resolved[0];
    assert_eq!(own_subscriptions(s).len(), 1);
    assert_eq!(s.subscriptions[0].channel_address, "local:page-bus");
    assert_eq!(s.outputs.len(), 2);
    // Both directions of the operator channel collapse to one router channel,
    // and the reserved planes join it. Order is first-binding order:
    // `local:page-bus` is bound by the subscription first, the shell's planes
    // by the subscriptions after it, and the theme plane by an output.
    let ring = |address: &str, ring_depth: u64| ResolvedLocalChannel {
        address: address.to_string(),
        ring_depth,
        non_text: false,
    };
    assert_eq!(
        s.local_channels,
        vec![
            ring("local:page-bus", 1),
            ring("local:brenn/link-state", 1),
            ring("local:brenn/surface-state", 1),
            ring("local:brenn/toast", 0),
            ring("local:brenn/theme", 1),
        ]
    );
    // The surface's policy authorizes nothing on the bus, which is the point: a
    // local binding needs no grant because the server carries no local traffic.
    assert!(!s.policy.allows_channel_access("local:page-bus"));
}

/// A page-local channel may carry non-text bodies iff any binding on its
/// address states `non_text`: one of two input bindings, or an output alone.
/// A channel no binding declares stays text-only.
#[test]
fn a_local_channel_is_non_text_iff_any_binding_on_it_says_so() {
    use brenn_lib::messaging::config::SurfaceOutputRaw;
    let mut raw = local_surface_raw();
    raw.subscriptions = vec![
        local_sub_raw("local:page-bus", "protobar", "in"),
        SurfaceSubscriptionRaw {
            non_text: true,
            fetch_bytes: None,
            ..local_sub_raw("local:page-bus", "protobar", "in-too")
        },
        local_sub_raw("local:quiet", "protobar", "hush"),
    ];
    raw.outputs.push(SurfaceOutputRaw {
        instance: "protobar".to_string(),
        port: "frames".to_string(),
        channel: Some("local:frames".to_string()),
        urgency: None,
        publish_per_activation: None,
        publish_capacity: None,
        non_text: true,
        mqtt: Default::default(),
    });
    let resolved = resolve_surfaces(&[with_shell_planes(raw)], &dir_of(vec![]), &test_globals());
    let facts: Vec<(&str, bool)> = resolved[0]
        .local_channels
        .iter()
        .map(|channel| (channel.address.as_str(), channel.non_text))
        .collect();
    assert_eq!(
        facts,
        vec![
            ("local:page-bus", true),
            ("local:quiet", false),
            ("local:brenn/link-state", false),
            ("local:brenn/surface-state", false),
            ("local:brenn/toast", false),
            ("local:brenn/theme", false),
            ("local:frames", true),
        ]
    );
}

/// The kernel and chrome read every reserved plane as text, so no binding may
/// declare one `non_text`.
#[test]
#[should_panic(
    expected = "subscription instance \"protobar\" port \"theme\" states `non_text` on the \
                reserved plane \"local:brenn/theme\": the kernel and chrome read every \
                `local:brenn/` plane as text"
)]
fn non_text_on_a_reserved_plane_panics() {
    let mut raw = local_surface_raw();
    raw.subscriptions.push(SurfaceSubscriptionRaw {
        non_text: true,
        fetch_bytes: None,
        ..surface_sub_raw("local:brenn/theme", "protobar", "theme")
    });
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

/// Ring depth is the **max** over the channel's declared bindings, not the
/// first or the last — a channel read by two ports retains enough for the
/// hungriest of them.
#[test]
fn local_ring_depth_is_the_max_over_bindings() {
    use brenn_lib::messaging::config::{Depth, SurfaceSubscriptionRaw};
    let mut raw = local_surface_raw();
    raw.subscriptions = vec![
        SurfaceSubscriptionRaw {
            retain_depth: Some(Depth::Bounded(3)),
            ..local_sub_raw("local:page-bus", "protobar", "in")
        },
        SurfaceSubscriptionRaw {
            retain_depth: Some(Depth::Bounded(9)),
            ..local_sub_raw("local:page-bus", "protobar", "in2")
        },
        SurfaceSubscriptionRaw {
            retain_depth: Some(Depth::Bounded(5)),
            ..local_sub_raw("local:page-bus", "protobar", "in3")
        },
    ];
    let resolved = resolve_surfaces(&[with_shell_planes(raw)], &dir_of(vec![]), &test_globals());
    assert_eq!(resolved[0].local_channels[0].ring_depth, 9);
}

/// The floor: `retain_depth = 0` resolves to 1, not 0. A depth-0 ring would
/// silently break the late-attach handoff the local class exists for.
#[test]
fn local_ring_depth_floors_at_one() {
    use brenn_lib::messaging::config::{Depth, SurfaceSubscriptionRaw};
    let mut raw = local_surface_raw();
    raw.subscriptions = vec![SurfaceSubscriptionRaw {
        retain_depth: Some(Depth::Bounded(0)),
        ..local_sub_raw("local:page-bus", "protobar", "in")
    }];
    let resolved = resolve_surfaces(&[with_shell_planes(raw)], &dir_of(vec![]), &test_globals());
    assert_eq!(resolved[0].local_channels[0].ring_depth, 1);
}

/// A local channel bound only as an output still reaches the router: its
/// subscribers may be bound on a *later* config edit, and more importantly the
/// router cannot route a channel it was never told about.
#[test]
fn local_output_only_channel_is_declared_to_the_router() {
    let mut raw = local_surface_raw();
    raw.subscriptions = vec![];
    let resolved = resolve_surfaces(&[with_shell_planes(raw)], &dir_of(vec![]), &test_globals());
    let addrs: Vec<&str> = resolved[0]
        .local_channels
        .iter()
        .map(|c| c.address.as_str())
        .collect();
    assert_eq!(
        addrs,
        vec![
            "local:brenn/link-state",
            "local:brenn/surface-state",
            "local:brenn/toast",
            "local:page-bus",
            "local:brenn/theme",
        ]
    );
}

/// The ring lives in page memory. "Unbounded" here is not a retention policy,
/// it is a tab that grows until it dies.
#[test]
#[should_panic(expected = "retained ring lives in page memory")]
fn local_unbounded_retain_depth_panics() {
    use brenn_lib::messaging::config::{Depth, SurfaceSubscriptionRaw};
    let mut raw = local_surface_raw();
    raw.subscriptions = vec![SurfaceSubscriptionRaw {
        retain_depth: Some(Depth::Unbounded),
        ..local_sub_raw("local:page-bus", "protobar", "in")
    }];
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

/// A local binding's `push_depth` is honoured: the router's ports are queues
/// like any other, and the binding is the only rung a local channel has.
#[test]
fn local_binding_honours_push_depth() {
    use brenn_lib::messaging::config::{Depth, SurfaceSubscriptionRaw};
    let mut raw = local_surface_raw();
    raw.subscriptions = vec![SurfaceSubscriptionRaw {
        push_depth: Some(Depth::Bounded(2)),
        ..local_sub_raw("local:page-bus", "protobar", "in")
    }];
    let resolved = resolve_surfaces(&[with_shell_planes(raw)], &dir_of(vec![]), &test_globals());
    assert_eq!(resolved[0].subscriptions[0].push_depth, 2);
    // The ring is a separate knob on a separate axis: `push_depth` bounds the
    // port's queue, `retain_depth` the channel's replay ring. Setting one must
    // not move the other.
    assert_eq!(resolved[0].local_channels[0].ring_depth, 1);
}

/// A `local:` channel has no server entry and therefore no rung under the
/// binding: an unstated page-queue depth is a number nobody chose, so boot
/// refuses instead of inventing one.
#[test]
#[should_panic(expected = "states no push_depth")]
fn local_binding_without_a_push_depth_panics() {
    use brenn_lib::messaging::config::SurfaceSubscriptionRaw;
    let mut raw = local_surface_raw();
    raw.subscriptions = vec![SurfaceSubscriptionRaw {
        push_depth: None,
        ..local_sub_raw("local:page-bus", "protobar", "in")
    }];
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

/// `wake_min` on a `local:` binding is rejected by the one class-blind
/// rejection every surface binding meets — surfaces are always delivered eagerly.
#[test]
#[should_panic(expected = "always delivered eagerly")]
fn local_wake_min_panics() {
    use brenn_lib::messaging::config::SurfaceSubscriptionRaw;
    let mut raw = local_surface_raw();
    raw.subscriptions = vec![SurfaceSubscriptionRaw {
        wake_min: Some(brenn_lib::messaging::WakeMin::High),
        ..local_sub_raw("local:page-bus", "protobar", "in")
    }];
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

/// Reserved channels carry contract-fixed depths, so an override is not merely
/// redundant — it is a lie the operator would believe.
#[test]
#[should_panic(expected = "contract-fixed ring depths")]
fn local_retain_depth_on_a_reserved_channel_panics() {
    use brenn_lib::messaging::config::{Depth, SurfaceSubscriptionRaw};
    let mut raw = local_surface_raw();
    raw.subscriptions = vec![SurfaceSubscriptionRaw {
        retain_depth: Some(Depth::Bounded(4)),
        ..local_sub_raw("local:brenn/theme", "protobar", "theme-in")
    }];
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

/// The output binding a shell reporting overlay holdership carries.
fn overlay_state_out(instance: &str) -> brenn_lib::messaging::config::SurfaceOutputRaw {
    brenn_lib::messaging::config::SurfaceOutputRaw {
        instance: instance.to_string(),
        port: "overlay-state".to_string(),
        channel: Some("local:brenn/overlay-state".to_string()),
        urgency: None,
        publish_per_activation: None,
        publish_capacity: None,
        non_text: false,
        mqtt: Default::default(),
    }
}

/// The contract-fixed depths, pinned end-to-end through resolution: the four
/// control planes floor their store at their last value (what makes a
/// late-attaching chrome gap-free); toast floors at zero, promising no retention
/// of its own beyond what its bindings' windows require.
#[test]
fn reserved_local_channels_carry_their_contract_fixed_ring_depths() {
    let mut raw = local_surface_raw();
    raw.components[0].grants.push(ComponentGrant::Takeover);
    raw.outputs = vec![];
    raw.subscriptions = vec![
        local_sub_raw("local:brenn/theme", "protobar", "p1"),
        local_sub_raw("local:brenn/takeover", "protobar", "p2"),
        local_sub_raw("local:brenn/link-state", "protobar", "p3"),
        local_sub_raw("local:brenn/surface-state", "protobar", "p4"),
        local_sub_raw("local:brenn/toast", "protobar", "p5"),
    ];
    let resolved = resolve_surfaces(&[with_shell_planes(raw)], &dir_of(vec![]), &test_globals());
    let depths: Vec<(&str, u64)> = resolved[0]
        .local_channels
        .iter()
        .map(|c| (c.address.as_str(), c.ring_depth))
        .collect();
    assert_eq!(
        depths,
        vec![
            ("local:brenn/theme", 1),
            ("local:brenn/takeover", 1),
            ("local:brenn/link-state", 1),
            ("local:brenn/surface-state", 1),
            ("local:brenn/toast", 0),
        ]
    );
}

/// Capability-as-binding: the takeover grant gates the *wiring*, and the grant
/// it reads is the binding component's own. A surface-wide one would hand the
/// same authority to every component on the page, which contains nothing.
#[test]
#[should_panic(expected = "requires that component's `takeover` grant")]
fn local_takeover_binding_without_the_grant_panics() {
    let mut raw = local_surface_raw();
    raw.subscriptions = vec![local_sub_raw("local:brenn/takeover", "protobar", "t")];
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

/// ...and with the instance's grant it resolves. Pins that the check reads the
/// grant rather than rejecting the channel outright.
#[test]
fn local_takeover_binding_with_the_grant_resolves() {
    let mut raw = local_surface_raw();
    raw.components[0].grants.push(ComponentGrant::Takeover);
    raw.subscriptions = vec![local_sub_raw("local:brenn/takeover", "protobar", "t")];
    raw.outputs = vec![];
    let resolved = resolve_surfaces(&[with_shell_planes(raw)], &dir_of(vec![]), &test_globals());
    assert_eq!(
        resolved[0].local_channels[0].address,
        "local:brenn/takeover"
    );
}

/// The page's shell granted takeover, reading the takeover plane and, when
/// `reports` is set, publishing holdership on the overlay-state plane.
fn shell_with_takeover(reports: bool) -> brenn_lib::messaging::config::SurfaceConfigRaw {
    let mut raw = minimal_surface_raw();
    raw.components[1].grants.push(ComponentGrant::Takeover);
    raw.subscriptions
        .push(local_sub_raw("local:brenn/takeover", "chrome", "takeover"));
    if reports {
        raw.outputs.push(overlay_state_out("chrome"));
    }
    raw
}

/// The shell's takeover pair half-bound: it reads the takeover plane and
/// reports holdership nowhere, so its first holder would fail its activation.
#[test]
#[should_panic(
    expected = "config: [[surface]] \"deskbar\": component \"chrome\" is the surface's shell \
                (`chrome = true`) and subscribes to \"local:brenn/takeover\" but publishes \
                nothing to \"local:brenn/overlay-state\""
)]
fn a_shell_reading_the_takeover_plane_and_reporting_no_overlay_state_panics() {
    resolve_surfaces(
        &[shell_with_takeover(false)],
        &dir_of(vec![]),
        &test_globals(),
    );
}

#[test]
fn a_shell_binding_the_whole_takeover_pair_resolves() {
    let resolved = resolve_surfaces(
        &[shell_with_takeover(true)],
        &dir_of(vec![]),
        &test_globals(),
    );
    assert!(
        resolved[0]
            .outputs
            .iter()
            .any(|o| o.instance == "chrome" && o.channel_address == "local:brenn/overlay-state")
    );
}

/// A sibling instance's grant is not this one's: the gate is per component, so
/// granting the neighbour takeover leaves this binding unconsented.
#[test]
#[should_panic(expected = "instance \"protobar\" to reserved control channel")]
fn a_siblings_takeover_grant_does_not_cover_this_instance() {
    let mut raw = local_surface_raw();
    let mut sibling = raw.components[0].clone();
    sibling.kind = "sidecar".to_string();
    sibling.instance = Some("sidecar".to_string());
    sibling.grants = vec![ComponentGrant::Takeover];
    sibling.chrome = false;
    raw.components.push(sibling);
    raw.subscriptions = vec![
        local_sub_raw("local:brenn/takeover", "protobar", "t"),
        local_sub_raw("local:brenn/takeover", "sidecar", "t"),
    ];
    raw.outputs = vec![];
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

/// The output direction is the one a takeover request travels: a component
/// *publishes* the request, so the gate has to read the binding component's
/// grant on an output as it does on a subscription.
#[test]
#[should_panic(expected = "requires that component's `takeover` grant")]
fn a_takeover_output_binding_without_the_grant_panics() {
    use brenn_lib::messaging::config::SurfaceOutputRaw;
    let mut raw = local_surface_raw();
    raw.subscriptions = vec![];
    raw.outputs = vec![SurfaceOutputRaw {
        instance: "protobar".to_string(),
        port: "takeover".to_string(),
        channel: Some("local:brenn/takeover".to_string()),
        urgency: None,
        publish_per_activation: None,
        publish_capacity: None,
        non_text: false,
        mqtt: Default::default(),
    }];
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

/// ...and with the grant it resolves — which also pins that the reverse
/// dead-config check counts an output as a takeover-plane binding.
#[test]
fn a_takeover_output_binding_with_the_grant_resolves() {
    use brenn_lib::messaging::config::SurfaceOutputRaw;
    let mut raw = local_surface_raw();
    raw.components[0].grants.push(ComponentGrant::Takeover);
    raw.subscriptions = vec![];
    raw.outputs = vec![SurfaceOutputRaw {
        instance: "protobar".to_string(),
        port: "takeover".to_string(),
        channel: Some("local:brenn/takeover".to_string()),
        urgency: None,
        publish_per_activation: None,
        publish_capacity: None,
        non_text: false,
        mqtt: Default::default(),
    }];
    let resolved = resolve_surfaces(&[with_shell_planes(raw)], &dir_of(vec![]), &test_globals());
    assert_eq!(
        resolved[0].outputs[0].channel_address,
        "local:brenn/takeover"
    );
}

/// The reverse direction: a component granted takeover that binds no
/// takeover-plane channel has consented to nothing, which is dead config.
#[test]
#[should_panic(expected = "binds no takeover-plane channel")]
fn a_takeover_grant_with_no_takeover_binding_panics() {
    let mut raw = local_surface_raw();
    raw.components[0].grants.push(ComponentGrant::Takeover);
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

/// The page's shell that misses one of the planes it must bind is refused, and
/// the refusal names the plane.
#[test]
#[should_panic(
    expected = "config: [[surface]] \"deskbar\": component \"chrome\" is the surface's shell \
                (`chrome = true`) but does not subscribe to [\"local:brenn/toast\"]"
)]
fn a_shell_missing_one_plane_it_must_bind_panics() {
    let mut raw = minimal_surface_raw();
    raw.subscriptions
        .retain(|b| b.channel.as_deref() != Some("local:brenn/toast"));
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

/// Every missing plane is named in the one refusal.
#[test]
#[should_panic(expected = "but does not subscribe to [\"local:brenn/link-state\", \
                \"local:brenn/surface-state\", \"local:brenn/toast\"]")]
fn a_shell_missing_every_plane_it_must_bind_names_all_three() {
    let mut raw = minimal_surface_raw();
    raw.subscriptions = vec![];
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

/// The three planes are the whole requirement: a shell binding them and
/// neither the theme plane nor the takeover pair resolves, and a component that
/// is not the shell binds none of them and is not asked.
#[test]
fn a_shell_binding_the_three_planes_and_nothing_else_resolves() {
    let raw = minimal_surface_raw();
    assert!(raw.subscriptions.iter().all(|b| b.instance == "chrome"));
    let resolved = resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
    let mut planes: Vec<&str> = resolved[0]
        .subscriptions
        .iter()
        .map(|b| b.channel_address.as_str())
        .collect();
    planes.sort_unstable();
    assert_eq!(
        planes,
        vec![
            "local:brenn/link-state",
            "local:brenn/surface-state",
            "local:brenn/toast",
        ]
    );
}

/// The rule asks for the subscription and nothing about its depth.
#[test]
fn a_shell_binding_a_plane_at_any_depth_resolves() {
    use brenn_lib::messaging::config::Depth;
    let mut raw = minimal_surface_raw();
    for binding in &mut raw.subscriptions {
        binding.push_depth = Some(Depth::Bounded(1));
    }
    let resolved = resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
    assert!(resolved[0].subscriptions.iter().all(|b| b.push_depth == 1));
}

/// The plane must be the shell's own subscription: another instance binding it
/// does not stand in for the shell.
#[test]
#[should_panic(expected = "but does not subscribe to [\"local:brenn/toast\"]")]
fn a_plane_bound_by_another_instance_does_not_satisfy_the_shell() {
    let mut raw = minimal_surface_raw();
    for binding in &mut raw.subscriptions {
        if binding.channel.as_deref() == Some("local:brenn/toast") {
            binding.instance = "protobar".to_string();
        }
    }
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

/// The kernel owns the state-reporting planes; a component output there would
/// forge them.
#[test]
#[should_panic(expected = "kernel-publish-only")]
fn local_output_to_a_kernel_only_plane_panics() {
    use brenn_lib::messaging::config::SurfaceOutputRaw;
    let mut raw = local_surface_raw();
    raw.subscriptions = vec![];
    raw.outputs = vec![SurfaceOutputRaw {
        instance: "protobar".to_string(),
        port: "out".to_string(),
        channel: Some("local:brenn/link-state".to_string()),
        urgency: None,
        publish_per_activation: None,
        publish_capacity: None,
        non_text: false,
        mqtt: Default::default(),
    }];
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

/// ...but subscribing one is ordinary: that is how chrome renders the banner.
#[test]
fn local_subscription_to_a_kernel_only_plane_resolves() {
    let mut raw = local_surface_raw();
    raw.subscriptions = vec![local_sub_raw("local:brenn/link-state", "protobar", "ls")];
    raw.outputs = vec![];
    let resolved = resolve_surfaces(&[with_shell_planes(raw)], &dir_of(vec![]), &test_globals());
    assert_eq!(
        resolved[0].local_channels[0].address,
        "local:brenn/link-state"
    );
}

/// The viewport plane is the kernel's reading of the tab; the refusal names
/// every kernel-only plane from the table.
#[test]
#[should_panic(expected = "kernel-publish-only — only the surface kernel publishes \
                           [\"local:brenn/link-state\", \"local:brenn/surface-state\", \
                           \"local:brenn/toast\", \"local:brenn/viewport\"]")]
fn local_output_to_the_viewport_plane_panics() {
    use brenn_lib::messaging::config::SurfaceOutputRaw;
    let mut raw = local_surface_raw();
    raw.subscriptions = vec![];
    raw.outputs = vec![SurfaceOutputRaw {
        instance: "protobar".to_string(),
        port: "out".to_string(),
        channel: Some("local:brenn/viewport".to_string()),
        urgency: None,
        publish_per_activation: None,
        publish_capacity: None,
        non_text: false,
        mqtt: Default::default(),
    }];
    resolve_surfaces(&[with_shell_planes(raw)], &dir_of(vec![]), &test_globals());
}

/// Any instance may read the viewport, at a waking or a context-only depth,
/// with no grant beyond `ports`.
#[test]
fn a_non_shell_subscription_to_the_viewport_plane_resolves_at_either_depth() {
    for depth in [1, 0] {
        let mut raw = local_surface_raw();
        let mut binding = local_sub_raw("local:brenn/viewport", "protobar", "viewport");
        binding.push_depth = Some(Depth::Bounded(depth));
        raw.subscriptions = vec![binding];
        raw.outputs = vec![];
        let resolved =
            resolve_surfaces(&[with_shell_planes(raw)], &dir_of(vec![]), &test_globals());
        let viewport = resolved[0]
            .subscriptions
            .iter()
            .find(|b| b.channel_address == "local:brenn/viewport")
            .expect("the viewport binding resolves");
        assert_eq!(viewport.instance, "protobar");
        assert_eq!(viewport.push_depth, depth);
        assert_eq!(viewport.retain_depth, 1, "the plane's ring depth");
    }
}

/// A shell need not read the viewport: its arrangement may not vary by it.
#[test]
fn a_shell_with_no_viewport_port_resolves() {
    let resolved = resolve_surfaces(&[minimal_surface_raw()], &dir_of(vec![]), &test_globals());
    assert!(
        resolved[0]
            .subscriptions
            .iter()
            .all(|b| b.channel_address != "local:brenn/viewport")
    );
}

/// A typo'd control plane must not degrade into an ordinary operator channel
/// that silently routes to nobody. The reserved namespace is closed vocabulary.
#[test]
#[should_panic(expected = "names no control channel the contract defines")]
fn local_undefined_reserved_channel_panics() {
    let mut raw = local_surface_raw();
    raw.subscriptions = vec![local_sub_raw("local:brenn/nonesuch", "protobar", "in")];
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

/// The reservation rests on the charset: `/` is outside the operator set, so an
/// operator-declared local name can never collide with a reserved one. This
/// pins the enforcement (the boot check), where the messaging-crate test pins
/// the property (`/` is unrepresentable).
#[test]
#[should_panic(expected = "RFC 3986 unreserved characters only")]
fn local_operator_channel_with_a_slash_panics() {
    let mut raw = local_surface_raw();
    raw.subscriptions = vec![local_sub_raw("local:mine/own", "protobar", "in")];
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

#[test]
#[should_panic(expected = "names an empty local channel")]
fn local_empty_channel_name_panics() {
    let mut raw = local_surface_raw();
    raw.subscriptions = vec![local_sub_raw("local:", "protobar", "in")];
    resolve_surfaces(&[raw], &dir_of(vec![]), &test_globals());
}

// --- depth-0: the bus's rule set, one set for every class ---
//
// Every surface component rides activations, so depth 0 always has a window to
// be read as context on. What remains are the bus's own two rules: no `noise`
// without a push window, and no port that is neither triggering nor
// context-carrying.

// --- the processor config map ---

/// Turn the fixture's first component into one carrying `config` and the grant
/// that reads it, and resolve. Returns the resolved surfaces so a caller can
/// read the map back.
fn resolve_with_component_config(
    config: Option<std::collections::BTreeMap<String, String>>,
) -> Vec<brenn_lib::messaging::config::ResolvedSurface> {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    if config.as_ref().is_some_and(|m| !m.is_empty()) {
        raw.components[0].grants.push(ComponentGrant::Config);
    }
    raw.components[0].config = config;
    resolve_surfaces(&[raw], &dir, &test_globals())
}

/// A `processor` component's declared map resolves through onto its
/// `ResolvedComponent`, which is what rides the bindings document as
/// `ComponentEntry.config`.
#[test]
fn processor_component_config_resolves() {
    let map = std::collections::BTreeMap::from([
        ("horizon-days".to_string(), "30".to_string()),
        ("mode".to_string(), "digest".to_string()),
    ]);
    let resolved = resolve_with_component_config(Some(map.clone()));
    assert_eq!(resolved[0].components[0].config, map);
}

/// No `config` table means the empty map — an operator need not write
/// `config = {}` to say "nothing to configure".
#[test]
fn absent_component_config_resolves_empty() {
    let resolved = resolve_with_component_config(None);
    assert!(resolved[0].components[0].config.is_empty());
}

/// A map no one is granted to read is configuration with no reader — the dead
/// declaration this project refuses rather than silently ignores.
#[test]
#[should_panic(expected = "declares a `config` map but \"config\" is not in its grants")]
fn component_config_without_the_grant_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].config = Some(std::collections::BTreeMap::from([(
        "k".to_string(),
        "v".to_string(),
    )]));
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// The other direction: a grant whose map does not exist reads an empty map
/// forever, which is the same dead config seen from the capability side.
#[test]
#[should_panic(expected = "is granted \"config\" but declares no config map")]
fn component_config_grant_without_a_map_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].grants.push(ComponentGrant::Config);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

// --- per-instance grants ---

/// The grants an operator writes on an instance arrive on its
/// `ResolvedComponent`, deduplicated and sorted.
#[test]
fn instance_grants_resolve_onto_the_component() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].grants = vec![ComponentGrant::Log, ComponentGrant::Ports];
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(
        resolved[0].components[0].grants,
        [ComponentGrant::Ports, ComponentGrant::Log].into(),
    );
}

/// A list that states the same capability twice is a typo, not an emphasis.
#[test]
#[should_panic(expected = "lists grant \"ports\" twice")]
fn a_repeated_instance_grant_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].grants = vec![ComponentGrant::Ports, ComponentGrant::Ports];
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// The placement-legality table, at the boot end: a page has no KV store, so no
/// surface-hosted component can be granted one whatever the front end let
/// through.
#[test]
#[should_panic(expected = "`store` is backend-only in v1")]
fn a_backend_only_grant_on_a_placed_instance_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].grants.push(ComponentGrant::Store);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// The same table, read the other way: the page capabilities are legal exactly
/// where there is a page, and a surface placement is that. Pinned beside the
/// refusal because a legality-table edit or a resolve-side filter that dropped
/// the words would otherwise show up as headless UI instances at deploy time
/// rather than as a failing test.
#[test]
fn the_page_capabilities_resolve_onto_a_placed_instance() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    // On the chrome, which is the only instance page authority is legal on.
    let chrome = raw
        .components
        .iter_mut()
        .find(|c| c.chrome)
        .expect("the fixture has a chrome component");
    let instance = chrome
        .instance
        .clone()
        .unwrap_or_else(|| chrome.kind.clone());
    chrome.grants = vec![
        ComponentGrant::Ports,
        ComponentGrant::Dom,
        ComponentGrant::PageDom,
    ];
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    let resolved_chrome = resolved[0]
        .components
        .iter()
        .find(|c| c.instance == instance)
        .expect("the chrome resolved");
    assert_eq!(
        resolved_chrome.grants,
        [
            ComponentGrant::Ports,
            ComponentGrant::Dom,
            ComponentGrant::PageDom
        ]
        .into(),
    );
}

/// An output binding is a publish the component intends to make; without the
/// ports capability it can make none, so the pair is refused as dead config —
/// the surface twin of the `[[wasm_consumer]]` rule.
#[test]
#[should_panic(expected = "output binding(s) but \"ports\" is not in its grants")]
fn an_output_binding_without_the_ports_grant_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].grants = vec![];
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// A component alert reaches the operator over the surface's alert plane, which
/// the backend denies a surface that holds no alert grant. Granting the
/// component alone names a delivery that can never happen.
#[test]
#[should_panic(expected = "the surface has no `alert` grant")]
fn an_instance_alert_grant_without_the_surfaces_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components[0].grants.push(ComponentGrant::Alert);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// ...and with the surface's transport right behind it, the two scopes agree
/// and it resolves. Both are real: the surface's protects the backend, the
/// component's contains one component within the page.
#[test]
fn an_instance_alert_grant_under_an_alert_granted_surface_resolves() {
    use brenn_lib::messaging::AttachGrant;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.grants.push(AttachGrant::Alert);
    raw.components[0].grants.push(ComponentGrant::Alert);
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert!(
        resolved[0].components[0]
            .grants
            .contains(&ComponentGrant::Alert)
    );
}

/// Chrome arranges the whole page; without page authority it reaches nothing
/// outside its own subtree, and the surface comes up with no shell.
#[test]
#[should_panic(expected = "is not granted \"page-dom\"")]
fn a_chrome_without_page_authority_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    let chrome = raw
        .components
        .iter_mut()
        .find(|c| c.chrome)
        .expect("the fixture has a chrome component");
    chrome.grants.retain(|g| *g != ComponentGrant::PageDom);
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// `brenn.` is the host-reserved key namespace (`processor.wit`); an operator
/// key there is a collision-in-waiting or a typo, never intent.
#[test]
#[should_panic(expected = "host-reserved namespace")]
fn component_config_brenn_prefixed_key_panics() {
    let map = std::collections::BTreeMap::from([("brenn.instance".to_string(), "x".to_string())]);
    resolve_with_component_config(Some(map));
}

/// A depth-0 port with retained context is the bus's ordinary
/// sampled/context-only port: legal, and the retained context is the point of it.
#[test]
fn a_binding_at_depth_zero_with_context_is_legal() {
    surfaces::assert_page_queue_deliverable(
        "deskbar",
        "durable subscription",
        "brenn:alerts",
        0,
        4,
        None,
    );
}

/// `noise` is a policy over push overflow. A depth-0 port has no push window, so
/// no overflow is expressible and the setting has no referent — the same arm
/// `resolve_wasm_consumers` fires on its own subscriptions.
#[test]
#[should_panic(expected = "no push-overflow events are possible")]
fn noise_on_a_binding_at_depth_zero_panics() {
    surfaces::assert_page_queue_deliverable(
        "deskbar",
        "durable subscription",
        "brenn:alerts",
        0,
        4,
        Some(NoiseLevel::Metered),
    );
}

/// Neither triggering nor context-carrying: a dead port on every ABI and class.
#[test]
#[should_panic(expected = "never carries context (dead config)")]
fn a_binding_with_no_push_and_no_context_panics() {
    surfaces::assert_page_queue_deliverable(
        "deskbar",
        "ephemeral subscription",
        "ephemeral:ticks",
        0,
        0,
        None,
    );
}

/// Every arm below the depth-0 gate is about depth 0 alone: a triggering binding
/// is free to declare noise (it has a window to overflow) and no context at all.
#[test]
fn a_triggering_binding_may_declare_noise_and_no_context() {
    surfaces::assert_page_queue_deliverable(
        "deskbar",
        "durable subscription",
        "brenn:alerts",
        8,
        0,
        Some(NoiseLevel::Metered),
    );
}

// --- The channel-grain retention gate ---

/// A surface *input* binding on a channel that retains nothing is refused at
/// boot: the subscription's position is recovered by re-reading retention, so
/// after its first missed message it would receive nothing, forever, with
/// nothing on the wire to say so.
#[test]
#[should_panic(expected = "resolves to a channel-level retain_depth = 0")]
fn surface_input_binding_on_a_retain_zero_ephemeral_channel_panics() {
    use brenn_lib::messaging::config::{Depth, NoiseLevel};
    let dir = surface_dir_with(ephem_with(
        "protobar-demo",
        Depth::Bounded(8),
        0,
        NoiseLevel::Silent,
    ));
    resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
}

/// Class parity for the gate: the same config on a `brenn:` channel is refused
/// in the same words. The durable reap frontier can pin rows a channel rung of 0
/// would not, so a durable channel might limp where its ephemeral twin strands —
/// one config with two class-dependent outcomes, which is what the uniform gate
/// forbids.
#[test]
#[should_panic(expected = "resolves to a channel-level retain_depth = 0")]
fn surface_input_binding_on_a_retain_zero_durable_channel_panics() {
    use brenn_lib::messaging::config::Depth;
    let dir = dir_of(vec![brenn_entry_with(
        "brenn:alerts",
        Depth::Bounded(16),
        Depth::Bounded(0),
        NoiseLevel::Silent,
    )]);
    let mut raw = durable_surface_raw();
    // Leave the binding's retain unset: the gate is about the channel's rung,
    // not what the binding asks of it.
    raw.subscriptions[0].retain_depth = None;
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// The gate reads the channel's *resolved* rung, so a retain 0 that reaches the
/// binding through `build_channel_entries` — rather than being handed to the
/// resolver as a synthetic entry — is refused the same way.
#[test]
#[should_panic(expected = "resolves to a channel-level retain_depth = 0")]
fn surface_input_binding_on_a_built_retain_zero_channel_panics() {
    use brenn_lib::messaging::config::{ChannelConfigRaw, Depth, build_channel_entries};
    let globals = brenn_lib::messaging::config::MessagingGlobalConfig::default();
    let entries = build_channel_entries(
        &[ChannelConfigRaw {
            send_rate: None,
            uuid: None,
            address: Some("ephemeral:protobar-demo".to_string()),
            address_prefix: None,
            description: None,
            push_depth: Some(Depth::Bounded(0)),
            retain_depth: Some(Depth::Bounded(0)),
            standing_retain_depth: None,
            noise: None,
            sink: None,
            wake_min: None,
            non_text: false,
            untyped_content_type: None,
        }],
        &globals,
    );
    let dir = dir_of(
        entries
            .into_iter()
            .chain([brenn_entry("brenn:alerts")])
            .collect(),
    );
    resolve_surfaces(&[valid_surface_raw()], &dir, &globals);
}

/// Only *input* bindings pass through the resolver that gates retention, so a
/// retain-0 channel a surface only publishes onto boots: an output holds no
/// position and recovers nothing.
#[test]
fn surface_output_only_binding_on_a_retain_zero_channel_boots() {
    use brenn_lib::messaging::config::Depth;
    let dir = dir_of(vec![
        brenn_entry_with(
            "brenn:alerts",
            Depth::Bounded(16),
            Depth::Bounded(0),
            NoiseLevel::Silent,
        ),
        ephem("protobar-demo"),
    ]);
    // The valid fixture binds `brenn:alerts` as an output only.
    let resolved = resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
    assert_eq!(resolved[0].outputs[0].channel_address, "brenn:alerts");
}

/// A retain-0 channel no surface binds at all is untouched by the gate — the
/// tightening is scoped to surface-bound channels, and retain-0 channels stay
/// legal everywhere else on the bus.
#[test]
fn a_retain_zero_channel_with_no_surface_binding_boots() {
    use brenn_lib::messaging::config::{Depth, NoiseLevel};
    let dir = dir_of(vec![
        brenn_entry("brenn:alerts"),
        ephem("protobar-demo"),
        ephem_with("unbound", Depth::Bounded(8), 0, NoiseLevel::Silent),
    ]);
    let resolved = resolve_surfaces(&[valid_surface_raw()], &dir, &test_globals());
    assert_eq!(resolved.len(), 1);
}

// --- Free ports and the auto namespace ---

/// A channel-less surface subscription is a free port; with no `link` binding
/// it, nothing supplies a channel — dead config.
#[test]
#[should_panic(expected = "declares no channel and no link binds it")]
fn surface_free_input_port_with_no_link_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.subscriptions[0].channel = None;
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// Same for a surface output binding.
#[test]
#[should_panic(expected = "declares no channel and no link binds it")]
fn surface_free_output_port_with_no_link_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.outputs[0].channel = None;
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// A surface whose `protobar` holds one free `io` port and the grants written
/// here. A free port names no channel: the lowering pass mints the page-local
/// ring it reads and writes, which is why these tests resolve through
/// [`resolve_lowered`].
fn io_surface_raw(grants: Vec<ComponentGrant>) -> brenn_lib::messaging::config::SurfaceConfigRaw {
    use brenn_lib::messaging::config::{Depth, SurfaceIoPortRaw};
    let mut raw = minimal_surface_raw();
    raw.components[0].grants = grants;
    raw.io_ports = vec![SurfaceIoPortRaw {
        instance: "protobar".to_string(),
        port: "tick".to_string(),
        channel: None,
        push_depth: Some(Depth::Bounded(1)),
        retain_depth: Some(Depth::Bounded(2)),
        noise: None,
        urgency: None,
        publish_per_activation: None,
        publish_capacity: None,
        non_text: false,
    }];
    raw
}

/// Resolve one surface against the wiring its own free ports lower to. The
/// module's default `resolve_surfaces` hands an empty wiring, under which a free
/// port has no address at all.
fn resolve_lowered(raw: brenn_lib::messaging::config::SurfaceConfigRaw) -> Vec<ResolvedSurface> {
    let globals = test_globals();
    let wiring =
        super::auto::lower_auto_wiring(&[], &[], std::slice::from_ref(&raw), &[], &globals);
    super::test_fixtures::resolve_surfaces_with_auto(&[raw], &dir_of(vec![]), &globals, &wiring)
}

/// Both halves of an `io` port are bindings, and the output half is a publish:
/// the ring is page-local, but writing it is still a send the `ports` capability
/// is what admits. The front end asks the same question of the same port.
#[test]
#[should_panic(expected = "output binding(s) but \"ports\" is not in its grants")]
fn a_free_io_port_without_the_ports_grant_panics() {
    resolve_lowered(io_surface_raw(vec![]));
}

/// ...and with `ports` the pair resolves: one subscription and one output on the
/// one minted address.
#[test]
fn a_free_io_port_with_the_ports_grant_resolves() {
    let resolved = resolve_lowered(io_surface_raw(vec![ComponentGrant::Ports]));
    let s = &resolved[0];
    let subscriptions = own_subscriptions(s);
    assert_eq!(s.outputs.len(), 1);
    assert_eq!(subscriptions.len(), 1);
    assert_eq!(
        s.outputs[0].channel_address,
        subscriptions[0].channel_address
    );
    assert_eq!(s.outputs[0].instance, "protobar");
}

/// A component whose only binding is the retained `io` port its own state rides
/// resolves, and says nothing at boot.
///
/// That port is the component writing to itself over a ring nothing else
/// reaches, so it is not an authored input: counting it would put the
/// never-activates warning on every conforming migrated kind, at every boot,
/// which is how an operator learns to skip the one line it exists to say.
#[test]
#[tracing_test::traced_test]
fn an_instance_bound_only_to_its_own_state_port_resolves_and_says_nothing() {
    use brenn_lib::messaging::config::Depth;
    let mut raw = io_surface_raw(vec![ComponentGrant::Ports]);
    raw.io_ports[0].port = "state".to_string();
    raw.io_ports[0].push_depth = Some(Depth::Bounded(0));
    raw.io_ports[0].retain_depth = Some(Depth::Bounded(1));

    let resolved = resolve_lowered(raw);
    assert_eq!(own_subscriptions(&resolved[0]).len(), 1);
    assert!(!logs_contain("activates once at mount"));
}

/// ...and a component whose only *authored* input is sampled resolves too,
/// with the warning naming the port.
///
/// A mount is owed one activation on every host, so such a component runs once
/// and thereafter on gestures or its own deferred ticks. Legitimate config, and
/// still worth a line, because it is also what a mistyped depth looks like.
#[test]
#[tracing_test::traced_test]
fn an_instance_whose_every_authored_input_is_sampled_resolves_and_warns() {
    use brenn_lib::messaging::config::Depth;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.subscriptions[0].push_depth = Some(Depth::Bounded(0));

    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    assert_eq!(resolved.len(), 1);
    assert!(logs_contain("activates once at mount"));
    assert!(logs_contain("messages"));
}

/// A hand-written `local:auto.<cid>` on a surface binding is rejected: the page
/// -local auto channel of some other component is not joinable by address.
#[test]
#[should_panic(expected = "reserved auto namespace")]
fn surface_operator_written_auto_address_panics() {
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.subscriptions[0].channel =
        Some("local:auto.9c1f4a4e-6d38-4a2e-9f1a-2f7c0d5b8e31".to_string());
    resolve_surfaces(&[raw], &dir, &test_globals());
}

/// A surface whose component list was written by more than one block is one
/// surface at boot: the merged list is what every per-surface rule reads, and
/// nothing here can tell which block placed which instance.
///
/// The list order is the merged order the compiler fixed — body instances, then
/// each contribution's — and `principal_send_budgets` walks it, so a contributed
/// instance is budgeted like any other and in its place.
#[test]
fn a_merged_surface_resolves_in_list_order_and_budgets_every_instance() {
    use brenn_lib::messaging::config::SurfaceComponentRaw;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components.push(SurfaceComponentRaw {
        instance: Some("extra".to_string()),
        spec_sha256: spec_hash("protobar"),
        grants: vec![ComponentGrant::Ports],
        ..SurfaceComponentRaw::minimal("protobar")
    });
    let resolved = resolve_surfaces(&[raw], &dir, &test_globals());
    let instances: Vec<&str> = resolved[0]
        .components
        .iter()
        .map(|component| component.instance.as_str())
        .collect();
    assert_eq!(instances, ["protobar", "sidecar", "chrome", "extra"]);
    let budgeted: Vec<Option<String>> = resolved[0]
        .principal_send_budgets()
        .map(|(principal, _)| principal)
        .collect();
    assert_eq!(
        budgeted,
        vec![
            None,
            Some("protobar".to_string()),
            Some("sidecar".to_string()),
            Some("chrome".to_string()),
            Some("extra".to_string()),
        ],
        "the kernel grain, then one per instance in the merged order",
    );
}

/// The chrome singleton is a property of the merged surface, not of any one
/// block: a list carrying the deployment's chrome and a second one appended
/// after it is the two-chrome panic, whoever appended it. The compile-time rule
/// refuses this document first; the assert is the standing backstop for a raw
/// config that never went through the DSL.
#[test]
#[should_panic(expected = "declares 2 components with `chrome = true`")]
fn a_merged_surface_carrying_a_second_chrome_panics() {
    use brenn_lib::messaging::config::SurfaceComponentRaw;
    let dir = surface_dir();
    let mut raw = valid_surface_raw();
    raw.components.push(SurfaceComponentRaw {
        instance: Some("extra".to_string()),
        spec_sha256: spec_hash("chrome"),
        grants: vec![
            ComponentGrant::Ports,
            ComponentGrant::Dom,
            ComponentGrant::PageDom,
        ],
        chrome: true,
        ..SurfaceComponentRaw::minimal("chrome")
    });
    resolve_surfaces(&[raw], &dir, &test_globals());
}
