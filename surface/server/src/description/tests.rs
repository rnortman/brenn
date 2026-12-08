use std::path::Path;

use brenn_envelope::grants::AppCapability;
use brenn_lib::access::AppPolicy;
use brenn_lib::access::acl::ChannelMatcher;
use brenn_lib::config::SurfaceDescriptionConfig;
use brenn_lib::messaging::MessagingDirectory;
use brenn_lib::messaging::config::{
    ChannelConfigRaw, Depth, MessagingGlobalConfig, ResolvedComponent, ResolvedSurface,
    SurfaceBinding, SurfaceOutput, build_channel_entries,
};

use super::*;
use crate::SingleWriterPrincipals;
use crate::test_fixtures::{directory_with, surface_outputting_to};
use brenn_lib::messaging::Urgency;

const PREFIX: &str = "surface";

/// Every configured kind served from one root, which is the single-root
/// arrangement the sidecar readers see in tree.
fn roots(dir: &Path, surfaces: &[ResolvedSurface]) -> crate::SurfaceRoots {
    crate::SurfaceRoots {
        withheld: Default::default(),
        skins: Default::default(),
        withheld_skins: Default::default(),
        kernel: Some(crate::KernelRoot::for_test(dir)),
        kinds: surfaces
            .iter()
            .flat_map(|surface| surface.components.iter())
            .map(|comp| {
                (
                    comp.kind.clone(),
                    crate::KindRoot::for_test(dir.to_path_buf()),
                )
            })
            .collect(),
    }
}

/// A resolved surface: slug/skin, `(instance, kind)` components, one content
/// subscription per instance (`brenn:{slug}-{instance}` on port `messages`). All
/// ACL/policy/limit fields are inert defaults.
fn surface(slug: &str, skin: &str, components: &[(&str, &str)]) -> ResolvedSurface {
    let subscriptions: Vec<SurfaceBinding> = components
        .iter()
        .map(|(instance, _)| SurfaceBinding {
            channel_address: format!("brenn:{slug}-{instance}"),
            instance: (*instance).to_string(),
            port: "messages".to_string(),
            push_depth: 8,
            retain_depth: 0,
            noise: brenn_lib::messaging::config::NoiseLevel::Silent,
        })
        .collect();
    ResolvedSurface {
        slug: slug.to_string(),
        skin: skin.to_string(),
        components: components
            .iter()
            // Never run through asset validation, so `minimal`'s empty binding
            // hash has nothing to bind to.
            .map(|(instance, kind)| ResolvedComponent::minimal(instance, kind))
            .collect(),
        wire_channels: subscriptions
            .iter()
            .map(|b| brenn_lib::messaging::config::ResolvedWireChannel {
                address: b.channel_address.clone(),
                non_text: false,
                fetch_bytes: 0,
            })
            .collect(),
        subscriptions,
        wire_subscriptions: vec![],
        local_channels: vec![],
        outputs: vec![],
        policy: AppPolicy::default(),
        allowed_users: vec![],
        publish_burst: 60,
        publish_per_sec: 1,
        calls: vec![],
    }
}

fn multi_surface_config() -> Vec<ResolvedSurface> {
    vec![
        surface(
            "bar",
            "bench",
            &[("p1", "protobar"), ("mode", "mode-clock")],
        ),
        surface("dev-stub", "bench", &[("dev", "echo-stub")]),
    ]
}

/// A directory declaring exactly the given bare channels, each at the given
/// standing retain depth, built the same way boot does.
fn directory_with_channels(bares: &[String], standing: Depth) -> MessagingDirectory {
    let raw: Vec<ChannelConfigRaw> = bares
        .iter()
        .enumerate()
        .map(|(i, b)| ChannelConfigRaw {
            send_rate: None,
            uuid: Some(format!("00000000-0000-4000-8000-{i:012x}")),
            address: Some(b.clone()),
            address_prefix: None,
            description: None,
            push_depth: Some(standing),
            retain_depth: Some(standing),
            standing_retain_depth: Some(standing),
            noise: None,
            sink: None,
            wake_min: None,
            non_text: false,
            untyped_content_type: None,
        })
        .collect();
    let entries = build_channel_entries(&raw, &MessagingGlobalConfig::default());
    MessagingDirectory::with_entries(entries)
}

/// The per-surface runtime (geometry + status) bare channel names for `surfaces`.
fn runtime_bares(surfaces: &[ResolvedSurface]) -> Vec<String> {
    surfaces
        .iter()
        .flat_map(|s| {
            [
                format!("surface.surface.{}.geometry", s.slug),
                format!("surface.surface.{}.status", s.slug),
            ]
        })
        .collect()
}

/// A directory declaring the full derived set for `surfaces` with the config
/// channels at the retain depth the caller names, so a test can declare an
/// empty-window one and exercise the config-retention panic. Everything else is
/// as [`full_directory`].
fn full_directory_with_config_retain(
    surfaces: &[ResolvedSurface],
    runtime_retain: Depth,
    config_retain: Depth,
) -> MessagingDirectory {
    full_directory_with_config_channels(surfaces, runtime_retain, config_retain, false)
}

/// [`full_directory_with_config_retain`], with every config channel's
/// `non_text` declaration stated.
fn full_directory_with_config_channels(
    surfaces: &[ResolvedSurface],
    runtime_retain: Depth,
    config_retain: Depth,
    config_non_text: bool,
) -> MessagingDirectory {
    let mut raw = full_directory_raw(surfaces, runtime_retain);
    for surface in surfaces {
        // Ephemeral: no uuid (derived from the address), no standing rung (the
        // retained window is the standing buffer).
        raw.push(ChannelConfigRaw {
            send_rate: None,
            uuid: None,
            address: Some(surface_config_channel(PREFIX, &surface.slug)),
            address_prefix: None,
            description: None,
            // The retained window is the standing buffer on a non-durable
            // channel, and standing is the ceiling on every depth stated about a
            // channel — so an empty-window block must state an empty push depth
            // too, or the channel layer refuses it before this validator runs.
            push_depth: Some(config_retain.min(Depth::Bounded(1))),
            retain_depth: Some(config_retain),
            standing_retain_depth: None,
            noise: None,
            sink: None,
            wake_min: None,
            non_text: config_non_text,
            untyped_content_type: None,
        });
    }
    let entries = build_channel_entries(&raw, &MessagingGlobalConfig::default());
    MessagingDirectory::with_entries(entries)
}

/// A directory declaring the full derived set for `surfaces`: the boot-published
/// channels at `retain_depth = 1` / `standing_retain_depth = 1`, the runtime
/// geometry/status channels at `standing_retain_depth = 1` with the retain depth
/// the caller names (so a test can declare a non-conforming one and exercise the
/// bounded-retention panic), and each surface's ephemeral config channel at
/// `retain_depth = 1`.
fn full_directory(surfaces: &[ResolvedSurface], runtime_retain: Depth) -> MessagingDirectory {
    full_directory_with_config_retain(surfaces, runtime_retain, Depth::Bounded(1))
}

/// The durable half of the derived set as raw channel blocks — the two callers
/// above differ only in what they add on top.
fn full_directory_raw(
    surfaces: &[ResolvedSurface],
    runtime_retain: Depth,
) -> Vec<ChannelConfigRaw> {
    let durable = |address: String, retain: Depth, standing: Depth, uuid: u64| ChannelConfigRaw {
        send_rate: None,
        uuid: Some(format!("00000000-0000-4000-8000-{uuid:012x}")),
        address: Some(address),
        address_prefix: None,
        description: None,
        push_depth: Some(standing),
        retain_depth: Some(retain),
        standing_retain_depth: Some(standing),
        noise: None,
        sink: None,
        wake_min: None,
        non_text: false,
        untyped_content_type: None,
    };
    let boot_published = boot_published_bare_channels(PREFIX, surfaces)
        .into_iter()
        .map(|bare| (bare, Depth::Bounded(1), Depth::Bounded(1)));
    let runtime = runtime_bares(surfaces).into_iter().map(|bare| {
        // Standing stays at or above the retain rung the caller asked for, so the
        // block itself is legal and the description validator is what refuses an
        // unbounded runtime window.
        (bare, runtime_retain, runtime_retain.max(Depth::Bounded(1)))
    });
    boot_published
        .chain(runtime)
        .enumerate()
        .map(|(i, (bare, retain, standing))| durable(bare, retain, standing, i as u64))
        .collect()
}

fn on_config() -> SurfaceDescriptionConfig {
    SurfaceDescriptionConfig {
        prefix: PREFIX.to_string(),
        status_interval_secs: 60,
    }
}

// ── Derived addresses ──────────────────────────────────────────────────────

#[test]
fn boot_published_channels_is_the_exact_derived_set() {
    let channels = boot_published_channels(PREFIX, &multi_surface_config());
    // index + 2 surface helps + (3 kinds * 2) = 9.
    assert!(channels.contains(&"brenn:surface.index".to_string()));
    assert!(channels.contains(&"brenn:surface.surface.bar.help".to_string()));
    assert!(channels.contains(&"brenn:surface.surface.dev-stub.help".to_string()));
    for kind in ["protobar", "mode-clock", "echo-stub"] {
        assert!(channels.contains(&format!("brenn:surface.kind.{kind}.help")));
        assert!(channels.contains(&format!("brenn:surface.kind.{kind}.schema")));
    }
    assert_eq!(channels.len(), 9);
}

#[test]
fn segment_structure_prevents_collisions() {
    // A kind literally named "layout" lives under `kind.layout.*`; a slug named
    // "kind" lives under `surface.kind.help`, never colliding with `kind.*`.
    let surfaces = vec![surface("kind", "bench", &[("w", "layout")])];
    let channels = boot_published_channels(PREFIX, &surfaces);
    assert!(channels.contains(&"brenn:surface.surface.kind.help".to_string()));
    assert!(channels.contains(&"brenn:surface.kind.layout.help".to_string()));
    assert!(channels.contains(&"brenn:surface.kind.layout.schema".to_string()));
    // All derived names are distinct.
    let mut sorted = channels.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(sorted.len(), channels.len(), "no two derived names collide");
}

#[test]
fn doc_addresses_match_boot_published_set() {
    // The publish set and the validated set cannot drift: build_description_docs
    // keys its bodies with the same per-address helpers boot_published_channels
    // uses. (No sidecars needed — a missing-sidecar dir just yields stubs.)
    let surfaces = multi_surface_config();
    let docs = build_description_docs(
        PREFIX,
        "b",
        &surfaces,
        &roots(Path::new("/nonexistent-dist"), &surfaces),
    );
    let mut doc_addrs: Vec<String> = docs.iter().map(|(a, _)| a.clone()).collect();
    let mut expected = boot_published_channels(PREFIX, &surfaces);
    doc_addrs.sort();
    expected.sort();
    assert_eq!(doc_addrs, expected);
}

// ── Document builders ──────────────────────────────────────────────────────

// -- DescriptionSelection ---------------------------------------------------

#[test]
fn everything_selects_every_surface_and_every_kind() {
    let surfaces = multi_surface_config();
    let want = DescriptionSelection::everything(&surfaces);
    assert!(want.index);
    assert_eq!(
        want.surfaces,
        BTreeSet::from(["bar".to_string(), "dev-stub".to_string()]),
    );
    assert_eq!(
        want.kinds,
        BTreeSet::from([
            "echo-stub".to_string(),
            "mode-clock".to_string(),
            "protobar".to_string(),
        ]),
    );
    assert!(!want.is_empty());
    assert!(DescriptionSelection::default().is_empty());
}

/// The whole-topology call is the selected call over `everything`, addresses
/// and all — so a caller rebuilding part of the set publishes onto the same
/// channels boot does.
#[test]
fn the_boot_builder_is_the_selected_builder_over_everything() {
    let surfaces = multi_surface_config();
    let roots = roots(Path::new("/nonexistent"), &surfaces);
    let whole = build_description_docs(PREFIX, "b", &surfaces, &roots);
    let selected = build_description_docs_selected(
        PREFIX,
        "b",
        &surfaces,
        &roots,
        &DescriptionSelection::everything(&surfaces),
    );
    let addrs = |docs: &[(String, String)]| -> Vec<String> {
        docs.iter().map(|(a, _)| a.clone()).collect()
    };
    assert_eq!(addrs(&whole), addrs(&selected));
}

#[test]
fn an_empty_selection_builds_nothing() {
    let surfaces = multi_surface_config();
    let docs = build_description_docs_selected(
        PREFIX,
        "b",
        &surfaces,
        &roots(Path::new("/nonexistent"), &surfaces),
        &DescriptionSelection::default(),
    );
    assert!(docs.is_empty());
}

/// One surface's help document alone: the index and every kind pair stay out,
/// and the body is still the whole-topology one — a per-surface document is a
/// function of that surface.
#[test]
fn a_selection_of_one_surface_builds_only_its_help_document() {
    let surfaces = multi_surface_config();
    let roots = roots(Path::new("/nonexistent"), &surfaces);
    let docs = build_description_docs_selected(
        PREFIX,
        "b",
        &surfaces,
        &roots,
        &DescriptionSelection {
            index: false,
            surfaces: BTreeSet::from(["bar".to_string()]),
            kinds: BTreeSet::new(),
        },
    );
    assert_eq!(
        docs.iter().map(|(a, _)| a.as_str()).collect::<Vec<_>>(),
        vec!["brenn:surface.surface.bar.help"],
    );
    assert!(docs[0].1.contains("Surface `bar`"));
}

/// A kind's pair is built against the whole candidate list, so its "Mounted by"
/// section names every surface mounting it and not only the selected ones.
#[test]
fn a_selected_kind_builds_its_pair_over_the_whole_surface_list() {
    let mut surfaces = multi_surface_config();
    surfaces.push(surface("second", "bench", &[("also", "protobar")]));
    let docs = build_description_docs_selected(
        PREFIX,
        "b",
        &surfaces,
        &roots(Path::new("/nonexistent"), &surfaces),
        &DescriptionSelection {
            index: false,
            surfaces: BTreeSet::new(),
            kinds: BTreeSet::from(["protobar".to_string()]),
        },
    );
    assert_eq!(
        docs.iter().map(|(a, _)| a.as_str()).collect::<Vec<_>>(),
        vec![
            "brenn:surface.kind.protobar.help",
            "brenn:surface.kind.protobar.schema",
        ],
    );
    assert!(docs[0].1.contains("surface `bar`"));
    assert!(docs[0].1.contains("surface `second`"));
}

/// The selection is a request, not an assertion: a slug or a kind the candidate
/// list does not hold names no document rather than panicking.
#[test]
fn a_selection_naming_an_absent_surface_or_kind_builds_nothing_for_it() {
    let surfaces = multi_surface_config();
    let docs = build_description_docs_selected(
        PREFIX,
        "b",
        &surfaces,
        &roots(Path::new("/nonexistent"), &surfaces),
        &DescriptionSelection {
            index: false,
            surfaces: BTreeSet::from(["retired".to_string()]),
            kinds: BTreeSet::from(["gone".to_string()]),
        },
    );
    assert!(docs.is_empty());
}

/// The index is a function of the whole list, so selecting it alone still
/// produces the document a fresh boot of this topology would.
#[test]
fn the_index_can_be_rebuilt_on_its_own() {
    let surfaces = multi_surface_config();
    let roots = roots(Path::new("/nonexistent"), &surfaces);
    let docs = build_description_docs_selected(
        PREFIX,
        "build-xyz",
        &surfaces,
        &roots,
        &DescriptionSelection {
            index: true,
            surfaces: BTreeSet::new(),
            kinds: BTreeSet::new(),
        },
    );
    assert_eq!(docs.len(), 1);
    assert_eq!(docs[0].0, "brenn:surface.index");
    assert!(docs[0].1.contains("brenn:surface.surface.dev-stub.help"));
    assert!(docs[0].1.contains("brenn:surface.kind.protobar.help"));
}

#[test]
fn index_lists_every_surface_and_kind_address() {
    let surfaces = multi_surface_config();
    let docs = build_description_docs(
        PREFIX,
        "build-xyz",
        &surfaces,
        &roots(Path::new("/nonexistent"), &surfaces),
    );
    let (_, index) = docs
        .iter()
        .find(|(a, _)| a == "brenn:surface.index")
        .expect("index present");
    assert!(index.contains("build-xyz"));
    assert!(index.contains("brenn:surface.surface.bar.help"));
    assert!(index.contains("brenn:surface.surface.dev-stub.help"));
    assert!(index.contains("brenn:surface.kind.protobar.help"));
    assert!(index.contains("brenn:surface.kind.protobar.schema"));
}

#[test]
fn surface_help_lists_instances_channels_and_pointers() {
    let surfaces = multi_surface_config();
    let docs = build_description_docs(
        PREFIX,
        "b",
        &surfaces,
        &roots(Path::new("/nonexistent"), &surfaces),
    );
    let (_, help) = docs
        .iter()
        .find(|(a, _)| a == "brenn:surface.surface.bar.help")
        .expect("bar help present");
    // Identity + instance table with kind help links.
    assert!(help.contains("Surface `bar`"));
    assert!(help.contains("`p1`"));
    assert!(help.contains("brenn:surface.kind.protobar.help"));
    // Content channel table.
    assert!(help.contains("brenn:bar-p1"));
    // Geometry + status pointers.
    assert!(help.contains("brenn:surface.surface.bar.geometry"));
    assert!(help.contains("brenn:surface.surface.bar.status"));
}

#[test]
fn kind_help_embeds_sidecar_verbatim_under_header() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("brenn_protobar.help.md"),
        "PROTOBAR PAYLOAD DOCS: publish text or a JSON object.",
    )
    .unwrap();
    let surfaces = multi_surface_config();
    let help = build_kind_help(
        "protobar",
        &surfaces,
        KindPlacement::Served(Some(dir.path())),
        "2026-07-13T00:00:00Z",
    );
    // Generated header names the kind, module, and mounting surface/channel.
    assert!(help.contains("Component kind `protobar`"));
    assert!(help.contains("processor/protobar/protobar.js"));
    assert!(help.contains("surface `bar`"));
    assert!(help.contains("brenn:bar-p1"));
    // Sidecar body verbatim.
    assert!(help.contains("PROTOBAR PAYLOAD DOCS: publish text or a JSON object."));
}

#[test]
fn kind_help_missing_sidecar_produces_stub() {
    let dir = tempfile::tempdir().unwrap();
    let surfaces = multi_surface_config();
    let help = build_kind_help(
        "protobar",
        &surfaces,
        KindPlacement::Served(Some(dir.path())),
        "2026-07-13T00:00:00Z",
    );
    assert!(help.contains("Component kind `protobar`"));
    assert!(help.contains("ships no documentation"));
}

/// Two installed releases, two sidecar sets. `build_description_docs` reads a
/// kind's documentation from the root that installed that kind, so a bundle's
/// kinds publish the bundle's text and brenn's publish brenn's — a reader that
/// always used `roots.kernel` would pass every single-root case in this file and
/// publish the wrong bytes on a real two-root host.
#[test]
fn each_kind_reads_the_sidecars_of_the_root_that_installed_it() {
    let brenn = tempfile::tempdir().unwrap();
    let bundle = tempfile::tempdir().unwrap();
    std::fs::write(
        brenn.path().join("brenn_protobar.help.md"),
        "FROM BRENN'S ROOT",
    )
    .unwrap();
    std::fs::write(
        brenn.path().join("brenn_protobar.schema.json"),
        r#"{"root":"brenn"}"#,
    )
    .unwrap();
    // Same basenames under the other root, so a reader that joined the wrong
    // root would find a file rather than fall through to the stub.
    std::fs::write(
        bundle.path().join("brenn_protobar.help.md"),
        "FROM THE BUNDLE'S ROOT",
    )
    .unwrap();
    std::fs::write(
        bundle.path().join("brenn_mode_clock.help.md"),
        "MODE CLOCK, FROM THE BUNDLE'S ROOT",
    )
    .unwrap();

    let surfaces = multi_surface_config();
    let roots = crate::SurfaceRoots {
        withheld: Default::default(),
        skins: Default::default(),
        withheld_skins: Default::default(),
        kernel: Some(crate::KernelRoot::for_test(brenn.path())),
        kinds: [
            (
                "protobar".to_string(),
                crate::KindRoot::for_test(brenn.path().to_path_buf()),
            ),
            (
                "mode-clock".to_string(),
                crate::KindRoot::for_test(bundle.path().to_path_buf()),
            ),
        ]
        .into_iter()
        .collect(),
    };
    let docs = build_description_docs(PREFIX, "b", &surfaces, &roots);
    let doc = |address: &str| {
        docs.iter()
            .find(|(a, _)| a == address)
            .unwrap_or_else(|| panic!("{address} present"))
            .1
            .clone()
    };

    let protobar = doc("brenn:surface.kind.protobar.help");
    assert!(protobar.contains("FROM BRENN'S ROOT"), "{protobar}");
    assert!(!protobar.contains("FROM THE BUNDLE'S ROOT"), "{protobar}");
    let protobar_schema: serde_json::Value =
        serde_json::from_str(&doc("brenn:surface.kind.protobar.schema")).unwrap();
    assert_eq!(protobar_schema["schema"]["root"], "brenn");

    let clock = doc("brenn:surface.kind.mode-clock.help");
    assert!(
        clock.contains("MODE CLOCK, FROM THE BUNDLE'S ROOT"),
        "{clock}"
    );

    // `echo-stub` is in no root's map — the arrangement a kind gets when its
    // release is not installed at all. It publishes the same stub a kind with a
    // root and no sidecar publishes, and a null schema.
    let stub = doc("brenn:surface.kind.echo-stub.help");
    assert!(stub.contains("ships no documentation"), "{stub}");
    let stub_schema: serde_json::Value =
        serde_json::from_str(&doc("brenn:surface.kind.echo-stub.schema")).unwrap();
    assert_eq!(stub_schema["schema"], serde_json::Value::Null);
}

#[test]
fn kind_schema_carries_verbatim_json_or_null() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("brenn_protobar.schema.json"),
        r#"{"type":"object","properties":{"text":{"type":"string"}}}"#,
    )
    .unwrap();
    // With a sidecar: schema embedded verbatim.
    let body = build_kind_schema(
        "protobar",
        KindPlacement::Served(Some(dir.path())),
        "2026-07-13T00:00:00Z",
    );
    let doc: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["v"], 1);
    assert_eq!(doc["kind"], "protobar");
    assert_eq!(doc["schema"]["type"], "object");
    assert_eq!(doc["schema"]["properties"]["text"]["type"], "string");
    assert!(doc["ts"].is_string());

    // No sidecar (echo-stub): schema is JSON null, channel still uniform.
    let body = build_kind_schema(
        "echo-stub",
        KindPlacement::Served(Some(dir.path())),
        "2026-07-13T00:00:00Z",
    );
    let doc: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["kind"], "echo-stub");
    assert_eq!(doc["schema"], serde_json::Value::Null);
}

/// A withheld kind ships no readable record and therefore no sidecars, so both
/// documents would otherwise be byte-identical to a served kind that ships none
/// — the one state an operator most needs told apart from "this component has
/// no docs".
#[test]
fn a_withheld_kinds_documents_say_so_and_a_served_kinds_do_not() {
    let dir = tempfile::tempdir().unwrap();
    // The withheld tree ships both sidecars. They are the whole point of the
    // suppression: a host that read them would publish documentation for a kind
    // it is not serving, written against a hosting contract it cannot read.
    std::fs::write(
        dir.path().join("brenn_protobar.help.md"),
        "## Payload\n\nthe withheld tree's own prose",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("brenn_protobar.schema.json"),
        r#"{"type":"object","properties":{"text":{"type":"string"}}}"#,
    )
    .unwrap();
    let withheld = crate::Withheld {
        mount: "fleet-bundle".to_string(),
        root: dir.path().to_path_buf(),
        record_v: 2,
        reason: "manifest declares v = 2, but this server reads v = 3".to_string(),
    };
    let surfaces = multi_surface_config();

    let help = build_kind_help(
        "protobar",
        &surfaces,
        KindPlacement::Withheld(&withheld),
        "2026-07-13T00:00:00Z",
    );
    assert!(help.contains("## Withheld"));
    assert!(help.contains("manifest declares v = 2"));
    assert!(help.contains("fleet-bundle"));
    assert!(
        !help.contains("the withheld tree's own prose"),
        "a withheld tree's sidecars are not read: {help}",
    );
    // The stub follows instead, in its own words rather than the withheld
    // paragraph's — the two both say "ships no documentation".
    assert!(help.contains("not found next to"), "{help}");

    let body = build_kind_schema(
        "protobar",
        KindPlacement::Withheld(&withheld),
        "2026-07-13T00:00:00Z",
    );
    let doc: serde_json::Value = serde_json::from_str(&body).unwrap();
    // Additive: `v` does not move, because the same number is what every
    // installed bundle's `.dimensions.json` is checked against.
    assert_eq!(doc["v"], 1);
    assert_eq!(doc["withheld"], withheld.reason);
    assert_eq!(
        doc["schema"],
        serde_json::Value::Null,
        "the withheld tree's schema sidecar is not published either",
    );

    // The same tree, served: every assertion above flips, which is what makes
    // them assertions about the placement rather than about an empty directory.
    let served = build_kind_help(
        "protobar",
        &surfaces,
        KindPlacement::Served(Some(dir.path())),
        "2026-07-13T00:00:00Z",
    );
    assert!(!served.contains("## Withheld"));
    assert!(served.contains("the withheld tree's own prose"), "{served}");
    let served: serde_json::Value = serde_json::from_str(&build_kind_schema(
        "protobar",
        KindPlacement::Served(Some(dir.path())),
        "2026-07-13T00:00:00Z",
    ))
    .unwrap();
    assert_eq!(served.get("withheld"), None);
    assert_eq!(served["schema"]["properties"]["text"]["type"], "string");
}

#[test]
#[should_panic(expected = "is not valid JSON")]
fn kind_schema_malformed_sidecar_panics() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("brenn_protobar.schema.json"),
        "{ this is not json",
    )
    .unwrap();
    let _ = build_kind_schema(
        "protobar",
        KindPlacement::Served(Some(dir.path())),
        "2026-07-13T00:00:00Z",
    );
}

// ── dimensions vocabulary ────────────────────────────────────────────────────

#[test]
fn kind_schema_dimensions_null_when_absent() {
    let dir = tempfile::tempdir().unwrap();
    let body = build_kind_schema(
        "protobar",
        KindPlacement::Served(Some(dir.path())),
        "2026-07-13T00:00:00Z",
    );
    let doc: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert!(
        doc.as_object().unwrap().contains_key("dimensions"),
        "dimensions is an always-present field"
    );
    assert_eq!(doc["dimensions"], serde_json::Value::Null);
}

#[test]
fn kind_schema_dimensions_published_validated() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("brenn_protobar.dimensions.json"),
        r#"{"v":1,"min_width":320,"max_width":1280,"min_height":200}"#,
    )
    .unwrap();
    let body = build_kind_schema(
        "protobar",
        KindPlacement::Served(Some(dir.path())),
        "2026-07-13T00:00:00Z",
    );
    let doc: serde_json::Value = serde_json::from_str(&body).unwrap();
    let dims = &doc["dimensions"];
    assert_eq!(dims["v"], 1);
    assert_eq!(dims["min_width"], 320);
    assert_eq!(dims["max_width"], 1280);
    assert_eq!(dims["min_height"], 200);
    // Absent axis bound is not serialized (skip_serializing_if).
    assert!(dims.as_object().unwrap().get("max_height").is_none());
}

#[test]
#[should_panic(expected = "not a valid dimensions document")]
fn kind_schema_dimensions_malformed_panics() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("brenn_protobar.dimensions.json"),
        "{ not json",
    )
    .unwrap();
    let _ = build_kind_schema(
        "protobar",
        KindPlacement::Served(Some(dir.path())),
        "2026-07-13T00:00:00Z",
    );
}

#[test]
#[should_panic(expected = "not a valid dimensions document")]
fn kind_schema_dimensions_unknown_field_panics() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("brenn_protobar.dimensions.json"),
        r#"{"v":1,"min_width":320,"depth":10}"#,
    )
    .unwrap();
    let _ = build_kind_schema(
        "protobar",
        KindPlacement::Served(Some(dir.path())),
        "2026-07-13T00:00:00Z",
    );
}

#[test]
#[should_panic(expected = "sets no bound")]
fn kind_schema_dimensions_empty_panics() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("brenn_protobar.dimensions.json"),
        r#"{"v":1}"#,
    )
    .unwrap();
    let _ = build_kind_schema(
        "protobar",
        KindPlacement::Served(Some(dir.path())),
        "2026-07-13T00:00:00Z",
    );
}

#[test]
#[should_panic(expected = "inverts an axis")]
fn kind_schema_dimensions_min_gt_max_panics() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("brenn_protobar.dimensions.json"),
        r#"{"v":1,"min_width":1280,"max_width":320}"#,
    )
    .unwrap();
    let _ = build_kind_schema(
        "protobar",
        KindPlacement::Served(Some(dir.path())),
        "2026-07-13T00:00:00Z",
    );
}

/// The height axis is the second conjunct of the inversion check; without this
/// the conjunct could be deleted or transposed with the suite still green.
#[test]
#[should_panic(expected = "inverts an axis")]
fn kind_schema_dimensions_min_gt_max_height_panics() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("brenn_protobar.dimensions.json"),
        r#"{"v":1,"min_height":800,"max_height":200}"#,
    )
    .unwrap();
    let _ = build_kind_schema(
        "protobar",
        KindPlacement::Served(Some(dir.path())),
        "2026-07-13T00:00:00Z",
    );
}

/// `min == max` is a legitimate fixed-size kind: the boundary is `lo <= hi`, and
/// an off-by-one to `lo < hi` would silently reject it.
#[test]
fn kind_schema_dimensions_fixed_axis_accepted() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("brenn_protobar.dimensions.json"),
        r#"{"v":1,"min_width":640,"max_width":640}"#,
    )
    .unwrap();
    let body = build_kind_schema(
        "protobar",
        KindPlacement::Served(Some(dir.path())),
        "2026-07-13T00:00:00Z",
    );
    let doc: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["dimensions"]["min_width"], 640);
    assert_eq!(doc["dimensions"]["max_width"], 640);
}

/// Version gating on a deploy-time artifact must not decay: a sidecar at any
/// other `v` is refused rather than read under the wrong schema.
#[test]
#[should_panic(expected = "only v = ")]
fn kind_schema_dimensions_wrong_version_panics() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("brenn_protobar.dimensions.json"),
        r#"{"v":2,"min_width":320}"#,
    )
    .unwrap();
    let _ = build_kind_schema(
        "protobar",
        KindPlacement::Served(Some(dir.path())),
        "2026-07-13T00:00:00Z",
    );
}

// ── instance-config channel reservation ──────────────────────────────────────

#[test]
fn instance_config_grammar_is_pinned() {
    assert_eq!(
        instance_config_bare(PREFIX, "bar", "p1"),
        "surface.surface.bar.instance.p1.config"
    );
    assert_eq!(
        instance_config_channel(PREFIX, "bar", "p1"),
        "brenn:surface.surface.bar.instance.p1.config"
    );
}

#[test]
fn instance_config_address_collides_with_no_boot_published_address() {
    // The reserved name must not equal any boot-published address, even for
    // overlapping slug/name/kind strings (a kind and an instance both "p1", a
    // slug "instance", etc.).
    let surfaces = vec![
        surface("bar", "bench", &[("p1", "p1"), ("instance", "config")]),
        surface("instance", "bench", &[("config", "bar")]),
    ];
    let boot: std::collections::BTreeSet<String> = boot_published_channels(PREFIX, &surfaces)
        .into_iter()
        .collect();
    for s in &surfaces {
        for c in &s.components {
            let reserved = instance_config_channel(PREFIX, &s.slug, &c.instance);
            assert!(
                !boot.contains(&reserved),
                "reserved instance-config address {reserved} collides with a boot-published address"
            );
        }
    }
}

// ── Publisher spec ─────────────────────────────────────────────────────────

#[test]
fn surface_help_spec_has_exact_publish_acl_per_channel_and_no_subscriptions() {
    let surfaces = multi_surface_config();
    let bares = boot_published_bare_channels(PREFIX, &surfaces);
    let spec = surface_help_spec(&bares);
    assert_eq!(spec.component, SURFACE_HELP_COMPONENT);
    assert!(
        spec.subscriptions.is_empty(),
        "publish-only: no subscriptions"
    );
    assert!(spec.policy.grants.has(AppCapability::MessagingPublish));
    assert_eq!(
        spec.policy.acls.brenn_publish.len(),
        bares.len(),
        "one exact matcher per boot-published channel"
    );
    for bare in &bares {
        assert!(
            spec.policy
                .acls
                .brenn_publish
                .contains(&ChannelMatcher::Exact(bare.clone())),
            "spec must grant exact publish on {bare}"
        );
    }
    // Bare names carry no scheme prefix.
    assert!(bares.iter().all(|b| !b.contains(':')));
}

// ── Validation ─────────────────────────────────────────────────────────────

#[test]
fn validate_passes_for_valid_config() {
    let surfaces = multi_surface_config();
    let dir = full_directory(&surfaces, Depth::Bounded(1));
    validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
}

/// A contributed kind is a kind: the component a mount's fragment placed on the
/// deployment's surface derives the same help and schema pair every other kind
/// does, and a document declaring neither is refused here — naming both
/// addresses, which is how the kind's shipper learns which two lines it owes.
#[test]
#[should_panic(expected = "surface.kind.weather.help")]
fn validate_panics_on_a_placed_kind_no_document_described() {
    let mut surfaces = multi_surface_config();
    // The directory is the deployment's, built before the contribution: what
    // the fragment added is a kind nobody declared the channels for.
    let dir = full_directory(&surfaces, Depth::Bounded(1));
    surfaces[0]
        .components
        .push(ResolvedComponent::minimal("extra", "weather"));
    validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
}

#[test]
#[should_panic(expected = "written forever")]
fn validate_panics_on_unbounded_runtime_retain_depth() {
    // A geometry/status channel with an unbounded retain_depth is unbounded DB
    // growth by design — a boot error.
    let surfaces = multi_surface_config();
    let dir = full_directory(&surfaces, Depth::Unbounded);
    validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
}

#[test]
#[should_panic(expected = "single-writer")]
fn validate_panics_on_foreign_writer_of_runtime_channel() {
    // A foreign surface whose output binding targets another surface's status
    // channel breaks the runtime single-writer premise.
    let surfaces = multi_surface_config();
    let dir = full_directory(&surfaces, Depth::Bounded(1));
    let foreign = surface_outputting_to("brenn:surface.surface.bar.status");
    let principals: Vec<ResolvedSurface> = surfaces
        .iter()
        .cloned()
        .chain(std::iter::once(foreign))
        .collect();
    let set = validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
    validate_surface_description_writers(
        &set,
        SingleWriterPrincipals {
            surfaces: &principals,
            ..Default::default()
        },
    );
}

/// The sub-identity rule: a component of the **owning** surface is a foreign
/// writer to that surface's own runtime channel. The owning surface's exemption
/// covers its kernel identity (`surface:bar`, the geometry/status grant); its
/// components publish under `surface:bar#<instance>`, a different principal, and the
/// only way one can reach a channel is a bound output port — so the binding is
/// rejected even though the surface itself is the sanctioned writer.
#[test]
#[should_panic(expected = "single-writer")]
fn validate_panics_on_owning_surfaces_own_component_writing_runtime_channel() {
    let mut surfaces = multi_surface_config();
    // `bar` binds one of its own components' output ports at its own status
    // channel — the exact case the owner-exclusion in the policy sweep must not
    // be read as blessing.
    surfaces[0].outputs.push(SurfaceOutput {
        channel_address: "brenn:surface.surface.bar.status".to_string(),
        instance: "p1".to_string(),
        port: "out".to_string(),
        default_urgency: Urgency::Normal,
        budget: brenn_budget::SinkBudget {
            fill_mt: brenn_budget::MILLITOKENS_PER_PUBLISH,
            capacity_mt: brenn_budget::MILLITOKENS_PER_PUBLISH,
        },
    });
    let dir = full_directory(&surfaces, Depth::Bounded(1));
    let principals = surfaces.clone();
    let set = validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
    validate_surface_description_writers(
        &set,
        SingleWriterPrincipals {
            surfaces: &principals,
            ..Default::default()
        },
    );
}

#[test]
fn validate_accepts_owning_surface_geometry_status_grant() {
    // The owning surface's injected geometry/status grant is the sanctioned
    // single-writer coverage — it must not trip the sweep.
    let mut surfaces = multi_surface_config();
    for surface in &mut surfaces {
        surface
            .policy
            .grants
            .insert(AppCapability::MessagingPublish);
        surface
            .policy
            .acls
            .brenn_publish
            .push(ChannelMatcher::Exact(format!(
                "surface.surface.{}.geometry",
                surface.slug
            )));
        surface
            .policy
            .acls
            .brenn_publish
            .push(ChannelMatcher::Exact(format!(
                "surface.surface.{}.status",
                surface.slug
            )));
    }
    let dir = full_directory(&surfaces, Depth::Bounded(1));
    let set = validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
    validate_surface_description_writers(
        &set,
        SingleWriterPrincipals {
            surfaces: &surfaces,
            ..Default::default()
        },
    );
}

#[test]
#[should_panic(expected = "no matching [[channel]] declaration")]
fn validate_panics_and_aggregates_missing_declarations() {
    let surfaces = multi_surface_config();
    let mut bares = boot_published_bare_channels(PREFIX, &surfaces);
    // Drop two declarations; the panic must name both.
    bares.retain(|b| b != "surface.index" && b != "surface.kind.echo-stub.schema");
    let dir = directory_with_channels(&bares, Depth::Bounded(1));
    validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
}

#[test]
#[should_panic(expected = "standing_retain_depth")]
fn validate_panics_on_zero_standing_retain_depth() {
    let surfaces = multi_surface_config();
    let bares = boot_published_bare_channels(PREFIX, &surfaces);
    let dir = directory_with_channels(&bares, Depth::Bounded(0));
    validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
}

#[test]
#[should_panic(expected = "well-formed bare-name segment")]
fn validate_panics_on_malformed_prefix() {
    let config = SurfaceDescriptionConfig {
        prefix: "bad/prefix".to_string(),
        status_interval_secs: 60,
    };
    validate_surface_description_set(&config, &[], None);
}

#[test]
#[should_panic(expected = "out of range 5..=3600")]
fn validate_panics_on_status_interval_below_floor() {
    let config = SurfaceDescriptionConfig {
        prefix: PREFIX.to_string(),
        status_interval_secs: 4,
    };
    validate_surface_description_set(&config, &[], None);
}

#[test]
#[should_panic(expected = "out of range 5..=3600")]
fn validate_panics_on_status_interval_above_ceiling() {
    let config = SurfaceDescriptionConfig {
        prefix: PREFIX.to_string(),
        status_interval_secs: 3601,
    };
    validate_surface_description_set(&config, &[], None);
}

/// No messaging configured ⇒ no directory and no surfaces, so there are no
/// derived channels to validate and the sweep is a no-op. The parameter checks
/// still run (see the malformed-prefix and interval tests, which pass `None`).
#[test]
fn validate_noop_when_messaging_absent() {
    validate_surface_description_set(&on_config(), &[], None);
}

#[test]
#[should_panic(expected = "single-writer")]
fn validate_panics_on_foreign_writer() {
    // No described surfaces ⇒ derived set is just the index. A foreign
    // surface whose output binding targets it breaks single-writer.
    let bares: Vec<String> = boot_published_bare_channels(PREFIX, &[]);
    let dir = directory_with_channels(&bares, Depth::Bounded(1));
    let foreign = surface_outputting_to("brenn:surface.index");
    let set = validate_surface_description_set(&on_config(), &[], Some(&dir));
    validate_surface_description_writers(
        &set,
        SingleWriterPrincipals {
            surfaces: std::slice::from_ref(&foreign),
            ..Default::default()
        },
    );
}

#[test]
fn validate_no_surfaces_still_validates_index() {
    // Feature on, zero surfaces: the index doc is still derived, declared, and
    // validated (the discovery entry point must exist).
    let bares = boot_published_bare_channels(PREFIX, &[]);
    assert_eq!(bares.len(), 1);
    let dir = directory_with_channels(&bares, Depth::Bounded(1));
    validate_surface_description_set(&on_config(), &[], Some(&dir));
}

// ── Config channel ─────────────────────────────────────────────────────────

#[test]
fn config_channel_is_the_ephemeral_member_of_the_derived_family() {
    assert_eq!(
        surface_config_bare(PREFIX, "bar"),
        "surface.surface.bar.bindings"
    );
    assert_eq!(
        surface_config_channel(PREFIX, "bar"),
        "ephemeral:surface.surface.bar.bindings"
    );
    // Distinct from every boot-published and runtime address for the same slug.
    let surfaces = multi_surface_config();
    let derived: Vec<String> = boot_published_bare_channels(PREFIX, &surfaces)
        .into_iter()
        .chain(runtime_bares(&surfaces))
        .collect();
    for bare in surface_config_bare_channels(PREFIX, &surfaces) {
        assert!(!derived.contains(&bare), "{bare} collides with the family");
    }
}

#[test]
fn config_spec_grants_exactly_the_ephemeral_publish_family() {
    let surfaces = multi_surface_config();
    let bares = surface_config_bare_channels(PREFIX, &surfaces);
    let spec = surface_config_spec(&bares);
    assert_eq!(spec.component, SURFACE_CONFIG_COMPONENT);
    assert!(spec.subscriptions.is_empty(), "publish-only");
    // The gate dispatches by scheme, so the grant and the matchers must be the
    // ephemeral family — a `brenn_publish` matcher here would be unread.
    assert!(spec.policy.grants.has(AppCapability::EphemeralPublish));
    assert!(!spec.policy.grants.has(AppCapability::MessagingPublish));
    assert!(spec.policy.acls.brenn_publish.is_empty());
    assert_eq!(spec.policy.acls.ephemeral_publish.len(), bares.len());
    for bare in &bares {
        assert!(
            spec.policy
                .acls
                .ephemeral_publish
                .contains(&ChannelMatcher::Exact(bare.clone())),
        );
        assert!(!bare.contains(':'), "bare names carry no scheme");
    }
}

#[test]
#[should_panic(expected = "no matching [[channel]] declaration")]
fn validate_panics_when_a_config_channel_is_undeclared() {
    // Everything else declared; the operator forgot the bindings channels.
    let surfaces = multi_surface_config();
    let raw = full_directory_raw(&surfaces, Depth::Bounded(1));
    let entries = build_channel_entries(&raw, &MessagingGlobalConfig::default());
    validate_surface_description_set(
        &on_config(),
        &surfaces,
        Some(&MessagingDirectory::with_entries(entries)),
    );
}

#[test]
#[should_panic(expected = "retain_depth = Bounded(0)")]
fn validate_panics_on_config_channel_that_retains_nothing() {
    let surfaces = multi_surface_config();
    let dir = full_directory_with_config_retain(&surfaces, Depth::Bounded(1), Depth::Bounded(0));
    validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
}

/// A page reads its bindings document as text, so the config channel may not
/// be declared `non_text`.
#[test]
#[should_panic(
    expected = "is declared `non_text` — a page reads its bindings document as text, so \
                           the declaration would admit only bodies no page can apply"
)]
fn validate_panics_on_a_non_text_config_channel() {
    let surfaces = multi_surface_config();
    let dir =
        full_directory_with_config_channels(&surfaces, Depth::Bounded(1), Depth::Bounded(1), true);
    validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
}

/// The kernel owns the sole subscription to its surface's config channel; a
/// component input on the same address contradicts it. Invalid config panics at
/// boot.
#[test]
#[should_panic(expected = "binds input port p1/wiring to its own config channel")]
fn validate_panics_on_an_input_bound_to_the_surfaces_own_config_channel() {
    let mut surfaces = multi_surface_config();
    surfaces[0].subscriptions.push(SurfaceBinding {
        channel_address: surface_config_channel(PREFIX, "bar"),
        instance: "p1".to_string(),
        port: "wiring".to_string(),
        push_depth: 4,
        retain_depth: 2,
        noise: brenn_lib::messaging::config::NoiseLevel::Silent,
    });
    let dir = full_directory(&surfaces, Depth::Bounded(1));
    validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
}

/// The write side of the same exclusion: the bindings document has one writer,
/// the reserved system participant.
#[test]
#[should_panic(expected = "binds output port p1/wiring to its own config channel")]
fn validate_panics_on_an_output_bound_to_the_surfaces_own_config_channel() {
    let mut surfaces = multi_surface_config();
    surfaces[0].outputs.push(SurfaceOutput {
        channel_address: surface_config_channel(PREFIX, "bar"),
        instance: "p1".to_string(),
        port: "wiring".to_string(),
        default_urgency: Urgency::Normal,
        budget: brenn_budget::SinkBudget {
            fill_mt: brenn_budget::MILLITOKENS_PER_PUBLISH,
            capacity_mt: brenn_budget::MILLITOKENS_PER_PUBLISH,
        },
    });
    let dir = full_directory(&surfaces, Depth::Bounded(1));
    validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
}

/// Another surface's config channel is not excluded — the kernel owns only its
/// own, so a sibling's is ordinary deny-by-default ACL policy.
#[test]
fn validate_admits_an_input_bound_to_another_surfaces_config_channel() {
    let mut surfaces = multi_surface_config();
    surfaces[0].subscriptions.push(SurfaceBinding {
        channel_address: surface_config_channel(PREFIX, "dev-stub"),
        instance: "p1".to_string(),
        port: "wiring".to_string(),
        push_depth: 4,
        retain_depth: 2,
        noise: brenn_lib::messaging::config::NoiseLevel::Silent,
    });
    let dir = full_directory(&surfaces, Depth::Bounded(1));
    validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
}

/// The scheme-matched half of the sweep. A principal holding an
/// `ephemeral_publish` matcher over a config channel could hand a surface its
/// entire wiring; a sweep that read only `brenn_publish` would never see it.
#[test]
#[should_panic(expected = "ephemeral_publish ACL covering single-writer channel")]
fn validate_panics_on_ephemeral_publish_coverage_of_a_config_channel() {
    let surfaces = multi_surface_config();
    let dir = full_directory(&surfaces, Depth::Bounded(1));
    let mut foreign = surface("intruder", "bench", &[("w", "protobar")]);
    foreign
        .policy
        .grants
        .insert(AppCapability::EphemeralPublish);
    foreign
        .policy
        .acls
        .ephemeral_publish
        .push(ChannelMatcher::Exact(surface_config_bare(PREFIX, "bar")));
    let principals: Vec<ResolvedSurface> = surfaces
        .iter()
        .cloned()
        .chain(std::iter::once(foreign))
        .collect();
    let set = validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
    validate_surface_description_writers(
        &set,
        SingleWriterPrincipals {
            surfaces: &principals,
            ..Default::default()
        },
    );
}

/// A `brenn_publish` matcher whose bare name equals the config channel's is not
/// coverage: the channel is `ephemeral:`, and its gate reads the ephemeral
/// family. The sweep must not manufacture a violation out of a grant that cannot
/// reach the channel.
#[test]
fn validate_ignores_brenn_publish_coverage_of_a_config_channels_bare_name() {
    let surfaces = multi_surface_config();
    let dir = full_directory(&surfaces, Depth::Bounded(1));
    let mut bystander = surface("bystander", "bench", &[("w", "protobar")]);
    bystander
        .policy
        .grants
        .insert(AppCapability::MessagingPublish);
    bystander
        .policy
        .acls
        .brenn_publish
        .push(ChannelMatcher::Exact(surface_config_bare(PREFIX, "bar")));
    let principals: Vec<ResolvedSurface> = surfaces
        .iter()
        .cloned()
        .chain(std::iter::once(bystander))
        .collect();
    let set = validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
    validate_surface_description_writers(
        &set,
        SingleWriterPrincipals {
            surfaces: &principals,
            ..Default::default()
        },
    );
}

/// The two code-built publishers boot actually hands the validator, in the two
/// different ACL families they hold.
fn boot_system_participants(surfaces: &[ResolvedSurface]) -> Vec<SystemParticipantSpec> {
    vec![
        surface_help_spec(&boot_published_bare_channels(PREFIX, surfaces)),
        surface_config_spec(&surface_config_bare_channels(PREFIX, surfaces)),
    ]
}

/// **The real boot shape passes.** Two system participants are swept against
/// every derived channel, each holding an exact grant on the family it publishes
/// in — so each must be excluded on its own channels and invisible on the
/// other's. An inverted exclusion or a family mix-up panics every real boot while
/// a `system_participants: &[]` suite stays green.
#[test]
fn validate_passes_with_the_boot_system_participants_swept() {
    let surfaces = multi_surface_config();
    let dir = full_directory(&surfaces, Depth::Bounded(1));
    let set = validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
    validate_surface_description_writers(
        &set,
        SingleWriterPrincipals {
            surfaces: &surfaces,
            system_participants: &boot_system_participants(&surfaces),
            ..Default::default()
        },
    );
}

/// A *third* code-built participant granted in the config channels' own family
/// is a forgery path into a surface's whole wiring, and the exclusion covers only
/// the one expected writer.
#[test]
#[should_panic(expected = "ephemeral_publish ACL covering single-writer channel")]
fn validate_panics_on_a_second_system_participant_covering_a_config_channel() {
    let surfaces = multi_surface_config();
    let dir = full_directory(&surfaces, Depth::Bounded(1));
    let mut participants = boot_system_participants(&surfaces);
    participants.push(SystemParticipantSpec::publish_only(
        "intruder",
        ChannelScheme::Ephemeral,
        &[surface_config_bare(PREFIX, "bar")],
    ));
    let set = validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
    validate_surface_description_writers(
        &set,
        SingleWriterPrincipals {
            surfaces: &surfaces,
            system_participants: &participants,
            ..Default::default()
        },
    );
}

/// The same guard on the durable half of the family: the boot-published set is
/// `system:surface-help`'s alone, and a second `brenn_publish` participant over
/// it is caught too. Paired with the ephemeral case, this pins that the sweep
/// dispatches by the channel's scheme for system participants rather than
/// reading one family for all of them.
#[test]
#[should_panic(expected = "brenn_publish ACL covering single-writer channel")]
fn validate_panics_on_a_second_system_participant_covering_a_boot_published_channel() {
    let surfaces = multi_surface_config();
    let dir = full_directory(&surfaces, Depth::Bounded(1));
    let mut participants = boot_system_participants(&surfaces);
    participants.push(SystemParticipantSpec::publish_only(
        "intruder",
        ChannelScheme::Brenn,
        &[index_bare(PREFIX)],
    ));
    let set = validate_surface_description_set(&on_config(), &surfaces, Some(&dir));
    validate_surface_description_writers(
        &set,
        SingleWriterPrincipals {
            surfaces: &surfaces,
            system_participants: &participants,
            ..Default::default()
        },
    );
}

// A sanity check that `directory_with` still resolves a single channel (used by
// the shared single-writer suites) so this module's fixtures stay compatible.
#[test]
fn directory_with_resolves_single_channel() {
    let dir = directory_with("surface.index");
    assert!(dir.resolve("brenn:surface.index").is_some());
}
