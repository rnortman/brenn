// Integration tests for the grant-check mechanism.
//
// Tests cover:
//   1. Ungranted known capability → named panic at load.
//   2. Unrecognized import → named panic at load.
//   3. Multiple violations listed in one panic.
//   4. Subset success: component imports subset of granted capabilities → loads.
//   5. Degenerate empty grants — load: minimal no-import WAT passes the grant check.
//   6. Degenerate empty grants — invoke: component importing only `types` invokes ok.
//   7. Superset: granted ⊃ component imports → loads.
//   8. Drift guard: every fixture import satisfies is_types_import or from_import_name.
//   9. Map round-trip + semver unit tests.
//  10. Invariant assert: store_path/Store grant mismatch panics in load.

use std::collections::BTreeSet;
use std::io::Write as _;
use std::sync::Arc;

use brenn_activation::ProcessorActivation;
use brenn_envelope::grants::{ComponentGrant, ComponentHost, ProcessorContract};
use brenn_wasm::{
    ProcessorComponent, ProcessorLoadSpec, capability_for_import, check_component_imports,
};

const V0_1: ProcessorContract = ProcessorContract::V0_1;
const V0_2: ProcessorContract = ProcessorContract::V0_2;

mod common;

fn noop_alerter() -> Arc<dyn brenn_wasm::ProcessorAlerter> {
    common::noop_alerter()
}

fn component_path(name: &str) -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target/components")
        .join(format!("{name}.wasm"))
}

/// Compile inline WAT to a `.wasm` tempfile.
fn wat_to_tempfile(wat_src: &str) -> tempfile::NamedTempFile {
    let wasm_bytes = wat::parse_str(wat_src).unwrap_or_else(|e| panic!("WAT parse failed: {e}"));
    let mut f = tempfile::NamedTempFile::new().unwrap();
    f.write_all(&wasm_bytes).unwrap();
    f.flush().unwrap();
    f
}

// ── Item 1: ungranted known capability → named panic ─────────────────────────

/// Loading brenn_processor_demo (imports types + ports) with grants = {} panics
/// with a message naming the ungranted capability ("ports").
#[test]
#[should_panic(expected = "requires ungranted capability \"ports\"")]
fn ungranted_known_capability_panics() {
    ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        ..ProcessorLoadSpec::minimal(&component_path("brenn_processor_demo"), "demo-no-grants")
    });
}

// ── Item 2: unrecognized import → named panic ─────────────────────────────────

/// A component importing a bogus interface triggers the "unrecognized interface"
/// branch of enforce_grants, naming the import in the panic message.
#[test]
#[should_panic(expected = "imports unrecognized interface")]
fn unrecognized_import_panics() {
    // A minimal component with only the bogus import; enforce_grants fires before
    // instantiate_pre, naming the import in the panic message.
    let bogus_wat = r#"(component
  (import "bogus:vendor/thing@0.1.0" (instance))
)"#;
    let wasm_file = wat_to_tempfile(bogus_wat);
    ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        ..ProcessorLoadSpec::minimal(wasm_file.path(), "bogus-import")
    });
}

// ── Item 3: multiple violations listed ───────────────────────────────────────

/// brenn_processor_log imports types + log + alert; loading with grants = {} triggers
/// two named violations in one panic.
#[test]
#[should_panic(expected = "grant check failed")]
fn multiple_violations_listed() {
    ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        ..ProcessorLoadSpec::minimal(&component_path("brenn_processor_log"), "log-no-grants")
    });
}

/// Verify the panic from loading log fixture with no grants names BOTH log and alert.
/// Uses std::panic::catch_unwind to inspect the panic message.
#[test]
fn multiple_violations_names_both_capabilities() {
    let result = std::panic::catch_unwind(|| {
        ProcessorComponent::load(ProcessorLoadSpec {
            input_amplification_mt: common::amp_in(),
            alerter: noop_alerter(),
            output_acl: common::allow_all(),
            ..ProcessorLoadSpec::minimal(&component_path("brenn_processor_log"), "log-no-grants-2")
        });
    });
    let err = result.expect_err("must panic");
    let msg = err
        .downcast_ref::<String>()
        .map(|s| s.as_str())
        .or_else(|| err.downcast_ref::<&str>().copied())
        .unwrap_or("<non-string panic>");
    assert!(
        msg.contains("\"log\""),
        "panic must mention capability \"log\"; got: {msg}"
    );
    assert!(
        msg.contains("\"alert\""),
        "panic must mention capability \"alert\"; got: {msg}"
    );
}

// ── Item 4: subset success ───────────────────────────────────────────────────

/// brenn_processor_log with grants = {log, alert} loads and invokes successfully.
#[test]
fn subset_grants_loads_and_invokes() {
    let grants = [ComponentGrant::Log, ComponentGrant::Alert]
        .into_iter()
        .collect();
    let comp = ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        grants,
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        ..ProcessorLoadSpec::minimal(&component_path("brenn_processor_log"), "log-subset")
    });
    // An empty activation (no new envelopes) returns Ok from the log fixture.
    let outcome = comp.handle(common::host_activation(ProcessorActivation {
        ports: vec![],
        deferred: vec![],
        now: None,
        sync: None,
    }));
    assert!(
        matches!(outcome, brenn_wasm::ProcessorOutcome::Ok { .. }),
        "subset-granted component must invoke ok; got {outcome:?}"
    );
}

// ── Item 5: degenerate empty grants — load only ──────────────────────────────

/// A minimal WAT component with no imports (not even types) passes the grant check
/// with grants = {} and loads successfully.
#[test]
fn degenerate_empty_grants_load_succeeds() {
    // Minimal component: no imports, exports a no-arg noop as `receive`.
    // The export type won't match the real WIT signature — that's fine; we only
    // care that enforce_grants passes. instantiate_pre / ProcessorPre::new may fail
    // (deferred type error), but load itself passes the grant check.
    let wat_src = r#"(component
  (core module $m
    (func (export "receive") (result i32) i32.const 0))
  (core instance $i (instantiate $m))
  (func (export "receive") (result s32) (canon lift (core func $i "receive")))
)"#;
    let wasm_file = wat_to_tempfile(wat_src);
    // Load must not panic in enforce_grants (the grant check passes: no imports).
    // The component may trap on invoke due to type mismatch — that's out of scope here.
    let _result = std::panic::catch_unwind(|| {
        ProcessorComponent::load(ProcessorLoadSpec {
            input_amplification_mt: common::amp_in(),
            alerter: noop_alerter(),
            output_acl: common::allow_all(),
            ..ProcessorLoadSpec::minimal(wasm_file.path(), "noop-wat")
        })
    });
    // The grant check must pass: if it panicked, the message must NOT be a grant violation.
    if let Err(ref e) = _result {
        let msg = e
            .downcast_ref::<String>()
            .map(|s| s.as_str())
            .or_else(|| e.downcast_ref::<&str>().copied())
            .unwrap_or("<non-string panic>");
        assert!(
            !msg.contains("requires ungranted capability")
                && !msg.contains("unrecognized interface"),
            "panic must not be a grant violation for a no-import component; got: {msg}"
        );
    }
}

// ── Item 6: degenerate empty grants — invoke succeeds ───────────────────────

/// brenn_processor_exhaust imports only `types` (no capability interfaces).
/// With grants = {} and an empty activation (no new envelopes), invoke succeeds.
#[test]
fn degenerate_empty_grants_invoke_succeeds() {
    // processor-exhaust imports only types; with no new envelopes it returns Ok.
    let comp = ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        ..ProcessorLoadSpec::minimal(
            &component_path("brenn_processor_exhaust"),
            "exhaust-empty-grants",
        )
    });
    // Empty activation: no new envelopes → exhaust returns Ok (no spin).
    let outcome = comp.handle(common::host_activation(ProcessorActivation {
        ports: vec![],
        deferred: vec![],
        now: None,
        sync: None,
    }));
    assert!(
        matches!(outcome, brenn_wasm::ProcessorOutcome::Ok { .. }),
        "zero-grant component with empty activation must invoke ok; got {outcome:?}"
    );
}

// ── Item 7: superset grants ──────────────────────────────────────────────────

/// Loading demo (imports types + ports) with all grants is fine.
/// Linker holds extra definitions that the component never imports; loads ok.
#[test]
fn superset_grants_loads() {
    // Every word a backend host can link: the page capabilities are refused at
    // load, `takeover` because it names no interface and `dom`/`page-dom`
    // because no backend host implements them.
    let grants: BTreeSet<ComponentGrant> = ComponentGrant::ALL
        .into_iter()
        .filter(|grant| {
            grant.names_interface() && grant.illegal_on(ComponentHost::TopLevel).is_none()
        })
        .collect();
    let db = tempfile::NamedTempFile::new().unwrap();
    let _comp = ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        grants,
        store_path: Some(db.path()),
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        // ALL grants includes Mqtt; the load invariant requires a callback then.
        mqtt_publish: Some(common::ok_mqtt_publish()),
        // ALL grants includes Tools; the load invariant requires a seam then.
        tool_host: Some(common::noop_tool_host()),
        // ALL grants includes Provides; the load invariant requires a seam then.
        provides_host: Some(common::noop_provides_host()),
        // ALL grants includes Calls; the load invariant requires a caller then.
        sync_caller: Some(std::sync::Arc::new(|_: &str, _: &str, _, _| {
            brenn_activation::sync::SyncAnswer::Ok(None)
        })),
        // ALL grants includes Blobs; the load invariant requires a seam then.
        blob_host: Some(std::sync::Arc::new(NoBlobs)),
        ..ProcessorLoadSpec::minimal(&component_path("brenn_processor_demo"), "demo-all-grants")
    });
}

/// A blob seam for a load whose component never reaches it.
struct NoBlobs;

impl brenn_wasm::BlobHost for NoBlobs {
    fn retain(
        &self,
        _id: &brenn_envelope::BlobId,
    ) -> Option<brenn_messaging_store::blob::BlobHold> {
        unreachable!("the component imports no `blobs`")
    }

    fn create(
        &self,
        _content_type: &str,
    ) -> Result<brenn_messaging_store::blob::BlobWriter, brenn_messaging_store::blob::BlobError>
    {
        unreachable!("the component imports no `blobs`")
    }
}

/// The `blobs` fixture loaded without the word is refused by name.
#[test]
#[should_panic(expected = "requires ungranted capability \"blobs\"")]
fn the_blobs_fixture_without_the_word_is_refused() {
    let _comp = ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        grants: [ComponentGrant::Ports, ComponentGrant::Log].into(),
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        ..ProcessorLoadSpec::minimal(
            &component_path("brenn_processor_blobs_test"),
            "blobs-no-word",
        )
    });
}

/// The word with no seam is a caller that built its load spec wrong.
#[test]
#[should_panic(expected = "blob_host seam (None) and Blobs grant (granted) must both be set")]
fn the_blobs_word_without_a_seam_is_refused() {
    let _comp = ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        grants: [
            ComponentGrant::Ports,
            ComponentGrant::Log,
            ComponentGrant::Blobs,
        ]
        .into(),
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        ..ProcessorLoadSpec::minimal(
            &component_path("brenn_processor_blobs_test"),
            "blobs-no-seam",
        )
    });
}

/// Load with `ports` and one more word, for the refusals below.
fn load_with(extra: ComponentGrant) {
    let grants: BTreeSet<ComponentGrant> = [ComponentGrant::Ports, extra].into();
    let _comp = ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        grants,
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        ..ProcessorLoadSpec::minimal(
            &component_path("brenn_processor_demo"),
            "demo-page-capability",
        )
    });
}

// A load spec carrying a page capability is a caller that built its grant set
// wrong, and `load` refuses it by name.
//
// The authored vocabulary contains three words no backend linker can bind:
// `takeover`, consented to at a binding and naming no interface at all, and
// `dom`/`page-dom`, naming interfaces only a page host implements. The named
// refusal in `load` is the only thing standing between those words and the
// `unreachable!()` inside the linker loop, and `superset_grants_loads`
// deliberately filters them out, so without these nothing exercises the guard at
// all. One test per word, each pinned to the message its own word raises: a
// single test over one word proves nothing about the other two, and a guard
// reordered after the linker loop would reach the `unreachable!` instead.

#[test]
#[should_panic(expected = "`takeover` is a page capability; a top-level consumer has no page")]
fn a_takeover_grant_in_a_load_spec_is_refused() {
    load_with(ComponentGrant::Takeover);
}

#[test]
#[should_panic(expected = "`dom` is a page capability; a top-level consumer has no page to mutate")]
fn a_dom_grant_in_a_load_spec_is_refused() {
    load_with(ComponentGrant::Dom);
}

#[test]
#[should_panic(
    expected = "`page-dom` is a page capability; a top-level consumer has no page to arrange"
)]
fn a_page_dom_grant_in_a_load_spec_is_refused() {
    load_with(ComponentGrant::PageDom);
}

// ── Item 8: drift guard ──────────────────────────────────────────────────────

/// For every built fixture component, every import name either satisfies
/// `is_types_import` or resolves via `capability_for_import`.
///
/// This test pins the artifact import strings against the grant vocabulary; a
/// drift between the built components and the words surfaces here first.
///
/// Every fixture import sits at exactly `@0.1.0` or `@0.2.0`, so this test only
/// ever exercises the exact-match path of `semver_compat_match`. The version rules
/// themselves are checked against the linker by `semver_mirror_matches_wasmtime_linker`.
///
/// Every fixture is also built by the pinned toolchain, so the host-side suite only
/// ever sees components carrying the current encoded type section. Loading a
/// component built by the *previous* generator — the pairing out-of-tree authors
/// actually ship — is covered by hand at each toolchain bump (the bump procedure in
/// `brenn-wasm/README.md`), not by this suite. Automating it is deliberately
/// deferred until an out-of-tree component exists to protect: a committed golden
/// `.wasm` breaks the no-binaries fixture posture, and a second generator toolchain
/// doubles the pin-sync surface. The risk is accepted while that population is
/// empty.
#[test]
fn drift_guard_all_fixture_imports_recognized() {
    use wasmtime::{Config, Engine, component::Component};

    let mut cfg = Config::new();
    cfg.consume_fuel(true);
    cfg.epoch_interruption(true);
    let engine = Engine::new(&cfg)
        .unwrap_or_else(|e| panic!("failed to create engine for drift guard: {e}"));

    let fixtures = [
        "brenn_processor_demo",
        "brenn_processor_log",
        "brenn_processor_config",
        "brenn_processor_exhaust",
        "brenn_processor_mem_exhaust",
        "brenn_processor_dual",
        "brenn_processor_multiport",
        "brenn_processor_store_rt",
        "brenn_processor_bytes_test",
        "brenn_processor_page_test",
        "brenn_processor_page_bytes_test",
        "brenn_processor_blobs_test",
    ];

    for fixture in &fixtures {
        let path = component_path(fixture);
        let component = Component::from_file(&engine, &path)
            .unwrap_or_else(|e| panic!("drift guard: failed to load {fixture}: {e}"));
        let ct = component.component_type();
        let names: Vec<&str> = ct.imports(&engine).map(|(name, _)| name).collect();
        let contract = brenn_wasm::detect_contract(names.iter().copied());
        for name in names {
            let recognized = brenn_wasm::is_types_import(name, contract)
                || capability_for_import(name, contract).is_some();
            assert!(
                recognized,
                "drift guard: fixture {fixture:?} has unrecognized import {name:?} — \
                 update `ComponentGrant::wit_import` or the WIT"
            );
        }
    }
}

// ── Item 9: map round-trip + semver unit tests ───────────────────────────────

/// Every word that links an interface is recovered from that interface's name.
///
/// One direction of the vocabulary: what the host links and what an operator
/// writes are the same words, so a word whose import the host cannot resolve
/// back would be authority nothing acts on.
#[test]
fn capability_map_round_trip() {
    for contract in ProcessorContract::ALL {
        for grant in ComponentGrant::ALL {
            let Some(import) = grant.wit_import(contract) else {
                assert_eq!(
                    grant,
                    ComponentGrant::Takeover,
                    "`{}` links no interface; only `takeover` may",
                    grant.word()
                );
                continue;
            };
            let recovered = capability_for_import(import, contract).unwrap_or_else(|| {
                panic!(
                    "capability_for_import failed for {} under {contract}: {import:?}",
                    grant.word()
                )
            });
            assert_eq!(
                grant,
                recovered,
                "round-trip mismatch for capability {:?} under {contract}",
                grant.word()
            );
        }
    }
}

/// Semver rule: @0.1.1 resolves (same major.minor, 0.x rule).
#[test]
fn semver_compat_patch_bump_resolves() {
    // Simulate a component built against 0.1.1 on a 0.1.0 host.
    let name_101 = "brenn:processor/ports@0.1.1";
    let result = capability_for_import(name_101, V0_1);
    assert_eq!(
        result,
        Some(ComponentGrant::Ports),
        "0.1.1 must resolve to Ports against 0.1.0 host (same major.minor)"
    );
}

/// Semver rule: @0.2.0 does NOT resolve (different minor under 0.x).
#[test]
fn semver_incompat_minor_bump_does_not_resolve() {
    let name_020 = "brenn:processor/ports@0.2.0";
    let result = capability_for_import(name_020, V0_1);
    assert_eq!(
        result, None,
        "0.2.0 must not resolve against 0.1.0 host (different minor under 0.x)"
    );
}

/// Semver rule: @1.0.0 does NOT resolve (different major).
#[test]
fn semver_incompat_major_bump_does_not_resolve() {
    let name_100 = "brenn:processor/ports@1.0.0";
    let result = capability_for_import(name_100, V0_1);
    assert_eq!(
        result, None,
        "1.0.0 must not resolve against 0.1.0 host (different major)"
    );
}

/// is_types_import correctly identifies the types interface with a patch bump.
#[test]
fn is_types_import_patch_bump() {
    assert!(
        brenn_wasm::is_types_import("brenn:processor/types@0.1.1", V0_1),
        "types@0.1.1 must be recognized as types import (same major.minor)"
    );
    assert!(
        !brenn_wasm::is_types_import("brenn:processor/types@0.2.0", V0_1),
        "types@0.2.0 must not be recognized as types import (different minor)"
    );
}

/// Semver rule: @0.0.z exact — same patch resolves, different patch does not.
#[test]
fn semver_exact_00z_same_patch_resolves() {
    // Host capability at @0.0.1; guest also at @0.0.1 → exact match.
    // We construct a synthetic name using the ports interface name at 0.0.1.
    assert!(
        brenn_wasm::semver_compat_match(
            "brenn:processor/ports@0.0.1",
            "brenn:processor/ports@0.0.1"
        ),
        "0.0.1 must match 0.0.1 exactly (0.0.z rule)"
    );
}

/// Semver rule: @0.0.z exact — different patch does NOT resolve.
#[test]
fn semver_exact_00z_different_patch_does_not_resolve() {
    assert!(
        !brenn_wasm::semver_compat_match(
            "brenn:processor/ports@0.0.2",
            "brenn:processor/ports@0.0.1"
        ),
        "0.0.2 must not match 0.0.1 (0.0.z exact rule)"
    );
}

/// Semver rule: >=1.x — same major with different minor resolves.
#[test]
fn semver_ge1_same_major_different_minor_resolves() {
    assert!(
        brenn_wasm::semver_compat_match(
            "brenn:processor/ports@1.1.0",
            "brenn:processor/ports@1.0.0"
        ),
        "1.1.0 must resolve against 1.0.0 host (same major ≥1, minor difference allowed)"
    );
}

/// Semver rule: build metadata is stripped — @0.1.1+abc resolves against @0.1.0 host.
#[test]
fn semver_build_metadata_stripped_and_resolves() {
    let result = capability_for_import("brenn:processor/ports@0.1.1+fork.1", V0_1);
    assert_eq!(
        result,
        Some(ComponentGrant::Ports),
        "0.1.1+fork.1 must resolve to Ports against 0.1.0 host (build metadata ignored, same major.minor)"
    );
}

/// Semver rule: prerelease versions do NOT resolve (explicitly rejected).
#[test]
fn semver_prerelease_does_not_resolve() {
    let result = capability_for_import("brenn:processor/ports@0.1.1-rc.1", V0_1);
    assert_eq!(
        result, None,
        "0.1.1-rc.1 must not resolve (prerelease versions are incompatible per wasmtime rule)"
    );
}

// ── semver mirror vs. the real linker ────────────────────────────────────────

/// Ask wasmtime whether a component importing `actual` links against a host
/// instance registered at `canonical`.
///
/// This is the oracle `semver_compat_match` mirrors: a real
/// `wasmtime::component::Linker` doing real import resolution. `instantiate_pre`
/// resolves every import without running the component, so link success is
/// decided by name resolution alone.
fn linker_resolves(actual: &str, canonical: &str) -> bool {
    use wasmtime::component::{Component, Linker};
    use wasmtime::{Config, Engine};

    let engine = Engine::new(&Config::new())
        .unwrap_or_else(|e| panic!("failed to create engine for linker oracle: {e}"));
    let wat = format!(r#"(component (import "{actual}" (instance (export "f" (func)))))"#);
    let bytes = wat::parse_str(&wat)
        .unwrap_or_else(|e| panic!("oracle component {actual:?} assembles: {e}"));
    let component = Component::new(&engine, &bytes)
        .unwrap_or_else(|e| panic!("oracle component {actual:?} compiles: {e}"));

    let mut linker: Linker<()> = Linker::new(&engine);
    linker
        .instance(canonical)
        .unwrap_or_else(|e| panic!("oracle host instance {canonical:?}: {e}"))
        .func_new("f", |_, _, _, _| Ok(()))
        .unwrap_or_else(|e| panic!("oracle host func for {canonical:?}: {e}"));

    linker.instantiate_pre(&component).is_ok()
}

/// `semver_compat_match` agrees with wasmtime's linker on every version shape.
///
/// The grant gate decides whether an import needs a capability grant; wasmtime
/// decides whether that import binds to the host implementation. If the two ever
/// disagree, an import can be gated as one thing and bound as another, so the
/// agreement is asserted rather than kept true by re-reading upstream at each bump.
#[test]
fn semver_mirror_matches_wasmtime_linker() {
    let cases = [
        ("brenn:x/y@0.1.0", "brenn:x/y@0.1.0", true),
        ("brenn:x/y@0.1.1", "brenn:x/y@0.1.0", true),
        ("brenn:x/y@0.1.0", "brenn:x/y@0.1.1", true),
        ("brenn:x/y@0.2.0", "brenn:x/y@0.1.0", false),
        ("brenn:x/y@1.0.0", "brenn:x/y@0.1.0", false),
        ("brenn:x/y@1.1.0", "brenn:x/y@1.0.0", true),
        ("brenn:x/y@2.0.0", "brenn:x/y@1.0.0", false),
        // 0.0.z: only the identical name binds, so a different spelling of the same
        // version (build metadata) does not.
        ("brenn:x/y@0.0.1", "brenn:x/y@0.0.1", true),
        ("brenn:x/y@0.0.2", "brenn:x/y@0.0.1", false),
        ("brenn:x/y@0.0.1+meta", "brenn:x/y@0.0.1", false),
        // Build metadata is ignored by the alternate-key rules.
        ("brenn:x/y@0.1.1+meta", "brenn:x/y@0.1.0", true),
        ("brenn:x/y@1.1.0+meta", "brenn:x/y@1.0.0", true),
        // Prereleases: nothing but the identical name.
        ("brenn:x/y@0.1.0-rc.1", "brenn:x/y@0.1.0-rc.1", true),
        ("brenn:x/y@0.1.0-rc.2", "brenn:x/y@0.1.0-rc.1", false),
        ("brenn:x/y@0.1.1-rc.1", "brenn:x/y@0.1.0", false),
        // The package+interface portion is never negotiable.
        ("brenn:z/y@0.1.0", "brenn:x/y@0.1.0", false),
        ("brenn:x/w@0.1.0", "brenn:x/y@0.1.0", false),
    ];

    for (actual, canonical, expected) in cases {
        let linker = linker_resolves(actual, canonical);
        assert_eq!(
            linker, expected,
            "wasmtime's linker changed its answer for {actual:?} against host {canonical:?}: \
             expected {expected}, got {linker}. Update semver_compat_match to match it."
        );
        let mirror = brenn_wasm::semver_compat_match(actual, canonical);
        assert_eq!(
            mirror, linker,
            "semver_compat_match disagrees with the linker for {actual:?} against host \
             {canonical:?}: mirror says {mirror}, linker says {linker}"
        );
    }
}

/// The `Tools` capability round-trips through the grant/import name table and is
/// present in `ALL` — pinning the additive `tools` interface against the table so
/// a future drift between the map arms surfaces here.
#[test]
fn tools_capability_maps_and_is_in_all() {
    assert_eq!(ComponentGrant::Tools.word(), "tools");
    assert_eq!(
        ComponentGrant::Tools.wit_import(V0_1),
        Some("brenn:processor/tools@0.1.0")
    );
    assert_eq!(
        capability_for_import("brenn:processor/tools@0.1.0", V0_1),
        Some(ComponentGrant::Tools),
        "the canonical tools import must resolve to `tools`"
    );
    assert!(
        ComponentGrant::ALL.contains(&ComponentGrant::Tools),
        "`tools` must be in the vocabulary so enforce_grants and capability_for_import see it"
    );
}

// ── contract detection and per-contract import sets ─────────────────────────

fn grant_set(grants: &[ComponentGrant]) -> BTreeSet<ComponentGrant> {
    grants.iter().copied().collect()
}

/// Every import a backend 0.2.0 artifact may carry, each under its grant.
const V0_2_FULL: [&str; 10] = [
    "brenn:processor/bus@0.2.0",
    "brenn:processor/types@0.1.0",
    "brenn:processor/ports@0.2.0",
    "brenn:processor/calls@0.2.0",
    "brenn:processor/store@0.1.0",
    "brenn:processor/log@0.1.0",
    "brenn:processor/alert@0.1.0",
    "brenn:processor/config@0.1.0",
    "brenn:processor/tools@0.1.0",
    "brenn:processor/provides@0.1.0",
];

#[test]
fn the_bus_import_marks_a_v0_2_artifact() {
    assert_eq!(
        brenn_wasm::detect_contract(["brenn:processor/types@0.1.0", "brenn:processor/ports@0.1.0"]),
        V0_1
    );
    assert_eq!(
        brenn_wasm::detect_contract(["brenn:processor/bus@0.2.0"]),
        V0_2
    );
    // The loader's semver rule: a patch release of the marker is the same
    // contract, and is then type-checked at link.
    assert_eq!(
        brenn_wasm::detect_contract(["brenn:processor/bus@0.2.1"]),
        V0_2
    );
    assert_eq!(
        brenn_wasm::detect_contract(["brenn:processor/bus@0.3.0"]),
        V0_1
    );
}

#[test]
fn ports_and_calls_resolve_at_their_own_contracts_version_only() {
    for grant in [ComponentGrant::Ports, ComponentGrant::Calls] {
        let v1 = format!("brenn:processor/{}@0.1.0", grant.word());
        let v2 = format!("brenn:processor/{}@0.2.0", grant.word());
        assert_eq!(capability_for_import(&v1, V0_1), Some(grant));
        assert_eq!(capability_for_import(&v2, V0_2), Some(grant));
        assert_eq!(capability_for_import(&v1, V0_2), None, "{v1} under 0.2.0");
        assert_eq!(capability_for_import(&v2, V0_1), None, "{v2} under 0.1.0");
    }
    // Every other interface keeps its 0.1.0 name under both.
    assert_eq!(
        capability_for_import("brenn:processor/store@0.1.0", V0_2),
        Some(ComponentGrant::Store)
    );
}

/// `mqtt-port` is `@0.4.0` under either contract, as `blobs` is `@0.3.0`,
/// and an artifact importing it without the word is refused by name.
#[test]
fn mqtt_port_resolves_at_0_4_under_both_contracts() {
    for contract in [V0_1, V0_2] {
        assert_eq!(
            capability_for_import("brenn:processor/mqtt-port@0.4.0", contract),
            Some(ComponentGrant::MqttPort)
        );
        assert_eq!(
            capability_for_import("brenn:processor/mqtt-port@0.3.0", contract),
            None
        );
    }
    let violations = check_component_imports(
        "c",
        [
            "brenn:processor/bus@0.2.0",
            "brenn:processor/ports@0.2.0",
            "brenn:processor/blobs@0.3.0",
            "brenn:processor/mqtt-port@0.4.0",
        ],
        &grant_set(&[ComponentGrant::Ports, ComponentGrant::Blobs]),
    )
    .unwrap_err();
    assert_eq!(
        violations,
        ["component \"c\" requires ungranted capability \"mqtt-port\""]
    );
    let (contract, imported) = check_component_imports(
        "c",
        [
            "brenn:processor/bus@0.2.0",
            "brenn:processor/ports@0.2.0",
            "brenn:processor/blobs@0.3.0",
            "brenn:processor/mqtt-port@0.4.0",
        ],
        &grant_set(&[
            ComponentGrant::Ports,
            ComponentGrant::Blobs,
            ComponentGrant::MqttPort,
        ]),
    )
    .unwrap();
    assert_eq!(contract, V0_2);
    assert!(imported.contains(&ComponentGrant::MqttPort));
}

/// A port declared `on mqtt` outside the declared vocabulary is a load spec
/// built wrong.
#[test]
#[should_panic(expected = "is declared `on mqtt` but is not in the component's declared port")]
fn a_typed_port_outside_the_declared_vocabulary_panics() {
    let _comp = ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        grants: [ComponentGrant::Ports, ComponentGrant::Log].into(),
        mqtt_typed_ports: [("ghost".to_string(), None)].into(),
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        ..ProcessorLoadSpec::minimal(&component_path("brenn_processor_demo"), "typed-ghost")
    });
}

/// An outcome port that is no bound input port is a load spec built wrong.
#[test]
#[should_panic(expected = "outcome port \"nowhere\" is not a bound input port")]
fn an_outcome_port_that_is_no_input_panics() {
    let _comp = ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        grants: [ComponentGrant::Ports, ComponentGrant::Log].into(),
        declared_out_ports: ["state".to_string()].into(),
        mqtt_typed_ports: [("state".to_string(), Some("nowhere".to_string()))].into(),
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        ..ProcessorLoadSpec::minimal(&component_path("brenn_processor_demo"), "typed-nowhere")
    });
}

#[test]
fn the_type_only_imports_are_per_contract() {
    assert!(brenn_wasm::is_types_import(
        "brenn:processor/types@0.1.0",
        V0_1
    ));
    assert!(!brenn_wasm::is_types_import(
        "brenn:processor/bus@0.2.0",
        V0_1
    ));
    assert!(brenn_wasm::is_types_import(
        "brenn:processor/types@0.1.0",
        V0_2
    ));
    assert!(brenn_wasm::is_types_import(
        "brenn:processor/bus@0.2.0",
        V0_2
    ));
}

#[test]
fn a_fully_granted_v0_2_import_list_passes_and_reports_its_contract() {
    let grants = grant_set(&[
        ComponentGrant::Ports,
        ComponentGrant::Calls,
        ComponentGrant::Store,
        ComponentGrant::Log,
        ComponentGrant::Alert,
        ComponentGrant::Config,
        ComponentGrant::Tools,
        ComponentGrant::Provides,
    ]);
    let (contract, imported) = check_component_imports("c", V0_2_FULL, &grants).unwrap();
    assert_eq!(contract, V0_2);
    assert_eq!(imported.len(), 8);
}

/// A 0.2.0 artifact with no capability at all still imports `bus`, for its
/// activation, and that alone is no violation.
#[test]
fn a_v0_2_artifact_importing_only_its_types_passes_with_no_grants() {
    let (contract, imported) =
        check_component_imports("c", ["brenn:processor/bus@0.2.0"], &BTreeSet::new()).unwrap();
    assert_eq!(contract, V0_2);
    assert!(imported.is_empty());
}

#[test]
fn a_v0_2_artifact_with_ports_ungranted_is_refused_by_name() {
    let violations = check_component_imports(
        "c",
        ["brenn:processor/bus@0.2.0", "brenn:processor/ports@0.2.0"],
        &BTreeSet::new(),
    )
    .unwrap_err();
    assert_eq!(
        violations,
        ["component \"c\" requires ungranted capability \"ports\""]
    );
}

/// Each contract accepts exactly its own import set: the other contract's
/// `ports`, and any `@0.3.0` name, are unrecognized under either, with the
/// detected contract named.
#[test]
fn an_import_list_mixing_the_contracts_is_refused_by_name() {
    let all = grant_set(&[ComponentGrant::Ports, ComponentGrant::Calls]);
    let mixed = check_component_imports(
        "c",
        ["brenn:processor/bus@0.2.0", "brenn:processor/ports@0.1.0"],
        &all,
    )
    .unwrap_err();
    assert_eq!(
        mixed,
        [
            "component \"c\" imports unrecognized interface \"brenn:processor/ports@0.1.0\" \
             (component contract detected: brenn:processor@0.2.0)"
        ]
    );
    let backwards = check_component_imports(
        "c",
        ["brenn:processor/types@0.1.0", "brenn:processor/calls@0.2.0"],
        &all,
    )
    .unwrap_err();
    assert_eq!(
        backwards,
        [
            "component \"c\" imports unrecognized interface \"brenn:processor/calls@0.2.0\" \
             (component contract detected: brenn:processor@0.1.0)"
        ]
    );
    let both_ports = check_component_imports(
        "c",
        [
            "brenn:processor/bus@0.2.0",
            "brenn:processor/ports@0.2.0",
            "brenn:processor/ports@0.1.0",
        ],
        &all,
    )
    .unwrap_err();
    assert_eq!(both_ports.len(), 1, "{both_ports:?}");
}

#[test]
fn an_import_list_matching_neither_contract_is_refused_by_name() {
    let all = grant_set(&[ComponentGrant::Ports]);
    for list in [
        ["brenn:processor/types@0.1.0", "brenn:processor/ports@0.3.0"],
        ["brenn:processor/bus@0.2.0", "brenn:processor/ports@0.3.0"],
        ["brenn:processor/bus@0.3.0", "brenn:processor/ports@0.2.0"],
    ] {
        let violations = check_component_imports("c", list, &all).unwrap_err();
        assert!(
            violations
                .iter()
                .all(|v| v.contains("imports unrecognized interface")),
            "{list:?}: {violations:?}"
        );
    }
}

/// The tool-host seam and the `Tools` grant must agree at load — a `Tools` grant
/// without a seam is an out-of-tree wiring bug the invariant assert names.
#[test]
#[should_panic(
    expected = "tool_host seam (None) and Tools grant (granted) must both be set or both absent"
)]
fn tools_grant_without_seam_panics() {
    let grants: BTreeSet<ComponentGrant> = [ComponentGrant::Tools].into_iter().collect();
    ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        grants,
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        ..ProcessorLoadSpec::minimal(&component_path("brenn_processor_exhaust"), "tools-no-seam")
    });
}

/// The provides seam and the `Provides` grant must agree at load, on the same
/// terms as the tool-host seam above.
#[test]
#[should_panic(
    expected = "provides_host seam (None) and Provides grant (granted) must both be set or both \
                absent"
)]
fn provides_grant_without_seam_panics() {
    let grants: BTreeSet<ComponentGrant> = [ComponentGrant::Provides].into_iter().collect();
    ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        grants,
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        ..ProcessorLoadSpec::minimal(
            &component_path("brenn_processor_exhaust"),
            "provides-no-seam",
        )
    });
}

/// The other direction: a seam handed in with no `Provides` grant is a caller
/// that built the two from different facts.
#[test]
#[should_panic(
    expected = "provides_host seam (Some) and Provides grant (not granted) must both be set or \
                both absent"
)]
fn provides_seam_without_grant_panics() {
    ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        provides_host: Some(common::noop_provides_host()),
        ..ProcessorLoadSpec::minimal(
            &component_path("brenn_processor_exhaust"),
            "provides-no-grant",
        )
    });
}

/// The sync-caller seam and the `Calls` grant must agree at load, on the same
/// terms as the two above. A linked `calls` interface with nobody behind it
/// `.expect`-panics inside the host function at the first guest call — mid
/// activation, in production — rather than at boot, which is what this assert
/// exists to prevent.
#[test]
#[should_panic(
    expected = "sync_caller seam (None) and Calls grant (granted) must both be set or both absent"
)]
fn calls_grant_without_sync_caller_panics() {
    let grants: BTreeSet<ComponentGrant> = [ComponentGrant::Calls].into_iter().collect();
    ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        grants,
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        ..ProcessorLoadSpec::minimal(&component_path("brenn_processor_exhaust"), "calls-no-seam")
    });
}

/// A wired `call` port outside the component's declared call vocabulary is
/// reachable by the host and unreachable by the guest, which can only trap on
/// it. Config resolution refuses it; a hand-built load spec does not pass
/// through that, so load asserts it too.
#[test]
#[should_panic(expected = "is wired but is not in the component's declared call vocabulary")]
fn a_wired_call_port_outside_the_declared_vocabulary_panics() {
    let grants: BTreeSet<ComponentGrant> = [ComponentGrant::Calls].into_iter().collect();
    ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        grants,
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        sync_caller: Some(std::sync::Arc::new(|_: &str, _: &str, _, _| {
            brenn_activation::sync::SyncAnswer::Ok(None)
        })),
        calls: [(
            "lookup".to_string(),
            brenn_wasm::ProcessorCallTarget {
                target_slug: "geo".to_string(),
                target_port: "resolve".to_string(),
            },
        )]
        .into_iter()
        .collect(),
        ..ProcessorLoadSpec::minimal(&component_path("brenn_processor_exhaust"), "calls-unwired")
    });
}

// ── Item 10: invariant assert ────────────────────────────────────────────────

/// load with store_path = Some but no Store grant panics (invariant violated).
/// (The config layer prevents this; load defends against out-of-tree callers.)
/// The assert! in load fires before enforce_grants, naming the mismatch.
#[test]
#[should_panic(
    expected = "store_path (Some) and Store grant (not granted) must both be set or both absent"
)]
fn load_store_path_without_store_grant_panics() {
    let db = tempfile::NamedTempFile::new().unwrap();
    ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        grants: BTreeSet::new(), // Store not granted
        store_path: Some(db.path()),
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        ..ProcessorLoadSpec::minimal(
            &component_path("brenn_processor_store_rt"),
            "store-rt-no-grant",
        )
    });
}

/// load with Store grant but store_path = None panics (invariant violated).
/// (The config layer prevents this; load defends against out-of-tree callers.)
///
/// This is the inverse of `load_store_path_without_store_grant_panics`: an
/// out-of-tree host that grants Store but forgets to supply the path gets an
/// assertion failure at load, not a runtime panic inside a host impl.
#[test]
#[should_panic(
    expected = "store_path (None) and Store grant (granted) must both be set or both absent"
)]
fn load_store_grant_without_store_path_panics() {
    ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        grants: [ComponentGrant::Store].into_iter().collect(),
        store_path: None, // Store granted but no path
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        ..ProcessorLoadSpec::minimal(
            &component_path("brenn_processor_store_rt"),
            "store-rt-no-path",
        )
    });
}
