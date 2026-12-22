// Integration tests that exercise failure modes of `ProcessorComponent::load`
// and `ProcessorComponent::handle`.
//
// The test fixtures use inline WAT compiled by the `wat` dev-dependency and
// written to a tempfile so `ProcessorComponent::load` sees an ordinary `.wasm`
// path — the production load path is exercised in full.
//
// ── wasmtime 48 behavioral note ─────────────────────────────────────────────
//
// wasmtime does export type-checking in `ProcessorIndices::new`, which
// `ProcessorPre::new` calls during `ProcessorComponent::load`. This means:
//
//   - WIT type mismatches cause a panic in `ProcessorComponent::load`,
//     NOT a `ProcessorOutcome::Trap` from `handle`.
//   - The `instantiation failed:` Trap path exists for runtime resource-limit
//     failures (memory/table limits at core-module instantiation time). It is
//     tested via `handle_with_memory_limit` — a test-only helper that overrides
//     the store's memory_size limit to 1 byte, causing the fixture's initial
//     memory allocation to fail during `processor_pre.instantiate`.

use std::io::Write as _;
use std::sync::Arc;

use brenn_activation::ProcessorActivation;
use brenn_wasm::{ProcessorComponent, ProcessorLoadSpec, ProcessorOutcome};

mod common;

fn noop_alerter() -> Arc<dyn brenn_wasm::ProcessorAlerter> {
    Arc::new(common::NoopAlerter)
}

/// Compile inline WAT to a component binary, write to a tempfile, and return
/// the tempfile path.
///
/// Returns `wasm_tempfile` — callers must hold it to keep the wasm file alive.
/// Panics on WAT parse failure (test-infrastructure error).
fn write_wat_to_tempfile(wat_src: &str, slug: &str) -> tempfile::NamedTempFile {
    let wasm_bytes =
        wat::parse_str(wat_src).unwrap_or_else(|e| panic!("WAT parse failed for slug={slug}: {e}"));

    let mut wasm_file = tempfile::NamedTempFile::new()
        .unwrap_or_else(|e| panic!("failed to create wasm tempfile: {e}"));
    wasm_file
        .write_all(&wasm_bytes)
        .unwrap_or_else(|e| panic!("failed to write wasm bytes: {e}"));
    wasm_file
        .flush()
        .unwrap_or_else(|e| panic!("failed to flush wasm tempfile: {e}"));
    wasm_file
}

/// Build a `ProcessorLoadSpec` for a test WAT-derived component.  All fields
/// that don't vary between tests (empty maps, None store, default limits) are
/// filled in here; callers supply only `component_path` and `slug`.
fn spec_for_test<'a>(component_path: &'a std::path::Path, slug: &'a str) -> ProcessorLoadSpec<'a> {
    ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        ..ProcessorLoadSpec::minimal(component_path, slug)
    }
}

// ── Test: WIT type mismatch — caught at load ────────────────────────────────

/// A component exporting `receive` with the wrong type (func() — zero params,
/// no return) causes `ProcessorComponent::load` to panic.
///
/// `ProcessorIndices::new` (called by `ProcessorPre::new`) calls
/// `func.typecheck::<sig>(&_instance_type)` at load time, catching the
/// mismatch before the component is ever invoked.
///
/// This test pins that behavior: a type-mismatched component panics at
/// load, not at invoke, with the expected diagnostic message indicating the
/// export type-check step (not the import-linker step).
///
/// Note: The WAT below uses `(func (export "receive") ...)` which exports a
/// component-level function with no parameters — incompatible with the WIT
/// `receive: func(a: activation) -> result<option<string>, receive-error>` signature.
/// An oversized-memory WAT would also panic here, but for the same reason
/// (the type check fires before memory allocation) — no separate test is needed
/// to "isolate" the two because `#[should_panic]` cannot distinguish call sites.
#[test]
#[should_panic(
    expected = "processor component pre-instantiation failed — export type-check failed"
)]
fn wit_type_mismatch_panics_at_load() {
    // `receive` exported as func() — zero params, no return — not the WIT
    // signature `receive: func(a: activation) -> result<option<string>, receive-error>`.
    // This causes ProcessorPre::new to fail; load panics.
    let wat_src = r#"(component
  (core module $m
    (func (export "noop")))
  (core instance $i (instantiate $m))
  (func (export "receive") (canon lift (core func $i "noop")))
)"#;

    let wasm_file = write_wat_to_tempfile(wat_src, "type-mismatch");
    let _comp = ProcessorComponent::load(spec_for_test(wasm_file.path(), "type-mismatch"));
}

// ── Test: instantiate arm — resource-limit trap at instantiation ─────────────

/// A real fixture component loaded with a 1-byte store memory cap traps at
/// `processor_pre.instantiate` (before guest code runs), returning
/// `ProcessorOutcome::Trap("instantiation failed: <cause>: <full error>")`.
#[test]
fn instantiation_fail_trap_arm_fires_on_memory_limit() {
    // The `exhaust` fixture imports only `types`, so it loads without grants.
    let component_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target/components/brenn_processor_exhaust.wasm");
    let comp = ProcessorComponent::load(ProcessorLoadSpec {
        input_amplification_mt: common::amp_in(),
        alerter: noop_alerter(),
        output_acl: common::allow_all(),
        ..ProcessorLoadSpec::minimal(&component_path, "exhaust-memlimit-test")
    });

    let activation = ProcessorActivation {
        ports: vec![],
        deferred: vec![],
        now: None,
        sync: None,
    };
    let outcome = comp.handle_with_memory_limit(common::host_activation(activation), 1);

    match &outcome {
        ProcessorOutcome::Trap(msg) => {
            assert!(
                msg.starts_with("instantiation failed: forcing trap when growing memory to "),
                "trap message must start with the failed stage and its cause; got: {msg}"
            );
        }
        other => {
            panic!("expected ProcessorOutcome::Trap from instantiation memory limit, got {other:?}")
        }
    }
}
