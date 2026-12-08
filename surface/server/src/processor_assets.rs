//! Boot validation for `abi = "processor"` surface assets.
//!
//! A processor kind ships as a jco-transpiled tree under
//! `<surface root>/processor/<kind>/`: the transpiled JS + core wasm, the
//! source component artifact it was transpiled from, and a `manifest.json`
//! recording the source hash, the pinned jco version, the specification the
//! component was authored against and that specification's hash, the component's
//! WIT import list, and the emitted file set.
//!
//! Every check here is a named boot panic. The trust argument: the manifest is
//! operator-deployed build output, and the source-hash check binds it to the
//! shipped component bytes — a manifest whose `imports` lies about its own
//! artifact requires tampering with the deploy, which is outside this
//! validation's threat model. In-page separation is bug containment, not a
//! security boundary; the server-side gates on what a page *does* are unchanged,
//! and the browser-side backstop is structural (the kernel supplies only the
//! surface-profile imports, so a lying manifest yields an instantiation failure,
//! never a capability).

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use crate::AssetContext;

/// The newest manifest schema version this server reads. Together with
/// [`OLDEST_MANIFEST_VERSION`] it closes the range read; a tree written outside
/// it is a deploy/toolchain mismatch, not something to best-effort parse.
///
/// The number is the hosting contract the artifact was built against, not just
/// the record's own shape. v3 is the per-activation instance: the transpile is
/// `--instantiation sync` and the page names the core modules from the record's
/// file list instead of letting the glue discover them. v4 is v3 plus the kind's
/// stylesheet, by name and hash ([`STYLESHEET_MANIFEST_VERSION`]): the build
/// writes it only for a kind that ships one, so that a host which cannot link
/// the sheet withholds the kind instead of rendering it unstyled, and a kind
/// without one stays v3 and installable on every host that reads v3.
pub const MANIFEST_VERSION: u32 = 4;

/// The record version that carries a kind's stylesheet: a record at this
/// version states the sheet's name and hash, and a record at any other version
/// read states neither. A separate fact from [`MANIFEST_VERSION`], which is
/// only the top of the range read.
pub const STYLESHEET_MANIFEST_VERSION: u32 = 4;

// A newer record version has to decide whether it carries the stylesheet's
// fields, which `assert_stylesheet_fields` holds to one version; this stops the
// build until that decision is written there.
const _: () = assert!(
    MANIFEST_VERSION == STYLESHEET_MANIFEST_VERSION,
    "a new newest record version must decide, in `assert_stylesheet_fields`, whether it carries \
     the stylesheet's fields"
);

/// The oldest manifest schema version this server reads: the record of a kind
/// that ships no stylesheet. A kind built against v2 may keep state in linear
/// memory across activations, which no host gives it any more, so its record is
/// refused rather than run under a lifetime it was not written for.
pub const OLDEST_MANIFEST_VERSION: u32 = 3;

/// The package namespace every processor host interface lives under. An import
/// outside this namespace (a stray `wasi:*` a dependency dragged in, or a future
/// `brenn:` sibling package) names something no surface host provides, so it is
/// rejected at boot rather than left to fail at browser `instantiate`. Stripping
/// to a bare interface name before this check would be worse than useless: a
/// foreign `wasi:logging/log` would masquerade as the surface `log`.
const PROCESSOR_PACKAGE: &str = "brenn:processor";

/// The WIT interfaces a surface-hosted processor may import: the transpilable
/// profile. `store`/`mqtt`/`tools`/`provides` are backend-only; `dom`/`page-dom` run
/// the other way and are surface-only, because only a page has a DOM. `blobs` is served
/// in part: everything but its tool-call forms and `open-request`, which
/// `check_surface_component` holds a kind's imported members to.
///
/// `types` and `bus` are in the set but are not capabilities: they define the
/// record and enum shapes the other interfaces speak, so a processor imports
/// them and no host implements them (jco resolves them structurally). `bus` is
/// imported only by a `brenn:processor@0.2.0` artifact, whose activation it
/// defines. They are listed here because the manifest reports the world's
/// imports truthfully, and a type-carrying import must not read as an
/// unsatisfiable one.
const SURFACE_IMPORTS: [&str; 11] = [
    "types",
    "bus",
    "ports",
    "log",
    "alert",
    "config",
    "calls",
    "blobs",
    "mqtt-port",
    "dom",
    "page-dom",
];

/// Every WIT interface name the processor WIT files define (`bus` is defined
/// only in `processor-0.2.wit`, `blobs` only in `processor-0.3.wit`, `mqtt-port`
/// only in `processor-0.4.wit`). An import outside this set is
/// manifest/toolchain drift (the build wrote a name no world declares), which
/// is a different operator problem from declaring a backend-only component on a
/// surface — and gets its own panic.
const KNOWN_IMPORTS: [&str; 15] = [
    "types",
    "bus",
    "ports",
    "log",
    "alert",
    "config",
    "store",
    "mqtt",
    "tools",
    "provides",
    "calls",
    "blobs",
    "mqtt-port",
    "dom",
    "page-dom",
];

/// Why a record this server reads no further, or a `brenn:processor@0.2.0`
/// artifact that does not have the contract's shape, is not served: the outcome a caller withholds under a
/// bundle's mount and refuses under brenn's own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnservedRecord {
    /// The schema version the record declares.
    pub record_v: u32,
    /// One sentence naming the cause and what the kind's author does about it.
    pub reason: String,
}

/// The component contract a kind's record says its artifact is built against.
///
/// The record lists imports without versions, stripped by the rule
/// [`brenn_wasm::strip_import_version`] states (the build's emitter is held to
/// it), so the contract's marker interface is stripped by that rule and matched
/// by its bare name: a record listing it is `brenn:processor@0.2.0`, one without
/// it `brenn:processor@0.1.0`.
pub fn record_contract(manifest: &ProcessorManifest) -> brenn_envelope::grants::ProcessorContract {
    brenn_envelope::grants::ProcessorContract::detect(
        manifest.imports.iter().map(String::as_str),
        |import, marker| import == brenn_wasm::strip_import_version(marker),
    )
}

/// Why a kind on the byte-carrying contract is not served: its artifact does
/// not have that contract's shape. One sentence naming the kind, the contract, wasmtime's account and
/// the migration.
pub fn stale_contract_reason(kind: &str, refusal: &brenn_wasm::SurfaceComponentRefusal) -> String {
    use brenn_envelope::grants::ProcessorContract;
    if let brenn_wasm::SurfaceComponentStage::Member {
        interface,
        member,
        served,
    } = &refusal.stage
    {
        return unserved_member_reason(kind, interface, member, served);
    }
    format!(
        "processor component {kind:?} declares the component contract {}, but its artifact \
         does not have that contract's shape ({refusal}). Rebuild the kind against this brenn's \
         `processor-0.2.wit`.",
        ProcessorContract::V0_2,
    )
}

/// Why a kind importing a member of an interface the surface serves only in
/// part is not served: the artifact has the contract's shape, and asks the page
/// for something it does not serve, so the remedy is the kind's code or its
/// placement, not a rebuild.
fn unserved_member_reason(kind: &str, interface: &str, member: &str, served: &[&str]) -> String {
    let served = served
        .iter()
        .map(|name| format!("`{name}`"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "processor component {kind:?} imports `{member}` of `{interface}`, which a surface host \
         does not serve. A surface serves only {served} of that interface. Remove the call, or \
         host the kind at top level."
    )
}

/// The one promise every record makes, whatever version wrote it: an integer
/// `v`. Parsed on its own, without `deny_unknown_fields`, so that a record from
/// a version whose shape this server cannot read still answers which version it
/// is.
#[derive(Debug, serde::Deserialize)]
struct RecordVersion {
    v: u32,
}

/// The schema version a record's text declares, read off a shape that is only
/// the one field.
///
/// Every record reader takes this verdict before it parses the record's shape:
/// a record from a version that added or dropped a field would otherwise be
/// refused by the shape's `deny_unknown_fields`, naming a key instead of the
/// version skew that is the real cause — and a mismatch has to read as a
/// mismatch wherever the tree was found, because that is what decides between
/// a panic and a withheld package.
pub(crate) fn declared_version(raw: &str) -> Result<u32, serde_json::Error> {
    serde_json::from_str::<RecordVersion>(raw).map(|declared| declared.v)
}

/// The build manifest emitted beside a transpiled processor kind.
///
/// `deny_unknown_fields` is deliberate: an unrecognized key means the build
/// wrote a manifest this server does not understand, and silently ignoring it
/// would let a newer build's semantics pass validation under older rules.
///
/// One shape reads both versions. The two stylesheet fields are present exactly
/// when `v` is [`STYLESHEET_MANIFEST_VERSION`], which the reader holds after the
/// parse.
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessorManifest {
    /// Manifest schema version, from [`OLDEST_MANIFEST_VERSION`] to
    /// [`MANIFEST_VERSION`].
    pub v: u32,
    /// The kind this tree backs. Must match the directory it was found in.
    pub kind: String,
    /// SHA-256 of the component artifact the transpile consumed, hex-encoded.
    pub source_sha256: String,
    /// The pinned jco version that produced the tree. Provenance for debugging
    /// only — the source hash is the staleness authority, and a second authority
    /// would only invite the two to disagree. Declared (rather than dropped)
    /// because `deny_unknown_fields` would otherwise reject every manifest the
    /// build writes.
    #[allow(dead_code)]
    pub jco_version: String,
    /// The packaged copy of the component's authored specification, by name
    /// inside the kind directory. Stated as well as derivable, and checked
    /// against the derived name: a field nothing checks is a guarantee the
    /// record does not actually carry.
    pub spec: String,
    /// SHA-256 of that specification, hex-encoded. The configuration naming this
    /// kind compiled against a copy of the same file, so byte equality between
    /// the two carries every compile-time check over to the installed artifact.
    pub spec_sha256: String,
    /// The kind's stylesheet, by name inside the kind directory; v4 only. Stated
    /// and checked against the derived name `<kind>.css`, as `spec` is.
    #[serde(default)]
    pub stylesheet: Option<String>,
    /// SHA-256 of that stylesheet, hex-encoded; v4 only.
    #[serde(default)]
    pub stylesheet_sha256: Option<String>,
    /// The component world's import list, extracted from the artifact at build
    /// time. This is the import profile.
    pub imports: Vec<String>,
    /// Every file the transpile emitted. jco's output set is version-dependent,
    /// so validation trusts this list rather than hard-coding a file shape.
    pub files: Vec<String>,
}

impl ProcessorManifest {
    /// The core modules the transpiled glue will ask for, by file name.
    ///
    /// The sync-instantiation glue looks a core module up synchronously and
    /// cannot fetch one it has not been handed, so the page has to compile them
    /// all at bring-up — which means naming them, and the record is where their
    /// names already are. Every `.wasm` the transpile emitted except the source
    /// component copied in beside it, which is provenance and not a core.
    ///
    /// Read off `files`, which boot validation has already walked file by file,
    /// so a name here is a file that exists under the kind's root.
    pub fn cores(&self, kind: &str) -> Vec<String> {
        let source = component_artifact(kind);
        self.files
            .iter()
            .filter(|file| file.ends_with(".wasm") && **file != source)
            .cloned()
            .collect()
    }
}

/// Directory holding a processor kind's transpiled tree.
pub fn kind_dir(surface_root: &Path, kind: &str) -> PathBuf {
    surface_root
        .join(brenn_surface_contract::PROCESSOR_DIR)
        .join(kind)
}

/// The source component artifact copied beside the transpiled output, so the
/// staleness check verifies provenance against actual bytes rather than trusting
/// a hash written next to them.
fn component_artifact(kind: &str) -> String {
    format!("{kind}.component.wasm")
}

/// The packaged specification copied beside the transpiled output, named from
/// the kind exactly as the component artifact is.
fn spec_artifact(kind: &str) -> String {
    format!("{kind}.spec.brenn")
}

/// The kind's stylesheet in a v4 tree, named from the kind as the specification
/// is.
fn stylesheet_artifact(kind: &str) -> String {
    format!("{kind}.css")
}

/// Validate one processor kind's deployed tree, returning its manifest so the
/// caller can run the per-surface grant checks against the import profile.
///
/// # Panics
///
/// On a missing/unparseable manifest, a wrong schema version, a kind/directory
/// mismatch, a missing listed file, a source-hash mismatch (stale transpile or
/// partial deploy), a specification name that is not the one the kind derives, a
/// missing or divergent packaged specification, a backend-only import, or an
/// import name no WIT interface defines.
pub fn validate_processor_kind(surface_root: &Path, kind: &str) -> ProcessorManifest {
    validate_processor_kind_in(AssetContext::BOOT, surface_root, kind)
}

/// The same validation, framed for whoever asked for it.
///
/// # Panics
///
/// On everything [`validate_processor_kind`] panics on.
pub fn validate_processor_kind_in(
    cx: AssetContext,
    surface_root: &Path,
    kind: &str,
) -> ProcessorManifest {
    let manifest = read_processor_record_in(cx, surface_root, kind);
    verify_processor_artifacts_in(cx, surface_root, kind, &manifest);
    manifest
}

/// The record half: everything a kind's tree can be judged on without reading
/// the artifacts it ships.
///
/// Split from the byte verification below because this half is what every
/// installed kind is held to — including one no configuration instantiates,
/// whose manifest is read for its fingerprint — while re-hashing a multi-megabyte
/// component nothing runs buys nothing and is paid again on every reload.
///
/// # Panics
///
/// On a missing/unparseable manifest, a wrong schema version, a kind/directory
/// mismatch, a missing listed file, a specification name that is not the one
/// the kind derives, a byte-carrying kind whose artifact is unreadable or is not
/// one this host serves, a backend-only import, or an import name no WIT
/// interface defines.
pub fn read_processor_record_in(
    cx: AssetContext,
    surface_root: &Path,
    kind: &str,
) -> ProcessorManifest {
    let AssetContext { when, verdict } = cx;
    read_processor_record_or_version_in(cx, surface_root, kind)
        .unwrap_or_else(|unserved| panic!("{when}: {}{verdict}", unserved.reason))
}

/// The same read, with the two verdicts that withhold a kind handed back
/// instead of panicked on.
///
/// `Err` is a record this server does not serve: one whose `v` it does not
/// read, or a `brenn:processor@0.2.0` artifact that does not have the
/// contract's shape. The caller decides what that means where
/// it found the tree: a broken install under brenn's own mount, or a bundle
/// authored on its own schedule under any other declared mount, which is
/// withheld rather than fatal.
///
/// # Panics
///
/// On a missing/unreadable manifest, a manifest whose `v` does not parse, and —
/// once the version matches — everything [`read_processor_record_in`] panics
/// on, including an unreadable artifact for a kind on the byte-carrying contract.
pub fn read_processor_record_or_version_in(
    cx: AssetContext,
    surface_root: &Path,
    kind: &str,
) -> Result<ProcessorManifest, UnservedRecord> {
    let AssetContext { when, verdict } = cx;
    let dir = kind_dir(surface_root, kind);
    let manifest_path = dir.join("manifest.json");

    let raw = std::fs::read_to_string(&manifest_path).unwrap_or_else(|err| {
        panic!(
            "{when}: processor component {kind:?} has no readable asset manifest at {} ({err}) — \
             the transpiled tree is not built/deployed (build the surface assets; on deploy \
             ensure the surface install ran).{verdict}",
            manifest_path.display(),
        )
    });
    let declared = declared_version(&raw).unwrap_or_else(|err| {
        panic!(
            "{when}: processor component {kind:?} asset manifest at {} declares no readable schema \
             version ({err}) — every record carries an integer `v` as its first promise. Rebuild \
             the surface assets with a matching toolchain.{verdict}",
            manifest_path.display(),
        )
    });
    if !(OLDEST_MANIFEST_VERSION..=MANIFEST_VERSION).contains(&declared) {
        return Err(UnservedRecord {
            record_v: declared,
            reason: version_mismatch_reason(kind, declared),
        });
    }

    let manifest: ProcessorManifest = serde_json::from_str(&raw).unwrap_or_else(|err| {
        panic!(
            "{when}: processor component {kind:?} asset manifest at {} does not parse ({err}) — the \
             build wrote a manifest this server does not understand. Rebuild the surface assets \
             with a matching toolchain.{verdict}",
            manifest_path.display(),
        )
    });

    assert!(
        manifest.kind == kind,
        "{when}: processor asset tree at {} carries a manifest for kind {:?} — the tree and its \
         manifest disagree about which component this is, which means a partial or crossed \
         deploy. Rebuild and redeploy.{verdict}",
        dir.display(),
        manifest.kind,
    );

    for file in &manifest.files {
        let path = dir.join(file);
        assert!(
            path.exists(),
            "{when}: processor component {kind:?} asset manifest lists {file:?}, which is missing at \
             {} — the transpiled tree is incomplete (run `make build`; on deploy ensure \
             the surface install ran).{verdict}",
            path.display(),
        );
    }

    assert_spec_name_derives(cx, kind, &manifest);
    assert_stylesheet_fields(cx, kind, &manifest);
    assert_import_profile(cx, kind, &manifest);
    // The page's glue is generated from the artifact's own types and checks
    // nothing against the host, so a 0.2.0 kind is held to the host's shapes
    // here, on the artifact the transpile consumed. A 0.1.0 kind's artifact is
    // not opened.
    if record_contract(&manifest) == brenn_envelope::grants::ProcessorContract::V0_2 {
        let artifact = component_artifact(kind);
        let path = dir.join(&artifact);
        // An unreadable artifact is a broken install, fatal under any mount as
        // an unreadable record is; only bytes that are not the contract's shape
        // withhold a bundle's kind.
        let bytes = std::fs::read(&path).unwrap_or_else(|err| {
            panic!(
                "{when}: processor component {kind:?} source artifact {artifact} is unreadable at \
                 {} ({err}) — its contract shape cannot be checked. Rebuild the surface \
                 assets (`make build`) and redeploy.{verdict}",
                path.display(),
            )
        });
        let started = std::time::Instant::now();
        // TODO(efficiency-surface-type-check-recompiles-every-kind-every-scan):
        // carry the verdict for an unchanged artifact across scans rather than
        // compiling every offered kind at boot and at every reload.
        let checked = brenn_wasm::check_surface_component(&bytes);
        // One compile per such kind per scan; the time is what says whether
        // that cost needs a memo. The refusal is logged here with the path,
        // which the reason served to pages does not carry.
        tracing::info!(
            kind = %kind,
            artifact = %path.display(),
            elapsed_ms = started.elapsed().as_millis(),
            accepted = checked.is_ok(),
            refusal = checked.as_ref().err().map(tracing::field::display),
            "surface byte-contract artifact checked"
        );
        if let Err(refusal) = checked {
            return Err(UnservedRecord {
                record_v: manifest.v,
                reason: stale_contract_reason(kind, &refusal),
            });
        }
    }

    Ok(manifest)
}

/// Why a record this server does not read is refused or withheld, naming both
/// the version found and the versions read, and the remedy for the direction
/// of the skew.
///
/// One text for both dispositions: the operator reads the same cause whether
/// the stale tree is brenn's own (a boot panic) or a bundle's (withheld), and
/// the two would otherwise drift into describing the same skew differently.
pub fn version_mismatch_reason(kind: &str, found: u32) -> String {
    if found > MANIFEST_VERSION {
        format!(
            "processor component {kind:?} asset manifest declares v = {found}, but this server \
             reads v = {OLDEST_MANIFEST_VERSION} to v = {MANIFEST_VERSION} — the kind was built \
             by a newer brenn than this server. Upgrade brenn, or rebuild the kind against this \
             one and redeploy."
        )
    } else {
        format!(
            "processor component {kind:?} asset manifest declares v = {found}, but this server \
             reads v = {OLDEST_MANIFEST_VERSION} to v = {MANIFEST_VERSION} — the deployed surface \
             assets were built by an older brenn. v3 is the per-activation instance: a \
             component's linear memory lives for one activation, and a kind built before that \
             keeps state across activations it will no longer get. Rebuild the kind against this \
             brenn (state moves to a retained `io` port) and redeploy."
        )
    }
}

/// The byte half: the two digests that bind the record to the artifacts beside
/// it.
///
/// Run for the kinds a configuration actually instantiates. A kind an installed
/// mount merely offers is held to its record alone until something names it,
/// and this is the pass that pays for the whole component artifact and the
/// packaged specification being read and hashed.
///
/// # Panics
///
/// On an unreadable or divergent component artifact, packaged specification or
/// stylesheet.
pub fn verify_processor_artifacts_in(
    cx: AssetContext,
    surface_root: &Path,
    kind: &str,
    manifest: &ProcessorManifest,
) {
    let dir = kind_dir(surface_root, kind);
    assert_source_hash_matches(cx, &dir, kind, manifest);
    assert_spec_hash_matches(cx, &dir, kind, manifest);
    assert_stylesheet_hash_matches(cx, &dir, kind, manifest);
}

/// The stale-transpile check: the manifest's `source_sha256` was computed from
/// the transpile's *input*, so a component rebuilt without re-transpiling — or a
/// partially synced deploy — produces a mismatch here rather than a page-load
/// surprise.
fn assert_source_hash_matches(
    cx: AssetContext,
    dir: &Path,
    kind: &str,
    manifest: &ProcessorManifest,
) {
    let AssetContext { when, verdict } = cx;
    let artifact = component_artifact(kind);
    let path = dir.join(&artifact);
    let bytes = std::fs::read(&path).unwrap_or_else(|err| {
        panic!(
            "{when}: processor component {kind:?} source artifact {artifact} is unreadable at {} \
             ({err}) — without it the transpiled tree's provenance cannot be verified. Rebuild the \
             surface assets (`make build`) and redeploy.{verdict}",
            path.display(),
        )
    });
    let actual = brenn_lib::util::sha256_hex(&bytes);
    assert!(
        actual == manifest.source_sha256,
        "{when}: processor component {kind:?} has a stale transpile: {artifact} hashes to {actual}, \
         but its manifest was written from {} — the component was rebuilt without re-transpiling, \
         or the deploy synced only part of the tree. Re-run `make build` and redeploy the \
         whole surface root.{verdict}",
        manifest.source_sha256,
    );
}

/// A recorded file's name: the record states it and the kind derives it, so a
/// stated name the kind does not derive is drift in the emitter rather than a
/// stale deploy. No file is read to answer it, which is why it belongs with the
/// record checks and is asked before any byte is hashed. `what` is the file as
/// the refusal calls it.
fn assert_recorded_name_derives(
    cx: AssetContext,
    kind: &str,
    what: &str,
    stated: &str,
    derived: &str,
) {
    let AssetContext { when, verdict } = cx;
    assert!(
        stated == derived,
        "{when}: processor component {kind:?} asset manifest names its {what} {stated:?}, but \
         this kind's {what} is {derived:?} — the record and the tree's naming disagree, which is \
         build drift. Rebuild the surface assets with a matching toolchain.{verdict}",
    );
}

/// A recorded file's bytes: `file` under `dir` hashes to the `stated` digest
/// its record was written from. `what` is the file as the refusal calls it, and
/// `binds` is what its hash binds, for the refusal of an unreadable file.
///
/// The window between this check and any later read of the tree is not defended:
/// this is anti-drift, not anti-attacker — a writer to the surface asset
/// directory already owns the host. The backend record's statement of the same
/// stance is in `wasm_package.rs`.
fn assert_recorded_file_matches(
    cx: AssetContext,
    dir: &Path,
    kind: &str,
    file: &str,
    stated: &str,
    what: &str,
    binds: &str,
) {
    let AssetContext { when, verdict } = cx;
    let path = dir.join(file);
    let bytes = std::fs::read(&path).unwrap_or_else(|err| {
        panic!(
            "{when}: processor component {kind:?} {what} {file} is unreadable at {} ({err}) — \
             without it {binds} cannot be bound to this tree. Rebuild the surface assets \
             (`make build`) and redeploy.{verdict}",
            path.display(),
        )
    });
    let actual = brenn_lib::util::sha256_hex(&bytes);
    assert!(
        actual == stated,
        "{when}: processor component {kind:?} has a {what} that does not match its record: \
         {file} hashes to {actual}, but its manifest was written from {stated} — the tree was \
         assembled from mismatched parts, or the {what} was edited in place. Rebuild the \
         surface assets and redeploy the whole surface root.{verdict}",
    );
}

/// The record names the packaged specification the kind derives.
fn assert_spec_name_derives(cx: AssetContext, kind: &str, manifest: &ProcessorManifest) {
    assert_recorded_name_derives(
        cx,
        kind,
        "packaged specification",
        &manifest.spec,
        &spec_artifact(kind),
    );
}

/// The spec-binding half of the record: the packaged specification is the
/// author's file verbatim, and its hash is what a configured instance's own
/// spec hash is bound to.
fn assert_spec_hash_matches(
    cx: AssetContext,
    dir: &Path,
    kind: &str,
    manifest: &ProcessorManifest,
) {
    assert_recorded_file_matches(
        cx,
        dir,
        kind,
        &spec_artifact(kind),
        &manifest.spec_sha256,
        "packaged specification",
        "the configuration's specification",
    );
}

/// The stylesheet's fields are present exactly when the record is
/// [`STYLESHEET_MANIFEST_VERSION`], and such a record names the sheet the kind
/// derives and lists it in `files`, which is what puts the sheet under the
/// existence check every listed file gets. A record that breaks any of this is
/// one no build writes, so it is refused under any mount rather than withheld.
fn assert_stylesheet_fields(cx: AssetContext, kind: &str, manifest: &ProcessorManifest) {
    let AssetContext { when, verdict } = cx;
    let sheeted = manifest.v == STYLESHEET_MANIFEST_VERSION;
    for (field, present) in [
        ("stylesheet", manifest.stylesheet.is_some()),
        ("stylesheet_sha256", manifest.stylesheet_sha256.is_some()),
    ] {
        assert!(
            present == sheeted,
            "{when}: processor component {kind:?} asset manifest is v = {} and {} `{field}` — a \
             record carries the stylesheet's fields exactly when it is \
             v = {STYLESHEET_MANIFEST_VERSION}, so no build wrote this one. Rebuild the surface \
             assets with a matching toolchain.{verdict}",
            manifest.v,
            if present { "states" } else { "lacks" },
        );
    }
    let Some(stated) = &manifest.stylesheet else {
        return;
    };
    let derived = stylesheet_artifact(kind);
    assert_recorded_name_derives(cx, kind, "stylesheet", stated, &derived);
    assert!(
        manifest.files.contains(&derived),
        "{when}: processor component {kind:?} asset manifest names its stylesheet {derived:?} but \
         does not list it among its files — the record cannot have been written over the tree it \
         describes. Rebuild the surface assets with a matching toolchain.{verdict}",
    );
}

/// The stylesheet-binding half of a sheeted record: the sheet a page links is
/// the bytes the build hashed. Nothing to check for a kind that ships none.
fn assert_stylesheet_hash_matches(
    cx: AssetContext,
    dir: &Path,
    kind: &str,
    manifest: &ProcessorManifest,
) {
    let Some(stated) = &manifest.stylesheet_sha256 else {
        return;
    };
    assert_recorded_file_matches(
        cx,
        dir,
        kind,
        &stylesheet_artifact(kind),
        stated,
        "stylesheet",
        "the stylesheet a page links",
    );
}

/// The interface name of a fully qualified processor import (`brenn:processor/log`
/// → `log`), panicking if the import is malformed or names a foreign package.
///
/// The manifest reports imports fully qualified (package namespace included) so
/// this gate can reject a foreign-namespace import outright. A dependency
/// compiled without the right adapter can drag in a `wasi:*` import that no
/// surface host implements; caught here it is a named boot panic, not a page-load
/// `instantiate` failure.
///
/// # Panics
///
/// On an import with no `<pkg>/<iface>` shape, or one outside [`PROCESSOR_PACKAGE`].
fn processor_import_interface<'a>(cx: AssetContext, kind: &str, import: &'a str) -> &'a str {
    let AssetContext { when, verdict } = cx;
    let (package, interface) = import.rsplit_once('/').unwrap_or_else(|| {
        panic!(
            "{when}: processor component {kind:?} asset manifest lists import {import:?}, which is \
             not a `<package>/<interface>` name — the build wrote a manifest this server cannot \
             read. Rebuild the surface assets with a matching toolchain.{verdict}"
        )
    });
    assert!(
        package == PROCESSOR_PACKAGE,
        "{when}: processor component {kind:?} imports {import:?}, from package {package:?} — no \
         surface host provides anything outside {PROCESSOR_PACKAGE:?} (a stray dependency import). \
         A surface-hosted processor's imports must all live under {PROCESSOR_PACKAGE:?}; drop the \
         import or move it backend-side.{verdict}",
    );
    interface
}

/// The import-profile check, mirroring wasmtime's ungranted-import load panic:
/// a backend-only import on a surface-declared kind is rejected at boot, never
/// discovered at page runtime.
fn assert_import_profile(cx: AssetContext, kind: &str, manifest: &ProcessorManifest) {
    let AssetContext { when, verdict } = cx;
    for import in &manifest.imports {
        let interface = processor_import_interface(cx, kind, import);
        assert!(
            KNOWN_IMPORTS.contains(&interface),
            "{when}: processor component {kind:?} asset manifest lists import {import:?}, which \
             names no interface the processor world defines. Known: {}. This is manifest or \
             toolchain drift, not operator error — rebuild the surface assets with a matching \
             toolchain.{verdict}",
            KNOWN_IMPORTS.join(", "),
        );
        assert!(
            SURFACE_IMPORTS.contains(&interface),
            "{when}: processor component {kind:?} imports {import:?}, which no surface can satisfy — \
             it is backend-only in v1. A surface-hosted processor's imports must be a subset of \
             {}. The same artifact runs fine under [[wasm_consumer]]; declare it there, or drop \
             the import.{verdict}",
            SURFACE_IMPORTS.join(", "),
        );
    }
}

/// The per-instance half of the profile check: what a component *imports* must
/// be what it was *granted*.
///
/// The surface twin of the backend linker's deny-by-default — there, an
/// ungranted interface is simply never linked and the component fails to
/// instantiate. jco hands a transpiled processor every surface import
/// unconditionally, so the equivalent statement has to be made here, and made
/// per instance: two instances of one kind may hold different grants, because
/// the module is per kind but the instantiation and its imports are per
/// instance.
///
/// `types` carries no capability (it defines the shared shapes, no host
/// implements it), so it names no grant and is skipped — the same delta the
/// vocabulary's legality table records. Backend-only imports are refused
/// earlier, by the profile check.
///
/// This is a boot-time bound, not the enforcement point: the kernel gates each
/// privileged entry on the same grants at runtime, for every ABI. A `dom`
/// instance has no manifest to assert against and gets the runtime gate alone.
///
/// # Panics
///
/// When an instance's kind imports an interface the instance was not granted.
pub fn assert_imports_granted(
    cx: AssetContext,
    slug: &str,
    instance: &str,
    kind: &str,
    manifest: &ProcessorManifest,
    grants: &BTreeSet<brenn_envelope::grants::ComponentGrant>,
) {
    let AssetContext { when, verdict } = cx;
    for import in &manifest.imports {
        let interface = processor_import_interface(cx, kind, import);
        let Some(grant) = brenn_envelope::grants::ComponentGrant::parse(interface) else {
            continue;
        };
        assert!(
            grants.contains(&grant),
            "{when}: [[surface]] {slug:?}: component {instance:?} runs processor kind {kind:?}, \
             which imports the {interface} interface, but {:?} is not in the component's grants — \
             a component is given what it is granted and nothing else. Add {interface:?} to its \
             grants, or ship a build that does not import it.{verdict}",
            grant.word(),
        );
    }
}

/// Refuse an instance whose kind's contract carries only text when any port it
/// binds, input or output, is on a channel declared `non_text` — page-local or
/// transportable.
///
/// The backend's rule for a consumer, asked of a surface instance. Outputs
/// count as well as inputs: an instance reads its own parked messages back
/// through its deferred view, so a 0.1.0 build bound to an output on a
/// `non_text` channel could be handed a non-text body as a string — and the
/// page kernel's lowering panics on that. `call` and `sync` ports are bound to
/// no channel and are not examined.
///
/// The declaration is read off the resolved surface: `local_channels` for a
/// page-local channel, `wire_channels` (the directory's) for a transportable
/// one. The fix the message names depends on the class: a page-local
/// channel's declaration is the ports' statement, a transportable one's is the
/// channel's own.
///
/// Asked after the kind's record is read, because the contract is a fact of
/// the artifact and the configuration does not state it; the caller skips an
/// instance of a withheld kind, which is not served.
///
/// # Panics
///
/// On the first such port, naming the surface, the instance, the port, the
/// channel, the kind and both contracts.
pub fn assert_contract_carries_bound_channels(
    cx: AssetContext,
    surface: &brenn_lib::messaging::config::ResolvedSurface,
    instance: &str,
    kind: &str,
    contract: brenn_envelope::grants::ProcessorContract,
) {
    if contract.carries_non_text_bodies() {
        return;
    }
    let AssetContext { when, verdict } = cx;
    // The class of channel a `non_text` declaration sits in, as the refusal
    // names it, and the fix it offers.
    let declared_class = |channel: &str| {
        if surface
            .local_channels
            .iter()
            .any(|c| c.non_text && c.address == channel)
        {
            Some((
                "a page-local channel declared `non_text`",
                "drop `non_text` from the ports bound to that channel",
            ))
        } else if surface
            .wire_channels
            .iter()
            .any(|c| c.non_text && c.address == channel)
        {
            Some((
                "a channel declared `non_text`",
                "bind the port to a text-only channel",
            ))
        } else {
            None
        }
    };
    let inputs = surface
        .subscriptions
        .iter()
        .filter(|b| b.instance == instance)
        .map(|b| ("input", &b.port, &b.channel_address));
    let outputs = surface
        .outputs
        .iter()
        .filter(|b| b.instance == instance)
        .map(|b| ("output", &b.port, &b.channel_address));
    for (direction, port, channel) in inputs.chain(outputs) {
        if let Some((class, fix)) = declared_class(channel) {
            panic!(
                "{when}: [[surface]] {:?}: component {instance:?}'s {direction} port {port:?} is \
                 bound to {channel}, {class}, and its kind {kind:?} is built against \
                 {contract}, which carries only text — {fix}, or install a build of the kind \
                 against {}.{verdict}",
                surface.slug,
                brenn_envelope::grants::ProcessorContract::V0_2,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use brenn_envelope::grants::{ComponentGrant, ComponentHost, ProcessorContract};

    use super::{KNOWN_IMPORTS, SURFACE_IMPORTS};
    use crate::AssetContext;
    use crate::test_fixtures::{
        stylesheet_bytes_for, write_processor_tree, write_sheeted_processor_tree,
    };

    /// A kind with no sheet records v3 and a kind with one records v4, and this
    /// server reads both: the v4 record carries the sheet's name and hash, the
    /// v3 one neither.
    #[test]
    fn both_record_versions_are_read() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_processor_tree(dir.path(), "plain", &[], |_| {});
        write_sheeted_processor_tree(dir.path(), "panel", &[], |_| {});

        let plain = super::validate_processor_kind(dir.path(), "plain");
        assert_eq!(plain.v, super::OLDEST_MANIFEST_VERSION);
        assert_eq!(plain.stylesheet, None);
        assert_eq!(plain.stylesheet_sha256, None);

        let panel = super::validate_processor_kind(dir.path(), "panel");
        assert_eq!(panel.v, super::STYLESHEET_MANIFEST_VERSION);
        assert_eq!(panel.stylesheet.as_deref(), Some("panel.css"));
        assert_eq!(
            panel.stylesheet_sha256,
            Some(brenn_lib::util::sha256_hex(&stylesheet_bytes_for("panel"))),
        );
    }

    /// Below the oldest version read and above the newest, the record is
    /// unserved, with the remedy for its direction: an older kind is rebuilt
    /// against this brenn, a newer one waits for brenn to catch up.
    #[test]
    fn a_version_outside_the_range_read_is_unserved_with_its_directions_text() {
        let dir = tempfile::tempdir().expect("tempdir");
        let behind = super::OLDEST_MANIFEST_VERSION - 1;
        let ahead = super::MANIFEST_VERSION + 1;
        write_processor_tree(dir.path(), "old", &[], |m| {
            m["v"] = serde_json::json!(behind)
        });
        write_processor_tree(dir.path(), "new", &[], |m| {
            m["v"] = serde_json::json!(ahead)
        });

        let old = super::read_processor_record_or_version_in(AssetContext::BOOT, dir.path(), "old")
            .expect_err("a v2 record is not read");
        assert_eq!(old.record_v, behind);
        assert!(
            old.reason.contains("v = 2") && old.reason.contains("built by an older brenn"),
            "{}",
            old.reason
        );

        let new = super::read_processor_record_or_version_in(AssetContext::BOOT, dir.path(), "new")
            .expect_err("a v5 record is not read");
        assert_eq!(new.record_v, ahead);
        assert!(
            new.reason.contains("v = 5")
                && new.reason.contains("built by a newer brenn")
                && new.reason.contains("Upgrade brenn"),
            "{}",
            new.reason
        );
    }

    #[test]
    #[should_panic(expected = "is v = 3 and states `stylesheet`")]
    fn a_v3_record_stating_a_stylesheet_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_sheeted_processor_tree(dir.path(), "panel", &[], |m| {
            m["v"] = serde_json::json!(3);
        });
        super::validate_processor_kind(dir.path(), "panel");
    }

    #[test]
    #[should_panic(expected = "is v = 3 and states `stylesheet_sha256`")]
    fn a_v3_record_stating_only_a_stylesheet_hash_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_sheeted_processor_tree(dir.path(), "panel", &[], |m| {
            m["v"] = serde_json::json!(3);
            m.as_object_mut().expect("object").remove("stylesheet");
        });
        super::validate_processor_kind(dir.path(), "panel");
    }

    #[test]
    #[should_panic(expected = "is v = 4 and lacks `stylesheet`")]
    fn a_v4_record_without_a_stylesheet_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_sheeted_processor_tree(dir.path(), "panel", &[], |m| {
            m.as_object_mut().expect("object").remove("stylesheet");
        });
        super::validate_processor_kind(dir.path(), "panel");
    }

    #[test]
    #[should_panic(expected = "is v = 4 and lacks `stylesheet_sha256`")]
    fn a_v4_record_without_a_stylesheet_hash_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_sheeted_processor_tree(dir.path(), "panel", &[], |m| {
            m.as_object_mut()
                .expect("object")
                .remove("stylesheet_sha256");
        });
        super::validate_processor_kind(dir.path(), "panel");
    }

    /// The record half refuses these whether or not anything configures the
    /// kind, so they are asked of the record read alone.
    #[test]
    #[should_panic(
        expected = "names its stylesheet \"style.css\", but this kind's stylesheet is \"panel.css\""
    )]
    fn a_stylesheet_under_another_name_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_sheeted_processor_tree(dir.path(), "panel", &[], |m| {
            m["stylesheet"] = serde_json::json!("style.css");
        });
        super::read_processor_record_in(AssetContext::BOOT, dir.path(), "panel");
    }

    #[test]
    #[should_panic(expected = "does not list it among its files")]
    fn a_stylesheet_the_record_does_not_list_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_sheeted_processor_tree(dir.path(), "panel", &[], |m| {
            m["files"]
                .as_array_mut()
                .expect("files")
                .retain(|file| file != "panel.css");
        });
        super::read_processor_record_in(AssetContext::BOOT, dir.path(), "panel");
    }

    /// Listed, so its existence is the check every listed file gets.
    #[test]
    #[should_panic(expected = "lists \"panel.css\", which is missing")]
    fn a_listed_stylesheet_missing_from_the_tree_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_sheeted_processor_tree(dir.path(), "panel", &[], |_| {});
        std::fs::remove_file(super::kind_dir(dir.path(), "panel").join("panel.css"))
            .expect("remove the sheet");
        super::read_processor_record_in(AssetContext::BOOT, dir.path(), "panel");
    }

    /// The byte half: the sheet a page links is the bytes the build hashed.
    #[test]
    #[should_panic(
        expected = "has a stylesheet that does not match its record: panel.css hashes to"
    )]
    fn a_stylesheet_edited_in_place_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_sheeted_processor_tree(dir.path(), "panel", &[], |_| {});
        std::fs::write(
            super::kind_dir(dir.path(), "panel").join("panel.css"),
            b"[data-kind=\"panel\"] { color: blue; }\n",
        )
        .expect("edit the sheet");
        super::validate_processor_kind(dir.path(), "panel");
    }

    /// The core list is the transpile's own `.wasm` output and nothing else.
    /// The source component is copied in beside it as provenance and is not a
    /// core: handing it to the glue's lookup would be handing it a component
    /// where it asked for a module.
    #[test]
    fn cores_are_the_emitted_wasm_files_without_the_source_artifact() {
        let manifest = super::ProcessorManifest {
            v: super::OLDEST_MANIFEST_VERSION,
            kind: "panel".to_string(),
            source_sha256: String::new(),
            jco_version: String::new(),
            spec: "panel.spec.brenn".to_string(),
            spec_sha256: String::new(),
            stylesheet: None,
            stylesheet_sha256: None,
            imports: Vec::new(),
            files: [
                "panel.js",
                "panel.d.ts",
                "panel.core.wasm",
                "panel.core2.wasm",
                "panel.component.wasm",
                "panel.spec.brenn",
                "interfaces/brenn-processor-ports.d.ts",
            ]
            .iter()
            .map(|f| (*f).to_string())
            .collect(),
        };
        assert_eq!(
            manifest.cores("panel"),
            vec![
                "panel.core.wasm".to_string(),
                "panel.core2.wasm".to_string()
            ],
        );
    }

    /// The interface names in an import list that are no capability: they
    /// carry the shapes the processor interfaces speak and no host implements
    /// them. Derived from the contracts' own type-only lists.
    fn type_only() -> BTreeSet<&'static str> {
        ProcessorContract::ALL
            .into_iter()
            .flat_map(ProcessorContract::type_only_imports)
            .map(|import| {
                let interface = brenn_wasm::strip_import_version(import);
                interface
                    .rsplit_once('/')
                    .map_or(interface, |(_package, name)| name)
            })
            .collect()
    }

    /// The grant that names no interface, so no import list can hold it.
    const NO_INTERFACE: ComponentGrant = ComponentGrant::Takeover;

    /// The interface names the world defines and only a surface host links.
    /// [`KNOWN_IMPORTS`] is "every interface `processor.wit` defines", so it
    /// carries them; a top-level component may not be granted them. That is the
    /// mirror image of `store`/`mqtt`/`tools`/`provides`, which the world
    /// defines and only the backend links.
    const SURFACE_ONLY: [&str; 2] = ["dom", "page-dom"];

    /// One host's link profile, derived from the world's interfaces rather than
    /// hand-listed: every interface the world defines, minus the ones this host
    /// refuses the word for. [`KNOWN_IMPORTS`] answers "what does the world
    /// define", which is a different question from "what does this host link",
    /// and deriving the second from the first is what keeps them one statement.
    fn link_profile(host: ComponentHost) -> Vec<&'static str> {
        KNOWN_IMPORTS
            .iter()
            .copied()
            .filter(|import| {
                type_only().contains(import)
                    || ComponentGrant::parse(import)
                        .unwrap_or_else(|| panic!("{import} names an interface and no grant word"))
                        .illegal_on(host)
                        .is_none()
            })
            .collect()
    }

    /// Each host's import list and the words that host admits are two statements
    /// of one policy, written in two crates. They are held equal here, with
    /// every deviation named above rather than tolerated as a difference.
    fn assert_pinned(host: ComponentHost, imports: &[&str]) {
        for import in imports {
            if type_only().contains(import) {
                continue;
            }
            let grant = ComponentGrant::parse(import)
                .unwrap_or_else(|| panic!("{import} names an interface and no grant word"));
            assert!(
                grant.illegal_on(host).is_none(),
                "{import} is linkable on this host and its word is refused there"
            );
        }
        for grant in ComponentGrant::ALL {
            if grant.illegal_on(host).is_some() || grant == NO_INTERFACE {
                continue;
            }
            assert!(
                imports.contains(&grant.word()),
                "`{}` is granted on this host and names no interface it links",
                grant.word()
            );
        }
    }

    /// The surface-only words are the one place the two lists can silently
    /// diverge: the top-level profile derives them away, so nothing else would
    /// notice either list losing them.
    #[test]
    fn the_surface_only_words_are_in_both_import_lists() {
        for word in SURFACE_ONLY {
            assert!(
                SURFACE_IMPORTS.contains(&word),
                "`{word}` is a surface-only word and the surface links it nowhere"
            );
            assert!(
                KNOWN_IMPORTS.contains(&word),
                "`{word}` is a surface-only word and the world defines it nowhere"
            );
            let grant = ComponentGrant::parse(word).expect("a surface-only word is a grant word");
            assert!(
                grant.illegal_on(ComponentHost::TopLevel).is_some(),
                "`{word}` is a surface-only word and is legal at the top level"
            );
            assert!(
                !link_profile(ComponentHost::TopLevel).contains(&word),
                "`{word}` is refused at the top level and its profile links it"
            );
        }
    }

    /// A type-only interface is imported with no grant, so both lists carry it
    /// and none of them may spell a grant word; a contract that gains one fails
    /// here until the lists follow.
    #[test]
    fn the_type_only_imports_are_in_both_import_lists() {
        let type_only = type_only();
        assert_eq!(type_only, BTreeSet::from(["bus", "types"]));
        for name in type_only {
            assert!(
                SURFACE_IMPORTS.contains(&name),
                "`{name}` is type-only and the surface profile omits it"
            );
            assert!(
                KNOWN_IMPORTS.contains(&name),
                "`{name}` is type-only and the world defines it nowhere"
            );
            assert!(
                ComponentGrant::parse(name).is_none(),
                "`{name}` is type-only and spells a grant word"
            );
        }
    }

    /// Exactly a record listing the bare `bus` interface is on 0.2.0.
    #[test]
    fn a_records_contract_is_read_off_its_bare_imports() {
        let record = |imports: &[&str]| super::ProcessorManifest {
            v: super::OLDEST_MANIFEST_VERSION,
            kind: "panel".to_string(),
            source_sha256: String::new(),
            jco_version: String::new(),
            spec: "panel.spec.brenn".to_string(),
            spec_sha256: String::new(),
            stylesheet: None,
            stylesheet_sha256: None,
            imports: imports.iter().map(|i| (*i).to_string()).collect(),
            files: Vec::new(),
        };
        assert_eq!(
            super::record_contract(&record(&["brenn:processor/types", "brenn:processor/ports"])),
            ProcessorContract::V0_1,
        );
        assert_eq!(
            super::record_contract(&record(&[
                "brenn:processor/bus",
                "brenn:processor/ports",
                "brenn:processor/types",
            ])),
            ProcessorContract::V0_2,
        );
    }

    #[test]
    fn the_surface_profile_matches_what_a_surface_component_may_be_granted() {
        assert_pinned(ComponentHost::Surface, &SURFACE_IMPORTS);
    }

    #[test]
    fn the_world_matches_what_a_top_level_component_may_be_granted() {
        assert_pinned(
            ComponentHost::TopLevel,
            &link_profile(ComponentHost::TopLevel),
        );
    }
}
