// `xtask check-wit`: WASI-free gate, world-equivalence gate.

use crate::discover::{Family, wasm_crates};
use crate::world_sig::{ItemSignature, WorldSignature, world_signature};
use std::path::{Path, PathBuf};
use wasmparser::{Encoding, Parser, Payload};
use wit_component::{DecodedWasm, decode};
use wit_parser::{Resolve, TypeOwner, WorldId, WorldItem, WorldKey};

/// Where the built component artifacts are staged, relative to the repo root.
const ARTIFACT_DIR: &str = "brenn-wasm/target/components";

/// Run both WIT gates over every built component under `repo_root`. Returns true
/// if all pass.
///
/// `repo_root` holds the guest workspace's manifests, the WIT worlds, and the
/// staged artifacts — the three inputs the gates read. It is a staged tree, not
/// necessarily a checkout.
pub fn run_check_wit(repo_root: &Path) -> bool {
    let crates = wasm_crates(repo_root);
    let mut ok = true;

    let artifact_dir = repo_root.join(ARTIFACT_DIR);

    for wasm_crate in &crates {
        match wasm_crate.family {
            Family::Raw | Family::Guest => {
                let artifact = LoadedArtifact::load(&wasm_crate.dir, &artifact_dir);
                // WASI-free gate.
                if !check_wasi_free(&artifact) {
                    ok = false;
                }
                // World-equivalence gate: both families. The two are built by two
                // different generator invocations (the pinned CLI for Family A, the
                // `wit_bindgen::generate!` macro in the brenn-guest SDK for Family B),
                // so a world-moving generator change on either path must fail here.
                let source = wit_source_for_crate(&wasm_crate.family, &wasm_crate.dir, repo_root);
                if !check_world_equivalence(&source, &artifact) {
                    ok = false;
                }
            }
            Family::Sdk | Family::Library => {
                // Builds no artifact; nothing to gate.
            }
        }
    }

    ok
}

/// A built artifact, read from disk and decoded once for every gate that inspects it.
///
/// Both artifact gates need the same decoded world, and the decode is the expensive
/// step in this lane; loading per gate would read the file twice and decode it twice
/// per unit, and each new artifact gate would add another pair.
struct LoadedArtifact {
    path: PathBuf,
    /// `Err` = the bytes do not decode as a component. Held rather than resolved so
    /// every gate fails closed on it with its own diagnostic.
    world: Result<(Resolve, WorldId), String>,
}

impl LoadedArtifact {
    /// A missing or unreadable artifact is broken build state rather than a gate outcome,
    /// so this panics.
    fn load(crate_dir: &Path, artifact_dir: &Path) -> Self {
        // Derive artifact name from crate package name.
        let path = artifact_dir.join(artifact_name_for(crate_dir));

        assert!(
            path.exists(),
            "xtask check-wit: artifact {path:?} not found. Every member of the guest \
             workspace but the SDK and its libraries builds one, staged under {ARTIFACT_DIR}."
        );

        // Existence was just asserted; a read failure now is unexpected → fail fast.
        let bytes = std::fs::read(&path)
            .unwrap_or_else(|e| panic!("xtask check-wit: failed to read {path:?}: {e}"));

        let world = decode_component_world(&bytes);
        Self { path, world }
    }

    /// The decoded world, or the reason the bytes are not a component.
    fn world(&self) -> Result<&(Resolve, WorldId), &str> {
        self.world.as_ref().map_err(String::as_str)
    }
}

/// WASI-free gate: assert the artifact's decoded world imports no `wasi:`-namespaced
/// package. Fails closed on anything that did not decode as a component.
fn check_wasi_free(artifact: &LoadedArtifact) -> bool {
    let path = &artifact.path;
    match artifact.world() {
        Err(msg) => {
            eprintln!(
                "xtask check-wit [wasi-free FAIL]: {path:?} did not decode as a \
                 component with the locked wit-component version: {msg}"
            );
            false
        }
        Ok((resolve, world_id)) => {
            let offenders = wasi_imports(resolve, *world_id);
            if offenders.is_empty() {
                true
            } else {
                eprintln!("xtask check-wit [wasi-free FAIL]: {path:?} imports wasi:*:");
                for name in &offenders {
                    eprintln!("  {name}");
                }
                false
            }
        }
    }
}

/// The fully-qualified names (sorted, deduped) of all imports in a decoded world that
/// resolve to a `wasi:`-namespaced package.
fn wasi_imports(resolve: &Resolve, world_id: WorldId) -> Vec<String> {
    let mut offenders = Vec::new();
    for (key, item) in &resolve.worlds[world_id].imports {
        match (key, item) {
            // A named-key interface carries no package (inline interface), so in practice
            // only the ID-keyed case can be wasi; the helper guards both uniformly.
            (WorldKey::Interface(id), _) | (WorldKey::Name(_), WorldItem::Interface { id, .. }) => {
                if let Some(name) = wasi_interface_name(resolve, *id) {
                    offenders.push(name);
                }
            }
            (WorldKey::Name(name), WorldItem::Type(type_id)) => {
                // A type-only `use` confers no capability by itself, but it still means the
                // world depends on wasi definitions; flag it conservatively so any wasi
                // reference trips the gate, reporting the owning interface + type name.
                // Deliberately untested: producing a world-level WorldItem::Type with an
                // interface owner needs a full component encode (ComponentEncoder + the
                // dummy-module feature), not a `wat` text fixture — not worth the plumbing
                // for one conservative flag-only branch.
                if let TypeOwner::Interface(owner) = resolve.types[*type_id].owner
                    && let Some(owner_id) = wasi_interface_name(resolve, owner)
                {
                    offenders.push(format!("{owner_id} (type {name})"));
                }
            }
            (WorldKey::Name(_), WorldItem::Function(_)) => {
                // Plain kebab-named function import: no package namespace, not WASI.
            }
        }
    }

    offenders.sort();
    offenders.dedup();
    offenders
}

/// Decode a component binary into its `Resolve` plus the id of the world it carries.
///
/// `Err(msg)` means the bytes do not decode as a component: a malformed artifact, a core
/// wasm module, a WIT-package encoding, or a component newer than the locked decoder
/// supports. Every such case fails its caller's gate closed rather than passing vacuously.
fn decode_component_world(component_bytes: &[u8]) -> Result<(Resolve, WorldId), String> {
    // Encoding pre-check: wit_component::decode accepts a plain core module and
    // synthesizes an empty world, which would let a core module (potentially
    // importing wasi_snapshot_preview1) pass a gate. Require the binary to
    // announce itself as a component in its header before decoding.
    match Parser::new(0).parse(component_bytes, true) {
        Ok(wasmparser::Chunk::Parsed {
            payload:
                Payload::Version {
                    encoding: Encoding::Component,
                    ..
                },
            ..
        }) => {}
        Ok(_) => return Err("artifact is not a component binary".to_string()),
        Err(e) => return Err(format!("artifact header did not parse: {e}")),
    }

    // `decode` can hit an `unreachable!()` inside wit-parser on some valid-but-unusual
    // component binaries (e.g. an ID-form function import). Contain that as a fail-closed
    // Err so the artifact is still named and the per-unit sweep continues, matching this
    // function's Err contract instead of aborting the whole run without attribution.
    let decoded =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| decode(component_bytes)))
            .map_err(|_| "wit-component decoder panicked on this artifact".to_string())?
            .map_err(|e| format!("component decode failed: {e}"))?;
    match decoded {
        DecodedWasm::Component(resolve, world) => Ok((resolve, world)),
        DecodedWasm::WitPackage(..) => {
            Err("artifact is a WIT package encoding, not a component".to_string())
        }
    }
}

/// If the interface belongs to a package whose namespace is exactly `wasi`, return its
/// reportable name (synthesizing a fallback for an unnamed interface); otherwise `None`.
fn wasi_interface_name(resolve: &Resolve, id: wit_parser::InterfaceId) -> Option<String> {
    interface_is_wasi(resolve, id).then(|| {
        resolve
            .id_of(id)
            .unwrap_or_else(|| format!("wasi:<unnamed-interface#{}>", id.index()))
    })
}

/// True if the interface belongs to a package whose namespace is exactly `wasi`.
fn interface_is_wasi(resolve: &Resolve, id: wit_parser::InterfaceId) -> bool {
    resolve.interfaces[id]
        .package
        .is_some_and(|pkg| resolve.packages[pkg].name.namespace == "wasi")
}

/// The WIT source a crate's artifact is compared against: the file declaring
/// its world, the files read before it, and the world's name.
#[derive(Debug, Clone, PartialEq, Eq)]
struct WitSource {
    /// The file the world is declared in.
    path: PathBuf,
    /// Files pushed into the resolve before `path`, in order: the packages a
    /// two-file world imports from.
    resolve_with: Vec<PathBuf>,
    /// The world's name, package-qualified where more than one package is
    /// resolved.
    world: String,
}

/// Derive the WIT source for a raw-bindings crate from its Cargo.toml.
///
/// Reads `package.metadata.component.target`: `path` (the WIT file), and two
/// optional keys, `world` (a world name, which may be package-qualified) and
/// `resolve_with` (an ordered list of WIT files read before `path`). Paths are relative to the crate. With
/// `world` absent the world name is the WIT filename stem (e.g. "processor.wit"
/// → "processor"); with `resolve_with` absent `path` is read alone.
///
/// Panics if the metadata is absent or unparseable — all WasmComponent crates must have it
/// (it is how `discover.rs` classifies them as WasmComponent in the first place).
fn wit_path_for_crate(crate_dir: &Path) -> WitSource {
    let cargo_toml = crate_dir.join("Cargo.toml");
    let content = std::fs::read_to_string(&cargo_toml)
        .unwrap_or_else(|e| panic!("xtask check-wit: failed to read {cargo_toml:?}: {e}"));
    let parsed: toml::Value = toml::from_str(&content)
        .unwrap_or_else(|e| panic!("xtask check-wit: failed to parse {cargo_toml:?}: {e}"));

    let target = parsed
        .get("package")
        .and_then(|p| p.get("metadata"))
        .and_then(|m| m.get("component"))
        .and_then(|c| c.get("target"));
    let wit_path_str = target
        .and_then(|t| t.get("path"))
        .and_then(|p| p.as_str())
        .unwrap_or_else(|| {
            panic!(
                "xtask check-wit: no package.metadata.component.target.path in {cargo_toml:?}. \
                 All WasmComponent crates must have this field."
            )
        });

    let canonical = |rel: &str| {
        let wit_path = crate_dir.join(rel);
        wit_path.canonicalize().unwrap_or_else(|e| {
            panic!("xtask check-wit: failed to canonicalize WIT path {wit_path:?}: {e}")
        })
    };
    let wit_path = canonical(wit_path_str);

    let resolve_with = match target.and_then(|t| t.get("resolve_with")) {
        None => Vec::new(),
        Some(list) => list
            .as_array()
            .unwrap_or_else(|| {
                panic!(
                    "xtask check-wit: package.metadata.component.target.resolve_with in \
                     {cargo_toml:?} is not a list"
                )
            })
            .iter()
            .map(|v| {
                canonical(v.as_str().unwrap_or_else(|| {
                    panic!(
                        "xtask check-wit: package.metadata.component.target.resolve_with in \
                         {cargo_toml:?} holds a non-string {v:?}"
                    )
                }))
            })
            .collect(),
    };

    let world = match target.and_then(|t| t.get("world")) {
        Some(w) => w
            .as_str()
            .unwrap_or_else(|| {
                panic!(
                    "xtask check-wit: package.metadata.component.target.world in {cargo_toml:?} \
                     is not a string"
                )
            })
            .to_owned(),
        None => wit_path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or_else(|| {
                panic!("xtask check-wit: could not derive world name from {wit_path:?}")
            })
            .to_owned(),
    };

    WitSource {
        path: wit_path,
        resolve_with,
        world,
    }
}

/// The WIT source and world name a crate's artifact is compared against, by family.
///
/// Family A (`Raw`) names its WIT file in Cargo metadata, so the mapping is read
/// from there. Family B (`Guest`) does not: its world comes from the
/// `wit_bindgen::generate!` invocation in the brenn-guest SDK, which every Family B
/// crate consumes, so the source is the same file and world for all of them and is
/// stated here. `guest_sdk_world_is_processor` keeps that statement honest.
fn wit_source_for_crate(family: &Family, crate_dir: &Path, repo_root: &Path) -> WitSource {
    match family {
        Family::Raw => wit_path_for_crate(crate_dir),
        Family::Guest => {
            let canonical = |file: &str| {
                let wit_path = repo_root.join("brenn-wasm").join("wit").join(file);
                wit_path.canonicalize().unwrap_or_else(|e| {
                    panic!("xtask check-wit: failed to canonicalize WIT path {wit_path:?}: {e}")
                })
            };
            guest_sdk_world_is_processor(repo_root);
            WitSource {
                path: canonical(GUEST_SDK_WIT_FILE),
                resolve_with: GUEST_SDK_RESOLVE_WITH
                    .iter()
                    .map(|file| canonical(file))
                    .collect(),
                world: GUEST_SDK_WORLD.to_string(),
            }
        }
        Family::Sdk | Family::Library => {
            panic!("xtask check-wit: {family:?} crates carry no artifact to compare")
        }
    }
}

/// The WIT files and world the brenn-guest SDK generates its bindings from:
/// the 0.4.0 world (the 0.2.0 world with `blobs` and `mqtt-port` imported),
/// read after the 0.1.0, 0.2.0 and 0.3.0 files whose interfaces it imports,
/// in that order.
const GUEST_SDK_WIT_FILE: &str = "processor-0.4.wit";
const GUEST_SDK_RESOLVE_WITH: &[&str] =
    &["processor.wit", "processor-0.2.wit", "processor-0.3.wit"];
const GUEST_SDK_WORLD: &str = "brenn:processor/processor@0.4.0";

/// The `path` list of the SDK's `generate!`, as written there: every
/// `resolve_with` file, then the world's own file.
fn guest_sdk_path_list() -> String {
    let files: Vec<String> = GUEST_SDK_RESOLVE_WITH
        .iter()
        .chain(core::iter::once(&GUEST_SDK_WIT_FILE))
        .map(|file| format!("\"../../wit/{file}\""))
        .collect();
    format!("path: [{}]", files.join(", "))
}

/// Liveness guard for the hard-coded Family B mapping above: the SDK's `generate!`
/// invocation must still name that file and world. If someone repoints or splits it,
/// every guest artifact would otherwise be silently compared against the wrong source
/// world — or, worse, against one it still happens to satisfy.
fn guest_sdk_world_is_processor(repo_root: &Path) {
    let sdk_bindings = repo_root
        .join("brenn-wasm")
        .join("components")
        .join("guest")
        .join("src")
        .join("bindings.rs");
    let content = std::fs::read_to_string(&sdk_bindings)
        .unwrap_or_else(|e| panic!("xtask check-wit: failed to read {sdk_bindings:?}: {e}"));
    for needle in [
        &format!("world: \"{GUEST_SDK_WORLD}\""),
        &guest_sdk_path_list(),
    ] {
        assert!(
            content.contains(needle.as_str()),
            "xtask check-wit: {sdk_bindings:?} no longer contains `{needle}`. Every Family B \
             artifact's world comes from this `generate!` invocation and the world-equivalence \
             gate hard-codes it; update `wit_source_for_crate` to match."
        );
    }
}

/// World-equivalence gate: assert the world embedded in the built artifact is still the
/// world the crate's WIT source declares.
///
/// An artifact conforms to its source world iff:
///
/// 1. **Imports are a subset with shape equality.** Every import the artifact carries
///    appears in the source world under the same name, and — for an imported interface —
///    every member it carries appears among that interface's source members with a
///    structurally identical shape. Omission is legal at both granularities, because
///    componentization elides at both: `brenn_replay.wasm` carries no
///    `brenn:replay/config` import at all, and `brenn_replay_fault_test.wasm` carries the
///    `store` import with only the `begin` function of the six-method resource the source
///    declares. Addition is not legal at either: an import or member nothing declared is
///    a host obligation no one agreed to.
/// 2. **Exports are equal.** The artifact's exports are exactly the source world's
///    exports, with structurally identical shapes, member for member. No omission — a
///    missing export breaks the host's call surface — and no addition, which is contract
///    noise an in-tree build gate has no reason to admit. Out-of-tree artifacts never pass
///    through this gate, so the strictness costs nothing external.
/// 3. **Comparison is structural**, over decoded `wit_parser` data (see `world_sig`),
///    never over printed WIT — so doc-stripping and item reordering, both of which the
///    encoder does, are invisible by construction rather than special-cased.
///
/// The source side is the hand-written WIT, which is what makes this gate see a
/// generator or encoder change that moves the guest-visible world: comparing generated
/// bindings against generated bindings cannot, because both sides move together.
///
/// Runs on every built artifact of both families — the two are generated by two different
/// wit-bindgen invocations (pinned CLI vs. the SDK's `generate!` macro), and the deployed
/// components are Family B, so covering only Family A would leave the shipped guests'
/// world unguarded. `wit_source_for_crate` supplies each family's source.
///
/// Fails closed on anything that does not decode as a component, mirroring `wasi_imports`.
fn check_world_equivalence(wit_source: &WitSource, artifact: &LoadedArtifact) -> bool {
    let source = source_world_signature(wit_source);
    let world_name = &wit_source.world;
    let wit_path = &wit_source.path;

    match world_conformance(artifact.world(), &source) {
        Ok(()) => true,
        Err(problems) => {
            let artifact_path = &artifact.path;
            eprintln!(
                "xtask check-wit [world-equivalence FAIL]: {artifact_path:?} no longer carries \
                 the world `{world_name}` declared by {wit_path:?}:"
            );
            for problem in &problems {
                eprintln!("  {problem}");
            }
            false
        }
    }
}

/// Parse the in-tree WIT source and reduce the named world to its signature.
///
/// Every failure here is a broken repo state, not a gate outcome: the WIT file is
/// hand-written, in-tree, and read by the build itself, so a parse error or a missing
/// world means something is wrong with the checkout rather than with an artifact.
fn source_world_signature(source: &WitSource) -> WorldSignature {
    let (wit_path, world_name) = (&source.path, source.world.as_str());
    let mut resolve = Resolve::new();
    for dep in &source.resolve_with {
        resolve.push_file(dep).unwrap_or_else(|e| {
            panic!("xtask check-wit: failed to parse WIT source {dep:?}: {e:?}")
        });
    }
    let pkg = resolve.push_file(wit_path).unwrap_or_else(|e| {
        panic!("xtask check-wit: failed to parse WIT source {wit_path:?}: {e:?}")
    });
    let world = resolve
        .select_world(&[pkg], Some(world_name))
        .unwrap_or_else(|e| {
            panic!("xtask check-wit: no world `{world_name}` in {wit_path:?}: {e:?}")
        });
    world_signature(&resolve, world)
}

/// Compare a component artifact's embedded world against a source world signature under
/// the conformance rules documented on `check_world_equivalence`. `Err` carries every
/// problem found, so one run names all of them rather than the first; bytes that never
/// decoded as a component are themselves the single problem, so the gate fails closed.
fn world_conformance(
    world: Result<&(Resolve, WorldId), &str>,
    source: &WorldSignature,
) -> Result<(), Vec<String>> {
    let (resolve, world_id) = world.map_err(|msg| vec![msg.to_string()])?;
    signatures_conform(source, &world_signature(resolve, *world_id))
}

/// The conformance rules themselves, over two already-computed signatures.
fn signatures_conform(
    source: &WorldSignature,
    artifact: &WorldSignature,
) -> Result<(), Vec<String>> {
    let mut problems = Vec::new();

    // Imports: subset with shape equality, at both item and interface-member granularity.
    for (name, shape) in &artifact.imports {
        match source.imports.get(name) {
            None => problems.push(format!(
                "artifact imports `{name}`, which the source world does not declare"
            )),
            Some(expected) => compare_item(
                &format!("import `{name}`"),
                expected,
                shape,
                MemberRule::Subset,
                &mut problems,
            ),
        }
    }

    // Exports: equal key sets with shape equality, members included.
    for (name, shape) in &artifact.exports {
        match source.exports.get(name) {
            None => problems.push(format!(
                "artifact exports `{name}`, which the source world does not declare"
            )),
            Some(expected) => compare_item(
                &format!("export `{name}`"),
                expected,
                shape,
                MemberRule::Equal,
                &mut problems,
            ),
        }
    }
    for name in source.exports.keys() {
        if !artifact.exports.contains_key(name) {
            problems.push(format!(
                "source world exports `{name}`, which the artifact does not carry"
            ));
        }
    }

    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems)
    }
}

/// Whether an interface's members must match exactly or may be a subset of the source's.
enum MemberRule {
    Subset,
    Equal,
}

/// Compare one artifact item against its source counterpart, appending every difference.
fn compare_item(
    what: &str,
    source: &ItemSignature,
    artifact: &ItemSignature,
    rule: MemberRule,
    problems: &mut Vec<String>,
) {
    match (source, artifact) {
        (ItemSignature::Interface(source_members), ItemSignature::Interface(artifact_members)) => {
            for (member, shape) in artifact_members {
                match source_members.get(member) {
                    None => problems.push(format!(
                        "{what} carries `{member}`, which the source interface does not declare"
                    )),
                    Some(expected) if expected != shape => problems.push(format!(
                        "{what} member `{member}` has a different shape:\n    \
                         source:   {expected}\n    artifact: {shape}"
                    )),
                    Some(_) => {}
                }
            }
            if let MemberRule::Equal = rule {
                for member in source_members.keys() {
                    if !artifact_members.contains_key(member) {
                        problems.push(format!(
                            "{what} does not carry `{member}`, which the source declares"
                        ));
                    }
                }
            }
        }
        (ItemSignature::Item(expected), ItemSignature::Item(shape)) if expected == shape => {}
        (expected, shape) => problems.push(format!(
            "{what} has a different shape:\n    source:   {}\n    artifact: {}",
            expected.describe(),
            shape.describe()
        )),
    }
}

/// Derive the WASM artifact filename for a crate directory.
/// Uses the Cargo.toml package name, converting hyphens to underscores and appending .wasm.
fn artifact_name_for(crate_dir: &Path) -> String {
    let cargo_toml = crate_dir.join("Cargo.toml");
    let content = std::fs::read_to_string(&cargo_toml)
        .unwrap_or_else(|e| panic!("xtask check-wit: failed to read {cargo_toml:?}: {e}"));
    let parsed: toml::Value = toml::from_str(&content)
        .unwrap_or_else(|e| panic!("xtask check-wit: failed to parse {cargo_toml:?}: {e}"));
    let name = parsed
        .get("package")
        .and_then(|p| p.get("name"))
        .and_then(|n| n.as_str())
        .unwrap_or_else(|| panic!("xtask check-wit: no package.name in {cargo_toml:?}"));
    format!("{}.wasm", name.replace('-', "_"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    /// Happy path: `wit_path_for_crate` correctly parses the WIT path and derives
    /// the world name from the filename stem.
    #[test]
    fn wit_path_for_crate_happy_path() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let root = tmp.path();

        // Create a minimal WIT file so canonicalize() succeeds.
        let wit_dir = root.join("wit");
        fs::create_dir_all(&wit_dir).unwrap();
        let wit_file = wit_dir.join("processor.wit");
        fs::write(&wit_file, "package example:processor;\nworld processor {}").unwrap();

        // Write a Cargo.toml with [package.metadata.component.target] path pointing to the WIT file.
        // The path is relative to the crate dir (root in this test).
        fs::write(
            root.join("Cargo.toml"),
            r#"[package]
name = "my-processor"
version = "0.1.0"
edition = "2021"

[package.metadata.component.target]
path = "wit/processor.wit"
"#,
        )
        .unwrap();

        let source = wit_path_for_crate(root);

        assert_eq!(
            source.path,
            wit_file.canonicalize().unwrap(),
            "returned path should be the canonical path of the WIT file"
        );
        assert_eq!(
            source.world, "processor",
            "world name should be derived from WIT filename stem"
        );
        assert!(
            source.resolve_with.is_empty(),
            "with no resolve_with key the file is read alone"
        );
    }

    /// The `world` and `resolve_with` keys name a world declared in a second
    /// file that imports the first, and the source signature resolves it.
    #[test]
    fn wit_path_for_crate_reads_a_two_file_world() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let root = tmp.path();
        let wit_dir = root.join("wit");
        fs::create_dir_all(&wit_dir).unwrap();
        let base = wit_dir.join("base.wit");
        fs::write(
            &base,
            "package example:base@0.1.0;\ninterface log { log: func(m: string); }\n\
             world base { import log; }",
        )
        .unwrap();
        let next = wit_dir.join("next.wit");
        fs::write(
            &next,
            "package example:base@0.2.0;\ninterface bus { record body { bytes: list<u8> } }\n\
             world base { use bus.{body}; import example:base/log@0.1.0; \
             export receive: func(b: body); }",
        )
        .unwrap();
        fs::write(
            root.join("Cargo.toml"),
            r#"[package]
name = "two-file"
version = "0.1.0"
edition = "2021"

[package.metadata.component.target]
path = "wit/next.wit"
world = "example:base/base@0.2.0"
resolve_with = ["wit/base.wit"]
"#,
        )
        .unwrap();

        let source = wit_path_for_crate(root);
        assert_eq!(source.path, next.canonicalize().unwrap());
        assert_eq!(source.resolve_with, vec![base.canonicalize().unwrap()]);
        assert_eq!(source.world, "example:base/base@0.2.0");

        let signature = source_world_signature(&source);
        assert!(
            signature.imports.contains_key("example:base/log@0.1.0")
                && signature.exports.contains_key("receive"),
            "the 0.2.0 world imports the 0.1.0 interface and exports receive: {signature:?}"
        );
    }

    /// `wit_path_for_crate` must panic when the Cargo.toml lacks
    /// `[package.metadata.component.target] path`.
    #[test]
    #[should_panic(expected = "no package.metadata.component.target.path")]
    fn wit_path_for_crate_missing_metadata_panics() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let root = tmp.path();

        // Cargo.toml with no component metadata at all.
        fs::write(
            root.join("Cargo.toml"),
            r#"[package]
name = "no-wit-metadata"
version = "0.1.0"
edition = "2021"
"#,
        )
        .unwrap();

        wit_path_for_crate(root);
    }

    // Component-model text fixtures, assembled to binary at test time via `wat`.
    // No committed .wasm binaries; hermetic (no wasm-tools on PATH).
    const WASI_COMPONENT: &str = r#"(component (import "wasi:cli/environment@0.2.0" (instance)))"#;
    const CLEAN_COMPONENT: &str = r#"(component (import "brenn:x/y@0.1.0" (instance)))"#;
    const EMPTY_COMPONENT: &str = r#"(component)"#;
    const CORE_MODULE: &str = r#"(module)"#;
    const CORE_MODULE_WASI: &str = r#"(module (import "wasi_snapshot_preview1" "fd_write" (func (param i32 i32 i32 i32) (result i32))))"#;
    // Namespace that shares the `wasi` prefix but is not exactly `wasi`: must NOT be flagged
    // (guards the exact-match contract against a loosening to `starts_with`/`contains`).
    const WASI_LIKE_COMPONENT: &str = r#"(component (import "wasi-like:x/y@0.1.0" (instance)))"#;
    // Two distinct wasi imports: exercises the offender loop past its first hit plus the
    // sort/dedup step with more than one element.
    const TWO_WASI_COMPONENT: &str = r#"(component (import "wasi:cli/environment@0.2.0" (instance)) (import "wasi:clocks/wall-clock@0.2.0" (instance)))"#;
    // Valid component whose import is an ID-form function (not an instance): wit-parser's
    // decoder hits `unreachable!()` on this shape, which `wasi_imports` must contain as Err.
    const WASI_FUNC_COMPONENT: &str = r#"(component (import "wasi:x/y@0.2.0" (func)))"#;

    fn assemble(text: &str) -> Vec<u8> {
        wat::parse_str(text).expect("fixture assembles")
    }

    /// Decode then scan — the pairing `check_wasi_free` performs — so byte-level
    /// fixtures still exercise both the decode failure modes and the import scan.
    fn wasi_imports_of(bytes: &[u8]) -> Result<Vec<String>, String> {
        let (resolve, world_id) = decode_component_world(bytes)?;
        Ok(wasi_imports(&resolve, world_id))
    }

    /// Decode then compare — the pairing `check_world_equivalence` performs.
    fn world_conformance_of(bytes: &[u8], source: &WorldSignature) -> Result<(), Vec<String>> {
        let decoded = decode_component_world(bytes);
        world_conformance(decoded.as_ref().map_err(String::as_str), source)
    }

    #[test]
    fn wasi_imports_flags_wasi_package() {
        let offenders = wasi_imports_of(&assemble(WASI_COMPONENT)).expect("decodes");
        assert_eq!(offenders.len(), 1, "exactly one wasi import: {offenders:?}");
        assert!(
            offenders[0].contains("wasi:cli/environment"),
            "offender names the wasi interface: {offenders:?}"
        );
    }

    #[test]
    fn wasi_imports_clean_package_is_empty() {
        let offenders = wasi_imports_of(&assemble(CLEAN_COMPONENT)).expect("decodes");
        assert!(offenders.is_empty(), "no wasi imports: {offenders:?}");
    }

    #[test]
    fn wasi_imports_wasi_like_namespace_not_flagged() {
        // Exact-match contract: `wasi-like` shares the prefix but is not `wasi`.
        let offenders = wasi_imports_of(&assemble(WASI_LIKE_COMPONENT)).expect("decodes");
        assert!(
            offenders.is_empty(),
            "wasi-prefixed but non-wasi namespace must not be flagged: {offenders:?}"
        );
    }

    #[test]
    fn wasi_imports_reports_all_distinct_wasi_imports() {
        let offenders = wasi_imports_of(&assemble(TWO_WASI_COMPONENT)).expect("decodes");
        assert_eq!(
            offenders.len(),
            2,
            "both wasi imports reported: {offenders:?}"
        );
        assert!(
            offenders.iter().any(|o| o.contains("wasi:cli/environment")),
            "first wasi import present: {offenders:?}"
        );
        assert!(
            offenders
                .iter()
                .any(|o| o.contains("wasi:clocks/wall-clock")),
            "second wasi import present: {offenders:?}"
        );
        // Sorted output is deterministic for stable CI reporting.
        let mut sorted = offenders.clone();
        sorted.sort();
        assert_eq!(
            offenders, sorted,
            "offenders returned sorted: {offenders:?}"
        );
    }

    #[test]
    fn wasi_imports_wit_package_is_err() {
        // A WIT-package-encoded binary has a component header (so it passes the encoding
        // pre-check) but decodes to `DecodedWasm::WitPackage`, not a component. It must
        // fail the gate rather than pass vacuously. Built via `wit_component::encode`
        // since `wat` only assembles components/core modules, not WIT packages.
        let mut resolve = Resolve::new();
        let pkg = resolve
            .push_str("test.wit", "package a:b@0.1.0;\ninterface i {}\n")
            .expect("parse wit");
        let bytes = wit_component::encode(&resolve, pkg).expect("encode wit package");
        assert!(
            wasi_imports_of(&bytes).is_err(),
            "a WIT-package encoding must be rejected, not decoded as an empty component"
        );
    }

    #[test]
    fn wasi_imports_contains_decoder_panic() {
        // An ID-form function import makes wit-parser's decoder panic; `wasi_imports`
        // must convert that to a fail-closed Err rather than aborting the sweep.
        assert!(
            wasi_imports_of(&assemble(WASI_FUNC_COMPONENT)).is_err(),
            "a decoder panic must be contained as Err"
        );
    }

    #[test]
    fn wasi_imports_empty_component_is_empty() {
        let offenders = wasi_imports_of(&assemble(EMPTY_COMPONENT)).expect("decodes");
        assert!(offenders.is_empty(), "no imports: {offenders:?}");
    }

    #[test]
    fn wasi_imports_garbage_is_err() {
        assert!(wasi_imports_of(b"not a wasm binary at all").is_err());
    }

    #[test]
    fn wasi_imports_core_module_is_err() {
        // decode() alone accepts a core module and synthesizes an empty world; the
        // encoding pre-check must reject it so the gate fails closed.
        assert!(
            wasi_imports_of(&assemble(CORE_MODULE)).is_err(),
            "core module must be rejected, not pass vacuously"
        );
    }

    #[test]
    fn wasi_imports_core_module_with_wasi_is_err() {
        // The fail-open case the pre-check exists to close: a core module importing
        // wasi_snapshot_preview1 must never read as Ok(empty).
        assert!(
            wasi_imports_of(&assemble(CORE_MODULE_WASI)).is_err(),
            "core wasm importing wasi preview1 must be rejected"
        );
    }

    /// Build a temp crate dir (Cargo.toml with package.name) and an artifact dir
    /// containing `<name>.wasm` with the given bytes. Returns the `TempDir`; the crate
    /// dir is `<tmp>/crate` and the artifact dir is `<tmp>/artifacts`. The caller keeps
    /// the `TempDir` alive.
    fn temp_crate_with_artifact(name: &str, artifact_bytes: &[u8]) -> tempfile::TempDir {
        let tmp = tempfile::tempdir().expect("tempdir");
        let root = tmp.path();
        let crate_dir = root.join("crate");
        let artifact_dir = root.join("artifacts");
        fs::create_dir_all(&crate_dir).unwrap();
        fs::create_dir_all(&artifact_dir).unwrap();
        fs::write(
            crate_dir.join("Cargo.toml"),
            format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"),
        )
        .unwrap();
        let artifact_name = format!("{}.wasm", name.replace('-', "_"));
        fs::write(artifact_dir.join(artifact_name), artifact_bytes).unwrap();
        tmp
    }

    #[test]
    fn check_wasi_free_fails_on_wasi_artifact() {
        let tmp = temp_crate_with_artifact("wasi-comp", &assemble(WASI_COMPONENT));
        assert!(!check_wasi_free(&LoadedArtifact::load(
            &tmp.path().join("crate"),
            &tmp.path().join("artifacts")
        )));
    }

    #[test]
    fn check_wasi_free_passes_on_clean_artifact() {
        let tmp = temp_crate_with_artifact("clean-comp", &assemble(CLEAN_COMPONENT));
        assert!(check_wasi_free(&LoadedArtifact::load(
            &tmp.path().join("crate"),
            &tmp.path().join("artifacts")
        )));
    }

    #[test]
    #[should_panic(expected = "not found")]
    fn loading_an_absent_artifact_panics() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let root = tmp.path();
        let crate_dir = root.join("crate");
        fs::create_dir_all(&crate_dir).unwrap();
        fs::write(
            crate_dir.join("Cargo.toml"),
            "[package]\nname = \"absent-comp\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        )
        .unwrap();
        // artifacts dir exists but contains no matching .wasm.
        let artifact_dir = root.join("artifacts");
        fs::create_dir_all(&artifact_dir).unwrap();
        LoadedArtifact::load(&crate_dir, &artifact_dir);
    }

    /// A repo root carrying the files the Family B mapping reads: the SDK's
    /// `generate!` invocation and the WIT files it names.
    fn temp_repo_with_guest_sdk(generate_invocation: &str) -> tempfile::TempDir {
        let tmp = tempfile::tempdir().expect("tempdir");
        let root = tmp.path();
        let wit_dir = root.join("brenn-wasm").join("wit");
        let sdk_src = root
            .join("brenn-wasm")
            .join("components")
            .join("guest")
            .join("src");
        fs::create_dir_all(&wit_dir).unwrap();
        fs::create_dir_all(&sdk_src).unwrap();
        fs::write(
            wit_dir.join("processor.wit"),
            "package test:processor@0.1.0;\nworld processor {}\n",
        )
        .unwrap();
        fs::write(
            wit_dir.join("processor-0.2.wit"),
            "package test:processor@0.2.0;\nworld processor {}\n",
        )
        .unwrap();
        fs::write(
            wit_dir.join("processor-0.3.wit"),
            "package test:processor@0.3.0;\nworld processor {}\n",
        )
        .unwrap();
        fs::write(
            wit_dir.join("processor-0.4.wit"),
            "package test:processor@0.4.0;\nworld processor {}\n",
        )
        .unwrap();
        fs::write(sdk_src.join("bindings.rs"), generate_invocation).unwrap();
        tmp
    }

    const REAL_SDK_GENERATE: &str = "wit_bindgen::generate!({\n    \
         world: \"brenn:processor/processor@0.4.0\",\n    \
         path: [\"../../wit/processor.wit\", \"../../wit/processor-0.2.wit\", \
         \"../../wit/processor-0.3.wit\", \"../../wit/processor-0.4.wit\"],\n});\n";

    /// Family B crates carry no WIT path in Cargo metadata, so the mapping is the SDK's
    /// own world — the same file and world for every guest crate.
    #[test]
    fn wit_source_for_crate_maps_guest_crates_to_the_sdk_world() {
        let tmp = temp_repo_with_guest_sdk(REAL_SDK_GENERATE);
        let root = tmp.path();
        // The crate dir is never consulted for a guest crate; pass the repo root itself.
        let source = wit_source_for_crate(&Family::Guest, root, root);
        let wit = |file: &str| {
            root.join("brenn-wasm")
                .join("wit")
                .join(file)
                .canonicalize()
                .unwrap()
        };
        assert_eq!(source.path, wit("processor-0.4.wit"));
        assert_eq!(source.world, "brenn:processor/processor@0.4.0");
        assert_eq!(
            source.resolve_with,
            vec![
                wit("processor.wit"),
                wit("processor-0.2.wit"),
                wit("processor-0.3.wit")
            ]
        );
    }

    /// The liveness guard on that hard-coded mapping: an SDK repointed at another world
    /// or file must stop the gate rather than silently compare guest artifacts against a
    /// world nothing generates them from.
    #[test]
    #[should_panic(expected = "no longer contains")]
    fn wit_source_for_crate_panics_when_the_guest_sdk_repoints() {
        let tmp = temp_repo_with_guest_sdk(
            "wit_bindgen::generate!({\n    world: \"something-else\",\n    \
             path: [\"../../wit/processor.wit\", \"../../wit/processor-0.2.wit\", \
             \"../../wit/processor-0.3.wit\", \"../../wit/processor-0.4.wit\"],\n});\n",
        );
        wit_source_for_crate(&Family::Guest, tmp.path(), tmp.path());
    }

    /// The guard reads the whole path list: an SDK that drops a file from it is
    /// repointed as surely as one naming another world.
    #[test]
    #[should_panic(expected = "no longer contains")]
    fn wit_source_for_crate_panics_when_the_guest_sdk_drops_a_file() {
        let tmp = temp_repo_with_guest_sdk(
            "wit_bindgen::generate!({\n    world: \"brenn:processor/processor@0.4.0\",\n    \
             path: [\"../../wit/processor.wit\", \"../../wit/processor-0.2.wit\", \
             \"../../wit/processor-0.4.wit\"],\n});\n",
        );
        wit_source_for_crate(&Family::Guest, tmp.path(), tmp.path());
    }

    /// Write a crate dir containing just a Cargo.toml with the given contents.
    fn temp_crate_with_cargo(cargo_toml: &str) -> tempfile::TempDir {
        let tmp = tempfile::tempdir().expect("tempdir");
        fs::write(tmp.path().join("Cargo.toml"), cargo_toml).unwrap();
        tmp
    }

    /// The hyphen→underscore transform is applied to the package name.
    #[test]
    fn artifact_name_for_transforms_hyphens() {
        let tmp = temp_crate_with_cargo(
            "[package]\nname = \"my-cool-crate\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        );
        assert_eq!(artifact_name_for(tmp.path()), "my_cool_crate.wasm");
    }

    #[test]
    #[should_panic(expected = "xtask check-wit: failed to read")]
    fn artifact_name_for_missing_cargo_panics() {
        // Empty crate dir: no Cargo.toml at all.
        let tmp = tempfile::tempdir().expect("tempdir");
        artifact_name_for(tmp.path());
    }

    #[test]
    #[should_panic(expected = "xtask check-wit: failed to parse")]
    fn artifact_name_for_malformed_toml_panics() {
        let tmp = temp_crate_with_cargo("not = = valid [[[");
        artifact_name_for(tmp.path());
    }

    #[test]
    #[should_panic(expected = "no package.name in")]
    fn artifact_name_for_missing_name_panics() {
        // Valid TOML, but no [package] name.
        let tmp = temp_crate_with_cargo("[other]\nkey = \"value\"\n");
        artifact_name_for(tmp.path());
    }
    // World-equivalence fixtures. The "artifact side" of these tests is a WIT text too:
    // what the gate compares is two decoded worlds, and a mutated WIT is exactly how a
    // moved guest-visible world presents. The real artifacts are exercised by the live
    // sweep in every `make check`.
    const SOURCE_WIT: &str = r#"
package test:app@0.1.0;

interface types {
    record item { id: u32, label: string }
    variant fault { bad-input(string), refused }
}

interface store {
    resource handle {
        read: func(key: string) -> option<string>;
        write: func(key: string, value: string);
    }
    open: func() -> handle;
}

interface config {
    get: func(key: string) -> option<string>;
}

world app {
    use types.{item, fault};
    import store;
    import config;
    export accept: func(i: item) -> result<_, fault>;
}
"#;

    /// Parse one WIT text and reduce the named world to its signature.
    fn signature_of(wit: &str, world: &str) -> WorldSignature {
        let mut resolve = Resolve::new();
        let pkg = resolve.push_str("fixture.wit", wit).expect("parse wit");
        let id = resolve
            .select_world(&[pkg], Some(world))
            .expect("select world");
        world_signature(&resolve, id)
    }

    /// Conformance of a mutated "artifact" world against the unmutated source.
    fn conformance(artifact_wit: &str) -> Result<(), Vec<String>> {
        conformance_of(SOURCE_WIT, artifact_wit)
    }

    /// Conformance of one WIT text's `app` world against another's.
    fn conformance_of(source_wit: &str, artifact_wit: &str) -> Result<(), Vec<String>> {
        signatures_conform(
            &signature_of(source_wit, "app"),
            &signature_of(artifact_wit, "app"),
        )
    }

    /// A world that *exports* an interface. Neither in-tree world does today (both export
    /// a bare func), so without this fixture the export rule's member-equality arm — the
    /// strictness the gate's doc comment advertises — is never entered by any test.
    const EXPORTING_WIT: &str = r#"package test:iface@0.1.0;

interface ops {
    ping: func();
    pong: func(n: u32) -> u32;
}

world app {
    export ops;
}
"#;

    /// The unmutated pair conforms — the "passes today" direction.
    #[test]
    fn world_conformance_accepts_the_unmutated_world() {
        assert_eq!(conformance(SOURCE_WIT), Ok(()));
    }

    /// Whole-import elision is legal: `brenn_replay.wasm` really does drop a declared
    /// import it never calls.
    #[test]
    fn world_conformance_accepts_an_elided_import() {
        let elided = SOURCE_WIT.replace("    import config;\n", "");
        assert_ne!(elided, SOURCE_WIT, "the fixture edit applied");
        assert_eq!(conformance(&elided), Ok(()));
    }

    /// Member-level elision is legal too, and is what the in-tree artifacts actually do:
    /// an imported interface arrives carrying only the members the guest reaches.
    #[test]
    fn world_conformance_accepts_an_elided_interface_member() {
        let elided = SOURCE_WIT.replace("        write: func(key: string, value: string);\n", "");
        assert_ne!(elided, SOURCE_WIT, "the fixture edit applied");
        assert_eq!(conformance(&elided), Ok(()));
    }

    /// An import the source world does not declare is an unagreed host obligation.
    #[test]
    fn world_conformance_rejects_an_added_import() {
        let added = SOURCE_WIT.replace(
            "world app {",
            "interface extra { ping: func(); }\n\nworld app {\n    import extra;",
        );
        let problems = conformance(&added).expect_err("added import must fail");
        assert!(
            problems.iter().any(|p| p.contains("test:app/extra@0.1.0")),
            "{problems:?}"
        );
    }

    /// A renamed function inside an imported interface: the artifact carries a member the
    /// source interface does not declare. This is the generator-drift class the whole gate
    /// exists for.
    #[test]
    fn world_conformance_rejects_a_renamed_import_function() {
        let renamed = SOURCE_WIT.replace(
            "    open: func() -> handle;",
            "    open-store: func() -> handle;",
        );
        let problems = conformance(&renamed).expect_err("renamed import fn must fail");
        assert!(
            problems
                .iter()
                .any(|p| p.contains("func open-store") && p.contains("does not declare")),
            "{problems:?}"
        );
    }

    /// A changed member shape is caught even though the name is untouched.
    #[test]
    fn world_conformance_rejects_a_changed_member_shape() {
        let widened = SOURCE_WIT.replace(
            "record item { id: u32, label: string }",
            "record item { id: u64, label: string }",
        );
        let problems = conformance(&widened).expect_err("changed shape must fail");
        assert!(
            problems.iter().any(|p| p.contains("different shape")),
            "{problems:?}"
        );
    }

    /// Exports may not be omitted: a missing one breaks the host's call surface.
    #[test]
    fn world_conformance_rejects_a_removed_export() {
        let removed = SOURCE_WIT.replace(
            "    export accept: func(i: item) -> result<_, fault>;\n",
            "",
        );
        assert_ne!(removed, SOURCE_WIT, "the fixture edit applied");
        let problems = conformance(&removed).expect_err("removed export must fail");
        assert!(
            problems
                .iter()
                .any(|p| p.contains("`accept`") && p.contains("does not carry")),
            "{problems:?}"
        );
    }

    /// Exports may not be added either.
    #[test]
    fn world_conformance_rejects_an_added_export() {
        let added = SOURCE_WIT.replace(
            "    export accept:",
            "    export extra-hook: func();\n    export accept:",
        );
        let problems = conformance(&added).expect_err("added export must fail");
        assert!(
            problems.iter().any(|p| p.contains("`extra-hook`")),
            "{problems:?}"
        );
    }

    /// A changed export signature is caught.
    #[test]
    fn world_conformance_rejects_a_changed_export_signature() {
        let changed = SOURCE_WIT.replace(
            "export accept: func(i: item) -> result<_, fault>;",
            "export accept: func(i: item) -> result<u32, fault>;",
        );
        let problems = conformance(&changed).expect_err("changed export must fail");
        assert!(
            problems
                .iter()
                .any(|p| p.contains("export `accept`") && p.contains("different shape")),
            "{problems:?}"
        );
    }

    /// An exported interface conforms to itself — the guard that the three mutation tests
    /// below fail for their mutation and not for the fixture's shape.
    #[test]
    fn world_conformance_accepts_the_unmutated_exported_interface() {
        assert_eq!(conformance_of(EXPORTING_WIT, EXPORTING_WIT), Ok(()));
    }

    /// Export members may not be elided, unlike import members: the host calls every one.
    #[test]
    fn world_conformance_rejects_an_elided_export_interface_member() {
        let elided = EXPORTING_WIT.replace("    pong: func(n: u32) -> u32;\n", "");
        assert_ne!(elided, EXPORTING_WIT, "the fixture edit applied");
        let problems =
            conformance_of(EXPORTING_WIT, &elided).expect_err("elided export member must fail");
        assert!(
            problems
                .iter()
                .any(|p| p.contains("func pong") && p.contains("does not carry")),
            "{problems:?}"
        );
    }

    /// Nor added: an export nothing declared is contract noise, same as at item level.
    #[test]
    fn world_conformance_rejects_an_added_export_interface_member() {
        let added =
            EXPORTING_WIT.replace("    ping: func();", "    ping: func();\n    peek: func();");
        assert_ne!(added, EXPORTING_WIT, "the fixture edit applied");
        let problems =
            conformance_of(EXPORTING_WIT, &added).expect_err("added export member must fail");
        assert!(
            problems
                .iter()
                .any(|p| p.contains("func peek") && p.contains("does not declare")),
            "{problems:?}"
        );
    }

    /// A reshaped export member is caught even though the member set is unchanged — the
    /// case a transposed `MemberRule` would still catch, so it is asserted separately
    /// from the two above.
    #[test]
    fn world_conformance_rejects_a_changed_export_interface_member_shape() {
        let widened =
            EXPORTING_WIT.replace("pong: func(n: u32) -> u32;", "pong: func(n: u64) -> u32;");
        assert_ne!(widened, EXPORTING_WIT, "the fixture edit applied");
        let problems =
            conformance_of(EXPORTING_WIT, &widened).expect_err("changed export member must fail");
        assert!(
            problems.iter().any(|p| p.contains("different shape")),
            "{problems:?}"
        );
    }

    /// Fail closed on bytes that are not a component: a core module, a WIT package, a
    /// binary the decoder panics on, and garbage all fail rather than comparing an empty
    /// world against the source.
    #[test]
    fn world_conformance_fails_closed_on_non_components() {
        let source = signature_of(SOURCE_WIT, "app");
        // A WIT-package encoding carries a component header, so it passes the encoding
        // pre-check and is rejected only by the decode branch. `wat` cannot assemble one.
        let mut resolve = Resolve::new();
        let pkg = resolve
            .push_str("test.wit", "package a:b@0.1.0;\ninterface i {}\n")
            .expect("parse wit");
        let wit_package = wit_component::encode(&resolve, pkg).expect("encode wit package");
        for (label, bytes) in [
            ("core module", assemble(CORE_MODULE)),
            ("wit package", wit_package),
            ("decoder panic", assemble(WASI_FUNC_COMPONENT)),
            ("garbage", b"not a wasm binary at all".to_vec()),
        ] {
            assert!(
                world_conformance_of(&bytes, &source).is_err(),
                "{label} must fail the gate closed"
            );
        }
    }

    /// An actual component binary whose world is empty still fails: the source world's
    /// export is missing. This is the decode path end to end, not just the rule table.
    #[test]
    fn world_conformance_rejects_a_component_without_the_export() {
        let source = signature_of(SOURCE_WIT, "app");
        let problems = world_conformance_of(&assemble(EMPTY_COMPONENT), &source)
            .expect_err("an export-less component must fail");
        assert!(
            problems.iter().any(|p| p.contains("`accept`")),
            "{problems:?}"
        );
    }
}
