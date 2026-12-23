//! The resolver: from a root document to a [`ResolvedConfig`].
//!
//! Five passes, in a fixed order, all pure — state is threaded, never global:
//!
//! 1. **Load** — follow `use` statements from the root file, parsing each module
//!    once. A missing module, an import cycle or any parse failure ends the
//!    compile here: resolution needs every model present.
//! 2. **Index** — per file, the top-level symbol table, then imports applied
//!    into it. No shadowing anywhere: a name means one thing in a file, and a
//!    collision is a two-site error.
//! 3. **Constants** — constants are leaves, so they resolve before anything can
//!    reference them. Escapes decode here.
//! 4. **Expand** — instantiate classes and assemblies.
//! 5. **Check** — everything that needs the expanded whole.
//!
//! Diagnostics accumulate rather than stopping at the first: independent errors
//! in one document are all reported.

use brenn_envelope::ChannelScheme;
use brenn_envelope::addressing::{
    CORE_VIRTUAL_TOOL_NAME_REFUSAL, CORE_VIRTUAL_TOOL_NAMES, PROVIDER_CONCURRENCY_CEILING,
    PROVIDER_CONCURRENCY_REFUSAL, TOOL_REQUEST_INPUT_PORT, TOOL_RESULT_INPUT_PORT,
    is_unreserved_name,
};
use brenn_envelope::fuel::FuelFigure;
use brenn_envelope::grants::ComponentGrant;
use brenn_envelope::port_parameters::MAX_PORT_PARAMETERS;
use brenn_envelope::tool_schema::{
    ATTACHMENTS_ARGUMENT, INPUT_SCHEMA_SHAPE_REFUSAL, check_input_schema,
    declares_attachments_argument,
};

use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::Hash;
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::rc::Rc;

use fltk_cst_core::Span;
use fltk_serde_core::Spanned;

use crate::derived::DerivedConfig;
use crate::diag::{Diagnostic, check_unique, duplicate_statement, or_list, two_site};
use crate::model::{
    AclStmt, AgentBlock, AgentClass, Arg, ArgList, AssemblyDef, AssemblyItem,
    AttachmentTargetAttrs, Attr, AttrBlock, AttrMap, Binding as BindStmt, CallBinding, ChanAddr,
    ChanRef, ChannelAttrs, ChannelDef, ClassBlock, ComponentClass, ConstDef, FStrPart, File,
    GrantStmt, InTail, InlineTable, InstBody, IntOrWord, IoTail, Item, LinkStmt, MapDepths,
    MapValues, Matcher, MatcherVal, McpServerStmt, MountDef, MountStmt, MountTail, NamedAttrDef,
    NewStmt, OpenAttrs, OutTail, Param, ParamList, PathRef, PathSeg, PortDir as DeclDir,
    PrincipalDef, ProvideAttrs, RateLimitAttrs, SectionNode, StrLike, StrLit, StrPart,
    SubscribeStmt, SubscribeTail, SurfaceDef, SurfaceExt, ToolBlock, TypedBlock, UNBOUNDED,
    UseStmt, UuidPin, Value, WordList,
};
use crate::resolved::scheme::{spellable_list, split_spellable};
use crate::resolved::{
    Abi, ChanId, ClassRef, HandlePath, LinkId, MatcherKind, McpId, PortDir, RAcl, RAgent,
    RAttachmentTarget, RBinding, RCall, RChanRef, RChannel, RComponentInst, RConsumer,
    RContextHandoff, RContribution, RFuel, RGrant, RHooks, RLink, RMatcher, RMatcherVal, RMcp,
    RMount, RNamed, RPin, RPort, RPrincipal, RProvidedTool, RRateLimit, RRemote, RRepoMount,
    RSection, RStamp, RSubscribe, RSurface, RSurfaceExt, RTail, RToolGrant, RTuning, RVal, RValue,
    RWebhook, RWebhookBlock, RWordList, ResolvedConfig, StampId, StampOrigin, str_value,
};
use crate::roots::{RootList, RootSource, scan_roots};
use crate::source::SourceFile;

/// The module key of the root file: the crate root has no path to name it by.
const ROOT_KEY: &str = "";

/// The extension a module file takes.
const MODULE_EXT: &str = "brenn";

/// What leads a packaged module's key, and the sigil that spells it in source.
///
/// A tree module key is `::`-joined path segments, and the grammar admits no
/// `@` in a name, so no tree import can ever produce a key in this namespace.
const PKG_SIGIL: &str = "@";

/// What leads a mounted root's module key.
///
/// A config-carrying mount's tree is loaded under keys of its own so that two
/// mounts each holding `helpers.brenn` are two modules. The grammar admits no
/// `:` in a name, so no tree import and no packaged import can produce a key in
/// this namespace.
pub(crate) const MOUNT_SIGIL: &str = "mount:";

/// The module key of a mounted root's entry file.
fn mount_key(mount: &str) -> String {
    format!("{MOUNT_SIGIL}{mount}")
}

/// The mounted root a module key belongs to, and the tree path within it.
///
/// `mount:automations` is the entry, whose path is empty; `mount:automations::a`
/// is the tree module `a` of that root.
fn mount_of(key: &str) -> Option<(&str, &str)> {
    let rest = key.strip_prefix(MOUNT_SIGIL)?;
    Some(match rest.split_once("::") {
        Some((mount, path)) => (mount, path),
        None => (rest, ""),
    })
}

/// Whether a key names a file of some mounted root's tree.
fn is_mounted(key: &str) -> bool {
    key.starts_with(MOUNT_SIGIL)
}

/// The module key and display place for a config-carrying mount's file.
///
/// `module` is empty for the entry file. This is the single definition of the
/// mount-key namespace; callers must not build `mount:<name>::…` by hand.
pub fn mounted_module(mount: &str, module: &str) -> (String, PathBuf) {
    let entry = mount_key(mount);
    let key = match module.is_empty() {
        true => entry,
        false => tree_key(&entry, module),
    };
    let place = Loader::place(&key, Path::new(""));
    (key, place)
}

/// A tree import written in `key`, as the key it resolves to.
///
/// A tree path is relative to the authority root it was written in, so a `use`
/// in a fragment reaches the fragment's own tree and never the deployment's.
fn tree_key(key: &str, module: &str) -> String {
    match mount_of(key) {
        Some((mount, _)) => format!("{MOUNT_SIGIL}{mount}::{module}"),
        None => module.to_string(),
    }
}

/// What a compile reads and nothing else: the root document and the module
/// roots its packaged imports resolve against.
///
/// Built once where the document is named — the CLI, a check tool, a test —
/// and passed down by reference. The root's directory is the tree root:
/// `use wiring::deskbar;` reads `<root_dir>/wiring/deskbar.brenn`. Each module
/// root is a flat directory: `use @deskbar::*;` reads `<module_root>/deskbar.brenn`
/// in exactly one of them. A document with no packaged import is unaffected by
/// the list, but every root named is still checked for what it claims to be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocumentInputs {
    pub root: PathBuf,
    pub module_roots: RootList,
    /// The config-carrying mounts whose `config/` trees are part of this
    /// document. Each is loaded, not searched; empty for every document that
    /// is not a deployment read off a host's mounts.
    pub mounted: Vec<MountedRoot>,
    /// Which vocabulary this document is being read as.
    pub role: DocumentRole,
}

/// One config-carrying mount, as a compile input.
///
/// A mount whose `config/` tree the document reads: its entry `main.brenn` is
/// compiled as part of the deployment, under the ceiling of the principal the
/// mounts document declared it `under`. Unlike a module root, it is not
/// searched — it is loaded.
///
/// The two spans are the mounts document's, and they are what a refusal about
/// the ceiling cites: the line naming the mount, and the `under` clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountedRoot {
    /// The mount's name, which is the namespace its config declares under.
    pub mount: String,
    /// `<canonical mount path>/config`.
    pub dir: PathBuf,
    /// The principal the mount is under, as written.
    pub under: String,
    /// Where the mount's name was written.
    pub span: Span,
    /// Where the `under` clause was written.
    pub under_span: Span,
}

/// One config-carrying mount named by a flag rather than by a mounts document.
///
/// `--mounted NAME=PRINCIPAL=DIR` is the workstation form: it certifies a root
/// against the ceilings its host's mounts document names, with the fragment
/// itself absent or supplied directly. A flag carries no document, and every
/// refusal a mounted root can draw is positioned on one of its two spans —
/// [`Diagnostic::at`] panics on a span with no filename — so the tool gives the
/// flag one. The `mount` line the flag means is rendered, parsed under the
/// flag's own text as its filename, and its spans are what a refusal cites.
///
/// The parse is also the whole grammar check on `NAME` and `PRINCIPAL`: a name
/// the grammar does not admit, or a `::`-bearing ceiling, is refused here
/// rather than by a second validator that would have to agree with it.
///
/// The rendered `path` is a placeholder and is never read. `DIR` is the config
/// root itself — the directory holding `main.brenn` — the way `--modules DIR`
/// names a module root directly; the `/config` join belongs to the mounts
/// document's own builder, where `path` is a *mount* root.
pub fn mounted_flag(flag: &str) -> Result<MountedRoot, String> {
    let filename = format!("--mounted {flag}");
    let mut parts = flag.splitn(3, '=');
    let (Some(mount), Some(under), Some(dir)) = (parts.next(), parts.next(), parts.next()) else {
        return Err(format!(
            "{filename}: a mounted root is spelled NAME=PRINCIPAL=DIR — the mount's name, \
             the principal its config runs under, and the directory holding its \
             `main.{MODULE_EXT}`"
        ));
    };
    let text = format!("mount {mount} under {under} {{\n    path = \"/m\";\n}}\n");
    let file = crate::parse_str(&text, &filename).map_err(|error| error.to_string())?;
    // One item, and it is the one that was rendered: a `NAME` carrying its own
    // braces would otherwise parse as a second declaration nobody wrote.
    let one = match file.items.len() {
        1 => file.items.first().expect("one item"),
        _ => return Err(format!("{filename}: this is not one mount declaration")),
    };
    let Item::Mount(def) = one.value() else {
        return Err(format!("{filename}: this is not a mount declaration"));
    };
    if def.name.value() != mount {
        return Err(format!("{filename}: `{mount}` is not a mount name"));
    }
    let Some(path) = def.under.as_ref() else {
        return Err(format!("{filename}: `{under}` is not a principal name"));
    };
    let written = written_handle(path).map_err(|error| error.to_string())?;
    if written.dotted() != under {
        return Err(format!("{filename}: `{under}` is not a principal name"));
    }
    Ok(MountedRoot {
        mount: mount.to_string(),
        dir: PathBuf::from(dir),
        under: under.to_string(),
        span: one.span().clone(),
        under_span: path.head.span().clone(),
    })
}

/// What a document is, and with it what its top level admits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DocumentRole {
    /// The document the operator deploys: everything but `mount`.
    #[default]
    Deployment,
    /// The document named by `--mounts`: `mount` and `const`, no imports.
    Mounts,
    /// A module that shipped inside a component package: vocabulary only.
    /// Every `@`-keyed module is read as one whatever the root's role is; the
    /// variant exists so a tool can read one directly as what it is.
    Packaged,
    /// A config-carrying mount's own text: deployment statements under a
    /// ceiling. Every `mount:`-keyed module is read as one whatever the root's
    /// role is, the way a packaged module is.
    Mounted,
}

impl DocumentInputs {
    /// A deployment document with no module roots.
    pub fn bare(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            module_roots: RootList::default(),
            mounted: Vec::new(),
            role: DocumentRole::Deployment,
        }
    }

    /// A deployment document with one module root.
    pub fn with_modules(root: impl Into<PathBuf>, module_root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            module_roots: vec![module_root.into()].into(),
            mounted: Vec::new(),
            role: DocumentRole::Deployment,
        }
    }

    /// A deployment document with a module root list and no mounted roots.
    ///
    /// For callers that name their module roots directly — the CLI, a check
    /// tool, a test — rather than deriving them from a mounts document.
    pub fn deployment(root: impl Into<PathBuf>, module_roots: impl Into<RootList>) -> Self {
        Self {
            root: root.into(),
            module_roots: module_roots.into(),
            mounted: Vec::new(),
            role: DocumentRole::Deployment,
        }
    }

    /// A mounts document. It imports nothing, so it has no module roots.
    pub fn mounts(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            module_roots: RootList::default(),
            mounted: Vec::new(),
            role: DocumentRole::Mounts,
        }
    }
}

/// Compile a document tree, starting from its root file.
///
/// The returned config includes the files this read; [`resolve_files`] does
/// not populate them (it takes modules already in memory).
pub fn compile(inputs: &DocumentInputs) -> Result<DerivedConfig, Vec<Diagnostic>> {
    let Loaded { modules, sources } = load(inputs)?;
    let config = resolve_files(modules, ROOT_KEY, inputs.role, &inputs.mounted)?;
    Ok(crate::derive::derive(config)?.with_files(sources))
}

/// Resolve an already-loaded set of modules — the testable core, no I/O.
///
/// Each entry is a module key (`""` for the root, `"wiring::deskbar"` for a
/// module) and the file it parsed to. `root` names which key is the root.
///
/// `root` is validated to name one of the modules and does nothing else.
/// Expansion does not walk from it: every loaded module's top-level `new` is
/// instantiated, wherever it was written, because a module is loaded only by
/// being imported and everything a document reaches is part of it.
pub fn resolve_files(
    files: Vec<(String, File)>,
    root: &str,
    role: DocumentRole,
    mounted: &[MountedRoot],
) -> Result<ResolvedConfig, Vec<Diagnostic>> {
    assert!(
        files.iter().any(|(key, _)| key == root),
        "the root key names one of the files"
    );
    let mut errors = Vec::new();
    check_document_discipline(&files, role, &mut errors);
    check_mount_names(&files, mounted, &mut errors);
    let mut index = Index::build(&files, &mut errors);
    index.resolve_constants(&files, &mut errors);
    if !errors.is_empty() {
        return Err(errors);
    }
    let Emitted {
        mut config,
        withheld,
        surface_exts,
    } = emit_entities(&index, files, mounted, &mut errors);
    check_identity(&config, &mut errors);
    merge_surface_exts(&mut config, surface_exts, &withheld, &mut errors);
    check_chrome(&config, &withheld, &mut errors);
    check_grants(&config, &withheld, &mut errors);
    check_principal_chains(&config, &mut errors);
    check_calls(&mut config, &mut errors);
    check_mount_ceilings(&config, &withheld, &mut errors);
    check_addresses(&mut config, &mut errors);
    if !errors.is_empty() {
        return Err(errors);
    }
    Ok(config)
}

// ── the document-role discipline ─────────────────────────────────────────────

/// What a packaged module is refused with when it carries anything else.
const DISCIPLINE_REFUSAL: &str = "a packaged module declares vocabulary — component classes, \
     assemblies, constants — and instantiates nothing";

/// What a mounts document is refused with when it carries anything else.
const MOUNTS_REFUSAL: &str = "a mounts document declares mounts and constants and nothing else; deployment statements \
     belong in the document named by `--config`";

/// What a deployment document is refused a `mount` with.
const MOUNT_IN_DEPLOYMENT_REFUSAL: &str = "a `mount` is declared in the mounts document named by `--mounts`, not in a deployment \
     document: a mount path is a fact about one host and a deployment document is \
     host-independent";

/// What a fragment is refused a `channel at` block with.
const MOUNTED_TUNING_REFUSAL: &str = "a mount's config sizes the channels it declares; a family the deployment mints \
     is the deployment's to tune";

/// What a fragment is refused a `component` declaration with.
const MOUNTED_CLASS_REFUSAL: &str = "a mount's config instantiates component classes and declares none; a class is \
     declared by the package that ships it and reached with `use @<name>::*;`";

/// What a fragment is refused a top-level `grant` with.
const MOUNTED_GRANT_REFUSAL: &str = "a top-level `grant` aims authority at an entity outside this mount's namespace; \
     a mount's config grants only in the bodies it stamps";

/// What a fragment is refused a top-level `acl` with.
///
/// Its own sentence rather than the `grant` one: the two items are refused for
/// the same reason and an author who pasted an `acl` is told about the item
/// they wrote.
const MOUNTED_ACL_REFUSAL: &str = "an acl statement needs an enclosing entity body; a mount's config writes its \
     `acl` lines in the bodies it stamps, and a top-level one would aim authority \
     outside this mount's namespace";

/// Hold every file to the discipline of the role it is read under.
///
/// Three roles, three top-level vocabularies:
///
/// - A **packaged** module — every `@`-keyed module, whatever the root is —
///   may declare component classes, assemblies and constants, and nothing
///   else. Loading a module instantiates its top-level `new` statements and
///   effects its top-level channels, wherever it was written. That is right for
///   a module the deployer wrote and wrong for one that shipped inside a
///   component package: an import would otherwise inject instances, channels or
///   grants into a document whose author consented to none of them. Vocabulary
///   stamps nothing until someone writes `new` against it.
///
///   Its `use` statements are held to the same line: a packaged module may
///   build on other packaged modules, but can know nothing of any deployment's
///   tree.
///
/// - A **mounts** document declares mounts and constants. It imports nothing at
///   all: it is read before any module root is known, so there is nothing for a
///   `use` to resolve against, and admitting one would make the file that says
///   where vocabulary lives depend on vocabulary.
///
/// - A **deployment** document admits everything but `mount`.
///
/// The walk stops at the item level on purpose: an assembly body may declare
/// grants and a surface, and this pass does not look inside one. Nothing in an
/// assembly happens until someone writes `new` against it, and that `new` is
/// the consent — a deployer who stamps a packaged assembly accepts the whole
/// arrangement it declares, authority included. Refusing the same forms one
/// level down would ban shipping any arrangement that wires its own parameters.
///
/// Runs in the I/O-free core rather than in the loader so the in-memory path
/// exercises it identically.
fn check_document_discipline(
    files: &[(String, File)],
    role: DocumentRole,
    errors: &mut Vec<Diagnostic>,
) {
    for (key, file) in files {
        // A packaged module is packaged whatever the root is; every other file
        // in the tree is read as the root's own role, which is what holds a
        // tree module of a deployment document to the deployment vocabulary.
        let role = if is_packaged(key) {
            DocumentRole::Packaged
        } else if is_mounted(key) {
            DocumentRole::Mounted
        } else {
            role
        };
        match role {
            DocumentRole::Packaged => check_packaged_file(file, errors),
            DocumentRole::Mounts => check_mounts_file(file, errors),
            DocumentRole::Deployment => check_deployment_file(file, errors),
            DocumentRole::Mounted => check_mounted_file(file, errors),
        }
    }
}

/// Refuse anything effectful in a module whose author is not the deployer.
fn check_packaged_file(file: &File, errors: &mut Vec<Diagnostic>) {
    for stmt in &file.uses {
        if !stmt.pkg {
            errors.push(Diagnostic::at(
                "a packaged module imports only packaged modules: `use @<module>::<Item>;`",
                stmt.path.head.span().clone(),
            ));
        }
    }
    for item in &file.items {
        match item.value() {
            Item::ConstDef(_) | Item::Component(_) | Item::Assembly(_) => {}
            // Its own sentence: the general refusal is about effect, and a
            // principal has none. What it would do is decide how much
            // authority the arrangements it is delegated to may hold, which
            // is the deployment's decision and not the author's.
            Item::Principal(_) => errors.push(Diagnostic::at(
                "a packaged module declares no principal; what an arrangement holds is \
                 the deployment's to give",
                item.span().clone(),
            )),
            Item::Mount(_) => errors.push(Diagnostic::at(
                MOUNT_IN_DEPLOYMENT_REFUSAL,
                item.span().clone(),
            )),
            // Its own sentence: what is wrong is not that the block declares
            // something, but that placing components is an effect.
            Item::SurfaceExt(_) => errors.push(Diagnostic::at(
                "a packaged module declares vocabulary and places nothing; `extend surface` \
                 is an instantiation",
                item.span().clone(),
            )),
            _ => errors.push(Diagnostic::at(DISCIPLINE_REFUSAL, item.span().clone())),
        }
    }
}

/// Hold a config-carrying mount's own text to what a ceiling can bound.
///
/// A fragment places components and channels and wires them. What it may not
/// write is of two kinds. A **host fact** — a path, a secret file, a container
/// setting — is the operator's because it is about this machine and not about
/// the arrangement. An **entity whose authority is not spelled in ceiling
/// words** — an agent's model and MCP servers, a surface, a remote — cannot be
/// capped by the principal the mount is `under`, so admitting one would be
/// authority no `under` line bounds.
///
/// Two refusals are their own sentences rather than the general one, because
/// what is wrong with them is not that they are effectful:
///
/// - A **tuning** (`channel at prefix "…"`) names a system-minted family by raw
///   address — the `mqtt:` and `webhook:` families a deployment's own blocks
///   mint. It carries no stamp, so nothing would bound it, and a fragment
///   tuning the operator's broker family would reach the ceiling never
///   granted.
/// - A **component class** is declared by its package. A fragment reaches
///   classes through `use @…`, the way every deployment does.
///
/// A `principal` is admitted: a fragment slices its own ceiling for what it
/// stamps, and every chain it writes bottoms out at the principal the mounts
/// document names, never at the operator.
///
/// The walk stops at the item level, as the packaged one does: an assembly a
/// fragment stamps may place a surface in its body, and refusing that is the
/// expansion pass's, at the `new` that is the consent.
fn check_mounted_file(file: &File, errors: &mut Vec<Diagnostic>) {
    for item in &file.items {
        match item.value() {
            Item::ConstDef(_)
            | Item::Assembly(_)
            | Item::Link(_)
            | Item::Inst(_)
            | Item::SurfaceExt(_)
            | Item::Principal(_)
            | Item::UuidPins(_) => {}
            Item::Channel(def) => {
                if let crate::model::ChannelDef::Tuning(_) = &**def {
                    errors.push(Diagnostic::at(MOUNTED_TUNING_REFUSAL, item.span().clone()));
                }
            }
            Item::Component(_) => {
                errors.push(Diagnostic::at(MOUNTED_CLASS_REFUSAL, item.span().clone()));
            }
            Item::Mount(_) => {
                errors.push(Diagnostic::at(
                    MOUNT_IN_DEPLOYMENT_REFUSAL,
                    item.span().clone(),
                ));
            }
            Item::Grant(_) => {
                errors.push(Diagnostic::at(MOUNTED_GRANT_REFUSAL, item.span().clone()));
            }
            Item::Acl(_) => {
                errors.push(Diagnostic::at(MOUNTED_ACL_REFUSAL, item.span().clone()));
            }
            Item::Agent(_)
            | Item::Surface(_)
            | Item::Remote(_)
            | Item::Webhook(_)
            | Item::Repo(_)
            | Item::MqttClient(_)
            | Item::McpServer(_) => {
                let kindword =
                    declared_name(item.value()).map_or("that", |(kind, _)| kind.describe());
                errors.push(Diagnostic::at(
                    format!(
                        "a mount's config places components and channels; {kindword} is the \
                         deployment's to declare"
                    ),
                    item.span().clone(),
                ));
            }
            Item::Section(node) => {
                let (kindword, span) = crate::model::section_kindword(node);
                errors.push(Diagnostic::at(
                    format!(
                        "a mount's config places components and channels; the `{kindword}` \
                         section is the deployment's to write"
                    ),
                    span,
                ));
            }
        }
    }
}

/// Refuse anything in a mounts document but `mount` and `const`.
fn check_mounts_file(file: &File, errors: &mut Vec<Diagnostic>) {
    for stmt in &file.uses {
        errors.push(Diagnostic::at(
            "a mounts document imports nothing: it is read before any module root is known",
            stmt.path.head.span().clone(),
        ));
    }
    for item in &file.items {
        match item.value() {
            Item::ConstDef(_) | Item::Mount(_) => {}
            _ => errors.push(Diagnostic::at(MOUNTS_REFUSAL, item.span().clone())),
        }
    }
}

/// Refuse a `mount` written where the deployment lives.
fn check_deployment_file(file: &File, errors: &mut Vec<Diagnostic>) {
    for item in &file.items {
        if matches!(item.value(), Item::Mount(_)) {
            errors.push(Diagnostic::at(
                MOUNT_IN_DEPLOYMENT_REFUSAL,
                item.span().clone(),
            ));
        }
    }
}

// ── pass 1: load ─────────────────────────────────────────────────────────────

/// What one load produced: the parsed modules, and what was read to get them.
struct Loaded {
    /// Module key to model, in the order the modules were reached, root first.
    modules: Vec<(String, File)>,
    /// Parallel to `modules`: where each was read from, within the document.
    sources: Vec<SourceFile>,
}

/// Parse the root file and, transitively, every module it reaches.
///
/// Returns the modules in the order they were reached.
fn load(inputs: &DocumentInputs) -> Result<Loaded, Vec<Diagnostic>> {
    let root = inputs.root.as_path();
    let root_dir = root.parent().unwrap_or(Path::new(".")).to_path_buf();
    let errors = check_module_roots(&inputs.module_roots, root);
    if !errors.is_empty() {
        return Err(errors);
    }
    let mut loader = Loader {
        root_dir,
        mounted: inputs
            .mounted
            .iter()
            .filter_map(|mounted| Some((mounted.mount.clone(), mounted_dir(&mounted.dir)?)))
            .collect(),
        module_roots: inputs.module_roots.clone(),
        reported_missing_module_root: false,
        files: Vec::new(),
        sources: Vec::new(),
        seen: HashMap::new(),
        loaded: HashMap::new(),
        errors: Vec::new(),
    };
    loader.visit(ROOT_KEY.to_string(), root.to_path_buf(), &mut Vec::new());
    // Each mounted root after the deployment tree and in declaration order:
    // the document identity is the read order, and a fragment is part of the
    // document rather than something the root reaches by import.
    for mounted in &inputs.mounted {
        let entry = mounted.dir.join(format!("main.{MODULE_EXT}"));
        let Some(root) = loader.mounted.get(&mounted.mount).cloned() else {
            // Two faults share this arm because one test tells them apart: the
            // tree is absent, or it is there and is not a directory of its own.
            let message = match mounted.dir.symlink_metadata() {
                Ok(_) => format!(
                    "`{}`: `{}` is not a directory of its own; a mount's config tree is \
                     read as the directory it is, so that nothing under it can name a \
                     file outside it",
                    mounted.mount,
                    mounted.dir.display()
                ),
                // A `config/` tree with no entry is a document fact, not a mount
                // fact, so it is reported here with every other document refusal —
                // positioned at the line of the mounts document that declared it.
                Err(_) => format!(
                    "`{}` carries config and `{}` is not there",
                    mounted.mount,
                    entry.display()
                ),
            };
            loader
                .errors
                .push(Diagnostic::at(message, mounted.span.clone()));
            continue;
        };
        // Containment is settled on the link itself, before following it.
        // A link outside the tree gets one refusal whether or not its target
        // exists — varying the answer would leak host-path information.
        let absent = match entry.symlink_metadata() {
            Err(_) => true,
            Ok(_) if !within(&entry, &root) => {
                loader.errors.push(Diagnostic::at(
                    escapes(&entry, &mounted.mount),
                    mounted.span.clone(),
                ));
                continue;
            }
            Ok(_) => !entry.is_file(),
        };
        if absent {
            loader.errors.push(Diagnostic::at(
                format!(
                    "`{}` carries config and `{}` is not there",
                    mounted.mount,
                    entry.display()
                ),
                mounted.span.clone(),
            ));
            continue;
        }
        loader.visit(mount_key(&mounted.mount), entry, &mut Vec::new());
    }
    if !loader.errors.is_empty() {
        return Err(loader.errors);
    }
    Ok(Loaded {
        modules: loader.files,
        sources: loader.sources,
    })
}

/// Refuse a module-root list that is not a set of distinct directories holding
/// distinct modules, whether or not the document imports any of them.
///
/// An operator typo must not pass silently, so each root is checked for what it
/// claims to be. The probe is a read, not a stat: a directory nothing may list
/// answers every import with an absence, and "no packaged module" sends its
/// reader hunting the release staging for a file that is sitting right there.
///
/// The same module installed under two roots is a broken install — two releases
/// shipping one module means one of them is stale the moment the other updates
/// — and the roots are declared inputs, so listing them learns no environment
/// fact the document did not already consent to. The scan is a directory
/// listing per root; no module is read. Roots are compared after
/// canonicalization, so `a` and `a/` name the same directory.
/// What to tell an author whose document imports a packaged module when no
/// module root was named at all.
///
/// The remedy differs by who is asking: a workstation invocation is missing a
/// flag, a host has no declared mount offering the tree.
fn no_module_root(module_roots: &RootList) -> String {
    match module_roots.source() {
        RootSource::Flag(flag) => {
            format!("this document imports packaged modules; pass `{flag} <dir>`")
        }
        RootSource::Mounts { tree, .. } => format!(
            "this document imports packaged modules, but no declared mount offers a `{tree}/` \
             tree"
        ),
    }
}

fn check_module_roots(module_roots: &RootList, root: &Path) -> Vec<Diagnostic> {
    let file = root.display().to_string();
    let suffix = format!(".{MODULE_EXT}");
    // Must agree with `locate`: only plain files are modules, so a directory
    // named `x.brenn` is not a duplicate of the file `x.brenn`.
    let is_module = |entry: &std::fs::DirEntry| {
        if !entry.path().is_file() {
            return None;
        }
        let name = entry.file_name();
        name.to_str()?
            .strip_suffix(suffix.as_str())
            .map(str::to_string)
    };
    scan_roots(module_roots, is_module)
        .iter()
        .map(|fault| {
            Diagnostic::unpositioned(
                fault.describe(module_roots.source(), "packaged module"),
                &file,
            )
        })
        .collect()
}

/// A config-carrying mount's `config/` directory as the kernel sees it, or
/// `None` when it is absent or is not a directory of its own.
///
/// The mount author owns every byte under `config/`, symbolic links included,
/// and a clone lays them down as they were committed. Refusing a linked tree
/// root here is what makes [`within`] a containment rule rather than a
/// formality: with `config` itself a link, every file "inside" it would be
/// inside whatever it points at.
fn mounted_dir(dir: &Path) -> Option<PathBuf> {
    let meta = std::fs::symlink_metadata(dir).ok()?;
    if !meta.is_dir() {
        return None;
    }
    dir.canonicalize().ok()
}

/// Whether a path names a file inside `root`, with every link followed first.
///
/// The grammar bounds a tree *key* — no `..`, no absolute head — which is a
/// statement about names and none about inodes. A fragment file may be a
/// symbolic link to anything the server's user can read: the operator's own
/// root document, a webhook secret, a broker password. Parsing one and
/// reporting on it turns the compiler into a file oracle over the host, on the
/// channel the mount author already reads. So the rule is about inodes:
/// canonicalize, and require the mount's own canonical directory as a prefix.
fn within(path: &Path, root: &Path) -> bool {
    matches!(path.canonicalize(), Ok(real) if real.starts_with(root))
}

/// What a fragment file that leaves its mount is refused with.
///
/// It names the path as written and never what the link resolves to: the
/// resolved path is a fact about the host the mount author is being kept from
/// learning, and this text reaches them on `brenn:config.status`.
fn escapes(path: &Path, mount: &str) -> String {
    format!(
        "`{}` leaves the config tree of mount `{mount}`: a mount's config is read only \
         from the directory the mounts document declares, so a link out of it is not a \
         module",
        path.display()
    )
}

struct Loader {
    root_dir: PathBuf,
    /// Each config-carrying mount's `config/` directory, by mount name. A
    /// `mount:`-keyed module's tree path resolves under its own entry, never
    /// under the deployment's root directory.
    mounted: HashMap<String, PathBuf>,
    /// Where `@` imports resolve, in the order the caller named them. Empty is
    /// not a default: a document that reaches for a packaged module without one
    /// is refused naming what should have offered one. A module is under exactly
    /// one of them, held by the cross-root scan before loading begins.
    module_roots: RootList,
    /// Whether the absent module root has already been reported. It is one
    /// fact about the invocation, not about any module, so a document importing
    /// nine packaged modules gets one sentence.
    reported_missing_module_root: bool,
    /// Modules in the order they were reached, root first.
    files: Vec<(String, File)>,
    /// Parallel to `files`: each module's place in the document and the hash of
    /// the bytes parsed for it.
    sources: Vec<SourceFile>,
    /// Module key to the path it was read from — also the "already visited" set.
    seen: HashMap<String, PathBuf>,
    /// Canonical path to the module key it was first loaded as. One file is one
    /// module: the same file reached under a second key would index every
    /// declaration in it twice.
    loaded: HashMap<PathBuf, String>,
    errors: Vec<Diagnostic>,
}

impl Loader {
    /// Parse one module and descend into what it imports.
    ///
    /// `stack` is the chain of module keys currently being visited, which is
    /// what makes a cycle nameable when the closing edge is found.
    fn visit(&mut self, key: String, path: PathBuf, stack: &mut Vec<String>) {
        let file = match crate::parse_file(&path) {
            Ok(file) => file,
            Err(error) => {
                self.errors.push(error);
                // Record it anyway: a second `use` of a file that failed to
                // parse should not report the same failure twice.
                self.seen.insert(key, path);
                return;
            }
        };
        if let Ok(canonical) = path.canonicalize() {
            self.loaded.insert(canonical, key.clone());
        }
        let place = Self::place(&key, &path);
        self.seen.insert(key.clone(), path);
        // A packaged module's tree imports are refused by the discipline pass;
        // following one here would report a missing module in front of the
        // refusal that is the real answer.
        let packaged = is_packaged(&key);
        let imports: Vec<(String, Span)> = file
            .uses
            .iter()
            .filter(|stmt| !packaged || stmt.pkg)
            .filter_map(|stmt| use_target(stmt).and_then(Result::ok))
            .map(|target| {
                let module = match target.module.starts_with(PKG_SIGIL) {
                    true => target.module,
                    false => tree_key(&key, &target.module),
                };
                (module, target.span)
            })
            .collect();
        self.sources.push(SourceFile {
            path: place,
            source_sha256: file.source_sha256.clone(),
        });
        self.files.push((key.clone(), file));

        stack.push(key);
        for (module, span) in imports {
            if let Some(position) = stack.iter().position(|member| *member == module) {
                self.errors
                    .push(cycle_error(&module, &stack[position..], span));
                continue;
            }
            if self.seen.contains_key(&module) {
                continue;
            }
            let path = match self.locate(&module) {
                Located::File(path) => path,
                Located::NoModuleRoot => {
                    if !self.reported_missing_module_root {
                        self.reported_missing_module_root = true;
                        self.errors
                            .push(Diagnostic::at(no_module_root(&self.module_roots), span));
                    }
                    // Poison it under a path that cannot exist, so a second
                    // `use` of this module is not a second walk of it.
                    self.seen.insert(module, PathBuf::new());
                    continue;
                }
                Located::Missing(message) | Located::Outside(message) => {
                    self.errors.push(Diagnostic::at(message, span));
                    // Poison it so a second `use` of the same missing module is
                    // not a second report of the same absence.
                    self.seen.insert(module, PathBuf::new());
                    continue;
                }
            };
            // The same file under a second module key would be parsed and
            // indexed twice, and every declaration in it would exist twice in
            // the resolved config. Reaching the root file by name is the way
            // this happens.
            if let Ok(canonical) = path.canonicalize()
                && let Some(first) = self.loaded.get(&canonical)
            {
                self.errors.push(Diagnostic::at(
                    format!(
                        "`{}` is already loaded as {}: one file is one module",
                        module_label(&module),
                        module_label(first)
                    ),
                    span,
                ));
                self.seen.insert(module, path);
                continue;
            }
            self.visit(module, path, stack);
        }
        stack.pop();
    }

    /// Where a module key reads from.
    ///
    /// A tree key is its segments under the root directory, plus the extension.
    /// The grammar admits neither `..` nor an absolute head, so a tree module
    /// path cannot escape the root by construction. A packaged key is its one
    /// name directly under a module root, which is flat; the cross-root scan has
    /// already refused a name present under two, so the first root holding it
    /// is the only one.
    fn locate(&self, key: &str) -> Located {
        if !is_packaged(key) {
            let mounted = mount_of(key);
            let (root_dir, relative) = match mounted {
                // The entry file is visited directly, never reached by a `use`,
                // so a mounted key here always carries a tree path. The recorded
                // directory is canonical, which is what `within` compares
                // against.
                Some((mount, path)) => (
                    self.mounted
                        .get(mount)
                        .cloned()
                        .expect("a mounted key names a declared mount"),
                    Self::path_of(path),
                ),
                None => (self.root_dir.clone(), Self::relative_path(key)),
            };
            let path = root_dir.join(&relative);
            let missing = || {
                Located::Missing(format!(
                    "no module `{}`: expected `{}`",
                    module_label(key),
                    display_relative(&path, &root_dir)
                ))
            };
            // Under a mount, containment is decided before existence and on the
            // name rather than on what it resolves to. Asking `is_file` first
            // follows the link, so the choice between "no module" and "leaves
            // the config tree" would be a fact about a host path the author is
            // being kept from learning: one `use` per probe, answered on
            // `brenn:config.status`. Everything outside the tree gets one
            // answer, whether or not it is there.
            if let Some((mount, _)) = mounted {
                match std::fs::symlink_metadata(&path) {
                    Err(_) => return missing(),
                    Ok(_) if !within(&path, &root_dir) => {
                        return Located::Outside(escapes(&path, mount));
                    }
                    Ok(_) => {}
                }
            }
            if !path.is_file() {
                return missing();
            }
            return Located::File(path);
        }
        let relative = Self::relative_path(key);
        if self.module_roots.is_empty() {
            return Located::NoModuleRoot;
        }
        let candidates: Vec<PathBuf> = self
            .module_roots
            .iter()
            .map(|root| root.join(&relative))
            .collect();
        match candidates.iter().find(|path| path.is_file()) {
            Some(path) => Located::File(path.clone()),
            None => Located::Missing(missing_packaged_module(key, &candidates)),
        }
    }

    /// Where a module sits within the document, as its identity records it.
    ///
    /// The root has no key to name it by, so it is its own basename; a tree
    /// module is its path under the root directory; a packaged module is its
    /// name under a module root, with the sigil kept so a tree module of the
    /// same name is a different place.
    fn place(key: &str, path: &Path) -> PathBuf {
        if key == ROOT_KEY {
            return PathBuf::from(path.file_name().unwrap_or(path.as_os_str()));
        }
        if let Some((mount, tree)) = mount_of(key) {
            let within = match tree.is_empty() {
                true => PathBuf::from(format!("main.{MODULE_EXT}")),
                false => Self::path_of(tree),
            };
            return PathBuf::from(format!("{MOUNT_SIGIL}{mount}")).join(within);
        }
        let relative = Self::relative_path(key);
        if !is_packaged(key) {
            return relative;
        }
        PathBuf::from(format!("{PKG_SIGIL}{}", relative.display()))
    }

    /// A module key as a path under whichever root it resolves against.
    fn relative_path(key: &str) -> PathBuf {
        Self::path_of(module_name(key))
    }

    /// `::`-joined segments as a path, with the module extension.
    fn path_of(name: &str) -> PathBuf {
        let mut path = PathBuf::new();
        for segment in name.split("::") {
            path.push(segment);
        }
        path.set_extension(MODULE_EXT);
        path
    }
}

/// Where a module key resolved to, or why it did not.
enum Located {
    File(PathBuf),
    /// A packaged key with no module root to resolve against.
    NoModuleRoot,
    /// A file that is not on disk, with the message that says where it was
    /// looked for.
    Missing(String),
    /// A fragment file that resolves outside the mount it was reached through.
    Outside(String),
}

/// What a packaged module that is not on disk is reported as.
///
/// A tree module is named against the root file's directory, which the reader
/// has in front of them. A packaged module's roots are environment facts the
/// document does not state, so the message spells out every path probed:
/// "under which root" is the question the reader is actually asking.
fn missing_packaged_module(key: &str, probed: &[PathBuf]) -> String {
    format!(
        "no packaged module `{}`: expected {}",
        module_name(key),
        or_list(probed.iter().map(|path| path.display()))
    )
}

fn is_packaged(key: &str) -> bool {
    key.starts_with(PKG_SIGIL)
}

fn module_name(key: &str) -> &str {
    key.strip_prefix(PKG_SIGIL).unwrap_or(key)
}

struct UseTarget {
    module: String,
    span: Span,
    item: Option<String>,
}

/// What a `use` names, or why it names nothing.
///
/// `None` is a path that names no module at all, and `Err` is a packaged import
/// written deeper than the one level a module root has. Both are reported by the
/// index pass, which is the one pass every entry point runs; the loader reads
/// this too and stays silent about them so neither is reported twice.
fn use_target(stmt: &UseStmt) -> Option<Result<UseTarget, Diagnostic>> {
    let span = stmt.path.head.span().clone();
    let mut segments = module_segments(stmt)?;
    let item = if stmt.glob {
        None
    } else {
        Some(segments.pop().expect("a named use has two segments"))
    };
    if stmt.pkg && segments.len() != 1 {
        return Some(Err(Diagnostic::at(
            "a packaged module is one level: `use @<module>::<Item>;`",
            span,
        )));
    }
    let module = if stmt.pkg {
        format!("{PKG_SIGIL}{}", segments.join("::"))
    } else {
        segments.join("::")
    };
    Some(Ok(UseTarget { module, span, item }))
}

/// A path as written against the root directory, for a message a reader can act
/// on without knowing where the tree lives.
fn display_relative(path: &Path, root_dir: &Path) -> String {
    path.strip_prefix(root_dir)
        .unwrap_or(path)
        .display()
        .to_string()
}

/// The closing edge of an import cycle, with every member named.
fn cycle_error(module: &str, members: &[String], span: Span) -> Diagnostic {
    let chain: Vec<&str> = members
        .iter()
        .map(|member| module_label(member))
        .chain(std::iter::once(module_label(module)))
        .collect();
    Diagnostic::at(format!("import cycle: {}", chain.join(" -> ")), span)
}

/// What a module key is called in a message; the root has no path to name.
fn module_label(key: &str) -> &str {
    if key.is_empty() { "<root>" } else { key }
}

// ── pass 2: index ────────────────────────────────────────────────────────────

/// What a top-level name declares.
///
/// The kind is what a diagnostic says when a name is used where its kind is not
/// legal, and what the expand pass dispatches an instantiation on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SymKind {
    Const,
    ComponentClass,
    AgentClass,
    Assembly,
    Channel,
    Link,
    Surface,
    Instance,
    Remote,
    Principal,
    Webhook,
    Repo,
    MqttClient,
    McpServer,
    Mount,
}

impl SymKind {
    /// What this is called in a diagnostic.
    pub fn describe(self) -> &'static str {
        match self {
            SymKind::Const => "a constant",
            SymKind::Mount => "a mount",
            SymKind::ComponentClass => "a component class",
            SymKind::AgentClass => "an agent class",
            SymKind::Assembly => "an assembly",
            SymKind::Channel => "a channel",
            SymKind::Link => "a link",
            SymKind::Surface => "a surface",
            SymKind::Instance => "an instance",
            SymKind::Remote => "a remote",
            SymKind::Principal => "a principal",
            SymKind::Webhook => "a webhook",
            SymKind::Repo => "a repo",
            SymKind::MqttClient => "an mqtt client",
            SymKind::McpServer => "an mcp server",
        }
    }
}

/// One top-level declaration, found by name.
#[derive(Debug, Clone)]
struct Symbol {
    kind: SymKind,
    /// Which file declared it, and which item of that file it is.
    file: usize,
    item: usize,
    /// Where the declaration's name was written.
    span: Span,
    /// The class a `new` names, for the kinds of instance only its class tells
    /// apart. `None` on everything that is not an instantiation.
    class: Option<PathRef>,
}

/// A name in a file's scope, and where it entered that scope: its own
/// declaration, or the `use` that imported it.
#[derive(Debug, Clone)]
struct Binding {
    symbol: Symbol,
    site: Span,
    imported: bool,
}

/// One file's top-level scope, plus what its constants resolved to.
struct FileIndex {
    /// The module key, for a diagnostic that has to name the file a symbol was
    /// looked for in.
    key: String,
    /// Names declared here, before imports. A glob exports these and only
    /// these: an import does not re-export.
    locals: HashMap<String, Symbol>,
    /// Everything the file can name: its locals plus its imports.
    scope: HashMap<String, Binding>,
    consts: HashMap<String, RVal>,
}

/// Every file's scope, addressable by module key.
struct Index {
    files: Vec<FileIndex>,
    by_key: HashMap<String, usize>,
}

impl Index {
    /// Build every file's local table, then apply imports into it.
    fn build(files: &[(String, File)], errors: &mut Vec<Diagnostic>) -> Index {
        let mut index = Index {
            files: Vec::new(),
            by_key: HashMap::new(),
        };
        for (position, (key, file)) in files.iter().enumerate() {
            index.by_key.insert(key.clone(), position);
            index.files.push(FileIndex {
                key: key.clone(),
                locals: locals_of(file, position, errors),
                scope: HashMap::new(),
                consts: HashMap::new(),
            });
        }
        for (position, (_, file)) in files.iter().enumerate() {
            let mut scope: HashMap<String, Binding> = index.files[position]
                .locals
                .iter()
                .map(|(name, symbol)| {
                    (
                        name.clone(),
                        Binding {
                            site: symbol.span.clone(),
                            symbol: symbol.clone(),
                            imported: false,
                        },
                    )
                })
                .collect();
            index.apply_imports(position, file, &mut scope, errors);
            index.files[position].scope = scope;
        }
        for (position, (_, file)) in files.iter().enumerate() {
            index.check_params(position, file, errors);
            check_bodies(file, errors);
        }
        index
    }

    /// Bring each `use` statement's names into one file's scope.
    fn apply_imports(
        &self,
        position: usize,
        file: &File,
        scope: &mut HashMap<String, Binding>,
        errors: &mut Vec<Diagnostic>,
    ) {
        for stmt in &file.uses {
            let target = match use_target(stmt) {
                None => {
                    errors.push(use_shape_error(stmt));
                    continue;
                }
                Some(Err(error)) => {
                    errors.push(error);
                    continue;
                }
                Some(Ok(target)) => target,
            };
            let UseTarget { module, span, item } = target;
            let Some(&source) = self.by_key.get(&module) else {
                // The load pass already reported why this module is absent.
                continue;
            };
            if source == position {
                errors.push(Diagnostic::at("a module cannot import itself", span));
                continue;
            }
            match item {
                Some(name) => {
                    let Some(symbol) = self.files[source].locals.get(&name) else {
                        errors.push(Diagnostic::at(
                            format!("module `{}` declares no `{name}`", module_label(&module)),
                            span,
                        ));
                        continue;
                    };
                    bind(scope, &name, symbol.clone(), span.clone(), true, errors);
                }
                None => {
                    let mut names: Vec<&String> = self.files[source].locals.keys().collect();
                    names.sort();
                    for name in names {
                        let symbol = self.files[source].locals[name].clone();
                        bind(scope, name, symbol, span.clone(), true, errors);
                    }
                }
            }
        }
    }

    /// The class-level checks that need no expansion.
    ///
    /// They are definition-site checks on purpose: a parameter colliding with a
    /// top-level name is refused where the parameter is written, so that adding
    /// a declaration to a file can never silently change what a class body
    /// means.
    fn check_params(&self, position: usize, file: &File, errors: &mut Vec<Diagnostic>) {
        for item in &file.items {
            let params = match item.value() {
                Item::Agent(class) => class.params.as_ref(),
                Item::Assembly(assembly) => Some(&assembly.params),
                _ => None,
            };
            let Some(params) = params else { continue };
            let mut seen: HashMap<&str, Span> = HashMap::new();
            for param in &params.params {
                let name = param.name.value().as_str();
                let span = param.name.span().clone();
                if let Some(first) = seen.get(name) {
                    errors.push(two_site(
                        format!("parameter `{name}` is declared twice"),
                        span.clone(),
                        "the first declaration",
                        first.clone(),
                    ));
                } else if let Some(binding) = self.files[position].scope.get(name) {
                    errors.push(two_site(
                        format!(
                            "parameter `{name}` collides with {} of the same name; nothing shadows here",
                            binding.symbol.kind.describe()
                        ),
                        span.clone(),
                        "the declaration it collides with",
                        binding.site.clone(),
                    ));
                }
                if name == UNBOUNDED {
                    errors.push(Diagnostic::at(
                        format!("{RESERVED_UNBOUNDED}, and cannot be a parameter's name"),
                        span.clone(),
                    ));
                }
                seen.insert(name, span);
                let ty = check_param_type(&param.ty, errors);
                if let Some(default) = &param.default
                    && ty.is_some_and(ParamType::is_entity)
                {
                    errors.push(two_site(
                        format!(
                            "a `{}` parameter names an entity, and a default is a literal; \
                             every instantiation states this one",
                            param.ty.value()
                        ),
                        default.span().clone(),
                        "the parameter",
                        param.name.span().clone(),
                    ));
                }
                if let Some(default) = &param.default {
                    // A default is a leaf for the same reason a constant is:
                    // it is read at the definition site, where the caller's
                    // scope does not exist.
                    check_leaf_only(default, "a parameter default", errors);
                }
            }
        }
    }

    /// Resolve every constant in every file.
    fn resolve_constants(&mut self, files: &[(String, File)], errors: &mut Vec<Diagnostic>) {
        for (position, (_, file)) in files.iter().enumerate() {
            let mut resolved = HashMap::new();
            for constant in file.consts() {
                let ConstDef { name, value, .. } = constant;
                if name.value() == UNBOUNDED {
                    errors.push(Diagnostic::at(
                        format!("{RESERVED_UNBOUNDED}, and cannot be a constant's name"),
                        name.span().clone(),
                    ));
                }
                let mut refusals = Vec::new();
                check_leaf_only(value, "a constant", &mut refusals);
                if !refusals.is_empty() {
                    // The walk under a scope that has nothing in it would only
                    // say the same thing again, worse.
                    errors.append(&mut refusals);
                    continue;
                }
                match resolve_value(value, &LeafScope) {
                    Ok(value) => {
                        resolved.insert(name.value().clone(), value);
                    }
                    Err(error) => errors.push(error),
                }
            }
            self.files[position].consts = resolved;
        }
    }
}

/// Every top-level name one file declares, with duplicates refused.
fn locals_of(
    file: &File,
    position: usize,
    errors: &mut Vec<Diagnostic>,
) -> HashMap<String, Symbol> {
    let mut locals: HashMap<String, Symbol> = HashMap::new();
    for (item_index, item) in file.items.iter().enumerate() {
        let Some((kind, name)) = declared_name(item.value()) else {
            continue;
        };
        let symbol = Symbol {
            kind,
            file: position,
            item: item_index,
            span: name.span().clone(),
            class: match item.value() {
                Item::Inst(stmt) => Some(stmt.cls.clone()),
                _ => None,
            },
        };
        if let Some(first) = locals.get(name.value()) {
            errors.push(two_site(
                format!("`{}` is declared twice in this file", name.value()),
                symbol.span.clone(),
                "the first declaration",
                first.span.clone(),
            ));
            continue;
        }
        locals.insert(name.value().clone(), symbol);
    }
    locals
}

/// Refuse two entities declared under one name inside an assembly body.
///
/// A file's top level gets this from [`locals_of`]; an assembly body has no
/// symbol table of its own, and without the check the second declaration would
/// simply take the handle — both entities emitted, every reference resolving to
/// the later one and the earlier wired to nothing.
///
/// Definition-site, like the parameter checks: once per assembly rather than
/// once per instantiation.
fn check_bodies(file: &File, errors: &mut Vec<Diagnostic>) {
    for def in file.assemblies() {
        let mut seen: HashMap<&str, &Span> = HashMap::new();
        for item in &def.items {
            let Some(name) = stamped_name(item.value()) else {
                continue;
            };
            if let Some(first) = seen.get(name.value().as_str()) {
                errors.push(two_site(
                    format!(
                        "`{}` is declared twice in assembly `{}`",
                        name.value(),
                        def.name.value()
                    ),
                    name.span().clone(),
                    "the first declaration",
                    (*first).clone(),
                ));
                continue;
            }
            seen.insert(name.value().as_str(), name.span());
        }
        // A parameter and a handle the body stamps under the same name: the
        // parameter answers every reference and the stamped entity is
        // unreachable from inside the body it belongs to. Nothing shadows here.
        for param in &def.params.params {
            if let Some(stamped) = seen.get(param.name.value().as_str()) {
                errors.push(two_site(
                    format!(
                        "parameter `{}` collides with a handle assembly `{}` stamps; \
                         nothing shadows here",
                        param.name.value(),
                        def.name.value()
                    ),
                    param.name.span().clone(),
                    "the handle it collides with",
                    (*stamped).clone(),
                ));
            }
        }
    }
}

/// The handle an assembly body's item is stamped under, where it stamps one.
fn stamped_name(item: &AssemblyItem) -> Option<&Spanned<String>> {
    match item {
        AssemblyItem::Channel(def) => match &**def {
            crate::model::ChannelDef::Decl(decl) => Some(&decl.handle),
            // A tuning block has no handle: it is a matcher, not an identity.
            crate::model::ChannelDef::Tuning(_) => None,
        },
        AssemblyItem::Link(stmt) => Some(&stmt.handle),
        AssemblyItem::Surface(def) => Some(&def.name),
        AssemblyItem::Inst(inst) => Some(&inst.handle),
        // A grant declares nothing; it names two things already declared. A
        // contribution declares no entity either: it names a surface by slug
        // and the instances inside it are the surface's, not the block's.
        AssemblyItem::SurfaceExt(_) | AssemblyItem::Grant(_) => None,
    }
}

/// What a top-level item declares, where it declares a name at all.
fn declared_name(item: &Item) -> Option<(SymKind, &Spanned<String>)> {
    Some(match item {
        Item::ConstDef(def) => (SymKind::Const, &def.name),
        Item::Component(class) => (SymKind::ComponentClass, &class.name),
        Item::Agent(class) => (SymKind::AgentClass, &class.name),
        Item::Assembly(def) => (SymKind::Assembly, &def.name),
        Item::Channel(def) => match &**def {
            crate::model::ChannelDef::Decl(decl) => (SymKind::Channel, &decl.handle),
            // A tuning block has no handle: it is a matcher, not an identity.
            crate::model::ChannelDef::Tuning(_) => return None,
        },
        Item::Link(stmt) => (SymKind::Link, &stmt.handle),
        Item::Surface(def) => (SymKind::Surface, &def.name),
        Item::Inst(stmt) => (SymKind::Instance, &stmt.handle),
        Item::Remote(def) => (SymKind::Remote, &def.name),
        Item::Principal(def) => (SymKind::Principal, &def.name),
        Item::Webhook(def) => (SymKind::Webhook, &def.name),
        Item::Repo(def) => (SymKind::Repo, &def.name),
        Item::MqttClient(def) => (SymKind::MqttClient, &def.name),
        Item::McpServer(def) => (SymKind::McpServer, &def.name),
        Item::Mount(def) => (SymKind::Mount, &def.name),
        Item::UuidPins(_)
        | Item::SurfaceExt(_)
        | Item::Acl(_)
        | Item::Grant(_)
        | Item::Section(_) => return None,
    })
}

/// Put a name in a scope, refusing a collision with whatever is already there.
fn bind(
    scope: &mut HashMap<String, Binding>,
    name: &str,
    symbol: Symbol,
    site: Span,
    imported: bool,
    errors: &mut Vec<Diagnostic>,
) {
    if let Some(existing) = scope.get(name) {
        // Two `use` statements reaching the same declaration through the same
        // module are one import written twice, not a collision.
        if existing.symbol.file == symbol.file && existing.symbol.item == symbol.item {
            return;
        }
        let what = if existing.imported {
            "another import"
        } else {
            "a declaration in this file"
        };
        errors.push(two_site(
            format!("importing `{name}` collides with {what}"),
            site,
            "the name it collides with",
            existing.site.clone(),
        ));
        return;
    }
    scope.insert(
        name.to_string(),
        Binding {
            symbol,
            site,
            imported,
        },
    );
}

/// The `::`-separated segments of a `use` path, or `None` where the path names
/// no module at all.
fn module_segments(stmt: &UseStmt) -> Option<Vec<String>> {
    let mut segments = vec![stmt.path.head.value().clone()];
    for segment in &stmt.path.segs {
        match segment {
            PathSeg::Module(seg) => segments.push(seg.name.value().clone()),
            PathSeg::Inst(_) => return None,
        }
    }
    // Without a glob the last segment is the item, so a one-segment path has
    // named a module and nothing in it.
    if !stmt.glob && segments.len() < 2 {
        return None;
    }
    Some(segments)
}

/// Why a `use` path names no module, positioned at what it wrote instead.
fn use_shape_error(stmt: &UseStmt) -> Diagnostic {
    for segment in &stmt.path.segs {
        if let PathSeg::Inst(seg) = segment {
            return Diagnostic::at(
                "a module path is written with `::`, not `.`",
                seg.name.span().clone(),
            );
        }
    }
    Diagnostic::at(
        "a `use` names an item: `use module::Item;`, or `use module::*;` for all of them",
        stmt.path.head.span().clone(),
    )
}

/// The parameter types the language has.
///
/// Parsed once, at the parameter that declares it, and carried as this enum
/// everywhere after: a type the declaration accepted and no binding rule
/// matches would be a parameter that can never be satisfied.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ParamType {
    String,
    Int,
    Bool,
    Table,
    Channel,
    Agent,
    Repo,
    Principal,
}

/// The parameter types the language has, in the order a message lists them.
const PARAM_TYPES: [ParamType; 8] = [
    ParamType::String,
    ParamType::Int,
    ParamType::Bool,
    ParamType::Table,
    ParamType::Channel,
    ParamType::Agent,
    ParamType::Repo,
    ParamType::Principal,
];

impl ParamType {
    /// The type a word names, or nothing where it names none.
    fn parse(word: &str) -> Option<ParamType> {
        Some(match word {
            "String" => ParamType::String,
            "Int" => ParamType::Int,
            "Bool" => ParamType::Bool,
            "Table" => ParamType::Table,
            "Channel" => ParamType::Channel,
            "Agent" => ParamType::Agent,
            "Repo" => ParamType::Repo,
            "Principal" => ParamType::Principal,
            _ => return None,
        })
    }

    /// The word this type is written with.
    fn as_str(self) -> &'static str {
        match self {
            ParamType::String => "String",
            ParamType::Int => "Int",
            ParamType::Bool => "Bool",
            ParamType::Table => "Table",
            ParamType::Channel => "Channel",
            ParamType::Agent => "Agent",
            ParamType::Repo => "Repo",
            ParamType::Principal => "Principal",
        }
    }

    /// Whether an argument of this type names an entity rather than carrying a
    /// value. An entity is checked before the value walk, and cannot default.
    fn is_entity(self) -> bool {
        match self {
            ParamType::Channel | ParamType::Agent | ParamType::Repo | ParamType::Principal => true,
            ParamType::String | ParamType::Int | ParamType::Bool | ParamType::Table => false,
        }
    }
}

/// Refuse a parameter type the language does not have, at the parameter.
fn check_param_type(ty: &Spanned<String>, errors: &mut Vec<Diagnostic>) -> Option<ParamType> {
    let parsed = ParamType::parse(ty.value());
    if parsed.is_none() {
        errors.push(Diagnostic::at(
            format!(
                "`{}` is not a parameter type; expected one of {}",
                ty.value(),
                PARAM_TYPES
                    .iter()
                    .map(|ty| ty.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            ty.span().clone(),
        ));
    }
    parsed
}

/// The refusal for a `.`-segment written after a name that is not an instance.
///
/// The resolver's most-repeated error path: every reference form that admits a
/// dotted tail reaches an instance through it, and nothing else. `owner_kind`
/// leads the message where the name came from somewhere other than the
/// document's own declarations — a class parameter.
fn no_such_segment(owner: &str, owner_kind: Option<&str>, segment: &Spanned<String>) -> Diagnostic {
    let lead = match owner_kind {
        Some(kind) => format!("{kind} `{owner}`"),
        None => format!("`{owner}`"),
    };
    Diagnostic::at(
        format!(
            "{lead} is not an instance, so `.{}` names nothing",
            segment.value()
        ),
        segment.span().clone(),
    )
}

// ── pass 3: constants, and the value walk ────────────────────────────────────

/// Refuse anything but a literal, at any depth.
///
/// Constants and parameter defaults are leaves: they are read where they are
/// written, and a reference or an f-string there would mean the value depends
/// on a scope the reader is not looking at.
fn check_leaf_only(value: &Spanned<Value>, what: &str, errors: &mut Vec<Diagnostic>) {
    let offender = match value.value() {
        Value::Ref(_) => Some("a reference"),
        Value::Fstr(_) => Some("an f-string"),
        Value::M(matcher) => match &matcher.val {
            MatcherVal::Chan(_) => Some("a reference"),
            MatcherVal::Lit(text) => match text.value() {
                StrLike::Fstr(_) => Some("an f-string"),
                StrLike::Str(_) => None,
            },
        },
        _ => None,
    };
    if let Some(offender) = offender {
        errors.push(Diagnostic::at(
            format!("{what} is a literal; {offender} is not one"),
            value.span().clone(),
        ));
        return;
    }
    match value.value() {
        Value::List(list) => {
            for item in &list.items {
                check_leaf_only(item, what, errors);
            }
        }
        Value::Table(table) => {
            for (_, entry) in table.entries.entries() {
                check_leaf_only(entry, what, errors);
            }
        }
        Value::M(matcher) => {
            if let Some(tail) = &matcher.tail {
                for (_, entry) in tail.entries.entries() {
                    check_leaf_only(entry, what, errors);
                }
            }
        }
        _ => {}
    }
}

/// What a value position can reach: names, and the channels a matcher names.
///
/// The value walk is one function over every value position in the document;
/// what differs between positions is which scope they see, which is this.
pub trait ValueScope {
    /// The value a path names.
    fn lookup(&self, path: &PathRef, span: &Span) -> Result<RVal, Diagnostic>;

    /// The declared channel a path names, for an `exact` matcher.
    fn lookup_channel(&self, path: &PathRef, span: &Span) -> Result<ChanId, Diagnostic>;

    /// What a binding's handle names: a declared channel, or a link.
    ///
    /// One method rather than two lookups at the call site, because which of
    /// the two a handle is comes from the symbol it resolves to and nothing
    /// else — asking for a channel first would report "not a channel" about a
    /// link the binding is entitled to name.
    fn lookup_chan_target(&self, path: &PathRef, span: &Span) -> Result<RChanRef, Diagnostic>;
}

/// The scope a leaf position has: none.
///
/// Constants and parameter defaults resolve under it, after the leaves-only
/// check has already refused everything that could reach it. It is still a
/// refusal rather than a panic, because the check and the walk are separate
/// passes and neither should depend on the other having run.
struct LeafScope;

impl ValueScope for LeafScope {
    fn lookup(&self, _path: &PathRef, span: &Span) -> Result<RVal, Diagnostic> {
        Err(Diagnostic::at(
            "a reference is not legal here",
            span.clone(),
        ))
    }

    fn lookup_channel(&self, _path: &PathRef, span: &Span) -> Result<ChanId, Diagnostic> {
        Err(Diagnostic::at(
            "a channel reference is not legal here",
            span.clone(),
        ))
    }

    fn lookup_chan_target(&self, path: &PathRef, span: &Span) -> Result<RChanRef, Diagnostic> {
        self.lookup_channel(path, span).map(RChanRef::Decl)
    }
}

/// Resolve one value position: references followed, strings decoded and
/// interpolated, everything below walked the same way.
pub fn resolve_value(value: &Spanned<Value>, scope: &impl ValueScope) -> Result<RVal, Diagnostic> {
    let span = value.span().clone();
    let resolved = match value.value() {
        Value::Str(literal) => RValue::Str(decode_str(literal)?),
        Value::Fstr(fstr) => RValue::Str(interpolate(fstr, scope)?),
        // A raw string has no escapes by construction: its interior text is the
        // value.
        Value::Raw(text) => RValue::Str(text.value().clone()),
        Value::Int(number) => RValue::Int(*number.value()),
        Value::Flt(number) => RValue::Flt(*number.value()),
        Value::Bool(flag) => RValue::Bool(*flag.value()),
        Value::Ref(path) => return scope.lookup(path, &span),
        Value::List(list) => RValue::List(
            list.items
                .iter()
                .map(|item| resolve_value(item, scope))
                .collect::<Result<Vec<_>, _>>()?,
        ),
        Value::Table(table) => RValue::Table(resolve_table(table, scope)?),
        Value::M(matcher) => RValue::Matcher(resolve_matcher(matcher, scope)?),
    };
    Ok(Spanned::new(resolved, span))
}

/// An inline table's entries, in source order.
fn resolve_table(
    table: &InlineTable,
    scope: &impl ValueScope,
) -> Result<Vec<(String, RVal)>, Diagnostic> {
    table
        .entries
        .entries()
        .iter()
        .map(|(key, value)| Ok((key.clone(), resolve_value(value, scope)?)))
        .collect()
}

/// The matcher kinds, as a diagnostic lists them.
fn matcher_kinds() -> String {
    MatcherKind::ALL
        .iter()
        .map(|kind| format!("`{}`", kind.as_str()))
        .collect::<Vec<_>>()
        .join(", ")
}

/// A matcher: its kind checked, its payload resolved, its tail walked like any
/// other table.
fn resolve_matcher(matcher: &Matcher, scope: &impl ValueScope) -> Result<RMatcher, Diagnostic> {
    let word = matcher.kind.value();
    let Some(kind) = MatcherKind::parse(word) else {
        return Err(Diagnostic::at(
            format!(
                "`{word}` is not a matcher kind; matchers are {}",
                matcher_kinds()
            ),
            matcher.kind.span().clone(),
        ));
    };
    let value = match &matcher.val {
        MatcherVal::Lit(text) => {
            let span = str_like_span(text);
            Spanned::new(
                RMatcherVal::Lit(resolve_str_like(text.value(), scope)?),
                span,
            )
        }
        MatcherVal::Chan(path) => {
            let span = path.head.span().clone();
            let id = scope.lookup_channel(path, &span)?;
            Spanned::new(RMatcherVal::Chan(id), span)
        }
    };
    let tail = match &matcher.tail {
        Some(table) => resolve_table(table, scope)?,
        None => Vec::new(),
    };
    Ok(RMatcher {
        kind: Spanned::new(kind, matcher.kind.span().clone()),
        val: value,
        tail,
    })
}

/// A string or f-string in a position where both are legal, resolved to text.
pub fn resolve_str_like(text: &StrLike, scope: &impl ValueScope) -> Result<String, Diagnostic> {
    match text {
        StrLike::Str(literal) => decode_str(literal),
        StrLike::Fstr(fstr) => interpolate(fstr, scope),
    }
}

/// Where a `str_like` was written: every part it has, merged, falling back to
/// the whole node when it has none.
fn str_like_span(text: &Spanned<StrLike>) -> Span {
    match text.value() {
        StrLike::Str(literal) => merged_span(literal.parts.iter().map(str_part_span), text.span()),
        StrLike::Fstr(fstr) => merged_span(fstr.parts.iter().map(fstr_part_span), text.span()),
    }
}

/// The span covering a string's parts, so a diagnostic underlines the whole
/// string rather than its first fragment. `""` has no parts, so it cites the
/// node span, which encloses the delimiters.
fn merged_span(parts: impl Iterator<Item = Span>, whole: &Span) -> Span {
    parts
        .reduce(|left, right| left.merge(&right).unwrap_or(left))
        .unwrap_or_else(|| whole.clone())
}

fn str_part_span(part: &StrPart) -> Span {
    match part {
        StrPart::Esc(text) | StrPart::Frag(text) => text.span().clone(),
    }
}

fn fstr_part_span(part: &FStrPart) -> Span {
    match part {
        FStrPart::Esc(text) | FStrPart::Frag(text) => text.span().clone(),
        FStrPart::Brace(brace) => brace.span().clone(),
        FStrPart::Interp(path) => path.head.span().clone(),
    }
}

/// The escapes the language has. `\u{…}` is deliberately absent: string content
/// is Unicode already, and adding it later is additive.
fn decode_escape(text: &Spanned<String>) -> Result<char, Diagnostic> {
    let spelling = text.value().as_str();
    let decoded = match spelling {
        "\\" => '\\',
        "\"" => '"',
        "n" => '\n',
        "t" => '\t',
        "r" => '\r',
        "0" => '\0',
        other => {
            return Err(Diagnostic::at(
                format!("unknown escape `\\{other}`; known: \\\\ \\\" \\n \\t \\r \\0"),
                text.span().clone(),
            ));
        }
    };
    Ok(decoded)
}

/// A plain string: fragments as written, escapes decoded.
pub fn decode_str(literal: &StrLit) -> Result<String, Diagnostic> {
    let mut text = String::new();
    for part in &literal.parts {
        match part {
            StrPart::Frag(fragment) => text.push_str(fragment.value()),
            StrPart::Esc(escape) => text.push(decode_escape(escape)?),
        }
    }
    Ok(text)
}

/// An f-string: escapes decoded, `{{`/`}}` as braces, `{path}` spliced.
///
/// Only a string or an integer splices. A float, a boolean, a list, a table, a
/// matcher or an entity handle is refused rather than formatted: implicit
/// formatting of those is a silent-meaning trap, floats above all.
fn interpolate(fstr: &crate::model::FStr, scope: &impl ValueScope) -> Result<String, Diagnostic> {
    let mut text = String::new();
    for part in &fstr.parts {
        match part {
            FStrPart::Frag(fragment) => text.push_str(fragment.value()),
            FStrPart::Esc(escape) => text.push(decode_escape(escape)?),
            FStrPart::Brace(brace) => text.push(match brace.value() {
                crate::model::BraceEscape::Open => '{',
                crate::model::BraceEscape::Close => '}',
            }),
            FStrPart::Interp(path) => {
                let span = path.head.span().clone();
                let spliced = scope.lookup(path, &span)?;
                match spliced.value() {
                    RValue::Str(inner) => text.push_str(inner),
                    RValue::Int(number) => text.push_str(&number.to_string()),
                    other => {
                        return Err(Diagnostic::at(
                            format!(
                                "cannot interpolate {}; only a string or an integer splices",
                                other.kind()
                            ),
                            span,
                        ));
                    }
                }
            }
        }
    }
    Ok(text)
}

// ── the file-scope value scope ───────────────────────────────────────────────

/// Why the one word a depth spells an unbounded window with is not declarable.
///
/// A depth position looks a name up, and `unbounded` is a word before it is a
/// name — so a constant or a parameter of that spelling would be a declaration
/// nothing in a depth position can ever reach, and a reader would have to know
/// the resolution order to tell which one a depth meant. These are the only two
/// declarations a depth could resolve to an integer through; a channel or an
/// instance handle of that name is a value position's refusal already.
const RESERVED_UNBOUNDED: &str = "`unbounded` is the word a depth spells an unbounded window with";

/// A handle path as the tables key it: the head and its `.`-segments joined.
fn dotted_path(head: &str, rest: &[&Spanned<String>]) -> String {
    let mut dotted = head.to_string();
    for segment in rest {
        dotted.push('.');
        dotted.push_str(segment.value());
    }
    dotted
}

/// What a file's dotted handles name.
///
/// One keying rule for every kind of handle a document can reach: the file a
/// reference reaches the handle through, then the dotted handle itself. Each
/// entity kind is an instantiation of this rather than a second copy of the
/// three methods, so the two tables cannot drift apart on how they key.
pub(crate) struct HandleTable<T> {
    by_handle: HashMap<usize, HashMap<String, T>>,
}

// Derived `Default` would demand `T: Default`, which an id or a kind has no
// reason to be: an empty table is empty whatever it holds.
impl<T> Default for HandleTable<T> {
    fn default() -> Self {
        HandleTable {
            by_handle: HashMap::new(),
        }
    }
}

impl<T: Copy> HandleTable<T> {
    /// Record what a handle names, answering with whatever it named before.
    fn record(&mut self, file: usize, handle: String, value: T) -> Option<T> {
        self.by_handle
            .entry(file)
            .or_default()
            .insert(handle, value)
    }

    /// What a file's handle names, where it names anything.
    fn get(&self, file: usize, handle: &str) -> Option<T> {
        self.by_handle.get(&file)?.get(handle).copied()
    }

    /// Record a declaration. The id is the entity's position in the config.
    ///
    /// A handle reaches this once: duplicates at a file's top level are refused
    /// by the index pass and inside an assembly body by [`check_bodies`], so a
    /// second insert under one handle would mean a reference resolves to an
    /// entity no one named. `noun` is what the panic calls the space.
    fn declare(&mut self, noun: &'static str, file: usize, handle: &str, id: T) {
        let prior = self.record(file, handle.to_string(), id);
        assert!(
            prior.is_none(),
            "{noun} handle `{handle}` declared twice in file {file}"
        );
    }
}

impl<T: Copy + Eq + Hash> HandleTable<T> {
    /// Apply an id remapping after renumbering.
    ///
    /// Stamped ids are minted in the order the instantiations completed and
    /// renumbered into source order once expansion is done; the table has to
    /// follow, or a reference resolves to the position some other entity took.
    fn renumber(&mut self, remap: &HashMap<T, T>) {
        for handles in self.by_handle.values_mut() {
            for id in handles.values_mut() {
                if let Some(fresh) = remap.get(id) {
                    *id = *fresh;
                }
            }
        }
    }
}

/// Every declared channel, found the way a document names one.
///
/// Keyed by the declaration rather than by address: two spellings of one
/// address are a refusal, not a lookup, and a reference names a handle.
pub(crate) type ChannelTable = HandleTable<ChanId>;

/// Every declared link, found the way a document names one.
///
/// The [`ChannelTable`] discipline, on the other handle space: a link is
/// referenced by handle and by nothing else, so nothing else can key it.
pub(crate) type LinkTable = HandleTable<LinkId>;

/// Every top-level mcp server that was emitted, found the way an agent body
/// names one.
///
/// Keyed by the declaring file and the server's name, which is what
/// [`FileScope::named`] answers with: a reference resolves to the definition
/// its own scope bound, whichever other file spells a server the same way.
pub(crate) type McpTable = HandleTable<McpId>;

/// What an instantiation stamped, and what kind of entity it is.
///
/// Keyed by the file the top-level instantiation was written in, the way
/// [`ChannelTable`] is: a stamped handle belongs to the file a reference from
/// outside reaches it through.
pub(crate) type StampTable = HandleTable<StampKind>;

/// The kind of entity a stamped handle names.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum StampKind {
    Agent,
    Surface,
    Component,
    Assembly,
}

impl StampKind {
    /// What instantiating a class of this kind stamps, where it stamps an
    /// entity a reference can name.
    fn of_class(kind: SymKind) -> Option<StampKind> {
        match kind {
            SymKind::AgentClass => Some(StampKind::Agent),
            SymKind::ComponentClass => Some(StampKind::Component),
            SymKind::Assembly => Some(StampKind::Assembly),
            _ => None,
        }
    }

    /// What this is, for a diagnostic that has to say what a handle reached.
    fn describe(self) -> &'static str {
        match self {
            StampKind::Agent => "an agent",
            StampKind::Surface => "a surface",
            StampKind::Component => "a component instance",
            StampKind::Assembly => "an assembly instantiation",
        }
    }
}

/// What a value written at a file's top level can name.
///
/// Bare names come from the file's scope — its own declarations and its
/// imports. A `::`-qualified name reaches a module directly, whether or not the
/// file imported anything from it: module paths are absolute from the root, and
/// an import is a convenience for spelling a name short, not a permission.
/// Trailing `.`-segments index into a table constant.
struct FileScope<'a> {
    index: &'a Index,
    file: usize,
    /// The channels declared so far. Empty while the addresses themselves are
    /// being resolved: an address cannot name a channel.
    channels: &'a ChannelTable,
    /// The links declared so far. Never empty for the same reason the channels
    /// are: a link has no address to resolve.
    links: &'a LinkTable,
    /// What the instantiations expanded so far stamped.
    stamps: &'a StampTable,
}

impl<'a> FileScope<'a> {
    /// The scope a name written in one file is resolved through.
    ///
    /// The one place the tables are put together, so that a call site cannot
    /// pass the wrong same-typed table into one of them.
    fn in_file(
        index: &'a Index,
        file: usize,
        channels: &'a ChannelTable,
        links: &'a LinkTable,
        stamps: &'a StampTable,
    ) -> FileScope<'a> {
        FileScope {
            index,
            file,
            channels,
            links,
            stamps,
        }
    }
}

impl ValueScope for FileScope<'_> {
    fn lookup(&self, path: &PathRef, span: &Span) -> Result<RVal, Diagnostic> {
        let (symbol, name, rest) = self.symbol(path, span)?;
        if symbol.kind != SymKind::Const {
            return Err(Diagnostic::at(
                format!(
                    "`{name}` names {}, which is not a value",
                    symbol.kind.describe()
                ),
                span.clone(),
            ));
        }
        let mut value = self.index.files[symbol.file]
            .consts
            .get(&name)
            .ok_or_else(|| {
                Diagnostic::at(format!("`{name}` did not resolve to a value"), span.clone())
            })?
            .clone();
        for segment in rest {
            value = table_field(&value, segment, &name)?;
        }
        Ok(value)
    }

    fn lookup_channel(&self, path: &PathRef, span: &Span) -> Result<ChanId, Diagnostic> {
        let (symbol, name, rest) = self.symbol(path, span)?;
        self.channel_of(&symbol, &name, &rest, span)
    }

    fn lookup_chan_target(&self, path: &PathRef, span: &Span) -> Result<RChanRef, Diagnostic> {
        let (symbol, name, rest) = self.symbol(path, span)?;
        // A stamped handle is reached through the instance that stamped it, and
        // which of the two spaces it lands in is the table's answer, not the
        // symbol's: the symbol is the instantiation either way.
        if !rest.is_empty() || symbol.kind != SymKind::Link {
            if symbol.kind == SymKind::Instance
                && let Some(id) = self.links.get(symbol.file, &dotted_path(&name, &rest))
            {
                return Ok(RChanRef::Link(id));
            }
            return self
                .channel_of(&symbol, &name, &rest, span)
                .map(RChanRef::Decl);
        }
        self.links
            .get(symbol.file, &name)
            .map(RChanRef::Link)
            .ok_or_else(|| Diagnostic::at(format!("link `{name}` did not resolve"), span.clone()))
    }
}

impl FileScope<'_> {
    /// The channel an already-resolved symbol and its `.`-segments name.
    ///
    /// Split out of [`ValueScope::lookup_channel`] so that the channel-target
    /// lookup, which has resolved the symbol to ask about links first, does not
    /// resolve it a second time.
    fn channel_of(
        &self,
        symbol: &Symbol,
        name: &str,
        rest: &[&Spanned<String>],
        span: &Span,
    ) -> Result<ChanId, Diagnostic> {
        if let Some(segment) = rest.first() {
            // A channel an instantiation stamped is named through the handle it
            // was stamped under, and that handle is what the table holds it by.
            if symbol.kind != SymKind::Instance {
                return Err(no_such_segment(name, None, segment));
            }
            let dotted = dotted_path(name, rest);
            return self.channels.get(symbol.file, &dotted).ok_or_else(|| {
                Diagnostic::at(
                    format!("`{name}` stamps no channel `{dotted}`"),
                    span.clone(),
                )
            });
        }
        if symbol.kind != SymKind::Channel {
            return Err(Diagnostic::at(
                format!("`{name}` names {}, not a channel", symbol.kind.describe()),
                span.clone(),
            ));
        }
        self.channels.get(symbol.file, name).ok_or_else(|| {
            Diagnostic::at(
                format!("channel `{name}` did not resolve to an address"),
                span.clone(),
            )
        })
    }
}

impl FileScope<'_> {
    /// The declaration a class path names.
    ///
    /// A class is named directly: there is no instance to reach one through, so
    /// a `.`-segment after the name is a path that names nothing.
    fn class(&self, path: &PathRef, span: &Span) -> Result<(String, Symbol), Diagnostic> {
        let (symbol, name, rest) = self.symbol(path, span)?;
        if let Some(segment) = rest.first() {
            return Err(Diagnostic::at(
                format!(
                    "a class is named directly; `.{}` names nothing in `{name}`",
                    segment.value()
                ),
                segment.span().clone(),
            ));
        }
        Ok((name, symbol))
    }

    /// The declaration a bare name reaches through this file's scope.
    ///
    /// The forms that take a name rather than a path — an `mcp_server`
    /// reference — resolve through this: there is no module to qualify and no
    /// instance to reach through, so the file's scope is the whole question.
    fn named(&self, name: &Spanned<String>) -> Result<Symbol, Diagnostic> {
        match self.index.files[self.file].scope.get(name.value()) {
            Some(binding) => Ok(binding.symbol.clone()),
            None => Err(Diagnostic::at(
                format!(
                    "`{}` is not declared in {}",
                    name.value(),
                    scope_label(&self.index.files[self.file].key)
                ),
                name.span().clone(),
            )),
        }
    }

    /// The declaration a path names, and whatever `.`-segments follow it.
    fn symbol<'p>(
        &self,
        path: &'p PathRef,
        span: &Span,
    ) -> Result<(Symbol, String, Vec<&'p Spanned<String>>), Diagnostic> {
        let (source, name, rest) = self.qualified(path, span)?;
        let file = &self.index.files[source];
        let symbol = match self.index.files[self.file].scope.get(&name) {
            // A bare name is whatever the file's scope says, including an
            // import; a qualified one is the module's own declaration.
            Some(binding) if source == self.file => binding.symbol.clone(),
            _ => match file.locals.get(&name) {
                Some(symbol) => symbol.clone(),
                None => {
                    return Err(Diagnostic::at(
                        format!("`{name}` is not declared in {}", scope_label(&file.key)),
                        span.clone(),
                    ));
                }
            },
        };
        Ok((symbol, name, rest))
    }

    /// Split a path into the module it names, the item in it, and whatever
    /// `.`-segments follow.
    ///
    /// A `::` segment after a `.` segment is refused: module qualification
    /// leads, instance access follows, and the mix in the other order names
    /// nothing.
    fn qualified<'p>(
        &self,
        path: &'p PathRef,
        span: &Span,
    ) -> Result<(usize, String, Vec<&'p Spanned<String>>), Diagnostic> {
        let mut modules = vec![path.head.value().clone()];
        let mut rest: Vec<&Spanned<String>> = Vec::new();
        for segment in &path.segs {
            match segment {
                PathSeg::Module(seg) => {
                    if !rest.is_empty() {
                        return Err(Diagnostic::at(
                            "a `::` module segment cannot follow a `.` segment",
                            seg.name.span().clone(),
                        ));
                    }
                    modules.push(seg.name.value().clone());
                }
                PathSeg::Inst(seg) => rest.push(&seg.name),
            }
        }
        let name = modules.pop().expect("a path has a head");
        if modules.is_empty() {
            return Ok((self.file, name, rest));
        }
        let key = modules.join("::");
        let Some(&source) = self.index.by_key.get(&key) else {
            return Err(Diagnostic::at(format!("no module `{key}`"), span.clone()));
        };
        Ok((source, name, rest))
    }
}

/// One `.`-segment of access into a table value.
fn table_field(value: &RVal, field: &Spanned<String>, owner: &str) -> Result<RVal, Diagnostic> {
    let RValue::Table(entries) = value.value() else {
        return Err(Diagnostic::at(
            format!(
                "`{owner}` is {}, not a table; `.{}` names nothing in it",
                value.value().kind(),
                field.value()
            ),
            field.span().clone(),
        ));
    };
    match entries.iter().find(|(key, _)| key == field.value()) {
        Some((_, found)) => Ok(found.clone()),
        None => {
            let keys: Vec<&str> = entries.iter().map(|(key, _)| key.as_str()).collect();
            Err(Diagnostic::at(
                format!(
                    "`{owner}` has no key `{}`; it has {}",
                    field.value(),
                    if keys.is_empty() {
                        "none".to_string()
                    } else {
                        keys.join(", ")
                    }
                ),
                field.span().clone(),
            ))
        }
    }
}

/// What a file is called in a "not declared in …" message.
fn scope_label(key: &str) -> String {
    if key.is_empty() {
        "this file".to_string()
    } else {
        format!("module `{key}`")
    }
}

/// What a name means where an item is being resolved.
///
/// Three layers, innermost first: the parameters bound by the instantiation
/// being expanded, the channels that instantiation stamped, and the scope of
/// the file the item was written in. The first two are empty for an item
/// written at a file's top level, which is why one type serves both.
///
/// The layers can never both answer for a parameter: a parameter may not
/// collide with any name its file reaches, which the index refuses at the class
/// definition.
struct Scope<'a> {
    outer: FileScope<'a>,
    /// The instantiation's bindings, where there is an instantiation.
    params: Option<&'a ParamBindings>,
    /// The handle every entity of this body is stamped under, where the body is
    /// an assembly's. Relative to the authority root: it is what the handle
    /// tables are keyed by, and a reference written in the same authority root
    /// spells it.
    prefix: Option<&'a HandlePath>,
    /// The authority root's own namespace: the mount's name where this is a
    /// config-carrying mount's text, and nothing where it is the deployment's.
    /// It leads every handle that is *emitted* and no handle that is looked up,
    /// because a fragment's references are written in its own terms.
    mount: Option<&'a HandlePath>,
    /// The mount's ceiling, where this is a config-carrying mount's top level.
    /// A `principal` written here with no `under` takes it as its parent. Only
    /// the top level carries it: a `principal` is an item, never a body's.
    ceiling: Option<&'a HandlePath>,
    /// The file the top-level instantiation was written in. Stamped handles
    /// belong to it rather than to the file that declared the assembly, because
    /// that is the file a reference from outside reaches them through.
    root: usize,
}

impl<'a> Scope<'a> {
    /// The scope of a file's own top level: no parameters, nothing stamped.
    fn top(
        index: &'a Index,
        file: usize,
        channels: &'a ChannelTable,
        links: &'a LinkTable,
        stamps: &'a StampTable,
    ) -> Scope<'a> {
        Scope {
            outer: FileScope::in_file(index, file, channels, links, stamps),
            params: None,
            prefix: None,
            mount: None,
            ceiling: None,
            root: file,
        }
    }

    /// The parameter a path leads with, where it leads with one.
    ///
    /// A `::`-qualified path names a module, and a module is never a parameter.
    fn param(&self, path: &PathRef) -> Option<&ParamVal> {
        if path
            .segs
            .iter()
            .any(|seg| matches!(seg, PathSeg::Module(_)))
        {
            return None;
        }
        self.params?.get(path.head.value())
    }

    /// The `.`-segments a path carries after its head.
    fn segments(path: &PathRef) -> Vec<&Spanned<String>> {
        path.segs
            .iter()
            .filter_map(|seg| match seg {
                PathSeg::Inst(seg) => Some(&seg.name),
                PathSeg::Module(_) => None,
            })
            .collect()
    }

    /// The handle an entity written here is looked up by: what a reference in
    /// the same authority root spells, and what the handle tables are keyed by.
    fn key(&self, name: Spanned<String>) -> HandlePath {
        HandlePath::stamp(self.prefix, name)
    }

    /// The handle an entity written here is stamped under.
    fn handle(&self, name: Spanned<String>) -> HandlePath {
        namespaced(self.mount, self.key(name))
    }

    /// The handle a `principal` named here carries.
    ///
    /// One segment under the authority root's namespace, never under the
    /// enclosing body's prefix: a principal belongs to the text that declares
    /// it, and a `new y: B under q` written at any depth of a fragment's own
    /// assembly names the same `q` the fragment's top level declared. Every
    /// site that mints or resolves one goes through this: a handle minted bare
    /// where the model holds a namespaced one reads in derivation as a stamp
    /// under a label with no authority, which is an assertion rather than a
    /// refusal.
    fn principal_handle(&self, name: Spanned<String>) -> HandlePath {
        HandlePath::stamp(self.mount, name)
    }

    /// What this body stamped in one handle space under the name a path spells.
    fn stamped_in<T: Copy>(&self, table: &HandleTable<T>, path: &PathRef) -> Option<T> {
        let prefix = self.prefix?;
        let head = format!("{}.{}", prefix.dotted(), path.head.value());
        table.get(self.root, &dotted_path(&head, &Scope::segments(path)))
    }

    /// The channel this body stamped under the name a path spells, if any.
    fn stamped(&self, path: &PathRef) -> Option<ChanId> {
        self.stamped_in(self.outer.channels, path)
    }

    /// The link this body stamped under the name a path spells, if any.
    fn stamped_link(&self, path: &PathRef) -> Option<LinkId> {
        self.stamped_in(self.outer.links, path)
    }

    /// The declaration a class path names.
    fn class(&self, path: &PathRef, span: &Span) -> Result<(String, Symbol), Diagnostic> {
        self.outer.class(path, span)
    }

    /// The declaration a bare name reaches through the file's scope.
    fn named(&self, name: &Spanned<String>) -> Result<Symbol, Diagnostic> {
        self.outer.named(name)
    }

    /// The declaration a path names, and whatever `.`-segments follow it.
    fn symbol<'p>(
        &self,
        path: &'p PathRef,
        span: &Span,
    ) -> Result<(Symbol, String, Vec<&'p Spanned<String>>), Diagnostic> {
        self.outer.symbol(path, span)
    }

    /// Split a path into the module it names, the item in it, and the rest.
    fn qualified<'p>(
        &self,
        path: &'p PathRef,
        span: &Span,
    ) -> Result<(usize, String, Vec<&'p Spanned<String>>), Diagnostic> {
        self.outer.qualified(path, span)
    }
}

impl ValueScope for Scope<'_> {
    fn lookup(&self, path: &PathRef, span: &Span) -> Result<RVal, Diagnostic> {
        let Some(bound) = self.param(path) else {
            return self.outer.lookup(path, span);
        };
        let ParamVal::Value(value) = bound else {
            return Err(Diagnostic::at(
                format!(
                    "parameter `{}` names {}, which is not a value",
                    path.head.value(),
                    bound.kind()
                ),
                span.clone(),
            ));
        };
        let mut value = value.clone();
        for segment in Scope::segments(path) {
            value = table_field(&value, segment, path.head.value())?;
        }
        Ok(value)
    }

    fn lookup_channel(&self, path: &PathRef, span: &Span) -> Result<ChanId, Diagnostic> {
        let Some(bound) = self.param(path) else {
            // A body's own channels before the file's: the body is the inner
            // scope, and a reference written in it means what it stamped.
            if let Some(id) = self.stamped(path) {
                return Ok(id);
            }
            // A handle this body stamped as a link is a declaration the outer
            // scope cannot see, so it would report a name that plainly exists
            // as naming nothing.
            if self.stamped_link(path).is_some() {
                return Err(Diagnostic::at(
                    format!(
                        "`{}` names a link, not a channel",
                        dotted_path(path.head.value(), &Scope::segments(path))
                    ),
                    span.clone(),
                ));
            }
            return self.outer.lookup_channel(path, span);
        };
        if let Some(segment) = Scope::segments(path).first() {
            return Err(no_such_segment(
                path.head.value(),
                Some("parameter"),
                segment,
            ));
        }
        match bound {
            ParamVal::Chan(id) => Ok(*id),
            other => Err(Diagnostic::at(
                format!(
                    "parameter `{}` names {}, not a channel",
                    path.head.value(),
                    other.kind()
                ),
                span.clone(),
            )),
        }
    }

    fn lookup_chan_target(&self, path: &PathRef, span: &Span) -> Result<RChanRef, Diagnostic> {
        // A parameter is never a link — an assembly takes channels, and a link
        // has no address to hand across a parameter list — so a bound name is
        // the channel lookup's whole business.
        if self.param(path).is_none()
            && let Some(id) = self.stamped_link(path)
        {
            return Ok(RChanRef::Link(id));
        }
        if self.param(path).is_none() && self.stamped(path).is_none() {
            return self.outer.lookup_chan_target(path, span);
        }
        self.lookup_channel(path, span).map(RChanRef::Decl)
    }
}

// ── pass 4a: entities that need no class ─────────────────────────────────────
//
// Everything a document declares outright — channels, pins, the named
// definitions, grants and the server's own sections — resolves here, before any
// class is instantiated, because none of it depends on one. What is left for
// expansion is the forms whose meaning is a class's: a surface's components and
// every `new`.

/// Whether a grant may name an entity of this kind at all.
///
/// Carried alongside a withheld handle so that withholding suppresses only the
/// diagnostic it should — "names nothing" — and never the one that says a
/// grant cannot name a repo. A broken body and an illegal grant are
/// independent mistakes, and the report states both on the first compile.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Grantable {
    Yes,
    No,
}

/// The handles an emission pass declared but did not put in the model.
///
/// Two shapes, because there are two ways an entity goes missing. A handle is
/// one entity whose own body was refused. A prefix is an instantiation that
/// never expanded: what it would have stamped is unknowable, so everything
/// under the prefix counts as declared, while the prefix itself — the
/// instantiation handle — names no entity and does not.
#[derive(Default)]
struct Withheld {
    handles: HashMap<String, Grantable>,
    prefixes: HashSet<String>,
    /// The slugs of the withheld surfaces that had computed one. A handle says
    /// nothing about a slug, and a contribution names a surface by slug alone,
    /// so the merge needs the spelling itself to stay silent about a surface the
    /// operator did write.
    surface_slugs: HashSet<String>,
    /// How many withheld surfaces had no slug worth recording, their own slug
    /// value being what was refused. A surface whose slug is unknowable may be
    /// the one a contribution names, so one of these silences the merge about
    /// every unknown slug.
    slugless_surfaces: usize,
    /// The slugs the withheld `extend surface` blocks named. A withheld block
    /// may be the one that placed its surface's chrome, so the chrome count is
    /// silent about a surface one of these names: the author is already being
    /// told what in the block was refused.
    contribution_slugs: HashSet<String>,
    /// How many withheld contributions named no slug this pass can spell, their
    /// own head value being what was refused. One of these may have been any
    /// surface's chrome, so it silences the chrome count everywhere.
    slugless_contributions: usize,
}

impl Withheld {
    /// Whether a grant naming this handle names something that was declared
    /// and could hold authority.
    fn grantable(&self, handle: &str) -> bool {
        match self.handles.get(handle) {
            Some(kind) => *kind == Grantable::Yes,
            None => self.prefixes.iter().any(|prefix| {
                handle
                    .strip_prefix(prefix)
                    .is_some_and(|rest| rest.starts_with('.'))
            }),
        }
    }
}

/// What an emission pass produced: the model, and the entities it withheld.
///
/// A withheld entity is one whose body did not resolve whole. It is deliberately
/// absent from the model — no later pass may read a half-resolved value — but it
/// was still *declared*, and a check that reads absence as "never written" would
/// manufacture a second, false diagnostic about an entity the operator did write.
/// The handles are kept for exactly those checks. Every withholding site
/// registers, whatever the kind: a reader of the set may rely on it holding
/// every withheld handle rather than on which kinds a given check looks up.
#[derive(Default)]
struct Emitted {
    config: ResolvedConfig,
    withheld: Withheld,
    /// `extend surface` blocks, until the merge lands their components on the
    /// surfaces they name. Emission-time state, beside the withheld handles and
    /// for the same reason: the resolved model holds what a document *is*, and
    /// a contribution is a step on the way to one merged surface.
    surface_exts: Vec<RSurfaceExt>,
}

impl Deref for Emitted {
    type Target = ResolvedConfig;

    fn deref(&self) -> &ResolvedConfig {
        &self.config
    }
}

impl DerefMut for Emitted {
    fn deref_mut(&mut self) -> &mut ResolvedConfig {
        &mut self.config
    }
}

impl Emitted {
    /// Record that an entity was declared under this handle and withheld.
    fn withhold(&mut self, handle: &HandlePath, grantable: Grantable) {
        self.withheld.handles.insert(handle.dotted(), grantable);
    }

    /// Record the slug a withheld surface computed, or that it computed none.
    ///
    /// `checkable` is the surface's own predicate for whether the slug it holds
    /// is the one the operator wrote: a refused slug value leaves the handle
    /// standing in for it, and a handle is not a spelling anybody proposed.
    fn withhold_surface_slug(&mut self, slug: &Spanned<String>, checkable: bool) {
        match checkable {
            true => {
                self.withheld.surface_slugs.insert(slug.value().clone());
            }
            false => self.withheld.slugless_surfaces += 1,
        }
    }

    /// Record the slug a withheld `extend surface` block named, or that it
    /// named none.
    ///
    /// Recorded whatever the block was refused for: which component of it did
    /// not resolve says nothing about whether the block was the surface's
    /// chrome, and a component that did not resolve at all cannot be asked.
    fn withhold_contribution(&mut self, slug: Option<&Spanned<String>>) {
        match slug {
            Some(slug) => {
                self.withheld
                    .contribution_slugs
                    .insert(slug.value().clone());
            }
            None => self.withheld.slugless_contributions += 1,
        }
    }

    /// Record that an instantiation was declared and never expanded: whatever
    /// it would have stamped is declared too, under its handle as a prefix.
    fn withhold_stamps(&mut self, handle: &str) {
        self.withheld.prefixes.insert(handle.to_string());
    }

    /// The declaration reached the model after all: it is no longer withheld.
    ///
    /// The instantiation paths register the handle before they emit, so that
    /// every way of not reaching the model — a refused body, a class that did
    /// not resolve, arguments that did not bind — leaves the handle in the set
    /// without each of them having to remember to say so.
    ///
    /// Keyed by the dotted handle, which is one entity's only because the
    /// pipeline stops on any index error before emission ever runs: two
    /// declarations of one handle never reach this pass together.
    fn emitted(&mut self, handle: &HandlePath) {
        self.withheld.handles.remove(&handle.dotted());
    }
}

/// Resolve every class-free declaration in every file.
///
/// What a config-carrying mount's files resolve under.
///
/// One per mounted root, shared by every file of its tree: the stamp the mount
/// is recorded as, and the handle everything it declares hangs beneath.
struct MountSite {
    stamp: StampId,
    prefix: HandlePath,
    /// The principal the mounts document declares the mount `under`. A
    /// principal the fragment declares with no `under` of its own hangs here,
    /// which is what roots every chain in a fragment at the ceiling.
    ceiling: HandlePath,
}

/// Every config-carrying mount, as expansion needs it.
///
/// One argument rather than two: the stamps seed the recorded list and the
/// sites index the files, and a call that passed one without the other would
/// expand a fragment under a stamp nothing recorded.
struct Fragments<'a> {
    /// The mount stamps, in `MountedRoot` order, which is `StampId` order.
    stamps: Vec<RStamp>,
    /// Parallel to the loaded files: what each one resolves under.
    sites: &'a [Option<MountSite>],
}

/// Mint one stamp per config-carrying mount, and say which files belong to it.
///
/// The stamps come first in the recorded list, before expansion records any of
/// its own, because a [`StampId`] is a position in that list and the frames the
/// fragments are expanded under carry one.
///
/// A mount stamp writes no body: `wrote_body = false` is what makes its ceiling
/// exactly the principal it is `under` — the narrowing and dead-ceiling passes
/// both return at once for a stamp that wrote nothing — and the mount is the
/// operator's declaration of that boundary, not a narrowing of it.
fn mount_sites(
    files: &[(String, File)],
    mounted: &[MountedRoot],
) -> (Vec<RStamp>, Vec<Option<MountSite>>) {
    let stamps: Vec<RStamp> = mounted
        .iter()
        .map(|root| RStamp {
            handle: HandlePath(vec![Spanned::new(root.mount.clone(), root.span.clone())]),
            origin: StampOrigin::Mount,
            package: None,
            packaged_site: false,
            parent: None,
            under: Some(HandlePath(vec![Spanned::new(
                root.under.clone(),
                root.under_span.clone(),
            )])),
            under_span: Some(root.under_span.clone()),
            wrote_body: false,
            grants: None,
            surfaces: None,
            fuel: None,
            acls: Vec::new(),
            handed: Vec::new(),
            span: root.span.clone(),
        })
        .collect();
    let slots: HashMap<&str, usize> = mounted
        .iter()
        .enumerate()
        .map(|(index, root)| (root.mount.as_str(), index))
        .collect();
    let sites = files
        .iter()
        .map(|(key, _)| {
            let (mount, _) = mount_of(key)?;
            let index = *slots.get(mount)?;
            Some(MountSite {
                stamp: StampId(index),
                prefix: HandlePath(vec![Spanned::new(
                    mounted[index].mount.clone(),
                    mounted[index].span.clone(),
                )]),
                ceiling: HandlePath(vec![Spanned::new(
                    mounted[index].under.clone(),
                    mounted[index].under_span.clone(),
                )]),
            })
        })
        .collect();
    (stamps, sites)
}

/// Refuse a mount name that a deployment-tree file already declares.
///
/// A mount's name prefixes every handle its config declares, so a deployment
/// handle of the same name and a fragment handle under it are two spellings
/// that read as one another's. The mount's name is the mounts document's and
/// the handle is the deployment's; either is editable, and the refusal names
/// both so it is clear which.
fn check_mount_names(
    files: &[(String, File)],
    mounted: &[MountedRoot],
    errors: &mut Vec<Diagnostic>,
) {
    if mounted.is_empty() {
        return;
    }
    let names: HashMap<&str, &MountedRoot> = mounted
        .iter()
        .map(|root| (root.mount.as_str(), root))
        .collect();
    for (key, file) in files {
        if is_packaged(key) || is_mounted(key) {
            continue;
        }
        for item in &file.items {
            let Some((kind, name)) = declared_name(item.value()) else {
                continue;
            };
            let Some(root) = names.get(name.value().as_str()) else {
                continue;
            };
            errors.push(two_site(
                format!(
                    "`{}` is a mount and {} here; a mount's name prefixes everything its \
                     config declares",
                    root.mount,
                    kind.describe()
                ),
                root.span.clone(),
                "the handle it collides with",
                name.span().clone(),
            ));
        }
    }
}

/// Refuse a config-carrying mount whose ceiling names no principal.
///
/// The mount stamp is minted before any principal is emitted — `under` is
/// carried from the mounts document, where no principal can be declared — so
/// the name is checked here, once every principal the deployment writes is in
/// the model. It has to be a refusal and not a later assertion: derivation
/// resolves a stamp's `under` through a map it expects resolution to have
/// filled, and reaches an `unreachable!` for a label with no authority.
fn check_mount_ceilings(
    config: &ResolvedConfig,
    withheld: &Withheld,
    errors: &mut Vec<Diagnostic>,
) {
    for stamp in &config.stamps {
        if !stamp.is_mount() {
            continue;
        }
        let Some(under) = &stamp.under else {
            continue;
        };
        let label = under.dotted();
        let declared = config
            .principals
            .iter()
            .find(|principal| principal.handle.dotted() == label);
        match declared.map(|principal| principal.origin) {
            // The deployment's own: what a ceiling is.
            Some(None) => continue,
            // A fragment's. A mount's ceiling is the operator's to write, and a
            // mount naming one a mount declares would be a ceiling inside the
            // authority it bounds. Only reachable across authority roots, since
            // a fragment principal's handle leads with its own mount's name.
            Some(Some(StampId(origin))) => {
                errors.push(Diagnostic::at(
                    format!(
                        "`{}` is under `{label}`, which the mount `{}` declares; a mount's \
                         ceiling is the deployment's to write",
                        stamp.handle.dotted(),
                        config.stamps[origin].handle.dotted()
                    ),
                    stamp
                        .under_span
                        .clone()
                        .expect("a mount stamp carries its `under` clause"),
                ));
                continue;
            }
            None => {}
        }
        // A principal whose own body was refused was withheld where it was
        // written, and that diagnostic is the answer; a second one here would
        // send the operator to the mounts document for a fault in the root.
        if withheld.grantable(&label) || withheld.handles.contains_key(&label) {
            continue;
        }
        errors.push(Diagnostic::at(
            format!(
                "`{}` is under `{label}`, which the deployment declares no `principal` for",
                stamp.handle.dotted()
            ),
            stamp
                .under_span
                .clone()
                .expect("a mount stamp carries its `under` clause"),
        ));
    }
}

/// Channels go first and in two steps — every address, then every body —
/// because a matcher elsewhere in the document names a channel by handle and
/// gets a [`ChanId`] back, and an address itself can name no channel.
fn emit_entities(
    index: &Index,
    files: Vec<(String, File)>,
    mounted: &[MountedRoot],
    errors: &mut Vec<Diagnostic>,
) -> Emitted {
    // Every file of a config-carrying mount's tree resolves under that mount's
    // stamp and stamps its handles under the mount's name. The stamps are
    // minted here, before anything is emitted, because a `StampId` is a
    // position in the recorded list and the frames expansion builds carry one.
    let (mount_stamps, sites) = mount_sites(&files, mounted);
    // Taken before the files are consumed into their item lists: a class's
    // identity is its declaring file's, and only the file carries it.
    let declaring: Vec<Declaring> = files
        .iter()
        .map(|(key, file)| Declaring {
            spec_sha256: file.source_sha256.clone(),
            package: is_packaged(key).then(|| module_name(key).to_string()),
        })
        .collect();
    let modules: Vec<Vec<Spanned<Item>>> = files.into_iter().map(|(_, file)| file.items).collect();
    let mut config = Emitted::default();
    let (mut channels, declared, minted) = channel_addresses(index, &modules, errors);
    let (mut links, minted_links) = link_handles(&modules);
    let mut stamps = StampTable::default();
    // Expansion runs between the addresses and the bodies: an assembly stamps
    // channels of its own, and a reference anywhere in the document may name
    // one of them.
    let Expansion {
        stamped,
        stamps: recorded,
        handed,
        failed,
    } = {
        let mut handles = Handles {
            channels: &mut channels,
            links: &mut links,
        };
        expand_assemblies(
            index,
            &modules,
            &mut handles,
            &mut stamps,
            (minted, minted_links),
            Fragments {
                stamps: mount_stamps,
                sites: &sites,
            },
            errors,
        )
    };
    // An instantiation that was refused stamped nothing, and what it would
    // have stamped is not knowable: the whole space under its handle is
    // registered as declared so a grant naming one of those entities is not
    // reported as naming nothing.
    for (position, offset) in &failed {
        if let Item::Inst(inst) = modules[*position][*offset].value() {
            config.withhold_stamps(inst.handle.value());
        }
    }
    config.stamps = recorded;
    config.handed_principals = handed;
    let classes = component_classes(
        index, &modules, &declaring, &channels, &links, &stamps, errors,
    );
    let agents = agent_classes(&modules);
    let mcps = mcp_definitions(
        index,
        &modules,
        &channels,
        &links,
        &stamps,
        &mut config,
        errors,
    );

    // Section multiplicity is decided over the whole document before any body
    // is resolved: the walk is flat across every file, so the same section
    // written in two imported files is the same duplicate.
    let mut written: Vec<((usize, usize), &SectionNode)> = Vec::new();
    for (position, items) in modules.iter().enumerate() {
        for (offset, item) in items.iter().enumerate() {
            if let Item::Section(node) = item.value() {
                written.push(((position, offset), node));
            }
        }
    }
    let duplicates = duplicate_sections(
        written.into_iter(),
        "a document",
        crate::model::CONFIG_BLOCK_KINDWORDS,
        errors,
    );

    let tables = Tables {
        index,
        channels: &channels,
        links: &links,
        stamps: &stamps,
        classes: &classes,
        agents: &agents,
        mcps: &mcps,
    };
    for (position, items) in modules.into_iter().enumerate() {
        let site = sites[position].as_ref();
        let mut scope = Scope::top(index, position, &channels, &links, &stamps);
        // A fragment's top level is the mount's body: its handles hang beneath
        // the mount's name, and what it emits belongs to the mount's stamp.
        if let Some(site) = site {
            scope.mount = Some(&site.prefix);
            scope.ceiling = Some(&site.ceiling);
        }
        for (offset, item) in items.into_iter().enumerate() {
            // Only a section can be in the set, and a refused one is dropped
            // whole rather than resolved.
            if duplicates.contains(&(position, offset)) {
                continue;
            }
            let declaration = declared.get(&(position, offset)).cloned();
            let marks = Marks::of(&config);
            emit_item(
                item.into_value(),
                declaration,
                &scope,
                &tables,
                &mut config,
                errors,
            );
            if let Some(site) = site {
                check_mounted_kinds(marks, &config, &config.stamps[site.stamp.0], errors);
            }
            marks.attribute(&mut config, site.map(|site| site.stamp));
        }
    }
    // Stamped channels take the ids after every declared one, and they were
    // minted in this order: emitting them in it is what keeps a `ChanId` the
    // position it indexes.
    for item in stamped {
        emit_stamped(item, &tables, &mut config, errors);
    }
    config
}

/// A channel statement's resolved address, and the id minted for it.
///
/// A tuning has no handle and so no id: it is a matcher, not an identity.
type ChannelDecl = (Spanned<String>, Option<ChanId>);

/// The address of every channel in the document, and the table a reference to
/// one resolves through.
///
/// Keyed by position rather than carried on the item, because the item itself
/// is handed to the emission pass whole and by value.
fn channel_addresses(
    index: &Index,
    modules: &[Vec<Spanned<Item>>],
    errors: &mut Vec<Diagnostic>,
) -> (ChannelTable, HashMap<(usize, usize), ChannelDecl>, usize) {
    let mut channels = ChannelTable::default();
    let mut declared = HashMap::new();
    // An address resolves under a scope with no channels in it: an address is
    // what a channel *is*, so naming one here would be circular.
    let empty = ChannelTable::default();
    let nolinks = LinkTable::default();
    let unstamped = StampTable::default();
    let mut next = 0;
    for (position, items) in modules.iter().enumerate() {
        let scope = Scope::top(index, position, &empty, &nolinks, &unstamped);
        for (offset, item) in items.iter().enumerate() {
            let Item::Channel(def) = item.value() else {
                continue;
            };
            let (addr, handle) = match &**def {
                ChannelDef::Decl(decl) => (&decl.addr, Some(&decl.handle)),
                ChannelDef::Tuning(tuning) => (&tuning.addr, None),
            };
            match resolve_address(addr, &scope) {
                Ok(address) => {
                    let id = handle.map(|handle| {
                        let id = ChanId(next);
                        channels.declare("channel", position, handle.value(), id);
                        next += 1;
                        id
                    });
                    declared.insert((position, offset), (address, id));
                }
                Err(error) => errors.push(error),
            }
        }
    }
    (channels, declared, next)
}

/// Every top-level link's handle, and how many ids they took.
///
/// A separate walk from the channels' because there is nothing to resolve: a
/// link declares a handle and stops. The ids are minted in source order and the
/// emission pass pushes in the same order, which is what makes a [`LinkId`] the
/// position it indexes.
fn link_handles(modules: &[Vec<Spanned<Item>>]) -> (LinkTable, usize) {
    let mut links = LinkTable::default();
    let mut next = 0;
    for (position, items) in modules.iter().enumerate() {
        for item in items {
            let Item::Link(stmt) = item.value() else {
                continue;
            };
            links.declare("link", position, stmt.handle.value(), LinkId(next));
            next += 1;
        }
    }
    (links, next)
}

/// Every top-level mcp server, emitted, and the table an agent's reference to
/// one resolves through.
///
/// Ahead of every agent body because an agent may name a server declared in a
/// file emitted after its own. An id is minted only for a definition that is
/// pushed, from the length of the list it is pushed onto, so a refused body
/// leaves no hole and every [`McpId`] is the position it indexes.
///
/// After expansion, and over the tables the per-file loop uses: an attr value
/// may be a matcher naming any channel, a stamped one included, and it resolves
/// here exactly as it would at the definition's own item.
fn mcp_definitions(
    index: &Index,
    modules: &[Vec<Spanned<Item>>],
    channels: &ChannelTable,
    links: &LinkTable,
    stamps: &StampTable,
    config: &mut Emitted,
    errors: &mut Vec<Diagnostic>,
) -> McpTable {
    let mut table = McpTable::default();
    for (position, items) in modules.iter().enumerate() {
        let scope = Scope::top(index, position, channels, links, stamps);
        for item in items {
            let Item::McpServer(def) = item.value() else {
                continue;
            };
            // An mcp server has no wire identity of its own, so a withheld one
            // has no spelling to check.
            let Some(named) = resolve_named((**def).clone(), None, &scope, config, errors) else {
                continue;
            };
            let id = McpId(config.mcp_servers.len());
            table.declare("mcp server", position, def.name.value(), id);
            config.mcp_servers.push(named);
        }
    }
    table
}

/// A `keyword name { attrs }` definition with its attrs resolved, or nothing
/// if any of them was refused.
///
/// A refused definition is withheld, so the identity pass will not see it;
/// `identity` is the family its handle is still checked as a spelling of, for
/// a keyword that has one.
fn resolve_named<A>(
    def: NamedAttrDef<A>,
    identity: Option<Family>,
    scope: &Scope<'_>,
    config: &mut Emitted,
    errors: &mut Vec<Diagnostic>,
) -> Option<RNamed<A::Output>>
where
    A: MapValues<Spanned<Value>, RVal> + MapDepths,
{
    let NamedAttrDef { doc, name, body } = def;
    let (attrs, refused) = resolve_attrs(body.attrs, scope, errors);
    let handle = HandlePath(vec![name]);
    if refused.any() {
        if let Some(family) = identity {
            check_charset(&named_slug(&handle), family, errors);
        }
        config.withhold(&handle, Grantable::No);
        return None;
    }
    Some(RNamed { handle, attrs, doc })
}

/// One top-level declaration, resolved into whatever it contributes.
///
/// `declaration` is a channel statement's pre-resolved address and minted id,
/// and nothing for every other form.
fn emit_item(
    item: Item,
    declaration: Option<ChannelDecl>,
    scope: &Scope<'_>,
    tables: &Tables<'_>,
    config: &mut Emitted,
    errors: &mut Vec<Diagnostic>,
) {
    let classes = tables.classes;
    match item {
        // Constants resolved in pass 3, and a class is consumed by the
        // instantiation that expands it.
        Item::ConstDef(_) | Item::Component(_) | Item::Agent(_) | Item::Assembly(_) => {}
        Item::Surface(def) => emit_surface(*def, scope, classes, config, errors),
        Item::SurfaceExt(def) => emit_surface_ext(*def, scope, classes, config, errors),
        Item::Inst(inst) => emit_inst(*inst, scope, tables, config, errors),
        Item::UuidPins(pins) => {
            for pin in pins.pins {
                match emit_pin(pin) {
                    Ok(pin) => config.uuid_pins.push(pin),
                    Err(error) => errors.push(error),
                }
            }
        }
        Item::Channel(def) => emit_channel(*def, declaration, scope, config, errors),
        Item::Link(stmt) => emit_link(*stmt, scope, config),
        Item::Principal(def) => emit_principal(*def, scope, config, errors),
        Item::Remote(def) => {
            let handle = HandlePath(vec![def.name.clone()]);
            let (attrs, mut refused) = resolve_attrs(def.attrs, scope, errors);
            // A remote's vocabulary carries no `slug`: its handle is its
            // identity, and there is nothing else it could be spelled as.
            let slug = Spanned::new(handle.dotted(), def.name.span().clone());
            // The acls are checked whatever the attrs did — they read none of
            // the refused values — and a refused body withholds the entity so
            // no later pass reads a substitute.
            let acls = emit_acls(def.acls, scope, errors, &mut refused);
            if refused.any() {
                check_charset(&slug, Family::Remote, errors);
                config.withhold(&handle, Grantable::Yes);
            } else {
                config.remotes.push(RRemote {
                    handle,
                    slug,
                    attrs,
                    acls,
                    doc: def.doc,
                });
            }
        }
        Item::Webhook(def) => {
            let handle = HandlePath(vec![def.name.clone()]);
            let (attrs, mut refused) = resolve_attrs(def.attrs, scope, errors);
            let (slug, checkable) = slug_position(
                attrs.slug.as_ref().map(|attr| &attr.value),
                &refused,
                &handle,
                def.name.span(),
                errors,
            );
            let blocks = emit_webhook_blocks(
                &def.blocks,
                &format!("webhook `{}`", slug.value()),
                scope,
                errors,
                &mut refused,
            );
            if refused.any() {
                if checkable {
                    check_charset(&slug, Family::Webhook, errors);
                }
                config.withhold(&handle, Grantable::No);
            } else {
                config.webhooks.push(RWebhook {
                    handle,
                    slug,
                    attrs,
                    blocks,
                    doc: def.doc,
                });
            }
        }
        // `keyword name { attrs }` is the growth form of the language, so the
        // one shape every such definition resolves through is written once, in
        // `resolve_named`.
        Item::Repo(def) => {
            if let Some(named) = resolve_named(*def, Some(Family::Repo), scope, config, errors) {
                config.repos.push(named);
            }
        }
        Item::MqttClient(def) => {
            if let Some(named) =
                resolve_named(*def, Some(Family::MqttClient), scope, config, errors)
            {
                config.mqtt_clients.push(named);
            }
        }
        // Emitted by `mcp_definitions` ahead of this loop, because an agent in
        // an earlier file may name it.
        Item::McpServer(_) => {}
        // A mount is the one `keyword name { attrs }` form with a clause of
        // its own, so it does not go through `resolve_named`.
        Item::Mount(def) => {
            let MountDef {
                doc,
                name,
                under,
                body,
            } = *def;
            let (attrs, mut refused) = resolve_attrs(body.attrs, scope, errors);
            let handle = HandlePath(vec![name]);
            let mut ceiling = None;
            let mut under_span = None;
            if let Some(path) = under {
                under_span = Some(path.head.span().clone());
                match written_handle(&path) {
                    Ok(written) => ceiling = Some(written),
                    Err(error) => {
                        errors.push(error);
                        refused.drop_part();
                    }
                }
            }
            match refused.any() {
                true => {
                    check_charset(&named_slug(&handle), Family::Mount, errors);
                    config.withhold(&handle, Grantable::No);
                }
                false => config.mounts.push(RMount {
                    handle,
                    attrs,
                    under: ceiling,
                    under_span,
                    doc,
                }),
            }
        }
        Item::Acl(stmt) => errors.push(Diagnostic::at(
            "an acl statement needs an enclosing entity body (surface, agent, remote, \
             or a new instance); at top level, grant authority to a named running \
             entity with `grant`",
            stmt.plane.span().clone(),
        )),
        Item::Grant(stmt) => match emit_grant(*stmt, scope) {
            Ok(grant) => config.grants.push(grant),
            Err(error) => errors.push(error),
        },
        Item::Section(node) => {
            if let Some(section) = resolve_section(&node, None, scope, errors) {
                config.sections.push(section);
            }
        }
    }
}

/// One channel statement, in whichever of its two roles it was written.
///
/// `declaration` is the address the prepass resolved and the id it minted;
/// nothing where the address itself was refused, in which case the second
/// diagnostic the body would raise says nothing new.
fn emit_channel(
    def: ChannelDef,
    declaration: Option<ChannelDecl>,
    scope: &Scope<'_>,
    config: &mut Emitted,
    errors: &mut Vec<Diagnostic>,
) {
    // A declaration mints one directory entry — one handle, one id, one
    // address — so a family prefix names nothing it could declare. The flag is
    // the AST's, independent of whether the address value resolved, so the
    // refusal runs ahead of the early return below and the channel is still
    // pushed the same way a refused body is.
    if let ChannelDef::Decl(decl) = &def
        && decl.addr.is_prefix
    {
        errors.push(Diagnostic::at(
            "`prefix` names the family a handle-less tuning block tunes; a \
             declaration names exactly one channel, written `channel alice at \
             \"brenn:alice.in.messages\"`",
            decl.addr.addr.span().clone(),
        ));
    }
    let Some((address, id)) = declaration else {
        return;
    };
    match def {
        ChannelDef::Decl(decl) => {
            // A body that was refused still takes its position: the id
            // was minted with the address, so a channel dropped here
            // would leave every later id pointing one place short. Its
            // resolved values are discarded — the substitutes a refusal
            // leaves behind are never kept — and the error already keeps
            // this config from being published.
            let (attrs, refused) = channel_attrs(decl.body, scope, errors);
            let attrs = match refused.any() {
                true => ChannelAttrs::empty(),
                false => attrs,
            };
            // `ChanId` indexes `config.channels`, and the id was minted
            // in a separate walk. Refuse to publish a config whose ids
            // point at the wrong channel.
            assert_eq!(
                id.map(|id| id.0),
                Some(config.channels.len()),
                "a channel's id is its position in the resolved config"
            );
            config.channels.push(RChannel {
                handle: scope.handle(decl.handle),
                stamp: None,
                address,
                attrs,
                doc: decl.doc,
            });
        }
        ChannelDef::Tuning(tuning) => {
            let is_prefix = tuning.addr.is_prefix;
            // A tuning is not in the id space, so a refused body drops it.
            let (attrs, refused) = channel_attrs(tuning.body, scope, errors);
            if refused.any() {
                return;
            }
            config.tunings.push(RTuning {
                address,
                is_prefix,
                attrs,
                doc: tuning.doc,
            });
        }
    }
}

/// One `link` statement.
///
/// Nothing to resolve and nothing to refuse: the handle is its whole content,
/// and every rule about a link is about the bindings that name it.
fn emit_link(stmt: LinkStmt, scope: &Scope<'_>, config: &mut Emitted) {
    // `LinkId` indexes `config.links`, and the ids were minted in a separate
    // walk over the same items in the same order.
    let id = LinkId(config.links.len());
    let span = stmt.handle.span().clone();
    let key = scope.key(stmt.handle.clone()).dotted();
    let handle = scope.handle(stmt.handle);
    assert_eq!(
        scope
            .outer
            .links
            .get(scope.root, &key)
            .map(|declared| declared.0),
        Some(id.0),
        "a link's id is its position in the resolved config"
    );
    config.links.push(RLink {
        handle,
        doc: stmt.doc,
        span,
    });
}

/// Which of a body's value positions were refused.
///
/// The collecting walk substitutes a value for each refusal so the rest of the
/// body is still attempted; this is how a later check tells a substituted value
/// from a real one. Per-position rather than one flag: a refusal in one attr
/// must not suppress a check that reads a different attr.
///
/// A position is its span, so the set is only as sound as span uniqueness
/// within one body: two distinct value positions carrying one span would make
/// a resolved value read as a substitute and silently stop a check from
/// running. Parsed spans are distinct by construction — every value position
/// covers different source text — and [`Refused::substitute`] asserts it, in
/// every build: a violation that reached a release binary would suppress
/// diagnostics silently, which is the one outcome this type exists to prevent.
#[derive(Default)]
struct Refused {
    spans: HashSet<Span>,
    dropped: bool,
}

impl Refused {
    /// Whether anything in the body was refused — the body is not to be kept.
    ///
    /// A refused value position and a body statement that could not be
    /// resolved count the same: either one leaves the entity half-resolved.
    fn any(&self) -> bool {
        !self.spans.is_empty() || self.dropped
    }

    /// Record that a statement of the body was dropped, its error already
    /// reported. What is left is not the entity that was written, so the
    /// entity is withheld exactly as a refused value withholds it.
    fn drop_part(&mut self) {
        self.dropped = true;
    }

    /// Whether this value is a substitute standing in for a refusal.
    fn holds(&self, value: &RVal) -> bool {
        self.spans.contains(value.span())
    }

    /// The value that stands in for a refusal at `span`, recorded as one.
    fn substitute(&mut self, span: Span) -> RVal {
        let fresh = self.spans.insert(span.clone());
        assert!(
            fresh,
            "two value positions in one body share a span, so a resolved value \
             would read as a substitute"
        );
        Spanned::new(RValue::Bool(false), span)
    }

    /// The explicit attr value a check should read, or nothing where the
    /// position it sits in was refused.
    fn kept<'v>(&self, value: Option<&'v RVal>) -> Option<&'v RVal> {
        value.filter(|value| !self.holds(value))
    }
}

/// The closure every attr vocabulary crosses on: one value position resolved
/// under one scope, recording each refusal and carrying on.
///
/// A vocabulary's `map_values` stops at the first field it cannot resolve, so a
/// body crossed through a fallible closure reports one error however many it
/// has. This substitutes a value the caller never keeps — `refused` is what says
/// which positions the substitutes sit in, and that the body is not to be
/// emitted — so every field is attempted and everything wrong with the body
/// reaches one report.
fn collecting_resolver<'s, S: ValueScope>(
    scope: &'s S,
    errors: &'s mut Vec<Diagnostic>,
    refused: &'s mut Refused,
) -> impl FnMut(Spanned<Value>) -> Result<RVal, Diagnostic> + 's {
    move |value| {
        let span = value.span().clone();
        match resolve_value(&value, scope) {
            Ok(resolved) => Ok(resolved),
            Err(error) => {
                errors.push(error);
                Ok(refused.substitute(span))
            }
        }
    }
}

/// The message a collecting walk can never produce.
const NEVER_FAILS: &str = "the collecting resolver substitutes rather than failing";

/// A depth position, resolved before the body's values: a count as written, the
/// word `unbounded`, or a name replaced by the integer it resolves to.
///
/// Positioned at the name, so every later reader — lowering's non-negative
/// check, derivation's span, the key listing — sees an integer written where the
/// name was. `unbounded` is a word before it is a name and is never looked up,
/// which is what the reservation on that spelling at a constant's and a
/// parameter's declaration keeps true.
fn resolve_depth(
    key: &str,
    depth: IntOrWord,
    scope: &impl ValueScope,
) -> Result<IntOrWord, Diagnostic> {
    match depth {
        IntOrWord::Int(count) => Ok(IntOrWord::Int(count)),
        IntOrWord::Name { path, span } if path.is_unbounded() => Ok(IntOrWord::Name { path, span }),
        IntOrWord::Name { path, span } => {
            let named = scope.lookup(&path, &span)?;
            match named.value() {
                RValue::Int(count) => Ok(IntOrWord::Int(Spanned::new(*count, span))),
                other => Err(Diagnostic::at(
                    format!(
                        "`{key}`: `{}` names {}, and a depth is a non-negative integer or \
                         the word `unbounded`",
                        path.spelling(),
                        other.kind()
                    ),
                    span,
                )),
            }
        }
    }
}

/// One body resolved under one scope: every value attempted, every refusal
/// recorded.
///
/// The one shape "resolve a vocabulary, collect its refusals" takes, so the
/// contract is a callable rather than a four-line incantation repeated at
/// every emit site. What a refused body means is the caller's — a channel
/// keeps its position, every other entity is withheld — but how it is
/// discovered is not.
fn resolve_attrs<A, S>(attrs: A, scope: &S, errors: &mut Vec<Diagnostic>) -> (A::Output, Refused)
where
    A: MapValues<Spanned<Value>, RVal> + MapDepths,
    S: ValueScope,
{
    let mut refused = Refused::default();
    // Depths first: they are not value fields, so the two walks are independent
    // and both look names up in the same scope. A refused depth is left as
    // written and the body is dropped — nothing keeps it, because a resolution
    // error is a failed compile and lowering never sees the field.
    let attrs = attrs
        .map_depths(
            &mut |key, written| match resolve_depth(key, written.clone(), scope) {
                Ok(depth) => Ok(depth),
                Err(error) => {
                    errors.push(error);
                    refused.drop_part();
                    Ok(written)
                }
            },
        )
        .expect(NEVER_FAILS);
    let resolved = attrs
        .map_all(&mut collecting_resolver(scope, errors, &mut refused))
        .expect(NEVER_FAILS);
    (resolved, refused)
}

/// A channel body's attrs, or the empty vocabulary where no body was written.
///
/// What the caller does with a refused body is the caller's, because a
/// declaration and a tuning answer that differently.
fn channel_attrs(
    body: Option<AttrBlock<ChannelAttrs>>,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> (ChannelAttrs<RVal>, Refused) {
    match body {
        Some(block) => resolve_attrs(block.attrs, scope, errors),
        None => (ChannelAttrs::empty(), Refused::default()),
    }
}

/// One `uuid_pins` entry: both sides are plain strings, and the address is
/// checked like any other.
fn emit_pin(pin: UuidPin) -> Result<RPin, Diagnostic> {
    let address = spanned_str(&pin.addr)?;
    check_scheme(address.value(), address.span())?;
    Ok(RPin {
        address,
        uuid: spanned_str(&pin.uuid)?,
        // Attributed with everything else the item emitted.
        origin: None,
    })
}

/// The two planes a `grant` may name. The full plane × scheme × family table is
/// derivation's; the word itself is checkable here and cheap.
const PLANE_WORDS: [&str; 2] = ["subscribe", "publish"];

/// `grant alice_pa subscribe prefix "brenn:alice-desk.";`.
///
/// Which entity the statement names is checked once the entity space is
/// complete ([`check_grants`]); the plane word is checked here.
fn emit_grant(stmt: GrantStmt, scope: &Scope<'_>) -> Result<RGrant, Diagnostic> {
    let target_span = stmt.principal.head.clone();
    if !PLANE_WORDS.contains(&stmt.plane.value().as_str()) {
        return Err(Diagnostic::at(
            format!(
                "`{}` is not a plane; a grant names `subscribe` or `publish`",
                stmt.plane.value()
            ),
            stmt.plane.span().clone(),
        ));
    }
    // An assembly grants to what it was given: the parameter carries the
    // handle of the entity the argument named, and that handle is the target.
    if let Some(bound) = scope.param(&stmt.principal) {
        let ParamVal::Agent(target) = bound else {
            return Err(Diagnostic::at(
                format!(
                    "parameter `{}` names {}, and a grant names a running entity",
                    target_span.value(),
                    bound.kind()
                ),
                target_span.span().clone(),
            ));
        };
        if let Some(segment) = Scope::segments(&stmt.principal).first() {
            return Err(no_such_segment(
                target_span.value(),
                Some("parameter"),
                segment,
            ));
        }
        let target = target.clone();
        return Ok(RGrant {
            target,
            stamp: None,
            target_span,
            plane: stmt.plane,
            m: resolve_matcher(&stmt.m, scope)?,
        });
    }
    // An assembly body grants about its parameters. A bare name here would
    // record a target with no instance prefix on it, so two instantiations
    // would write one grant twice and a body name colliding with a top-level
    // one would attach the authority to the wrong entity.
    if scope.prefix.is_some() {
        return Err(Diagnostic::at(
            format!(
                "`{}` is not a parameter of this assembly, and an assembly grants \
                 about its parameters; pass the entity in",
                target_span.value()
            ),
            target_span.span().clone(),
        ));
    }
    // Module qualification is how the name was reached, not part of the
    // identity it reached: the handle is the declared name and whatever
    // instance segments follow it.
    let (_, name, rest) = scope.qualified(&stmt.principal, target_span.span())?;
    let mut segments = vec![Spanned::new(name, target_span.span().clone())];
    segments.extend(rest.into_iter().cloned());
    Ok(RGrant {
        target: HandlePath(segments),
        stamp: None,
        target_span,
        plane: stmt.plane,
        m: resolve_matcher(&stmt.m, scope)?,
    })
}

// A ceiling is written in two statements — a `principal` body and a stamp's own
// body — and both must read the same keys: a stamp's body narrows the principal
// it is `under`, so a line moved between the two has to keep its meaning.

/// The key a ceiling names capability words with.
const CEILING_GRANTS_KEY: &str = "grants";

/// The key a ceiling names the surfaces it may place components on with.
const CEILING_SURFACES_KEY: &str = "surfaces";

/// The key a ceiling caps an instance's fuel with.
const CEILING_FUEL_KEY: &str = "fuel";

/// Every key a ceiling body admits.
const CEILING_KEYS: [&str; 3] = [CEILING_GRANTS_KEY, CEILING_SURFACES_KEY, CEILING_FUEL_KEY];

/// What a principal's body is refused with when it says anything else.
///
/// One sentence rather than an unknown-key listing: what a reader needs is what
/// a principal *is*, not that they mistyped `grants`.
const PRINCIPAL_BODY_REFUSAL: &str =
    "a principal is authority and nothing else: `grants`, `surfaces`, `fuel` and `acl` lines";

/// The `surfaces` list of a ceiling body, as the slugs it names.
///
/// Resolved through the value walk rather than read off the literal, because a
/// ceiling written inside an assembly names its surfaces through the same
/// parameters and constants the surface heads do — the shapes
/// `SurfaceAttrs::slug` and an `extend surface` head already accept.
fn slug_list(
    value: &Spanned<Value>,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Option<Vec<Spanned<String>>> {
    let Value::List(list) = value.value() else {
        errors.push(Diagnostic::at(
            format!("`{CEILING_SURFACES_KEY}` is a list of slugs, and this is not a list"),
            value.span().clone(),
        ));
        return None;
    };
    let mut slugs = Vec::new();
    let mut refused = false;
    for item in &list.items {
        match resolve_value(item, scope).and_then(|resolved| {
            str_value(&resolved, "a slug")
                .map(|text| Spanned::new(text.to_string(), resolved.span().clone()))
        }) {
            Ok(slug) => slugs.push(slug),
            Err(error) => {
                errors.push(error);
                refused = true;
            }
        }
    }
    match refused {
        true => None,
        false => Some(slugs),
    }
}

/// A `fuel` table, on a class, a consumer or a ceiling: figures by key, each an
/// integer of at least one. An empty one is legal in a ceiling, where it caps
/// every figure at the standard.
///
/// Every refusal the table can hold is reported before it is refused whole.
fn fuel_table(
    value: &Spanned<Value>,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Option<RFuel> {
    let resolved = match resolve_value(value, scope) {
        Ok(resolved) => resolved,
        Err(error) => {
            errors.push(error);
            return None;
        }
    };
    let RValue::Table(entries) = resolved.value() else {
        errors.push(Diagnostic::at(
            format!(
                "`fuel` is a table of figures; this is {}",
                resolved.value().kind()
            ),
            value.span().clone(),
        ));
        return None;
    };
    let mut figures = BTreeMap::new();
    let mut refused = false;
    for (key, entry) in entries {
        let refusal = match (FuelFigure::from_key(key), entry.value()) {
            (None, _) => format!(
                "`{key}` is not a fuel figure; expected one of {}",
                FuelFigure::ALL.map(FuelFigure::key).join(", ")
            ),
            (Some(figure), RValue::Int(count)) => match u64::try_from(*count) {
                Ok(count) if count >= 1 => {
                    figures.insert(figure, Spanned::new(count, entry.span().clone()));
                    continue;
                }
                _ => format!("`{key}` is a count of at least one; this one is {count}"),
            },
            (Some(_), other) => format!("`{key}` is an integer; this is {}", other.kind()),
        };
        errors.push(Diagnostic::at(refusal, entry.span().clone()));
        refused = true;
    }
    (!refused).then(|| RFuel {
        figures,
        span: value.span().clone(),
    })
}

/// The `fuel` table of a class or a consumer, where an empty one says nothing.
fn stated_fuel(
    value: &Spanned<Value>,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Option<RFuel> {
    let table = fuel_table(value, scope, errors)?;
    if table.figures.is_empty() {
        errors.push(Diagnostic::at(
            "this `fuel` states no figure; the standard is what a component gets with no \
             `fuel` line at all",
            table.span,
        ));
        return None;
    }
    Some(table)
}

/// `principal ui under site { grants = [dom]; acl publish [prefix "brenn:x."]; }`.
///
/// The body is read here and compared against the parent's authority in
/// derivation, which is where an `acl` line becomes a family entry. What this
/// pass answers is what the text names: which words, which matchers, and which
/// declared principal `under` reached.
fn emit_principal(
    def: PrincipalDef,
    scope: &Scope<'_>,
    config: &mut Emitted,
    errors: &mut Vec<Diagnostic>,
) {
    let handle = scope.principal_handle(def.name.clone());
    let span = def.name.span().clone();
    let mut refused = Refused::default();
    for (key, value) in def.attrs.entries() {
        if !CEILING_KEYS.contains(&key.as_str()) {
            errors.push(Diagnostic::at(PRINCIPAL_BODY_REFUSAL, value.span().clone()));
            refused.drop_part();
        }
    }
    let grants = match def.attrs.get(CEILING_GRANTS_KEY) {
        Some(value) => match RWordList::from_value(value) {
            Ok(words) => Some(words),
            Err(error) => {
                errors.push(error);
                refused.drop_part();
                None
            }
        },
        None => None,
    };
    let surfaces = match def.attrs.get(CEILING_SURFACES_KEY) {
        Some(value) => match slug_list(value, scope, errors) {
            Some(slugs) => Some(slugs),
            None => {
                refused.drop_part();
                None
            }
        },
        None => None,
    };
    let fuel = match def.attrs.get(CEILING_FUEL_KEY) {
        Some(value) => match fuel_table(value, scope, errors) {
            Some(fuel) => Some(fuel),
            None => {
                refused.drop_part();
                None
            }
        },
        None => None,
    };
    let acls = emit_acls(def.acls, scope, errors, &mut refused);
    let parent = match &def.under {
        Some(path) => match principal_under(path, scope, PRINCIPAL_UNDER_READING) {
            Ok(parent) => Some(parent),
            Err(error) => {
                errors.push(error);
                refused.drop_part();
                None
            }
        },
        // A fragment's implicit root. The ceiling has no name inside the mount
        // — the fragment's files cannot see a deployment handle — so the
        // resolver fills it in, and every chain the fragment writes ends at the
        // principal the mounts document named instead of at the operator.
        None => scope.ceiling.cloned(),
    };
    if refused.any() {
        config.withhold(&handle, Grantable::No);
        return;
    }
    config.principals.push(RPrincipal {
        handle,
        parent,
        // Filled during attribution by the caller's `Marks`.
        origin: None,
        grants,
        surfaces,
        fuel,
        acls,
        span,
        doc: def.doc,
    });
}

/// How an `under` on a `principal` declaration reads when it named something
/// else.
const PRINCIPAL_UNDER_READING: &str = "a principal is declared under a `principal`";

/// How an `under` on a stamp reads when it named something else.
const STAMP_UNDER_READING: &str = "a stamp is under a `principal`";

/// The principal an `under` clause names.
///
/// A chain of principals bottoms out at the operator, so the only thing `under`
/// may name is another `principal` declaration. A running entity is refused by
/// name: an agent's authority is partly derived from its own wiring, and what
/// it would mean for an arrangement to hold exactly that is not decided.
///
/// The handle comes back namespaced by the authority root the clause is written
/// in, not by the enclosing body: this is reached from a `principal`'s own
/// `under` at a file's top level and from a stamp's `under` at any depth of an
/// assembly body, and a fragment's `q` is one handle from both.
fn principal_under(
    path: &PathRef,
    scope: &Scope<'_>,
    reading: &str,
) -> Result<HandlePath, Diagnostic> {
    let span = path.head.span().clone();
    let (symbol, name, rest) = scope.symbol(path, &span)?;
    if let Some(segment) = rest.first() {
        return Err(no_such_segment(&name, None, segment));
    }
    if symbol.kind != SymKind::Principal {
        return Err(two_site(
            format!("`{name}` is {}; {reading}", symbol.kind.describe()),
            span,
            "declared here",
            symbol.span.clone(),
        ));
    }
    Ok(scope.principal_handle(Spanned::new(name, span)))
}

/// The `acl` statements of an entity body, resolved.
fn emit_acls(
    acls: Vec<AclStmt>,
    scope: &impl ValueScope,
    errors: &mut Vec<Diagnostic>,
    refused: &mut Refused,
) -> Vec<RAcl> {
    let mut resolved = Vec::new();
    for stmt in acls {
        let matchers: Result<Vec<RMatcher>, Diagnostic> = stmt
            .matchers
            .items
            .iter()
            .map(|matcher| resolve_matcher(matcher, scope))
            .collect();
        match matchers {
            Ok(matchers) => resolved.push(RAcl {
                plane: stmt.plane,
                matchers,
            }),
            Err(error) => {
                errors.push(error);
                refused.drop_part();
            }
        }
    }
    resolved
}

/// A webhook body's sub-blocks, typed by their kindword and resolved.
///
/// A token-context field (e.g. `scheme` on a signature block) reaches the
/// listing as the word that was written, not as a resolved reference.
///
/// At most one block per `(kindword, name)`: one `signature`, one
/// `replay_protection`, and one `key`/`token` per credential id.
fn emit_webhook_blocks(
    blocks: &[SectionNode],
    context: &str,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
    withhold: &mut Refused,
) -> Vec<RWebhookBlock> {
    let mut resolved = Vec::new();
    let duplicates = duplicate_sections(
        blocks.iter().enumerate(),
        context,
        crate::model::WEBHOOK_BLOCK_KINDWORDS,
        errors,
    );
    for (offset, node) in blocks.iter().enumerate() {
        if duplicates.contains(&offset) {
            withhold.drop_part();
            continue;
        }
        let block = match crate::model::webhook_block(node) {
            Ok(block) => block,
            Err(error) => {
                errors.push(error);
                withhold.drop_part();
                continue;
            }
        };
        let (parts, refused) = resolve_attrs(block, scope, errors);
        let parts = parts.into_parts();
        // No webhook sub-block nests a second level, so a section held inside
        // one has no vocabulary to be checked against and no reader; carrying
        // it would be carrying an unchecked body, dropping it would be silent
        // loss, so it is refused. Refused before the body's own verdict is
        // read: what was nested inside the block is a separate mistake from a
        // value it could not resolve, and both belong in one report.
        refuse_subs(parts.kindword.value(), &parts.subs, errors);
        if refused.any() {
            withhold.drop_part();
            continue;
        }
        resolved.push(RWebhookBlock {
            kindword: parts.kindword,
            name: parts.name,
            attrs: parts.attrs,
            subs: Vec::new(),
            doc: parts.doc,
        });
    }
    resolved
}

/// The sections of a list that repeat a `(kindword, name)` already written,
/// refused two-site at their own kindword. Returns which of them were refused,
/// keyed however the caller identifies a position.
///
/// The key is [`crate::model::section_key`] and the refusal is
/// [`duplicate_statement`], both shared with the lowering-side belt in
/// `brenn-lib/src/config/dsl_lower.rs`, so the two layers count the same thing
/// and say the same thing about it.
///
/// Counted over the written document rather than over what survives
/// resolution: a section refused for an unrelated reason still occupies its
/// slot, so `server { <bad attr> } server { }` reports both the attr error and
/// the duplicate. A refused duplicate is dropped without resolving its body.
///
/// Only the kindwords in `admitted` are counted. Saying that a kindword the
/// context admits none of appears twice would tell the operator that one of
/// them would have been fine, and would swallow the refusal the dispatch has
/// for it — the same reason a parent that nests nothing counts nothing.
fn duplicate_sections<'a, K: Copy + Eq + std::hash::Hash>(
    sections: impl Iterator<Item = (K, &'a SectionNode)>,
    context: &str,
    admitted: &[&str],
    errors: &mut Vec<Diagnostic>,
) -> HashSet<K> {
    let keyed: Vec<(String, K, Span)> = sections
        .filter_map(|(at, node)| {
            let (kindword, span) = crate::model::section_kindword(node);
            if !admitted.contains(&kindword.as_str()) {
                return None;
            }
            let key =
                crate::model::section_key(&kindword, crate::model::section_name(node).as_deref());
            Some((key, at, span))
        })
        .collect();
    let held = check_unique(
        keyed.iter().map(|(key, at, span)| (key.clone(), *at, span)),
        |key, _, at, _, first| duplicate_statement(context, key, at.clone(), first.clone()),
        errors,
    );
    let kept: HashSet<K> = held.into_values().map(|(at, _)| at).collect();
    keyed
        .iter()
        .map(|(_, at, _)| *at)
        .filter(|at| !kept.contains(at))
        .collect()
}

/// A block that nests nothing refuses what was written inside it.
fn refuse_subs(parent: &str, subs: &[SectionNode], errors: &mut Vec<Diagnostic>) {
    for sub in subs {
        refuse_sub(parent, sub, errors);
    }
}

/// One such refusal, at the nested block's own kindword.
fn refuse_sub(parent: &str, sub: &SectionNode, errors: &mut Vec<Diagnostic>) {
    let (kindword, span) = crate::model::section_kindword(sub);
    errors.push(Diagnostic::at(
        // `the` rather than `a`: the article a kindword takes depends on how it
        // is said, and `ntfy` is not the only one that reads wrong either way.
        format!("the `{parent}` block holds no sub-blocks, so `{kindword}` has no meaning here"),
        span,
    ));
}

/// Resolve a configuration section, and the sections written inside it.
///
/// The dispatch is what refuses an unknown kindword, a wrong name arity and an
/// unknown key in the block; what it selects is the vocabulary the section's
/// values cross through, so a token context stays the word it was written as
/// and only a value position resolves. A refused section is dropped — its
/// error is already recorded and there is nothing left to carry.
fn resolve_section(
    node: &SectionNode,
    parent: Option<&str>,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Option<RSection> {
    // Each dispatch already produced a `TypedBlock`, so the block is taken
    // apart rather than deserialized a second time.
    macro_rules! dispatched {
        ($call:expr) => {
            match $call {
                Ok(block) => {
                    let (block, refused) = resolve_attrs(block, scope, errors);
                    let parts = block.into_parts();
                    // The sub-blocks are walked whatever the body did: a value
                    // this block could not resolve says nothing about them, and
                    // an operator fixing one error at a time is what a compiler
                    // that reports the whole file exists to prevent.
                    let subs = resolve_subs(&parts.subs, parts.kindword.value(), scope, errors);
                    if refused.any() {
                        return None;
                    }
                    return Some(RSection {
                        kindword: parts.kindword,
                        name: parts.name,
                        attrs: parts.attrs,
                        subs,
                        doc: parts.doc,
                    });
                }
                Err(error) => {
                    errors.push(error);
                    return None;
                }
            }
        };
    }
    match parent {
        None => dispatched!(crate::model::config_block(node)),
        Some(other) => match nesting(other) {
            Some(Nesting::Alerting) => dispatched!(crate::model::alerting_block(node)),
            Some(Nesting::Observability) => dispatched!(crate::model::observability_block(node)),
            Some(Nesting::ApiKeyProvider) => {
                dispatched!(crate::model::api_key_provider_block(node))
            }
            // Every other parent admits no sub-block — including `ntfy`, `mail`
            // and `usage`, which are themselves sub-blocks.
            None => {
                refuse_sub(other, node, errors);
                None
            }
        },
    }
}

/// Which vocabulary a nesting parent's sub-blocks are typed through.
enum Nesting {
    Alerting,
    Observability,
    ApiKeyProvider,
}

/// What a parent kindword nests, if it nests anything.
///
/// The sole list of which parents nest: [`resolve_section`] reaches its
/// dispatch through this, and [`resolve_subs`] asks it whether a sub-block is
/// admitted here at all, so the two cannot come to disagree. A parent that
/// gains a vocabulary gains a variant here, and the exhaustive match in
/// `resolve_section` then refuses to compile until it gains its dispatch arm.
fn nesting(parent: &str) -> Option<Nesting> {
    match parent {
        "alerting" => Some(Nesting::Alerting),
        "observability" => Some(Nesting::Observability),
        "api_key_provider" => Some(Nesting::ApiKeyProvider),
        _ => None,
    }
}

impl Nesting {
    /// The kindwords this parent's body admits.
    fn kindwords(&self) -> &'static [&'static str] {
        match self {
            Self::Alerting => crate::model::ALERTING_BLOCK_KINDWORDS,
            Self::Observability => crate::model::OBSERVABILITY_BLOCK_KINDWORDS,
            Self::ApiKeyProvider => crate::model::API_KEY_PROVIDER_BLOCK_KINDWORDS,
        }
    }
}

/// The sections held inside one section, resolved under their parent's
/// kindword.
fn resolve_subs(
    subs: &[SectionNode],
    parent: &str,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Vec<RSection> {
    let context = format!("a `{parent}` section");
    // Counted only where being counted means something: under a parent that
    // nests nothing, "one of these here would be fine" is false guidance, and
    // the dispatch's own refusal is the whole truth about the document.
    let duplicates = match nesting(parent) {
        Some(nesting) => duplicate_sections(
            subs.iter().enumerate(),
            &context,
            nesting.kindwords(),
            errors,
        ),
        None => HashSet::new(),
    };
    subs.iter()
        .enumerate()
        .filter(|(offset, _)| !duplicates.contains(offset))
        .filter_map(|(_, sub)| resolve_section(sub, Some(parent), scope, errors))
        .collect()
}

/// The wire spelling of an entity: what `slug` said, else the handle's full
/// dotted path.
///
/// The full path rather than the leaf because two instantiations of one
/// assembly stamp the same leaf names, and a wire identity that collided
/// between them would collide silently. Whether the result is a legal slug for
/// its family is the check pass's.
fn slug_of(
    explicit: Option<&RVal>,
    handle: &HandlePath,
    name: &Span,
    errors: &mut Vec<Diagnostic>,
) -> Spanned<String> {
    match explicit {
        Some(value) => match str_value(value, "a slug") {
            Ok(text) => Spanned::new(text.to_string(), value.span().clone()),
            Err(error) => {
                errors.push(error);
                Spanned::new(handle.dotted(), name.clone())
            }
        },
        None => Spanned::new(handle.dotted(), name.clone()),
    }
}

/// An entity's identity, and whether it is one worth spell-checking.
///
/// A slug whose own value was refused leaves no identity at all: the fallback
/// is the handle, which the operator never proposed as a wire spelling, so
/// checking it would answer a question nobody asked — and, for a family whose
/// handles are routinely illegal as identities, tell the operator to state a
/// slug they did state. A refusal in some *other* attr says nothing about the
/// slug, and the check still runs.
fn slug_position(
    explicit: Option<&RVal>,
    refused: &Refused,
    handle: &HandlePath,
    name: &Span,
    errors: &mut Vec<Diagnostic>,
) -> (Spanned<String>, bool) {
    let kept = refused.kept(explicit);
    let stated_but_refused = explicit.is_some() && kept.is_none();
    (slug_of(kept, handle, name, errors), !stated_but_refused)
}

/// A string literal with the span of the text it was written as.
fn spanned_str(literal: &Spanned<StrLit>) -> Result<Spanned<String>, Diagnostic> {
    let span = merged_span(
        literal.value().parts.iter().map(str_part_span),
        literal.span(),
    );
    Ok(Spanned::new(decode_str(literal.value())?, span))
}

/// A channel statement's address: resolved to text, then checked for a scheme.
fn resolve_address(
    addr: &ChanAddr,
    scope: &impl ValueScope,
) -> Result<Spanned<String>, Diagnostic> {
    let span = str_like_span(&addr.addr);
    let text = resolve_str_like(addr.addr.value(), scope)?;
    check_scheme(&text, &span)?;
    Ok(Spanned::new(text, span))
}

/// Refuse an address that names no scheme, or names one and nothing else.
fn check_scheme(text: &str, span: &Span) -> Result<(), Diagnostic> {
    match split_spellable(text) {
        Some((_, rest)) if !rest.is_empty() => Ok(()),
        Some((scheme, _)) => Err(Diagnostic::at(
            format!(
                "`{}` is a scheme and nothing else; an address names something under it",
                scheme.prefix()
            ),
            span.clone(),
        )),
        None => Err(Diagnostic::at(
            format!(
                "address `{text}` names no scheme; expected one of {}",
                spellable_list()
            ),
            span.clone(),
        )),
    }
}

// ── pass 4b: classes and the instances that name them ────────────────────────
//
// A component class takes no parameters, so an instance of one is resolved
// rather than substituted: the class is looked up, its facts are copied onto
// the instance, and the body is typed against the vocabulary the placement
// implies. The two forms with parameters — agents and assemblies — are
// expansion's, and are skipped here.

/// The keys a component instance inside a surface admits.
///
/// The scalar fields of the runtime's surface component, minus the three the
/// document already says elsewhere: the kind folds from the class name, the
/// instance name is the `new` handle, and the abi is the class's.
///
/// Public so the parity gate over the runtime's `SurfaceComponentRaw` can read
/// it: a string list is the one vocabulary an exhaustive struct literal in
/// lowering cannot police.
pub const SURFACE_COMPONENT_KEYS: [&str; 6] = [
    COMPONENT_GRANTS,
    SURFACE_CHROME_KEY,
    "send_burst",
    "send_refill_secs",
    SURFACE_PARKED_DEPTH,
    "config",
];

/// The key that says a component instance is its surface's chrome.
///
/// The chrome is the surface's shell, a mount's contribution places panels,
/// and every surface holds exactly one.
pub const SURFACE_CHROME_KEY: &str = "chrome";

/// Where a component instance says it is its surface's chrome, if it does.
///
/// Extracted so the mount refusal and the singleton count answer "is this the
/// chrome?" one way: two hand-rolled answers to one question are two rules
/// that come to disagree. The span is the attr's value.
fn chrome_flag(component: &RComponentInst) -> Option<&Span> {
    component
        .attrs
        .iter()
        .find(|(key, _)| key == SURFACE_CHROME_KEY)
        .filter(|(_, value)| matches!(value.value(), RValue::Bool(true)))
        .map(|(_, value)| value.span())
}

/// The key of a component instance's body whose value is a depth — a count, the
/// word `unbounded`, or a name that resolves to a count.
///
/// Projected out of the value walk so the word is not read as a name, then
/// resolved by the depth resolver, which is why it is not an `RVal`.
const SURFACE_PARKED_DEPTH: &str = "parked_batch_depth";

/// The key an instance body states its capabilities with, at either placement:
/// what a component is given is the same question wherever it is placed, and
/// deny-by-default means the list is required either way.
///
/// A token context rather than a value: a bare word in a value position would
/// resolve as a name, which is the failure the projection types exist to
/// prevent. The typed vocabularies handle that with a field type, and this
/// table has to handle it by hand.
const COMPONENT_GRANTS: &str = "grants";

/// The key of a consumer body that states its wire identity.
const CONSUMER_SLUG: &str = "slug";

/// The key of a consumer body that grants it fuel.
const CONSUMER_FUEL: &str = "fuel";

/// The keys a top-level component instance admits.
///
/// The consumer's scalar fields, minus what statements carry: its ports are
/// bindings and its nine authority lists are `acl` statements. Where the
/// artifact lives is not among them: the host resolves the package from the
/// class's own module name, so the deployment states no location at all.
/// Unspellable in this version, for want of a statement form: `mqtt_output` and
/// `tool_grant`.
///
/// Public for the same reason as [`SURFACE_COMPONENT_KEYS`]: the parity gate
/// over `WasmConsumerConfigRaw` reads it.
pub const CONSUMER_KEYS: [&str; 8] = [
    CONSUMER_SLUG,
    COMPONENT_GRANTS,
    CONSUMER_FUEL,
    "store_path",
    "store_size_limit",
    "activation_burst",
    "activation_min_period_ms",
    "config",
];

/// Every component class in the document, found where it was declared.
///
/// Keyed by declaration site rather than by name because a name is per-file:
/// two modules may each declare a `Panel`, and an instance names the one its
/// own scope reaches.
#[derive(Default)]
struct ClassTable {
    by_site: HashMap<(usize, usize), ClassRef>,
}

impl ClassTable {
    /// The class declared at a site, or nothing when the class itself was
    /// refused — in which case an instance of it says nothing new.
    fn get(&self, site: (usize, usize)) -> Option<&ClassRef> {
        self.by_site.get(&site)
    }
}

/// What the file a class was declared in contributes to every class in it.
struct Declaring {
    /// The declaring file's content hash, which the class's `spec_sha256` is.
    spec_sha256: String,
    /// The packaged module it is, or `None` for a file of the configuration
    /// tree. A class declared in a packaged module names the package the host
    /// resolves its component under, and that name is the only reference a
    /// configuration ever states for it.
    package: Option<String>,
}

/// Resolve every component class into the facts an instance carries away.
///
/// Classes resolve before instances for the same reason addresses resolve
/// before bodies: the instance's own checks — placement, ports — are questions
/// about its class.
fn component_classes(
    index: &Index,
    modules: &[Vec<Spanned<Item>>],
    declaring: &[Declaring],
    channels: &ChannelTable,
    links: &LinkTable,
    stamps: &StampTable,
    errors: &mut Vec<Diagnostic>,
) -> ClassTable {
    let mut table = ClassTable::default();
    for (position, items) in modules.iter().enumerate() {
        let scope = Scope::top(index, position, channels, links, stamps);
        for (offset, item) in items.iter().enumerate() {
            let Item::Component(class) = item.value() else {
                continue;
            };
            if let Some(reference) = class_ref(class, &declaring[position], &scope, errors) {
                table.by_site.insert((position, offset), reference);
            }
        }
    }
    table
}

/// One component class, resolved to what an instance of it needs to know.
fn class_ref(
    class: &ComponentClass,
    declaring: &Declaring,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Option<ClassRef> {
    let Declaring {
        spec_sha256,
        package,
    } = declaring;
    // The empty hash is the hole `File::source_sha256`'s `serde(skip)` opens: a
    // `File` built anywhere but `parse_str` carries one. Refused here rather
    // than flowed onward, where two empty hashes would spuriously bind.
    assert!(
        !spec_sha256.is_empty(),
        "class `{}` was declared in a file with no source hash; every `File` \
         reaching resolution is built by `parse_str`",
        class.name.value()
    );
    let word = &class.attrs.abi.value.name;
    let Some(parsed) = Abi::parse(word.value()) else {
        errors.push(Diagnostic::at(
            format!(
                "`{}` is not an abi; expected one of {}",
                word.value(),
                Abi::ALL.map(Abi::as_str).join(", ")
            ),
            word.span().clone(),
        ));
        return None;
    };
    let abi = Spanned::new(parsed, word.span().clone());
    let needs = class_grants(class, errors)?;
    let mut ports: Vec<RPort> = Vec::new();
    for decl in &class.ports {
        if let Some(prior) = ports
            .iter()
            .find(|port| port.name.value() == decl.name.value())
        {
            errors.push(two_site(
                format!("port `{}` is declared twice", decl.name.value()),
                decl.name.span().clone(),
                "first declared here",
                prior.name.span().clone(),
            ));
            continue;
        }
        let doctype = match decl.doctype.as_ref() {
            Some(text) => match resolve_str_like(text.value(), scope) {
                Ok(resolved) => Some(Spanned::new(resolved, str_like_span(text))),
                Err(error) => {
                    errors.push(error);
                    None
                }
            },
            None => None,
        };
        let dir = port_dir(decl.dir.value());
        let params = port_params(decl, dir, errors);
        let on_mqtt = port_transport(decl, dir, errors);
        ports.push(RPort {
            name: decl.name.clone(),
            dir,
            optional: decl.optional,
            doctype,
            params,
            on_mqtt,
        });
    }
    for inbox in RESERVED_INBOXES {
        check_reserved_inbox(class, &ports, &needs.requires, inbox, errors);
    }
    check_unbound_ports(&ports, errors);
    let provides = class_provides(class, scope, errors);
    check_provides_coupling(class, &needs.requires, &provides, errors);
    let fuel = class_fuel(class, &needs, scope, errors);
    Some(ClassRef {
        name: class.name.clone(),
        abi,
        requires: needs.requires,
        optional: needs.optional,
        fuel,
        ports,
        spec_sha256: spec_sha256.clone(),
        package: package.clone(),
        provides,
    })
}

/// The fuel a class declares it needs, or none with any refusal recorded.
fn class_fuel(
    class: &ComponentClass,
    needs: &ClassGrants,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Option<RFuel> {
    let fuel = stated_fuel(&class.attrs.fuel.as_ref()?.value, scope, errors)?;
    if let Some(figure) = fuel.figures.get(&FuelFigure::PerAttachmentByte)
        && !needs
            .requires
            .iter()
            .any(|word| *word.value() == ComponentGrant::Blobs)
    {
        errors.push(Diagnostic::at(
            format!(
                "`{}` declares `{}` and does not list `{}` in `requires`: only an instance \
                 granted it is given fuel for attachments",
                class.name.value(),
                FuelFigure::PerAttachmentByte.key(),
                ComponentGrant::Blobs.word(),
            ),
            figure.span().clone(),
        ));
    }
    Some(fuel)
}

/// The parameters `decl` declares, or none with the refusal recorded.
///
/// Only a port a component publishes on takes parameters: an `out` or `io`
/// port. Each name is declared once, and a port declares at most
/// [`MAX_PORT_PARAMETERS`], which bounds what one publish adds to its message.
fn port_params(
    decl: &crate::model::PortDecl,
    dir: PortDir,
    errors: &mut Vec<Diagnostic>,
) -> Vec<Spanned<String>> {
    let Some(params) = &decl.params else {
        return Vec::new();
    };
    let first = params
        .names
        .first()
        .expect("the grammar requires one name inside a port's parentheses");
    if !dir.outbound() {
        errors.push(Diagnostic::at(
            format!(
                "port `{}` is `{}` and declares parameters; only an `out` or `io` port \
                 takes them, because they are what a publish on the port supplies",
                decl.name.value(),
                dir.as_str()
            ),
            first.span().clone(),
        ));
        return Vec::new();
    }
    let mut declared: Vec<Spanned<String>> = Vec::new();
    for name in &params.names {
        if let Some(prior) = declared.iter().find(|prior| prior.value() == name.value()) {
            errors.push(two_site(
                format!(
                    "parameter `{}` of port `{}` is declared twice",
                    name.value(),
                    decl.name.value()
                ),
                name.span().clone(),
                "first declared here",
                prior.span().clone(),
            ));
            return Vec::new();
        }
        declared.push(name.clone());
    }
    if declared.len() > MAX_PORT_PARAMETERS {
        errors.push(Diagnostic::at(
            format!(
                "port `{}` declares {} parameters; a port declares at most \
                 {MAX_PORT_PARAMETERS}",
                decl.name.value(),
                declared.len()
            ),
            declared[MAX_PORT_PARAMETERS].span().clone(),
        ));
        return Vec::new();
    }
    declared
}

/// Where `decl` is typed `on mqtt`, or `None` with any refusal recorded.
///
/// Only an `out` port is typed: the clause says what its binding is to and
/// lets its publisher state that transport's options, and an `io` port cannot
/// be bound to a topic. MQTT is the one transport a port is typed to; the other
/// schemes have no options a publisher could state.
fn port_transport(
    decl: &crate::model::PortDecl,
    dir: PortDir,
    errors: &mut Vec<Diagnostic>,
) -> Option<Span> {
    let word = decl.transport.as_ref()?;
    if dir != PortDir::Out {
        errors.push(Diagnostic::at(
            format!(
                "port `{}` is `{}` and declares a transport; only an `out` port is typed, \
                 because the clause is what its binding is to and what its publisher may state",
                decl.name.value(),
                dir.as_str()
            ),
            word.span().clone(),
        ));
        return None;
    }
    if word.value() != "mqtt" {
        errors.push(Diagnostic::at(
            format!(
                "`{}` is not a transport a port is typed to; expected `mqtt`",
                word.value()
            ),
            word.span().clone(),
        ));
        return None;
    }
    Some(word.span().clone())
}

/// The `provide` statements a class body holds, resolved in declaration order.
///
/// A statement that does not come out whole is dropped with its refusal
/// recorded. The class itself still resolves: the refusal has already failed
/// the compile, and an instance check run against the class would only repeat
/// what the statement's own diagnostic says.
fn class_provides(
    class: &ComponentClass,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Vec<RProvidedTool> {
    let duplicates = duplicate_sections(
        class.blocks.iter().enumerate(),
        "a component class",
        crate::model::CLASS_BLOCK_KINDWORDS,
        errors,
    );
    let mut resolved = Vec::new();
    for (offset, node) in class.blocks.iter().enumerate() {
        if duplicates.contains(&offset) {
            continue;
        }
        let block = match crate::model::class_block(node) {
            Ok(ClassBlock::Provide(block)) => *block,
            Err(error) => {
                errors.push(error);
                continue;
            }
        };
        if let Some(tool) = provided_tool(block, scope, errors) {
            resolved.push(tool);
        }
    }
    check_unique(
        resolved
            .iter()
            .map(|tool| (tool.mcp_name.value().as_str(), (), tool.mcp_name.span())),
        |mcp_name, (), span, (), prior| {
            two_site(
                format!(
                    "`mcp_name = \"{mcp_name}\"` is declared by two `provide` statements of \
                     `{}`; an MCP client names a tool by it, so it names one tool",
                    class.name.value()
                ),
                span.clone(),
                "first declared here",
                prior.clone(),
            )
        },
        errors,
    );
    resolved
}

/// One `provide` statement: the tool's name and the facts the registry
/// describes it with.
///
/// `None` where any part did not come out whole: a tool registered with a
/// value other than the one written is a tool the author did not declare.
fn provided_tool(
    block: TypedBlock<ProvideAttrs>,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Option<RProvidedTool> {
    let TypedBlock {
        doc: _,
        kindword,
        name,
        attrs,
        subs,
        open: _,
        close: _,
        semi: _,
    } = block;
    refuse_subs(kindword.value(), &subs, errors);
    let (attrs, refused) = resolve_attrs(attrs, scope, errors);
    // The dispatch refuses a `provide` block with no name before this, so the
    // absence here is that refusal already reported.
    let name = name?;
    let ProvideAttrs {
        mcp_name,
        description,
        input_schema,
        max_concurrency,
        auto_approve,
        accepts_attachments,
    } = attrs;
    let name_ok = is_tool_name(name.value());
    if !name_ok {
        errors.push(Diagnostic::at(
            format!(
                "`{}` is not a tool name: a tool is named in kebab case — lowercase letters \
                 and digits in hyphen-separated runs, leading with a letter",
                name.value()
            ),
            name.span().clone(),
        ));
    }
    let mcp_name = provided_mcp_name(&mcp_name.value, errors);
    let description = match str_value(&description.value, "a `description`") {
        Ok(text) => Some(text.to_string()),
        Err(error) => {
            errors.push(error);
            None
        }
    };
    let input_schema = provided_input_schema(&input_schema.value, errors);
    let max_concurrency = match &max_concurrency {
        Some(attr) => concurrency_count(&attr.value, errors),
        None => Some(1),
    };
    let auto_approve = match &auto_approve {
        Some(attr) => provide_flag(&attr.value, "auto_approve", errors),
        None => Some(true),
    };
    let accepts_attachments = match &accepts_attachments {
        Some(attr) => {
            let flag = provide_flag(&attr.value, "accepts_attachments", errors);
            let reserved = input_schema
                .as_ref()
                .is_some_and(declares_attachments_argument);
            if flag == Some(true) && reserved {
                errors.push(Diagnostic::at(
                    format!(
                        "a tool that accepts attachments may not declare a top-level \
                         `{ATTACHMENTS_ARGUMENT}` property in its `input_schema`: a \
                         conversation names the attachments it hands the tool in that argument"
                    ),
                    attr.value.span().clone(),
                ));
                None
            } else {
                flag
            }
        }
        None => Some(false),
    };
    match (
        refused.any() || !name_ok,
        mcp_name,
        description,
        input_schema,
        max_concurrency,
        auto_approve,
        accepts_attachments,
    ) {
        (
            false,
            Some(mcp_name),
            Some(description),
            Some(input_schema),
            Some(max_concurrency),
            Some(auto_approve),
            Some(accepts_attachments),
        ) => Some(RProvidedTool {
            name,
            mcp_name,
            description,
            input_schema,
            max_concurrency,
            auto_approve,
            accepts_attachments,
        }),
        _ => None,
    }
}

/// A `provide` statement's boolean key `key`.
fn provide_flag(value: &RVal, key: &str, errors: &mut Vec<Diagnostic>) -> Option<bool> {
    match value.value() {
        RValue::Bool(flag) => Some(*flag),
        other => {
            errors.push(Diagnostic::at(
                format!("`{key}` is a boolean; this is {}", other.kind()),
                value.span().clone(),
            ));
            None
        }
    }
}

/// A registry tool's canonical name: lowercase letters and digits in
/// hyphen-separated runs, leading with a letter. It is the grant name and the
/// last segment of the tool's request channel, so it admits nothing a channel
/// name or a `tool` statement would read differently.
fn is_tool_name(text: &str) -> bool {
    text.starts_with(|c: char| c.is_ascii_lowercase())
        && text.split('-').all(|run| {
            !run.is_empty()
                && run
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        })
}

/// A `provide` statement's `mcp_name`: the bare suffix an MCP client sees,
/// `[A-Z][A-Za-z0-9]*`, kept as written, and not the name of a core or repo
/// virtual tool, which shares an agent's tool list with it.
fn provided_mcp_name(value: &RVal, errors: &mut Vec<Diagnostic>) -> Option<Spanned<String>> {
    let text = match str_value(value, "an `mcp_name`") {
        Ok(text) => text,
        Err(error) => {
            errors.push(error);
            return None;
        }
    };
    let shaped = text.starts_with(|c: char| c.is_ascii_uppercase())
        && text.chars().all(|c| c.is_ascii_alphanumeric());
    if !shaped {
        errors.push(Diagnostic::at(
            format!(
                "{text:?} is not an `mcp_name`: it is the bare name an MCP client sees after \
                 the server's prefix, an uppercase ASCII letter followed by ASCII letters and \
                 digits"
            ),
            value.span().clone(),
        ));
        return None;
    }
    if CORE_VIRTUAL_TOOL_NAMES.contains(&text) {
        errors.push(Diagnostic::at(
            format!(
                "`{text}` is {CORE_VIRTUAL_TOOL_NAME_REFUSAL} (`CORE_VIRTUAL_TOOL_NAMES`); a \
                 provided tool's `mcp_name` may not take it"
            ),
            value.span().clone(),
        ));
        return None;
    }
    Some(Spanned::new(text.to_string(), value.span().clone()))
}

/// A `provide` statement's `input_schema`: JSON text that parses as an object
/// of the shape a tool's arguments are checked against.
fn provided_input_schema(value: &RVal, errors: &mut Vec<Diagnostic>) -> Option<serde_json::Value> {
    let text = match str_value(value, "an `input_schema`") {
        Ok(text) => text,
        Err(error) => {
            errors.push(error);
            return None;
        }
    };
    match serde_json::from_str::<serde_json::Value>(text) {
        Ok(schema @ serde_json::Value::Object(_)) => match check_input_schema(&schema) {
            Ok(()) => Some(schema),
            Err(error) => {
                errors.push(Diagnostic::at(
                    format!("{INPUT_SCHEMA_SHAPE_REFUSAL}: {error}"),
                    value.span().clone(),
                ));
                None
            }
        },
        Ok(_) => {
            errors.push(Diagnostic::at(
                "`input_schema` is a JSON schema, which is a JSON object; this JSON is not one",
                value.span().clone(),
            ));
            None
        }
        Err(error) => {
            errors.push(Diagnostic::at(
                format!("`input_schema` is JSON text; this does not parse: {error}"),
                value.span().clone(),
            ));
            None
        }
    }
}

/// A `provide` statement's `max_concurrency`: a count of at least one that
/// fits a `u32`.
///
/// Bounded here so the class's sum, folded as a `u64` over `u32` operands,
/// cannot wrap.
fn concurrency_count(value: &RVal, errors: &mut Vec<Diagnostic>) -> Option<u32> {
    match value.value() {
        RValue::Int(count) => match u32::try_from(*count) {
            Ok(count) if count >= 1 => Some(count),
            _ => {
                errors.push(Diagnostic::at(
                    format!(
                        "`max_concurrency` is a count of at least one that fits a `u32`; \
                         this one is {count}"
                    ),
                    value.span().clone(),
                ));
                None
            }
        },
        other => {
            errors.push(Diagnostic::at(
                format!("`max_concurrency` is a count; this is {}", other.kind()),
                value.span().clone(),
            ));
            None
        }
    }
}

/// The `provides` word against the `provide` statements it consents to, and
/// the statements' summed concurrency against what one activation can serve.
///
/// Read over the statements written rather than the ones that resolved, so a
/// statement refused for its own values does not also report the word as
/// unmatched.
fn check_provides_coupling(
    class: &ComponentClass,
    requires: &[Spanned<ComponentGrant>],
    provides: &[RProvidedTool],
    errors: &mut Vec<Diagnostic>,
) {
    let word = requires
        .iter()
        .find(|word| *word.value() == ComponentGrant::Provides);
    let statement = class.blocks.iter().find_map(|node| {
        let (kindword, span) = crate::model::section_kindword(node);
        (kindword == "provide").then(|| (crate::model::section_name(node), span))
    });
    match (word, statement) {
        (Some(word), None) => errors.push(two_site(
            format!(
                "`{}` requires `provides` and declares no `provide` statement: the word links \
                 the interface a provider answers through, and a class with nothing to answer \
                 for reaches nothing",
                class.name.value()
            ),
            word.span().clone(),
            "the class is declared here",
            class.name.span().clone(),
        )),
        (None, Some((tool, span))) => errors.push(Diagnostic::at(
            format!(
                "`{}` declares `provide {}` and does not require `provides`: the statement is \
                 what the word consents to",
                class.name.value(),
                tool.unwrap_or_default()
            ),
            span,
        )),
        _ => {}
    }
    let sum: u64 = provides
        .iter()
        .map(|tool| u64::from(tool.max_concurrency))
        .sum();
    if sum > PROVIDER_CONCURRENCY_CEILING {
        errors.push(Diagnostic::at(
            format!(
                "`{}` declares Σ max_concurrency = {sum} across its provide statements; a \
                 provider may hold at most {PROVIDER_CONCURRENCY_CEILING} requests in flight \
                 (`PROVIDER_CONCURRENCY_CEILING`): {PROVIDER_CONCURRENCY_REFUSAL}",
                class.name.value()
            ),
            class.name.span().clone(),
        ));
    }
}

/// A `sync` or `call` port's declaration, against the two annotations neither
/// can carry.
///
/// Neither class is bound to a channel. A sync port's window is the one request
/// a call mints, delivered by the activation that request causes; a call port
/// names a peer, never an address. So there is nothing for a doctype to
/// constrain — no channel whose document contract it could be checked against —
/// and nothing for `optional` to be about: an instance never binds a sync port,
/// and a call port left unbound is already legal, answered `unwired` at the
/// import. A sync port with no caller is ordinary in the same way: a gesture
/// port has no caller in the document at all.
///
/// The remaining tuning knobs — `push_depth`, `retain_depth`, `noise` — are
/// binding tail attributes. A sync port cannot be bound at all, and a `call`
/// binding's tail is refused non-empty where it is resolved, so neither needs a
/// rule here.
fn check_unbound_ports(ports: &[RPort], errors: &mut Vec<Diagnostic>) {
    for port in ports
        .iter()
        .filter(|port| matches!(port.dir, PortDir::Sync | PortDir::Call))
    {
        let word = port.dir.as_str();
        if let Some(doctype) = &port.doctype {
            errors.push(two_site(
                format!(
                    "{word} port `{}` carries a doctype; a {word} port binds to no channel, so \
                     there is no document contract to agree with",
                    port.name.value()
                ),
                doctype.span().clone(),
                "declared here",
                port.name.span().clone(),
            ));
        }
        if port.optional {
            errors.push(Diagnostic::at(
                format!(
                    "{word} port `{}` cannot be `optional`: leaving it unwired is already \
                     legal, and nothing else `optional` would say applies to it",
                    port.name.value()
                ),
                port.name.span().clone(),
            ));
        }
    }
}

/// A port the substrate delivers on and no instance binds, reserved to the
/// grant word whose wiring fills it.
struct ReservedInbox {
    /// The port's name.
    port: &'static str,
    /// The word whose grant folds the port into a consumer.
    word: ComponentGrant,
    /// What the port is, for a refusal that has to say so.
    what: &'static str,
    /// What arrives on it.
    delivers: &'static str,
    /// One of what arrives, for the first-delivery failure.
    first: &'static str,
    /// What the substrate wires the port from.
    wired_from: &'static str,
    /// The refusal of an instance binding the port, after "port `<name>` is
    /// the <what>, ": where the wiring comes from and how the window is tuned.
    unbindable: &'static str,
}

/// The async tool-result inbox, matched by `tools`.
const RESULT_INBOX: ReservedInbox = ReservedInbox {
    port: TOOL_RESULT_INPUT_PORT,
    word: ComponentGrant::Tools,
    what: "async tool-result inbox",
    delivers: "async tool results",
    first: "result",
    wired_from: "a component's tool grants",
    unbindable: "wired by the substrate from this instance's `tool` grants; nothing binds it. \
                 Its window is tuned with `channel at \"brenn:tool-results/<slug>\" { … }`",
};

/// The tool-request inbox, matched by `provides`.
const REQUEST_INBOX: ReservedInbox = ReservedInbox {
    port: TOOL_REQUEST_INPUT_PORT,
    word: ComponentGrant::Provides,
    what: "tool-request inbox",
    delivers: "calls to the tools it provides",
    first: "request",
    wired_from: "a class's `provide` statements",
    unbindable: "wired by the substrate from the class's `provide` statements; nothing binds \
                 it, and its window is the statements' summed `max_concurrency`",
};

/// Every reserved inbox, for the checks that ask whether a port name is one.
const RESERVED_INBOXES: [&ReservedInbox; 2] = [&RESULT_INBOX, &REQUEST_INBOX];

/// A reserved inbox port, which is the class's to declare and nobody's to
/// bind, checked against the requirement that fills it.
///
/// The substrate folds an input port of the inbox's name into every consumer
/// holding the matching grant and delivers on it. So the name carries one
/// meaning: a class either declares it as the inbox, matched by the word, or
/// does not use the name at all. Both halves of the coupling are refused,
/// because a class with the word and without the declaration compiles and then
/// fails its first delivery in the guest, where the port it was handed is one
/// it never declared.
fn check_reserved_inbox(
    class: &ComponentClass,
    ports: &[RPort],
    requires: &[Spanned<ComponentGrant>],
    inbox: &ReservedInbox,
    errors: &mut Vec<Diagnostic>,
) {
    let ReservedInbox {
        port: name,
        word,
        what,
        delivers,
        first,
        wired_from,
        unbindable: _,
    } = inbox;
    let word_text = word.word();
    let required = requires.iter().find(|held| held.value() == word);
    let declared = ports.iter().find(|port| port.name.value() == name);
    let Some(declared) = declared else {
        if let Some(required) = required {
            errors.push(two_site(
                format!(
                    "`{}` requires `{word_text}` but declares no `in {name};`; the substrate \
                     delivers {delivers} as activations on that port, and a component that \
                     does not declare it fails the first {first} it is handed",
                    class.name.value()
                ),
                required.span().clone(),
                "the class is declared here",
                class.name.span().clone(),
            ));
        }
        return;
    };
    if declared.dir != PortDir::In {
        errors.push(Diagnostic::at(
            format!(
                "`{name}` is the {what}, an `in` port the substrate delivers on; it is not an \
                 `{}` port",
                declared.dir.as_str()
            ),
            declared.name.span().clone(),
        ));
    }
    if declared.optional {
        errors.push(Diagnostic::at(
            format!(
                "`{name}` cannot be `optional`: its presence is decided by the class's \
                 `{word_text}` requirement, not by an instance, which never binds it"
            ),
            declared.name.span().clone(),
        ));
    }
    if required.is_none() {
        errors.push(two_site(
            format!(
                "`{}` declares `{name}` but does not require `{word_text}`; the substrate \
                 wires that port from {wired_from}, so nothing would ever deliver on it",
                class.name.value()
            ),
            declared.name.span().clone(),
            "the class is declared here",
            class.name.span().clone(),
        ));
    }
}

/// The two grant lists a class declares, checked as a pair.
struct ClassGrants {
    requires: Vec<Spanned<ComponentGrant>>,
    optional: Vec<Spanned<ComponentGrant>>,
}

/// A class's `requires` and `optional`, refused whole where either is unusable.
///
/// `None` refuses the class, which is the same answer the abi word gets: the
/// spec is what an instance's fit is checked against, so a spec that does not
/// say what it needs is answered once here rather than at every instantiation.
/// Every refusal the pair can hold is reported before returning, so an author
/// fixing one word does not discover the next on the following build.
fn class_grants(class: &ComponentClass, errors: &mut Vec<Diagnostic>) -> Option<ClassGrants> {
    let before = errors.len();
    let list = |attr: Option<&Attr<WordList>>| -> Vec<Spanned<String>> {
        attr.map(|attr| {
            attr.value
                .words
                .iter()
                .map(|word| word.name.clone())
                .collect()
        })
        .unwrap_or_default()
    };
    let requires = list(class.attrs.requires.as_ref());
    let optional = list(class.attrs.optional.as_ref());
    if class.attrs.requires.is_none() {
        errors.push(Diagnostic::at(
            format!(
                "component `{}` states no `requires`: what a component needs is \
                 deny-by-default, so a class needing nothing is written \
                 `requires = [];` rather than left out",
                class.name.value()
            ),
            class.name.span().clone(),
        ));
    }
    // Most of a processor's capabilities are WIT imports, and the host links an
    // interface only where the instance was granted it. An artifact cannot
    // import conditionally, so an optional grant is unexercisable in both
    // directions: an artifact that imports the interface panics at load under
    // an instance that omits the word, and one that does not import it is
    // unchanged by holding it. The word is refused rather than recorded as
    // meaningless.
    //
    // A word naming no interface is exempt: `takeover` is consent to a binding
    // the page gates, with nothing to import and so nothing to link
    // conditionally. Optional is exactly right for it — a surface where nothing
    // requests the overlay hands its chrome no takeover plane to bind.
    for word in &optional {
        let imports =
            ComponentGrant::parse(word.value()).is_some_and(ComponentGrant::names_interface);
        if !imports {
            continue;
        }
        errors.push(Diagnostic::at(
            format!(
                "`{}` cannot be optional on a processor class: a processor reaches a \
                 capability through a WIT import the host links only where the instance \
                 grants it, and an artifact cannot import conditionally, so the word is \
                 either in `requires` or not in the spec",
                word.value()
            ),
            word.span().clone(),
        ));
    }
    // A class admits both hosts, and its instances' words are host-checked
    // where they are written.
    //
    // Every word is parsed into its grant variant here; nothing downstream
    // re-decides it from text.
    let mut parsed: [Vec<Spanned<ComponentGrant>>; 2] = [Vec::new(), Vec::new()];
    for (slot, (which, words)) in [("requires", &requires), ("optional", &optional)]
        .into_iter()
        .enumerate()
    {
        check_unique(
            words
                .iter()
                .map(|word| (word.value().as_str(), (), word.span())),
            |word, (), span, (), prior| {
                two_site(
                    format!(
                        "`{word}` is listed twice in `{which}`; one statement of a need states it"
                    ),
                    span.clone(),
                    "it is listed here",
                    prior.clone(),
                )
            },
            errors,
        );
        for word in words {
            let Some(grant) = ComponentGrant::parse(word.value()) else {
                errors.push(Diagnostic::at(
                    format!(
                        "`{}` is not a capability a component holds; a spec's `{which}` names \
                         the same words a `grants` list does: {}",
                        word.value(),
                        or_list(ComponentGrant::ALL.map(ComponentGrant::word))
                    ),
                    word.span().clone(),
                ));
                continue;
            };
            parsed[slot].push(Spanned::new(grant, word.span().clone()));
        }
    }
    // Page-DOM authority reaches outside a subtree the holder must first have:
    // every arrangement it performs is a mutation, and the instance is mountable
    // only on the scoped word. A class naming one word and not the other names a
    // combination no placement can make coherent, so it is refused here — at
    // class grain, over both lists together. A class that lists both optional
    // passes this and can still be granted one alone, which is why the grant set
    // itself is checked again where a placement builds it (`derive.rs`).
    let declared: Vec<&Spanned<ComponentGrant>> = parsed.iter().flatten().collect();
    if !declared
        .iter()
        .any(|word| *word.value() == ComponentGrant::Dom)
    {
        for word in declared
            .iter()
            .filter(|word| *word.value() == ComponentGrant::PageDom)
        {
            errors.push(Diagnostic::at(
                format!(
                    "`{}` without `{}`: the page-wide capability arranges other instances' \
                     elements and mutates them through the scoped one, and only the scoped one \
                     makes an instance mountable, so a class naming this names both",
                    ComponentGrant::PageDom.word(),
                    ComponentGrant::Dom.word(),
                ),
                word.span().clone(),
            ));
        }
    }
    for word in &requires {
        if let Some(other) = optional.iter().find(|other| other.value() == word.value()) {
            errors.push(two_site(
                format!(
                    "`{}` is both required and optional; it is one or the other",
                    word.value()
                ),
                word.span().clone(),
                "listed optional here",
                other.span().clone(),
            ));
        }
    }
    if errors.len() > before {
        return None;
    }
    let [requires, optional] = parsed;
    Some(ClassGrants { requires, optional })
}

/// The direction a port declaration faces, spelled the way a binding spells it.
pub(crate) fn port_dir(dir: &DeclDir) -> PortDir {
    match dir {
        DeclDir::Into => PortDir::In,
        DeclDir::Outof => PortDir::Out,
        DeclDir::Both => PortDir::Io,
        DeclDir::Sync => PortDir::Sync,
        DeclDir::Call => PortDir::Call,
    }
}

/// Where an instantiation was written. What a class may be instantiated as
/// depends on it: a surface contains components, and a top-level `new` is a
/// consumer with an identity of its own.
///
/// Everything a placement decides hangs off this one value, so a new placement
/// is a variant plus its arms and the compiler names every site.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Placement {
    Surface,
    TopLevel,
}

impl Placement {
    /// The closed key set an instance body admits here.
    fn keys(self) -> &'static [&'static str] {
        match self {
            Placement::Surface => &SURFACE_COMPONENT_KEYS,
            Placement::TopLevel => &CONSUMER_KEYS,
        }
    }

    /// The keys of that set with a reader of their own — the token contexts and
    /// `fuel` — which the value walk skips.
    fn projected_keys(self) -> &'static [&'static str] {
        match self {
            Placement::Surface => &[SURFACE_PARKED_DEPTH, COMPONENT_GRANTS],
            Placement::TopLevel => &[COMPONENT_GRANTS, CONSUMER_FUEL],
        }
    }

    /// What an instance here is, for the message that says a key is not one of
    /// its own.
    fn describe(self) -> &'static str {
        match self {
            Placement::Surface => "a component instance",
            Placement::TopLevel => "a consumer",
        }
    }
}

/// A surface and everything written inside it.
fn emit_surface(
    def: SurfaceDef,
    scope: &Scope<'_>,
    classes: &ClassTable,
    config: &mut Emitted,
    errors: &mut Vec<Diagnostic>,
) {
    let SurfaceDef {
        doc,
        name,
        attrs,
        acls,
        insts,
    } = def;
    let handle = scope.handle(name.clone());
    // Every value in the body is attempted, and the rest of the body — the
    // slug, the acls, the component instances — is checked regardless: an
    // operator fixing a large surface gets every mistake in it at once.
    let (attrs, mut refused) = resolve_attrs(attrs, scope, errors);
    // The slug is skipped only where the slug's own value was refused; a
    // refusal in some other attr says nothing about it.
    let (slug, checkable) = slug_position(
        attrs.slug.as_ref().map(|attr| &attr.value),
        &refused,
        &handle,
        name.span(),
        errors,
    );
    let acls = emit_acls(acls, scope, errors, &mut refused);
    let mut components: Vec<RComponentInst> = Vec::new();
    // A component's body is part of the surface's body: a substituted value in
    // one is a half-resolved surface, so it withholds the whole entity the way
    // a refusal in the surface's own attrs does — and a component that could
    // not be resolved at all withholds it the same way, being the larger hole
    // of the two.
    for inst in insts {
        match emit_component(inst, scope, classes, &components, errors) {
            Some((component, component_refused)) => {
                if component_refused.any() {
                    refused.drop_part();
                }
                components.push(component);
            }
            None => refused.drop_part(),
        }
    }
    // A surface whose body was refused is withheld: its identity stays out of
    // the collision check and no later pass reads a substituted value. The
    // charset of the identity it did compute is still checked here, because
    // the pass that would have is one the withheld surface never reaches.
    if refused.any() {
        if checkable {
            check_charset(&slug, Family::Surface, errors);
        }
        config.withhold(&handle, Grantable::Yes);
        config.withhold_surface_slug(&slug, checkable);
    } else {
        config.surfaces.push(RSurface {
            handle,
            stamp: None,
            slug,
            attrs,
            acls,
            components,
            doc,
        });
    }
}

/// An `extend surface` block: components bound for a surface named by slug.
///
/// The mirror of [`emit_surface`] for the parts a contribution has. It resolves
/// no attrs and no acls — a contribution places components and states nothing
/// about the surface — and it checks instance names among the block's own
/// siblings only. Two blocks colliding on one name is the merge's refusal,
/// because only the merge knows which surface each of them landed on.
///
/// A component that did not resolve withholds the whole block, as one withholds
/// the whole surface it was written in: half a contribution is not what the
/// author wrote, and every later pass would read it as if it were. A withheld
/// block is recorded, as a withheld surface is: the chrome count reads absence,
/// and a block dropped for a mistake of its own may be the one that wrote the
/// chrome.
fn emit_surface_ext(
    def: SurfaceExt,
    scope: &Scope<'_>,
    classes: &ClassTable,
    config: &mut Emitted,
    errors: &mut Vec<Diagnostic>,
) {
    let SurfaceExt { doc, slug, insts } = def;
    let slug = match resolve_value(&slug, scope).and_then(|value| {
        str_value(&value, "a slug").map(|text| Spanned::new(text.to_string(), value.span().clone()))
    }) {
        Ok(slug) => slug,
        // The head named no surface this pass can know, so there is nothing to
        // land the components on and nothing to say about them.
        Err(error) => {
            errors.push(error);
            config.withhold_contribution(None);
            return;
        }
    };
    // A block that places nothing is not a placement: it would still confer the
    // slug on its stamp, keeping a `surfaces` ceiling entry alive against the
    // dead-config rule while capping nothing. Refused on the same terms as an
    // empty `grants` line, and dropped rather than withheld — a block with no
    // instances cannot have been the one that wrote the shell, so the chrome
    // count has nothing to suppress.
    if insts.is_empty() {
        errors.push(Diagnostic::at(
            format!(
                "this block places nothing on surface `{}`; an `extend surface` block \
                 places at least one component",
                slug.value()
            ),
            slug.span().clone(),
        ));
        return;
    }
    let mut components: Vec<RComponentInst> = Vec::new();
    let mut refused = false;
    for inst in insts {
        match emit_component(inst, scope, classes, &components, errors) {
            Some((component, component_refused)) => {
                refused |= component_refused.any();
                components.push(component);
            }
            None => refused = true,
        }
    }
    if refused {
        config.withhold_contribution(Some(&slug));
        return;
    }
    config.surface_exts.push(RSurfaceExt {
        slug,
        stamp: None,
        components,
        doc,
    });
}

/// One component instance inside a surface.
///
/// `siblings` are the instances already resolved in this surface: an instance
/// name is what the runtime calls the component, so two of them in one surface
/// is a two-site refusal.
fn emit_component(
    inst: NewStmt,
    scope: &Scope<'_>,
    classes: &ClassTable,
    siblings: &[RComponentInst],
    errors: &mut Vec<Diagnostic>,
) -> Option<(RComponentInst, Refused)> {
    let class = resolve_class(&inst, scope, classes, Placement::Surface, errors)?;
    refuse_under(&inst, "a component instance", errors);
    check_instance_name(&inst.handle, siblings, errors);
    let parked_batch_depth = parked_depth(inst.body.as_ref(), scope, errors);
    let grants = instance_grants(inst.body.as_ref(), errors);
    let at = inst.handle.span().clone();
    let body = instance_body(inst.body, &class, Placement::Surface, &at, scope, errors);
    Some((
        RComponentInst {
            instance: inst.handle,
            stamp: None,
            class,
            parked_batch_depth,
            grants,
            attrs: body.attrs,
            acls: body.acls,
            bindings: body.bindings,
            calls: body.calls,
            tools: body.tools,
        },
        body.refused,
    ))
}

/// A top-level `new`: a consumer, once the class it names is a component's.
fn emit_consumer(
    inst: NewStmt,
    scope: &Scope<'_>,
    classes: &ClassTable,
    config: &mut Emitted,
    errors: &mut Vec<Diagnostic>,
) {
    let Some(class) = resolve_class(&inst, scope, classes, Placement::TopLevel, errors) else {
        return;
    };
    let handle = scope.handle(inst.handle.clone());
    let grants = instance_grants(inst.body.as_ref(), errors);
    let fuel = inst
        .body
        .as_ref()
        .and_then(|body| body.value().attrs.get(CONSUMER_FUEL))
        .and_then(|value| stated_fuel(value, scope, errors));
    let at = inst.handle.span().clone();
    let ResolvedBody {
        attrs,
        bindings,
        calls,
        acls,
        tools,
        refused,
    } = instance_body(inst.body, &class, Placement::TopLevel, &at, scope, errors);
    // The slug is read unless the slug's own value was refused: a substitute
    // there would name the consumer after its handle, which is a different
    // identity and could collide with a real one.
    let (slug, checkable) = slug_position(
        attrs
            .iter()
            .find(|(key, _)| key == CONSUMER_SLUG)
            .map(|(_, v)| v),
        &refused,
        &handle,
        inst.handle.span(),
        errors,
    );
    // Withheld on a refusal, exactly as every other entity is: a half-resolved
    // consumer must not reach the collision pass or any later reader. Its
    // identity is still spelling-checked here, since the pass that would have
    // is one it never reaches.
    if refused.any() {
        if checkable {
            check_charset(&slug, Family::Consumer, errors);
        }
        config.withhold(&handle, Grantable::Yes);
        return;
    }
    config.emitted(&handle);
    config.consumers.push(RConsumer {
        handle,
        stamp: None,
        slug,
        class,
        grants,
        fuel,
        attrs,
        acls,
        bindings,
        calls,
        tools,
        doc: inst.doc,
    });
}

/// A component instance's `parked_batch_depth`, projected out of the body and
/// resolved under the instance's scope.
///
/// The projection exists so the *word* `unbounded` is not read as a name, not so
/// a name is never read at all: a depth also takes a constant or an `Int`
/// parameter, which the depth resolver replaces with the count it names.
fn parked_depth(
    body: Option<&Spanned<InstBody>>,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Option<IntOrWord> {
    let value = body?.value().attrs.get(SURFACE_PARKED_DEPTH)?;
    let projected = match IntOrWord::from_value(value) {
        Ok(depth) => depth,
        Err(error) => {
            errors.push(error);
            return None;
        }
    };
    match resolve_depth(SURFACE_PARKED_DEPTH, projected, scope) {
        Ok(depth) => Some(depth),
        Err(error) => {
            errors.push(error);
            None
        }
    }
}

/// An instance's `grants`, projected out of the body before its values resolve.
fn instance_grants(
    body: Option<&Spanned<InstBody>>,
    errors: &mut Vec<Diagnostic>,
) -> Option<RWordList> {
    let value = body?.value().attrs.get(COMPONENT_GRANTS)?;
    match RWordList::from_value(value) {
        Ok(words) => Some(words),
        Err(error) => {
            errors.push(error);
            None
        }
    }
}

/// The class an instantiation names, once it is one this placement admits.
///
/// `None` where the instantiation was refused, and also where the form is one
/// expansion owns: an agent or an assembly at top level is not an error, it is
/// unfinished work.
fn resolve_class(
    inst: &NewStmt,
    scope: &Scope<'_>,
    classes: &ClassTable,
    place: Placement,
    errors: &mut Vec<Diagnostic>,
) -> Option<ClassRef> {
    let span = inst.cls.head.span().clone();
    let (name, symbol) = match scope.class(&inst.cls, &span) {
        Ok(found) => found,
        Err(error) => {
            errors.push(error);
            return None;
        }
    };
    match symbol.kind {
        SymKind::ComponentClass => {}
        SymKind::AgentClass | SymKind::Assembly if place == Placement::Surface => {
            errors.push(two_site(
                format!(
                    "a surface contains components; `{name}` is {}",
                    symbol.kind.describe()
                ),
                span,
                "declared here",
                symbol.span.clone(),
            ));
            return None;
        }
        // Both forms are dispatched to their own expansion before this, so
        // neither reaches here from a placement that admits it.
        SymKind::AgentClass | SymKind::Assembly => return None,
        other => {
            errors.push(two_site(
                format!("`{name}` names {}, which is not a class", other.describe()),
                span,
                "declared here",
                symbol.span.clone(),
            ));
            return None;
        }
    }
    if let Some(args) = &inst.args
        && let Some(first) = args.args.first()
    {
        errors.push(Diagnostic::at(
            "a component instantiation takes a body, not arguments; a component class \
             has no parameters, so per-instance values are written in its body",
            first.name.span().clone(),
        ));
        return None;
    }
    // A class the prepass refused: the instance would only report the same
    // thing again, one indirection further from where it was written.
    let class = classes.get((symbol.file, symbol.item))?;
    if place == Placement::TopLevel && class.package.is_none() {
        errors.push(two_site(
            format!(
                "a top-level instance is loaded from an installed component package, and the \
                 class `{name}` is declared in the configuration tree, not in a packaged \
                 module — declare it in a module imported as `use @<name>::*;`"
            ),
            span,
            "declared here",
            class.name.span().clone(),
        ));
        return None;
    }
    Some(class.clone())
}

/// What an instance body resolved to: its attrs, its bindings, the authority
/// it carried, and which of its value positions were refused.
#[derive(Default)]
struct ResolvedBody {
    attrs: Vec<(String, RVal)>,
    bindings: Vec<RBinding>,
    calls: Vec<RCall>,
    acls: Vec<RAcl>,
    tools: Vec<RToolGrant>,
    refused: Refused,
}

/// An instance body: its attrs typed against the placement's key set, its
/// bindings checked against the class's ports, its authority carried or
/// refused.
///
/// `at` is the instance name's span, which the required-port refusal is
/// positioned at: both halves of the binding↔port contract are checked here,
/// against the ports this walk saw, so a placement that emits instances cannot
/// wire one up without them.
fn instance_body(
    body: Option<Spanned<InstBody>>,
    class: &ClassRef,
    place: Placement,
    at: &Span,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> ResolvedBody {
    let Some(body) = body else {
        check_required_ports(class, &[], at, errors);
        return ResolvedBody::default();
    };
    let body = body.into_value();
    let (attrs, mut refused) = instance_attrs(&body.attrs, place, scope, errors);
    let mut bindings = Vec::new();
    let mut calls = Vec::new();
    let mut named_ports = Vec::new();
    let bound = check_unique(
        body.bindings.iter().enumerate().map(|(at, binding)| {
            (
                bound_port(binding).value().clone(),
                at,
                bound_port(binding).span(),
            )
        }),
        |port, _, at, _, first| {
            two_site(
                format!("this instance binds port `{port}` twice; a port is wired once"),
                at.clone(),
                "first bound here",
                first.clone(),
            )
        },
        errors,
    );
    let kept: HashSet<usize> = bound.into_values().map(|(at, _)| at).collect();
    // A binding that could not be resolved leaves the instance wired to less
    // than it declared, so it withholds the instance the way a refused value
    // does. A port bound twice is the same: the repeat is dropped, the port is
    // still claimed, and the required-port rule does not answer the mistake a
    // second time.
    for (at, binding) in body.bindings.into_iter().enumerate() {
        named_ports.push(bound_port(&binding).value().clone());
        if !kept.contains(&at) {
            refused.drop_part();
            continue;
        }
        match resolve_binding(binding, class, place, scope, errors) {
            Some(Bound::Chan(binding)) => bindings.push(*binding),
            Some(Bound::Call(call)) => calls.push(call),
            None => refused.drop_part(),
        }
    }
    // Both placements: an instance holds authority in its own right wherever it
    // is placed. A surface component's authority contains the component within
    // the surface; the surface's own is what the backend admits over the wire.
    let resolved = emit_acls(body.acls, scope, errors, &mut refused);
    // A `tool` statement is authority over the registry, which only the backend
    // host reaches: on a surface the statement is refused, and the instance is
    // withheld the way any other refused part of its body withholds it.
    let tools = match place {
        Placement::Surface => {
            if !body.blocks.is_empty() {
                refuse_surface_blocks(&body.blocks, errors);
                refused.drop_part();
            }
            Vec::new()
        }
        Placement::TopLevel => {
            emit_tool_grants(&body.blocks, "an instance", scope, errors, &mut refused)
        }
    };
    check_required_ports(class, &named_ports, at, errors);
    ResolvedBody {
        attrs,
        bindings,
        calls,
        acls: resolved,
        tools,
        refused,
    }
}

/// The port a binding statement names, whichever direction it faces.
fn bound_port(binding: &BindStmt) -> &Spanned<String> {
    match binding {
        BindStmt::Into(bound) => &bound.port,
        BindStmt::Outof(bound) => &bound.port,
        BindStmt::Both(bound) => &bound.port,
        BindStmt::Calls(bound) => &bound.port,
    }
}

/// Every port the class does not mark `optional` must be named by a binding.
///
/// The class states the contract; an instance that leaves a required port
/// unwired is a component that cannot do its job, not a component with less
/// wiring. A free `io port { … }` tuning counts: the port is claimed, even
/// though it connects to nothing but its own page-local ring.
///
/// `named_ports` is every port a binding statement *named*, resolved or not: a
/// binding dropped for an unreadable channel still claims its port, and
/// reporting it unconnected too would answer one mistake twice. A name that
/// matches no declared port is refused on its own by `check_port` and satisfies
/// nothing here.
///
/// `tool-results` is skipped: the substrate wires it. Nothing further is
/// checked at this site, because the chain that guarantees it gets wired is
/// already closed — the port exists only on a class requiring `tools`, an
/// instance of such a class must grant `tools` to fit its spec, and the `tools`
/// word must come with at least one `tool` statement, which is what the fold-in
/// keys on. `tool-requests` is skipped on the same chain: the port exists only
/// on a class requiring `provides`, which the class's own `provide` statements
/// require.
fn check_required_ports(
    class: &ClassRef,
    named_ports: &[String],
    at: &Span,
    errors: &mut Vec<Diagnostic>,
) {
    for port in &class.ports {
        // A sync port is satisfied by declaring it: it is bound to no channel,
        // and a sync port with no caller is an ordinary component — a gesture
        // port has no caller anywhere in the document. A call port is satisfied
        // the same way: unbound, the import answers `unwired`, which is a state
        // the component is written for.
        if port.optional
            || matches!(port.dir, PortDir::Sync | PortDir::Call)
            || RESERVED_INBOXES
                .iter()
                .any(|inbox| port.name.value() == inbox.port)
            || named_ports.iter().any(|named| named == port.name.value())
        {
            continue;
        }
        errors.push(two_site(
            format!(
                "this instance leaves port `{}` of `{}` unconnected; bind it, or the \
                 class declares it `optional`",
                port.name.value(),
                class.name.value()
            ),
            at.clone(),
            "the port is declared here",
            port.name.span().clone(),
        ));
    }
}

/// An instance body's attrs, against the closed key set its placement admits.
fn instance_attrs(
    attrs: &AttrMap,
    place: Placement,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> (Vec<(String, RVal)>, Refused) {
    let legal = place.keys();
    let mut refused = Refused::default();
    let mut resolved = Vec::new();
    for (key, value) in attrs.entries() {
        // Read before this walk: resolving a token context as a value would
        // read its bare words as names, and a refused `fuel` would be reported
        // twice.
        if place.projected_keys().contains(&key.as_str()) {
            continue;
        }
        if !legal.contains(&key.as_str()) {
            errors.push(Diagnostic::at(
                format!(
                    "`{key}` is not a key of {}; expected one of {}",
                    place.describe(),
                    legal.join(", ")
                ),
                value.span().clone(),
            ));
            continue;
        }
        // A refused value keeps its key, holding a substitute: dropping the
        // key would leave a later check reading the body as if it had never
        // been written — an absent `slug` is a *different* configuration, not
        // a missing one.
        match resolve_value(value, scope) {
            Ok(value) => resolved.push((key.clone(), value)),
            Err(error) => {
                errors.push(error);
                let substitute = refused.substitute(value.span().clone());
                resolved.push((key.clone(), substitute));
            }
        }
    }
    (resolved, refused)
}

/// What one binding statement resolved to: a port connected to a channel, or a
/// port wired to a peer.
///
/// One `resolve_binding`, because the two share every rule that is about the
/// statement rather than about what it connects: the port is the class's, it
/// faces the way the statement does, and it is bound once.
enum Bound {
    /// Boxed: an `RBinding` carries an `io` tail, which is the union of the two
    /// directions and several times the size of a call's three names.
    Chan(Box<RBinding>),
    Call(RCall),
}

/// One binding, once the port it names is one the class declares in that
/// direction.
fn resolve_binding(
    binding: BindStmt,
    class: &ClassRef,
    place: Placement,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Option<Bound> {
    match binding {
        BindStmt::Into(bound) => {
            check_port(class, &bound.port, PortDir::In, errors)?;
            let chan = bound_chan(Some(&bound.chan), scope, errors)?;
            let (tail, refused) = typed_tail(bound.tail, InTail::empty, scope, errors);
            bound_binding(bound.port, chan, RTail::In(Box::new(tail)), &refused)
                .map(|binding| Bound::Chan(Box::new(binding)))
        }
        BindStmt::Outof(bound) => {
            check_port(class, &bound.port, PortDir::Out, errors)?;
            let chan = bound_chan(Some(&bound.chan), scope, errors)?;
            check_typed_target(class, &bound.port, chan.as_ref(), errors)?;
            // `outcomes` names a channel, so it is resolved as a binding
            // target is and not as a value.
            let mut written = bound.tail;
            let outcomes = written
                .as_mut()
                .and_then(|block| block.attrs.outcomes.take());
            let (mut tail, mut refused) = typed_tail(written, OutTail::empty, scope, errors);
            if let Some(attr) = outcomes {
                match outcomes_chan(&attr.value, scope) {
                    Ok(chan) => {
                        let span = attr.value.span().clone();
                        tail.outcomes = Some(Attr {
                            value: Spanned::new(RValue::Chan(chan), span),
                        });
                    }
                    Err(error) => {
                        errors.push(error);
                        refused.drop_part();
                    }
                }
            }
            bound_binding(bound.port, chan, RTail::Out(Box::new(tail)), &refused)
                .map(|binding| Bound::Chan(Box::new(binding)))
        }
        BindStmt::Both(bound) => {
            check_port(class, &bound.port, PortDir::Io, errors)?;
            let chan = bound_chan(bound.target.as_ref(), scope, errors)?;
            let (tail, refused) = typed_tail(bound.tail, IoTail::empty, scope, errors);
            bound_binding(bound.port, chan, RTail::Io(Box::new(tail)), &refused)
                .map(|binding| Bound::Chan(Box::new(binding)))
        }
        BindStmt::Calls(bound) => {
            check_port(class, &bound.port, PortDir::Call, errors)?;
            resolve_call(bound, place, scope, errors).map(Bound::Call)
        }
    }
}

/// A `call` binding: validates the shape (two elements, no modules, no tail)
/// and resolves the handle space. Peer existence, port direction, and cycle
/// detection are deferred to `check_calls`, which runs after all instances are
/// emitted.
fn resolve_call(
    bound: CallBinding,
    place: Placement,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Option<RCall> {
    if let Some(tail) = &bound.tail
        && !tail.attrs.is_empty()
    {
        errors.push(Diagnostic::at(
            format!(
                "call port `{}` carries a tail; a call is tuned by nothing — its request and \
                 its reply are bounded by the deployment's body cap and its budget is the \
                 caller's own",
                bound.port.value()
            ),
            bound.port.span().clone(),
        ));
        return None;
    }
    if bound
        .target
        .segs
        .iter()
        .any(|seg| matches!(seg, PathSeg::Module(_)))
    {
        errors.push(Diagnostic::at(
            "a call target names a peer of this deployment, not a module; write \
             `<instance>.<port>`",
            bound.target.head.span().clone(),
        ));
        return None;
    }
    let segments = Scope::segments(&bound.target);
    // The last segment is the port; what leads up to it names the peer. A
    // surface's components are one flat list, so there the peer is one name.
    let peer_is_one_name = matches!(place, Placement::Surface);
    let Some((target_port, peer)) = segments
        .split_last()
        .filter(|(_, peer)| !peer_is_one_name || peer.is_empty())
    else {
        errors.push(Diagnostic::at(
            format!(
                "`{}` does not name a peer's port; a call target is `<instance>.<port>`",
                dotted_path(bound.target.head.value(), &segments)
            ),
            bound.target.head.span().clone(),
        ));
        return None;
    };
    let written = Spanned::new(
        dotted_path(bound.target.head.value(), peer),
        bound.target.head.span().clone(),
    );
    // The handle spaces this reference may name, innermost first: what this
    // body stamped, then what the authority root's top level holds. A surface's
    // instance list is neither — it is flat, and its names are its own.
    let candidates = match place {
        Placement::Surface => vec![written.value().clone()],
        Placement::TopLevel => {
            let peer_path = |prefix: Option<&HandlePath>| {
                let mut path = HandlePath::stamp(prefix, bound.target.head.clone());
                for segment in peer {
                    path = path.child((*segment).clone());
                }
                namespaced(scope.mount, path).dotted()
            };
            let stamped = peer_path(scope.prefix);
            let root = peer_path(None);
            if stamped == root {
                vec![stamped]
            } else {
                vec![stamped, root]
            }
        }
    };
    Some(RCall {
        port: bound.port,
        target: written,
        candidates,
        target_port: (*target_port).clone(),
    })
}

/// The channel a binding names, or `None` on a free `io` port.
fn bound_chan(
    chan: Option<&ChanRef>,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Option<Option<RChanRef>> {
    match chan {
        None => Some(None),
        Some(reference) => match resolve_chan_ref(reference, scope) {
            Ok(resolved) => Some(Some(resolved)),
            Err(error) => {
                errors.push(error);
                None
            }
        },
    }
}

/// The binding, unless one of its tail values was refused: a half-read tail
/// would leave the port tuned differently than the document says.
fn bound_binding(
    port: Spanned<String>,
    chan: Option<RChanRef>,
    tail: RTail,
    refused: &Refused,
) -> Option<RBinding> {
    match refused.any() {
        true => None,
        false => Some(RBinding { port, chan, tail }),
    }
}

/// Refuse a binding whose port the class does not declare, or declares facing
/// the other way.
///
/// The direction has to match exactly: an `io` port bound as `in` would connect
/// one half of a port the class expects to drive both ways. Loosening this
/// later is compatible; guessing now is not.
fn check_port(
    class: &ClassRef,
    port: &Spanned<String>,
    dir: PortDir,
    errors: &mut Vec<Diagnostic>,
) -> Option<()> {
    // Ahead of the class-port lookup, so the answer is what to do instead
    // rather than the direction the class declared. The binding is dropped and
    // the instance withheld, as an undeclared port's is.
    if let Some(inbox) = RESERVED_INBOXES
        .iter()
        .find(|inbox| port.value() == inbox.port)
    {
        errors.push(Diagnostic::at(
            format!(
                "port `{}` is the {}, {}",
                inbox.port, inbox.what, inbox.unbindable
            ),
            port.span().clone(),
        ));
        return None;
    }
    match class
        .ports
        .iter()
        .find(|declared| declared.name.value() == port.value())
    {
        None => {
            errors.push(two_site(
                format!(
                    "`{}` declares no port `{}`; it declares {}",
                    class.name.value(),
                    port.value(),
                    port_list(class)
                ),
                port.span().clone(),
                "the class is declared here",
                class.name.span().clone(),
            ));
            None
        }
        Some(declared) if declared.dir != dir => {
            errors.push(two_site(
                format!(
                    "port `{}` is {} `{}` port, bound as `{}`",
                    port.value(),
                    port_article(declared.dir),
                    declared.dir.as_str(),
                    dir.as_str()
                ),
                port.span().clone(),
                "declared here",
                declared.name.span().clone(),
            ));
            None
        }
        Some(_) => Some(()),
    }
}

/// Refuse the binding of a port the class declares `on mqtt` to anything but
/// an `mqtt:` address: the class says its code states MQTT options there, and
/// a binding elsewhere would first be found out by a refused publish.
fn check_typed_target(
    class: &ClassRef,
    port: &Spanned<String>,
    chan: Option<&RChanRef>,
    errors: &mut Vec<Diagnostic>,
) -> Option<()> {
    let Some(word) = class
        .ports
        .iter()
        .find(|declared| declared.name.value() == port.value())
        .and_then(|declared| declared.on_mqtt.as_ref())
    else {
        return Some(());
    };
    let to_mqtt = matches!(
        chan,
        Some(RChanRef::Addr(address))
            if matches!(split_spellable(address.value()), Some((ChannelScheme::Mqtt, _)))
    );
    if to_mqtt {
        return Some(());
    }
    errors.push(two_site(
        format!(
            "port `{}` is declared `on mqtt` and is bound to something other than an `mqtt:` \
             address; a typed port is bound to a topic on its transport",
            port.value()
        ),
        port.span().clone(),
        "declared `on mqtt` here",
        word.clone(),
    ));
    None
}

fn port_article(dir: PortDir) -> &'static str {
    match dir {
        PortDir::In | PortDir::Out | PortDir::Io => "an",
        PortDir::Sync | PortDir::Call => "a",
    }
}

/// The ports a class declares, for the message that says a name is not one.
fn port_list(class: &ClassRef) -> String {
    if class.ports.is_empty() {
        return "none".to_string();
    }
    class
        .ports
        .iter()
        .map(|port| format!("`{} {}`", port.dir.as_str(), port.name.value()))
        .collect::<Vec<_>>()
        .join(", ")
}

/// What a binding names: a declared channel, a declared link, or a literal
/// address where no declaration exists.
fn resolve_chan_ref(chan: &ChanRef, scope: &impl ValueScope) -> Result<RChanRef, Diagnostic> {
    match chan {
        ChanRef::Handle(path) => scope.lookup_chan_target(path, path.head.span()),
        ChanRef::Addr(text) => {
            let span = str_like_span(text);
            let address = resolve_str_like(text.value(), scope)?;
            check_scheme(&address, &span)?;
            Ok(RChanRef::Addr(Spanned::new(address, span)))
        }
    }
}

/// The channel an `out` tail's `outcomes` names: a handle or a literal
/// address, as a binding target is written. A link is no destination: it has
/// no address a status can be published to.
fn outcomes_chan(value: &Spanned<Value>, scope: &impl ValueScope) -> Result<RChanRef, Diagnostic> {
    let span = value.span().clone();
    let resolved = match value.value() {
        Value::Ref(path) => scope.lookup_chan_target(path, &span)?,
        Value::Str(_) | Value::Fstr(_) | Value::Raw(_) => {
            let RValue::Str(address) = resolve_value(value, scope)?.into_value() else {
                unreachable!("a string literal resolves to a string");
            };
            check_scheme(&address, &span)?;
            RChanRef::Addr(Spanned::new(address, span.clone()))
        }
        _ => {
            return Err(Diagnostic::at(
                "`outcomes` names a channel: a handle or a literal address",
                span,
            ));
        }
    };
    if matches!(resolved, RChanRef::Link(_)) {
        return Err(Diagnostic::at(
            "`outcomes` names a link; an outcome destination is a declared `brenn:` channel",
            span,
        ));
    }
    Ok(resolved)
}

/// Where a channel reference was written.
fn chan_ref_span(chan: &ChanRef) -> Span {
    match chan {
        ChanRef::Handle(path) => path.head.span().clone(),
        ChanRef::Addr(text) => str_like_span(text),
    }
}

/// The runtime's instance charset, and uniqueness within the surface.
///
/// A component instance has no `slug` spelling: the handle is the name the
/// runtime uses, so the handle is what has to be legal.
fn check_instance_name(
    handle: &Spanned<String>,
    siblings: &[RComponentInst],
    errors: &mut Vec<Diagnostic>,
) {
    let name = handle.value();
    if !is_kebab(name) || name.contains("--") {
        errors.push(Diagnostic::at(
            format!(
                "`{name}` is not a legal component instance name (lowercase, digits and \
                 single `-`, starting with a letter or digit)"
            ),
            handle.span().clone(),
        ));
    }
    if let Some(prior) = siblings
        .iter()
        .find(|sibling| sibling.instance.value() == name)
    {
        errors.push(two_site(
            format!("this surface already has a component `{name}`"),
            handle.span().clone(),
            "first written here",
            prior.instance.span().clone(),
        ));
    }
}

// ── pass 4c: agent instantiation ─────────────────────────────────────────────
//
// An agent class takes parameters, so an instance of one is expanded rather
// than read: the arguments bind the parameters, and the class body resolves
// under a scope in which those bindings are what its references name. The class
// itself never reaches the resolved config — what a document says about an
// agent is what its instantiations stamped.

/// Every template of one kind in the document, found where it was declared.
///
/// Held behind an [`Rc`] because a template is a template: it outlives the item
/// list emission consumes, and every instantiation reads the same body.
type TemplateTable<T> = HashMap<(usize, usize), Rc<T>>;

/// Collect one kind of template before emission consumes the items around them.
fn templates<T: Clone>(
    modules: &[Vec<Spanned<Item>>],
    extract: impl Fn(&Item) -> Option<&T>,
) -> TemplateTable<T> {
    let mut table = TemplateTable::new();
    for (position, items) in modules.iter().enumerate() {
        for (offset, item) in items.iter().enumerate() {
            if let Some(template) = extract(item.value()) {
                table.insert((position, offset), Rc::new(template.clone()));
            }
        }
    }
    table
}

type AgentTable = TemplateTable<AgentClass>;

/// Collect the agent classes before emission consumes the items around them.
fn agent_classes(modules: &[Vec<Spanned<Item>>]) -> AgentTable {
    templates(modules, |item| match item {
        Item::Agent(class) => Some(&**class),
        _ => None,
    })
}

/// What an argument bound a parameter to.
///
/// A value parameter carries the resolved value; an entity parameter carries
/// the identity of the entity it named, because that is what the body does with
/// it — mounts a repo, subscribes to a channel, grants to an agent.
#[derive(Clone)]
enum ParamVal {
    Value(RVal),
    Chan(ChanId),
    Agent(HandlePath),
    Repo(HandlePath),
    /// A bare principal, handed in for a stamp inside the body to be `under`.
    /// Must not appear as a `grant` target: a principal's authority is its own
    /// body, not something a grant widens.
    Principal(HandlePath),
}

impl ParamVal {
    /// What this is, for a diagnostic that has to say what a name reached.
    fn kind(&self) -> &'static str {
        match self {
            ParamVal::Value(_) => "a value",
            ParamVal::Chan(_) => "a channel",
            ParamVal::Agent(_) => "an agent",
            ParamVal::Repo(_) => "a repo",
            ParamVal::Principal(_) => "a principal",
        }
    }
}

/// The bindings one instantiation made.
type ParamBindings = HashMap<String, ParamVal>;

/// A top-level `new`, dispatched on what its class is.
///
/// The three class kinds instantiate differently enough that the dispatch is
/// worth doing once, up front: a component is read, an agent is expanded, and
/// an assembly stamps a whole entity set.
fn emit_inst(
    inst: NewStmt,
    scope: &Scope<'_>,
    tables: &Tables<'_>,
    config: &mut Emitted,
    errors: &mut Vec<Diagnostic>,
) {
    let classes = tables.classes;
    let span = inst.cls.head.span().clone();
    let handle = scope.handle(inst.handle.clone());
    let symbol = match scope.class(&inst.cls, &span) {
        Ok((_, symbol)) => symbol,
        // The consumer path reports it: it resolves the class the same way, and
        // reporting here would say the same thing twice.
        Err(_) => {
            config.withhold(&handle, Grantable::Yes);
            return emit_consumer(inst, scope, classes, config, errors);
        }
    };
    match symbol.kind {
        SymKind::AgentClass => {
            refuse_under(&inst, "an agent", errors);
            // Declared until emitted: the emitter clears it on the one path
            // that pushes, so every early return leaves it registered.
            config.withhold(&handle, Grantable::Yes);
            emit_agent(inst, &symbol, tables, scope, config, errors);
        }
        // An assembly stamped its entity set in pass 4d, and its items are
        // emitted from the list that pass left behind. The assembly handle is
        // no entity of its own, so there is nothing to withhold.
        SymKind::Assembly => {}
        _ => {
            refuse_under(&inst, "a component instance", errors);
            config.withhold(&handle, Grantable::Yes);
            emit_consumer(inst, scope, classes, config, errors);
        }
    }
}

/// One agent instantiation, expanded into the agent it stamps.
fn emit_agent(
    inst: NewStmt,
    symbol: &Symbol,
    tables: &Tables<'_>,
    scope: &Scope<'_>,
    config: &mut Emitted,
    errors: &mut Vec<Diagnostic>,
) {
    let Some(class) = tables.agents.get(&(symbol.file, symbol.item)) else {
        return;
    };
    if let Some(body) = &inst.body {
        errors.push(two_site(
            "an agent instantiation takes arguments, not a body; per-instance values \
             are class parameters",
            body.span().clone(),
            "the class is declared here",
            class.name.span().clone(),
        ));
        return;
    }
    let Some(params) = bind_args(
        class.params.as_ref(),
        inst.args.as_ref(),
        class.name.value(),
        inst.handle.span(),
        scope,
        errors,
    ) else {
        return;
    };
    config.handed_principals.extend(handed_principals(&params));
    // The class body resolves in the file that declared it, not the file that
    // instantiated it: a class means what it meant where it was written.
    // Nothing the instantiating body stamped is visible in the class body: what
    // an instantiation gives a class is its arguments.
    let pscope = Scope {
        outer: FileScope::in_file(
            scope.outer.index,
            symbol.file,
            scope.outer.channels,
            scope.outer.links,
            scope.outer.stamps,
        ),
        params: Some(&params),
        prefix: None,
        mount: None,
        // A class body declares no principal.
        ceiling: None,
        root: symbol.file,
    };
    let class = (**class).clone();
    let handle = scope.handle(inst.handle.clone());
    let (attrs, mut refused) = resolve_attrs(class.attrs, &pscope, errors);
    let (slug, checkable) = slug_position(
        attrs.slug.as_ref().map(|attr| &attr.value),
        &refused,
        &handle,
        inst.handle.span(),
        errors,
    );
    // The statement halves of the body read none of the attrs, so they are
    // checked whatever the attrs did; the agent itself is withheld when
    // anything in its body — an attr value or a statement the body could not
    // resolve — did not come out whole.
    let mounts = emit_mounts(class.mounts, &pscope, errors, &mut refused);
    let mcps = emit_mcps(class.mcps, &pscope, tables.mcps, errors, &mut refused);
    let subs = emit_subs(class.subs, &pscope, errors, &mut refused);
    let acls = emit_acls(class.acls, &pscope, errors, &mut refused);
    // One walk over the body's sub-blocks, whatever their kindwords: the
    // multiplicity check counts them together, so they cannot be gathered by
    // two walks that disagree about what a duplicate is.
    let blocks = emit_blocks(&class.blocks, &pscope, errors, &mut refused);
    let agent = RAgent {
        handle,
        stamp: None,
        slug,
        class: class.name.clone(),
        attrs,
        mounts,
        mcps,
        subs,
        acls,
        hooks: blocks.hooks,
        context_handoff: blocks.context_handoff,
        attachment_targets: blocks.attachment_targets,
        integration_configs: blocks.integration_configs,
        tools: blocks.tools,
        doc: inst.doc,
    };
    if refused.any() {
        if checkable {
            check_charset(&agent.slug, Family::Agent, errors);
        }
        config.withhold(&agent.handle, Grantable::Yes);
    } else {
        config.emitted(&agent.handle);
        config.agents.push(agent);
    }
}

/// The principals an argument list handed in, in a deterministic order.
///
/// Read for one thing: a `principal` whose only delegation is an argument some
/// class dropped on the floor was handed *somewhere*, so the refusal for one
/// that delegates to nothing must not fire at it. The bindings are a map, so
/// the handles are sorted rather than left in whatever order the walk hashed.
fn handed_principals(params: &ParamBindings) -> Vec<HandlePath> {
    let mut found: Vec<HandlePath> = params
        .values()
        .filter_map(|bound| match bound {
            ParamVal::Principal(handle) => Some(handle.clone()),
            _ => None,
        })
        .collect();
    found.sort_by_key(HandlePath::dotted);
    found
}

/// Bind one instantiation's arguments to its class's parameters.
///
/// Every refusal is collected rather than returned: an instantiation with two
/// wrong arguments should say both. `None` where the bindings are incomplete,
/// because expanding a body against a parameter that was never bound would
/// report the same mistake once per use.
fn bind_args(
    params: Option<&ParamList>,
    args: Option<&ArgList>,
    class: &str,
    site: &Span,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Option<ParamBindings> {
    let declared: &[Param] = params.map_or(&[][..], |list| list.params.as_slice());
    let written: &[Arg] = args.map_or(&[][..], |list| list.args.as_slice());
    let mut ok = true;
    let mut seen: HashMap<&str, &Spanned<String>> = HashMap::new();
    for arg in written {
        let name = arg.name.value().as_str();
        if let Some(first) = seen.get(name) {
            errors.push(two_site(
                format!("argument `{name}` is written twice"),
                arg.name.span().clone(),
                "the first one",
                first.span().clone(),
            ));
            ok = false;
            continue;
        }
        if !declared.iter().any(|param| param.name.value() == name) {
            errors.push(Diagnostic::at(
                format!(
                    "`{class}` has no parameter `{name}`; it takes {}",
                    param_list(declared)
                ),
                arg.name.span().clone(),
            ));
            ok = false;
            continue;
        }
        seen.insert(name, &arg.name);
    }
    let mut bindings = ParamBindings::new();
    for param in declared {
        let name = param.name.value();
        let written = written.iter().find(|arg| arg.name.value() == name);
        let value = match (written, param.default.as_ref()) {
            (Some(arg), _) => &arg.value,
            (None, Some(default)) => default,
            (None, None) => {
                errors.push(two_site(
                    format!(
                        "`{class}` takes `{name}`, and this instantiation states no value for it"
                    ),
                    site.clone(),
                    "the parameter",
                    param.name.span().clone(),
                ));
                ok = false;
                continue;
            }
        };
        let Some(ty) = ParamType::parse(param.ty.value()) else {
            // The definition site already refused the type; saying so again at
            // every instantiation would say it once per use.
            ok = false;
            continue;
        };
        match bind_one(param, ty, value, scope) {
            Ok(bound) => {
                bindings.insert(name.clone(), bound);
            }
            Err(error) => {
                errors.push(error);
                ok = false;
            }
        }
    }
    ok.then_some(bindings)
}

/// One argument, against the type its parameter declared.
///
/// An entity parameter is checked before the value walk rather than after: what
/// makes an argument a channel is that it *names* one, and a resolved value has
/// no name left in it.
fn bind_one(
    param: &Param,
    ty: ParamType,
    value: &Spanned<Value>,
    scope: &Scope<'_>,
) -> Result<ParamVal, Diagnostic> {
    if ty.is_entity() {
        let Value::Ref(path) = value.value() else {
            return Err(Diagnostic::at(
                format!(
                    "parameter `{}` is a `{}`; name one, rather than writing {}",
                    param.name.value(),
                    ty.as_str(),
                    value_shape(value.value())
                ),
                value.span().clone(),
            ));
        };
        return bind_entity(param, ty, path, value.span(), scope);
    }
    let resolved = resolve_value(value, scope)?;
    let matches = match (ty, resolved.value()) {
        (ParamType::String, RValue::Str(_))
        | (ParamType::Int, RValue::Int(_))
        | (ParamType::Bool, RValue::Bool(_))
        | (ParamType::Table, RValue::Table(_)) => true,
        (ParamType::String | ParamType::Int | ParamType::Bool | ParamType::Table, _) => false,
        // An entity type took the branch above.
        (ParamType::Channel | ParamType::Agent | ParamType::Repo | ParamType::Principal, _) => {
            unreachable!()
        }
    };
    if !matches {
        return Err(Diagnostic::at(
            format!(
                "parameter `{}` is a `{}`; this is {}",
                param.name.value(),
                ty.as_str(),
                resolved.value().kind()
            ),
            resolved.span().clone(),
        ));
    }
    Ok(ParamVal::Value(resolved))
}

/// An entity argument: the declaration it names, once that declaration is one
/// the parameter's type admits.
fn bind_entity(
    param: &Param,
    ty: ParamType,
    path: &PathRef,
    span: &Span,
    scope: &Scope<'_>,
) -> Result<ParamVal, Diagnostic> {
    if ty == ParamType::Channel {
        return Ok(ParamVal::Chan(scope.lookup_channel(path, span)?));
    }
    // An enclosing body passes its own parameter on: the binding already holds
    // the handle the outer argument named, so it travels as it is.
    if let Some(bound) = scope.param(path) {
        if let Some(segment) = Scope::segments(path).first() {
            return Err(no_such_segment(
                path.head.value(),
                Some("parameter"),
                segment,
            ));
        }
        return match (ty, bound) {
            (ParamType::Agent, ParamVal::Agent(handle)) => Ok(ParamVal::Agent(handle.clone())),
            (ParamType::Repo, ParamVal::Repo(handle)) => Ok(ParamVal::Repo(handle.clone())),
            (ParamType::Principal, ParamVal::Principal(handle)) => {
                Ok(ParamVal::Principal(handle.clone()))
            }
            (_, other) => Err(Diagnostic::at(
                format!(
                    "parameter `{}` is a `{}`; parameter `{}` names {}",
                    param.name.value(),
                    ty.as_str(),
                    path.head.value(),
                    other.kind()
                ),
                span.clone(),
            )),
        };
    }
    let (symbol, name, rest) = scope.symbol(path, span)?;
    if let Some(segment) = rest.first() {
        if symbol.kind == SymKind::Instance {
            let handle = dotted_handle(&name, path.head.span(), &rest);
            return stamped_entity(param, ty, &symbol, handle, span, scope);
        }
        return Err(no_such_segment(&name, None, segment));
    }
    let handle = HandlePath(vec![Spanned::new(name.clone(), span.clone())]);
    let bound = match ty {
        ParamType::Agent if symbol.kind == SymKind::Instance => {
            instance_is_an_agent(param, &name, &symbol, scope, span)?;
            ParamVal::Agent(handle)
        }
        ParamType::Repo if symbol.kind == SymKind::Repo => ParamVal::Repo(handle),
        // Namespaced where an agent's and a repo's handles are not: a fragment
        // declares neither of those, and the handle bound here is what
        // `handed_principals` records and what a `new … under <param>` inside
        // the arrangement resolves to. Bare, it would name no principal the
        // model holds.
        ParamType::Principal if symbol.kind == SymKind::Principal => {
            ParamVal::Principal(scope.principal_handle(Spanned::new(name.clone(), span.clone())))
        }
        ParamType::Agent | ParamType::Repo | ParamType::Principal => {
            return Err(two_site(
                format!(
                    "parameter `{}` is a `{}`; `{name}` is {}",
                    param.name.value(),
                    ty.as_str(),
                    symbol.kind.describe()
                ),
                span.clone(),
                "declared here",
                symbol.span.clone(),
            ));
        }
        // `Channel` returned above; a value type never reaches this function.
        ParamType::Channel
        | ParamType::String
        | ParamType::Int
        | ParamType::Bool
        | ParamType::Table => unreachable!(),
    };
    Ok(bound)
}

/// The handle a reference reaching under an instance's handle names.
///
/// One spelling of "how a dotted handle is written", shared with the write side
/// through [`HandlePath::dotted`] — a separator or a normalisation that changed
/// in one place and not the other would make lookups miss silently.
fn dotted_handle(head: &str, head_span: &Span, rest: &[&Spanned<String>]) -> HandlePath {
    let mut handle = HandlePath(vec![Spanned::new(head.to_string(), head_span.clone())]);
    for segment in rest {
        handle = handle.child((*segment).clone());
    }
    handle
}

/// An entity argument reaching under an instance's handle: the entity that
/// instantiation stamped.
///
/// An assembly's agent is named by exactly the dotted handle its own identity
/// is spelled with, the way a stamped channel is. Repos are the one kind with
/// no stamped case — `assembly_item` admits no `repo`, so nothing can stamp
/// one — and reaching under an instance for one names nothing.
fn stamped_entity(
    param: &Param,
    ty: ParamType,
    symbol: &Symbol,
    handle: HandlePath,
    span: &Span,
    scope: &Scope<'_>,
) -> Result<ParamVal, Diagnostic> {
    let dotted = handle.dotted();
    match ty {
        ParamType::Agent => {}
        ParamType::Principal => {
            return Err(Diagnostic::at(
                format!(
                    "parameter `{}` is a `Principal`; `{dotted}` is stamped by an \
                     instantiation, and a principal is a top-level declaration",
                    param.name.value()
                ),
                span.clone(),
            ));
        }
        ParamType::Repo => {
            return Err(Diagnostic::at(
                format!(
                    "parameter `{}` is a `Repo`; `{dotted}` is stamped by an instantiation, \
                     and an instantiation stamps no repo",
                    param.name.value()
                ),
                span.clone(),
            ));
        }
        // A channel is resolved before this, and a value type never names an
        // entity; a new entity type lands here as a compile error rather than
        // as a sentence about repos.
        ParamType::Channel
        | ParamType::String
        | ParamType::Int
        | ParamType::Bool
        | ParamType::Table => unreachable!("`{}` is not an entity type", ty.as_str()),
    }
    match scope.outer.stamps.get(symbol.file, &dotted) {
        Some(StampKind::Agent) => Ok(ParamVal::Agent(handle)),
        Some(other) => Err(Diagnostic::at(
            format!(
                "parameter `{}` is an `Agent`; `{dotted}` is {}",
                param.name.value(),
                other.describe()
            ),
            span.clone(),
        )),
        // A stamped channel is recorded in the channel table rather than in
        // the stamp table, so the miss is probed there before it is reported
        // as nothing at all.
        None if scope.outer.channels.get(symbol.file, &dotted).is_some() => Err(Diagnostic::at(
            format!(
                "parameter `{}` is an `Agent`; `{dotted}` is a channel",
                param.name.value()
            ),
            span.clone(),
        )),
        None => Err(Diagnostic::at(
            format!("`{}` stamps no entity `{dotted}`", handle.0[0].value()),
            span.clone(),
        )),
    }
}

/// An `Agent` argument names an instantiation of an agent class, not of an
/// assembly or a component class.
///
/// Every top-level `new` mints the same kind of symbol, so what it instantiates
/// is only knowable through its class — resolved in the file that wrote the
/// `new`, which is where its class name means something.
fn instance_is_an_agent(
    param: &Param,
    name: &str,
    symbol: &Symbol,
    scope: &Scope<'_>,
    span: &Span,
) -> Result<(), Diagnostic> {
    let Some(path) = &symbol.class else {
        return Ok(());
    };
    let declaring = FileScope::in_file(
        scope.outer.index,
        symbol.file,
        scope.outer.channels,
        scope.outer.links,
        scope.outer.stamps,
    );
    // A class that does not resolve is refused where the instantiation is
    // expanded; here it says nothing about the argument.
    let Ok((class, class_symbol)) = declaring.class(path, &symbol.span) else {
        return Ok(());
    };
    if class_symbol.kind == SymKind::AgentClass {
        return Ok(());
    }
    Err(two_site(
        format!(
            "parameter `{}` is an `Agent`; `{name}` instantiates `{class}`, which is {}",
            param.name.value(),
            class_symbol.kind.describe()
        ),
        span.clone(),
        "the instantiation",
        symbol.span.clone(),
    ))
}

/// The parameters a class takes, for the message that says a name is not one.
fn param_list(params: &[Param]) -> String {
    if params.is_empty() {
        return "none".to_string();
    }
    params
        .iter()
        .map(|param| format!("`{}: {}`", param.name.value(), param.ty.value()))
        .collect::<Vec<_>>()
        .join(", ")
}

/// What was written where an entity was to be named.
fn value_shape(value: &Value) -> &'static str {
    match value {
        Value::Ref(_) => "a reference",
        Value::Fstr(_) => "an f-string",
        Value::Str(_) | Value::Raw(_) => "a string",
        Value::Int(_) => "an integer",
        Value::Flt(_) => "a float",
        Value::Bool(_) => "a boolean",
        Value::List(_) => "a list",
        Value::Table(_) => "a table",
        Value::M(_) => "a matcher",
    }
}

/// An agent's `mount` statements: each repo resolved to its handle.
fn emit_mounts(
    mounts: Vec<MountStmt>,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
    refused: &mut Refused,
) -> Vec<RRepoMount> {
    let mut resolved = Vec::new();
    for mount in mounts {
        let span = mount.repo.head.span().clone();
        // The tail resolves before the repo does, so a mount naming neither a
        // repo that exists nor a value that resolves reports both in one
        // compile rather than one per run.
        let (tail, tail_refused) = typed_tail(mount.tail, MountTail::empty, scope, errors);
        let repo = match resolve_repo(&mount.repo, scope) {
            Ok(handle) => handle,
            Err(error) => {
                errors.push(error);
                refused.drop_part();
                continue;
            }
        };
        if tail_refused.any() {
            refused.drop_part();
            continue;
        }
        resolved.push(RRepoMount {
            repo_span: Spanned::new(mount.repo.head.value().clone(), span),
            repo,
            tail,
        });
    }
    resolved
}

/// A path as a handle, with no lookup: the name as the author wrote it.
///
/// For a position whose symbol is not in this document's scope — a mount's
/// `under`, which names a principal of the deployment document and is resolved
/// there. A `::` segment is a module qualification, which no handle carries.
fn written_handle(path: &PathRef) -> Result<HandlePath, Diagnostic> {
    let mut segments = vec![path.head.clone()];
    for segment in &path.segs {
        match segment {
            PathSeg::Inst(seg) => segments.push(seg.name.clone()),
            PathSeg::Module(seg) => {
                return Err(Diagnostic::at(
                    format!(
                        "`{}` is a module path; a principal is named by its handle",
                        path.spelling(),
                    ),
                    seg.name.span().clone(),
                ));
            }
        }
    }
    Ok(HandlePath(segments))
}

/// What a `mount` names: a `repo` declaration, or a `Repo` parameter bound to
/// one.
fn resolve_repo(path: &PathRef, scope: &Scope<'_>) -> Result<HandlePath, Diagnostic> {
    let span = path.head.span().clone();
    if let Some(bound) = scope.param(path) {
        return match bound {
            ParamVal::Repo(handle) => Ok(handle.clone()),
            other => Err(Diagnostic::at(
                format!(
                    "parameter `{}` names {}, not a repo",
                    path.head.value(),
                    other.kind()
                ),
                span,
            )),
        };
    }
    let (symbol, name, rest) = scope.symbol(path, &span)?;
    if let Some(segment) = rest.first() {
        return Err(no_such_segment(&name, None, segment));
    }
    if symbol.kind != SymKind::Repo {
        return Err(two_site(
            format!(
                "a mount names a repo; `{name}` is {}",
                symbol.kind.describe()
            ),
            span,
            "declared here",
            symbol.span.clone(),
        ));
    }
    // Never namespaced: a repo handle is the deployment's, and `principal_handle`
    // is the answer for principals alone.
    Ok(HandlePath(vec![Spanned::new(name, span)]))
}

/// An agent's `mcp_server` statements: a reference to a top-level definition,
/// or a definition of its own.
fn emit_mcps(
    mcps: Vec<McpServerStmt>,
    scope: &Scope<'_>,
    table: &McpTable,
    errors: &mut Vec<Diagnostic>,
    refused: &mut Refused,
) -> Vec<RMcp> {
    let mut resolved = Vec::new();
    for stmt in mcps {
        match stmt {
            McpServerStmt::Ref(name) => match scope.named(&name) {
                Ok(symbol) if symbol.kind == SymKind::McpServer => {
                    match table.get(symbol.file, name.value()) {
                        Some(id) => resolved.push(RMcp::Ref {
                            id,
                            span: name.span().clone(),
                        }),
                        // Declared, so the index found it; not in the table, so
                        // its body was refused and withheld. That refusal is
                        // already reported, and the agent is withheld as it is
                        // for any part of its body that did not come out whole.
                        None => refused.drop_part(),
                    }
                }
                Ok(symbol) => {
                    errors.push(two_site(
                        format!(
                            "`{}` names {}, not an mcp server; write a body to define one here",
                            name.value(),
                            symbol.kind.describe()
                        ),
                        name.span().clone(),
                        "declared here",
                        symbol.span.clone(),
                    ));
                    refused.drop_part();
                }
                Err(error) => {
                    errors.push(error);
                    refused.drop_part();
                }
            },
            McpServerStmt::Inline(def) => {
                let NamedAttrDef { doc, name, body } = *def;
                // The one place the language defines a name inside a body, and
                // the no-shadowing rule reaches it too: a definition here that
                // repeats a name the file already reaches is two things with
                // one spelling.
                if let Ok(symbol) = scope.named(&name) {
                    errors.push(two_site(
                        format!(
                            "`{}` is already {}; nothing shadows here",
                            name.value(),
                            symbol.kind.describe()
                        ),
                        name.span().clone(),
                        "the declaration it collides with",
                        symbol.span.clone(),
                    ));
                    refused.drop_part();
                    continue;
                }
                let (attrs, inline_refused) = resolve_attrs(body.attrs, scope, errors);
                match inline_refused.any() {
                    true => refused.drop_part(),
                    false => resolved.push(RMcp::Inline(Box::new(RNamed {
                        handle: HandlePath(vec![name]),
                        attrs,
                        doc,
                    }))),
                }
            }
        }
    }
    resolved
}

/// An agent's `subscribe` statements.
fn emit_subs(
    subs: Vec<SubscribeStmt>,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
    refused: &mut Refused,
) -> Vec<RSubscribe> {
    let mut resolved = Vec::new();
    for sub in subs {
        let (tail, tail_refused) = typed_tail(sub.tail, SubscribeTail::empty, scope, errors);
        match resolve_chan_ref(&sub.chan, scope) {
            // A link is wired port to port; a conversation holds no port, so
            // there is nothing on this side for a link to reach.
            Ok(RChanRef::Link(_)) => {
                errors.push(Diagnostic::at(
                    "a `subscribe` statement names a channel, and this names a link: a link \
                     connects ports, and an agent has none",
                    chan_ref_span(&sub.chan),
                ));
                refused.drop_part();
            }
            Ok(chan) if !tail_refused.any() => resolved.push(RSubscribe {
                chan,
                span: chan_ref_span(&sub.chan),
                tail,
            }),
            // Nothing in `SubscribeTail` is a value key, but its two depths
            // may name a constant or a parameter that does not resolve to a
            // count, and a refused depth drops the tail. The statement is
            // withheld rather than half-read.
            Ok(_) => refused.drop_part(),
            Err(error) => {
                errors.push(error);
                refused.drop_part();
            }
        }
    }
    resolved
}

/// What an agent body's sub-blocks say, gathered by kindword.
struct AgentBlocks {
    hooks: Vec<RHooks>,
    context_handoff: Option<RContextHandoff>,
    attachment_targets: Vec<RAttachmentTarget>,
    integration_configs: Vec<RSection>,
    tools: Vec<RToolGrant>,
}

/// An agent's sub-blocks, typed by their kindword.
///
/// At most one block per `(kindword, name)` — two `start_hooks` are two answers
/// to one question, two `attachment_target import` are two definitions of one
/// upload affordance, and two `integration_config ledger` are two override
/// trees for one map key. Blocks under different names are the normal case: the
/// config fields are a list and a map.
fn emit_blocks(
    blocks: &[SectionNode],
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
    withhold: &mut Refused,
) -> AgentBlocks {
    let mut resolved = AgentBlocks {
        hooks: Vec::new(),
        context_handoff: None,
        attachment_targets: Vec::new(),
        integration_configs: Vec::new(),
        tools: Vec::new(),
    };
    let duplicates = duplicate_sections(
        blocks.iter().enumerate(),
        "an agent",
        crate::model::AGENT_BLOCK_KINDWORDS,
        errors,
    );
    for (offset, node) in blocks.iter().enumerate() {
        if duplicates.contains(&offset) {
            withhold.drop_part();
            continue;
        }
        let block = match crate::model::agent_block(node) {
            Ok(block) => block,
            Err(error) => {
                errors.push(error);
                withhold.drop_part();
                continue;
            }
        };
        match block {
            // The three hook kindwords carry one vocabulary; what the block is,
            // is the word it led with.
            AgentBlock::StartHooks(block)
            | AgentBlock::PostPullHooks(block)
            | AgentBlock::StartupHooks(block) => {
                let block = *block;
                // Ordered before the body's values: a nested block is a
                // separate mistake from a value it could not resolve.
                refuse_subs(block.kindword.value(), &block.subs, errors);
                let (attrs, refused) = resolve_attrs(block.attrs, scope, errors);
                match refused.any() {
                    true => withhold.drop_part(),
                    false => resolved.hooks.push(RHooks {
                        kindword: block.kindword,
                        host: attrs.host.map(|attr| attr.value),
                        container: attrs.container.map(|attr| attr.value),
                    }),
                }
            }
            AgentBlock::ContextHandoff(block) => {
                let block = *block;
                refuse_subs(block.kindword.value(), &block.subs, errors);
                let (attrs, refused) = resolve_attrs(block.attrs, scope, errors);
                match refused.any() {
                    true => withhold.drop_part(),
                    false => {
                        resolved.context_handoff = Some(RContextHandoff {
                            kindword: block.kindword,
                            attrs,
                        });
                    }
                }
            }
            // Two `tool` blocks under one name are already refused above, by
            // the same rule that refuses two `start_hooks`.
            AgentBlock::Tool(block) => match emit_tool_grant(*block, scope, errors) {
                Some(grant) => resolved.tools.push(grant),
                None => withhold.drop_part(),
            },
            AgentBlock::AttachmentTarget(block) => {
                match emit_attachment_target(*block, scope, errors) {
                    Some(target) => resolved.attachment_targets.push(target),
                    None => withhold.drop_part(),
                }
            }
            // An open body with nothing to check: every key is legal, every
            // value is carried, and what the integration makes of the tree is
            // the integration's business at boot.
            AgentBlock::IntegrationConfig(block) => {
                let block = *block;
                refuse_subs(block.kindword.value(), &block.subs, errors);
                let (attrs, refused) = resolve_attrs(block.attrs, scope, errors);
                match refused.any() {
                    true => withhold.drop_part(),
                    false => resolved.integration_configs.push(RSection {
                        kindword: block.kindword,
                        name: block.name,
                        attrs: attrs.entries(),
                        subs: Vec::new(),
                        doc: block.doc,
                    }),
                }
            }
        }
    }
    resolved
}

/// One `attachment_target` block and the `handler` block it holds.
///
/// `None` where either half did not come out whole: the target is then withheld
/// and its diagnostics stand. This layer checks only that a handler was written
/// at all; which fields the handler type requires is lowering's concern.
fn emit_attachment_target(
    block: TypedBlock<AttachmentTargetAttrs>,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Option<RAttachmentTarget> {
    let TypedBlock {
        doc,
        kindword,
        name,
        attrs,
        subs,
        open: _,
        close: _,
        semi: _,
    } = block;
    let (attrs, refused) = resolve_attrs(attrs, scope, errors);
    // Walked whatever the body did: an operator fixing one error at a time is
    // what a compiler that reports the whole block exists to prevent.
    let handler = emit_handler(&subs, &kindword, scope, errors);
    if refused.any() {
        return None;
    }
    Some(RAttachmentTarget {
        kindword,
        name,
        attrs: attrs.entries(),
        subs: vec![handler?],
        doc,
    })
}

/// The `handler` block of an attachment target.
fn emit_handler(
    subs: &[SectionNode],
    parent: &Spanned<String>,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Option<RSection> {
    let duplicates = duplicate_sections(
        subs.iter().enumerate(),
        "an attachment target",
        crate::model::ATTACHMENT_BLOCK_KINDWORDS,
        errors,
    );
    let mut resolved = None;
    for (offset, node) in subs.iter().enumerate() {
        if duplicates.contains(&offset) {
            continue;
        }
        let block = match crate::model::attachment_block(node) {
            Ok(block) => block,
            Err(error) => {
                errors.push(error);
                continue;
            }
        };
        let (parts, refused) = resolve_attrs(block, scope, errors);
        let parts = parts.into_parts();
        // A handler block nests nothing, so a section written inside one has no
        // vocabulary to be checked against and no reader.
        refuse_subs(parts.kindword.value(), &parts.subs, errors);
        if refused.any() {
            continue;
        }
        resolved = Some(RSection {
            kindword: parts.kindword,
            name: parts.name,
            attrs: parts.attrs,
            subs: Vec::new(),
            doc: parts.doc,
        });
    }
    if resolved.is_none() && subs.is_empty() {
        errors.push(Diagnostic::at(
            "an `attachment_target` states no `handler` block: what an upload does \
             has no default",
            parent.span().clone(),
        ));
    }
    resolved
}

/// The `tool` statements a body holds, in declaration order.
///
/// Two statements naming one tool are two answers to one question — which
/// invocations of it this participant reaches — so the second is refused here,
/// ahead of the panic the resolved map raises for a hand-built config.
fn emit_tool_grants(
    blocks: &[SectionNode],
    context: &str,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
    withhold: &mut Refused,
) -> Vec<RToolGrant> {
    let duplicates = duplicate_sections(
        blocks.iter().enumerate(),
        context,
        crate::model::INSTANCE_BLOCK_KINDWORDS,
        errors,
    );
    let mut resolved = Vec::new();
    for (offset, node) in blocks.iter().enumerate() {
        if duplicates.contains(&offset) {
            withhold.drop_part();
            continue;
        }
        let block = match crate::model::instance_block(node) {
            Ok(crate::model::InstanceBlock::Tool(block)) => *block,
            Err(error) => {
                errors.push(error);
                withhold.drop_part();
                continue;
            }
        };
        match emit_tool_grant(block, scope, errors) {
            Some(grant) => resolved.push(grant),
            None => withhold.drop_part(),
        }
    }
    resolved
}

/// One `tool` statement: the tool it names, the `allow` clauses that narrow it,
/// and the throttle it may carry.
///
/// `None` where any part of it did not come out whole. A grant that admits less
/// than it says is a narrower authority than the operator wrote, and a grant
/// that admits more is one they did not write at all.
fn emit_tool_grant(
    block: TypedBlock<OpenAttrs>,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Option<RToolGrant> {
    let TypedBlock {
        doc: _,
        kindword: _,
        name,
        attrs,
        subs,
        open: _,
        close: _,
        semi: _,
    } = block;
    // The dispatch refuses a `tool` block with no name before this, so the
    // absence here is that refusal already reported.
    let tool = name?;
    let mut whole = true;
    // Everything a tool grant says, it says in a sub-block: the body itself has
    // no key set, so a key here is a shape mistake rather than an unknown word.
    for (key, value) in attrs.entries() {
        errors.push(Diagnostic::at(
            format!(
                "`{key}` is not a key of a `tool` statement: which invocations a grant \
                 admits is written as `allow` blocks, and what throttles them as a \
                 `rate_limit` block"
            ),
            value.span().clone(),
        ));
        whole = false;
    }
    let mut clauses = Vec::new();
    let mut rate_limit = None;
    let mut throttled: Option<Span> = None;
    for node in &subs {
        let sub = match crate::model::tool_block(node) {
            Ok(sub) => sub,
            Err(error) => {
                errors.push(error);
                whole = false;
                continue;
            }
        };
        match sub {
            ToolBlock::Allow(block) => {
                let block = *block;
                refuse_subs(block.kindword.value(), &block.subs, errors);
                let (attrs, refused) = resolve_attrs(block.attrs, scope, errors);
                let entries = attrs.entries();
                if entries.is_empty() {
                    errors.push(Diagnostic::at(
                        "an `allow` block with no requirements admits every invocation of \
                         the tool, which is what a `tool` statement with no `allow` block \
                         already says; write one or the other",
                        block.kindword.span().clone(),
                    ));
                    whole = false;
                    continue;
                }
                let mut clause = Vec::new();
                for (key, value) in entries {
                    match str_value(&value, "an `allow` requirement") {
                        Ok(text) => clause.push((key, text.to_string())),
                        Err(error) => {
                            errors.push(error);
                            whole = false;
                        }
                    }
                }
                match refused.any() || !whole {
                    true => whole = false,
                    false => clauses.push(clause),
                }
            }
            ToolBlock::RateLimit(block) => {
                let block = *block;
                refuse_subs(block.kindword.value(), &block.subs, errors);
                if let Some(prior) = &throttled {
                    errors.push(two_site(
                        "a `tool` grant carries one `rate_limit`: two buckets over one \
                         tool have no order to apply in"
                            .to_string(),
                        block.kindword.span().clone(),
                        "it is throttled here".to_string(),
                        prior.clone(),
                    ));
                    whole = false;
                    continue;
                }
                throttled = Some(block.kindword.span().clone());
                let (attrs, refused) = resolve_attrs(block.attrs, scope, errors);
                let RateLimitAttrs {
                    burst,
                    sustained_per_minute,
                } = attrs;
                let burst = rate_count(&burst.value, "burst", errors);
                let sustained =
                    rate_count(&sustained_per_minute.value, "sustained_per_minute", errors);
                match (refused.any(), burst, sustained) {
                    (false, Some(burst), Some(sustained_per_minute)) => {
                        rate_limit = Some(RRateLimit {
                            burst,
                            sustained_per_minute,
                        });
                    }
                    _ => whole = false,
                }
            }
        }
    }
    match whole {
        true => Some(RToolGrant {
            tool,
            clauses,
            rate_limit,
        }),
        false => None,
    }
}

/// One token-bucket parameter: a whole count of at least one.
///
/// Zero is refused here rather than at boot because it is spellable and
/// meaningless: a bucket that holds nothing, or refills by nothing, throttles
/// the grant to nothing and is a grant the operator did not mean to write.
fn rate_count(value: &RVal, key: &str, errors: &mut Vec<Diagnostic>) -> Option<u32> {
    let refuse = |message: String, errors: &mut Vec<Diagnostic>| {
        errors.push(Diagnostic::at(message, value.span().clone()));
        None
    };
    match value.value() {
        RValue::Int(count) => match u32::try_from(*count) {
            Ok(count) if count >= 1 => Some(count),
            _ => refuse(
                format!(
                    "`{key}` is a count of at least one; this one throttles the grant to nothing"
                ),
                errors,
            ),
        },
        other => refuse(
            format!("`{key}` is a count; this is {}", other.kind()),
            errors,
        ),
    }
}

/// Where a `tool` statement has no host to run on.
///
/// The double diagnosis a surface-placed instance gets: the statement is
/// refused here, and the `tools` grant word is refused beside it by the host
/// legality table.
fn refuse_surface_blocks(blocks: &[SectionNode], errors: &mut Vec<Diagnostic>) {
    for node in blocks {
        let (kindword, span) = crate::model::section_kindword(node);
        match crate::model::instance_block(node) {
            // One arm per kindword, so a second word states its own reason
            // instead of inheriting this one.
            Ok(crate::model::InstanceBlock::Tool(_)) => errors.push(Diagnostic::at(
                format!(
                    "`{kindword}` is backend-only in v1: the surface host links no tools \
                     interface, so a component placed on a surface reaches no registry tool"
                ),
                span,
            )),
            Err(error) => errors.push(error),
        }
    }
}

/// A statement's trailing block, deserialized into the statement form's own
/// vocabulary.
///
/// A statement with no tail carries the vocabulary a body nobody wrote
/// carries — every key absent — which is why `empty` is a parameter rather
/// than a bound: each tail names its own.
fn typed_tail<A, F>(
    tail: Option<AttrBlock<A>>,
    empty: F,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> (A::Output, Refused)
where
    A: MapValues<Spanned<Value>, RVal> + MapDepths,
    F: FnOnce() -> A::Output,
{
    match tail {
        Some(block) => resolve_attrs(block.attrs, scope, errors),
        None => (empty(), Refused::default()),
    }
}

// ── pass 4d: assembly expansion ──────────────────────────────────────────────
//
// An assembly is a template for a set of entities, and instantiating one stamps
// every item of its body under the instantiation's handle: `new alice_desk:
// Deskbar(…)` turns the body's `channel messages_p1` into the channel
// `alice_desk.messages_p1`. The walk runs before any body is emitted, because
// the channels an assembly stamps have to be reachable by every reference in
// the document — including a reference written outside it, which names one
// through the instance handle. What the walk leaves behind is a flat list of
// items, each with the frame it resolves under.

type AssemblyTable = TemplateTable<AssemblyDef>;

// ── the stamp: what a `new` against an assembly consents to ─────────────────

/// What a stamp's body is refused with when it says anything else.
const STAMP_BODY_REFUSAL: &str = "a stamp's body is its ceiling: `grants`, `surfaces`, `fuel` \
     and `acl` lines, which cap what the arrangement may hold; per-instance values are assembly \
     parameters";

/// What `under` on anything but an assembly stamp is refused with.
fn refuse_under(inst: &NewStmt, holder: &str, errors: &mut Vec<Diagnostic>) {
    if let Some(path) = &inst.under {
        errors.push(Diagnostic::at(
            format!(
                "`under` places an assembly under a principal; {holder} holds what its own \
                 `grants` and bindings say"
            ),
            path.head.span().clone(),
        ));
    }
}

/// Where a binding was written, for a refusal about the statement rather than
/// about what it names.
fn binding_port(binding: &BindStmt) -> &Spanned<String> {
    match binding {
        BindStmt::Into(dir) => &dir.port,
        BindStmt::Outof(dir) => &dir.port,
        BindStmt::Both(io) => &io.port,
        BindStmt::Calls(call) => &call.port,
    }
}

/// The one `new` a stamp is read at: the statement, the assembly it names, the
/// frame it is written in, and the tables that answer for both.
///
/// One value rather than an argument list, as `Tables` and `Handles` are: every
/// rule a stamp is read under takes some of these and a rule added later takes
/// another, and a site passed whole derives what it can rather than trusting a
/// caller to derive it the same way twice.
struct StampSite<'a> {
    /// The `new` statement.
    inst: &'a NewStmt,
    /// The assembly it names, for the related site every body refusal carries.
    def: &'a AssemblyDef,
    /// The frame the `new` is written in.
    parent: &'a Frame,
    /// The file that declares the assembly — packaged or not is what makes the
    /// stamp of it subject.
    declaring: usize,
    /// The arguments, which is where a handed channel comes from.
    params: &'a ParamBindings,
    index: &'a Index,
}

/// The ceiling a stamp writes, read at the `new` that wrote it.
///
/// Answers `None` when something in the body or the `under` clause was refused,
/// which stops the expansion of that `new`: an arrangement expanded under a
/// ceiling nobody could read would be checked against nothing.
///
/// The body and the clause resolve in the *stamping* scope, not the assembly's:
/// they are text at the `new` site, and the only name from inside the assembly
/// they could reach is one the arrangement itself decides.
fn stamp_record(
    site: StampSite<'_>,
    scope: &Scope<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Option<Option<RStamp>> {
    let StampSite {
        inst,
        def,
        parent,
        declaring,
        params,
        index,
    } = site;
    // Where the `new` itself is written, which is what makes a stamp of packaged
    // authority a subject one and what says which principals are in scope.
    let packaged_site = is_packaged(&index.files[parent.file].key);
    let mut refused = false;
    let mut acls = Vec::new();
    let mut grants = None;
    let mut surfaces = None;
    let mut fuel = None;
    if let Some(body) = &inst.body {
        let body = body.value();
        for (key, value) in body.attrs.entries() {
            if !CEILING_KEYS.contains(&key.as_str()) {
                errors.push(two_site(
                    STAMP_BODY_REFUSAL,
                    value.span().clone(),
                    "the assembly is declared here",
                    def.name.span().clone(),
                ));
                refused = true;
            }
        }
        for binding in &body.bindings {
            errors.push(two_site(
                STAMP_BODY_REFUSAL,
                binding_port(binding).span().clone(),
                "the assembly is declared here",
                def.name.span().clone(),
            ));
            refused = true;
        }
        for block in &body.blocks {
            let (_, span) = crate::model::section_kindword(block);
            errors.push(two_site(
                STAMP_BODY_REFUSAL,
                span,
                "the assembly is declared here",
                def.name.span().clone(),
            ));
            refused = true;
        }
        if let Some(value) = body.attrs.get(CEILING_GRANTS_KEY) {
            match RWordList::from_value(value) {
                Ok(words) => grants = Some(words),
                Err(error) => {
                    errors.push(error);
                    refused = true;
                }
            }
        }
        if let Some(value) = body.attrs.get(CEILING_SURFACES_KEY) {
            match slug_list(value, scope, errors) {
                Some(slugs) => surfaces = Some(slugs),
                None => refused = true,
            }
        }
        if let Some(value) = body.attrs.get(CEILING_FUEL_KEY) {
            match fuel_table(value, scope, errors) {
                Some(table) => fuel = Some(table),
                None => refused = true,
            }
        }
        let mut dropped = Refused::default();
        acls = emit_acls(body.acls.clone(), scope, errors, &mut dropped);
        refused |= dropped.any();
    }
    let under = match &inst.under {
        Some(path) => match stamp_under(path, scope, packaged_site) {
            Ok(handle) => Some((handle, path.head.span().clone())),
            Err(error) => {
                errors.push(error);
                refused = true;
                None
            }
        },
        None => None,
    };
    if refused {
        return None;
    }
    let key = &index.files[declaring].key;
    let package = is_packaged(key).then(|| module_name(key).to_string());
    // The packaged boundary: author-written arrangement, stamped by text the
    // deployer wrote. That is the one place a ceiling is required, so it is
    // recorded whether or not anything was written at it.
    let subject = package.is_some() && !packaged_site;
    if !subject && inst.under.is_none() && inst.body.is_none() {
        return Some(None);
    }
    // A `Channel` argument is the reach the deployer consented to by naming the
    // channel, so it is carried with the stamp rather than derived from the
    // arrangement. Sorted: the bindings are a hash map, and a diagnostic that
    // reads them has to read them the same way twice.
    let mut handed: Vec<ChanId> = params
        .values()
        .filter_map(|bound| match bound {
            ParamVal::Chan(id) => Some(*id),
            _ => None,
        })
        .collect();
    handed.sort_by_key(|id| id.0);
    handed.dedup();
    Some(Some(RStamp {
        handle: parent.handle(inst.handle.clone()),
        origin: StampOrigin::Assembly(def.name.clone()),
        package,
        packaged_site,
        parent: parent.stamp,
        under_span: under.as_ref().map(|(_, span)| span.clone()),
        under: under.map(|(handle, _)| handle),
        wrote_body: inst.body.is_some(),
        grants,
        surfaces,
        fuel,
        acls,
        handed,
        span: inst.handle.span().clone(),
    }))
}

/// The principal a stamp's `under` names: a bare principal, or a `Principal`
/// parameter of the enclosing assembly.
///
/// Packaged text has no principal in scope — a packaged module declares none —
/// so a parameter is the only form admitted there, and a bare name is refused
/// with that fact rather than with whatever the module's own scope holds.
fn stamp_under(
    path: &PathRef,
    scope: &Scope<'_>,
    packaged_site: bool,
) -> Result<HandlePath, Diagnostic> {
    let span = path.head.span().clone();
    if let Some(bound) = scope.param(path) {
        if let Some(segment) = Scope::segments(path).first() {
            return Err(no_such_segment(
                path.head.value(),
                Some("parameter"),
                segment,
            ));
        }
        let ParamVal::Principal(handle) = bound else {
            return Err(Diagnostic::at(
                format!(
                    "parameter `{}` names {}, and a stamp is under a principal",
                    path.head.value(),
                    bound.kind()
                ),
                span,
            ));
        };
        return Ok(handle.clone());
    }
    if packaged_site {
        return Err(Diagnostic::at(
            format!(
                "a packaged module declares no principal, so `{}` names none here; \
                 an arrangement is handed one as a `Principal` parameter",
                path.head.value()
            ),
            span,
        ));
    }
    principal_under(path, scope, STAMP_UNDER_READING)
}

/// Collect the assemblies before emission consumes the items around them.
fn assembly_defs(modules: &[Vec<Spanned<Item>>]) -> AssemblyTable {
    templates(modules, |item| match item {
        Item::Assembly(def) => Some(&**def),
        _ => None,
    })
}

/// What one assembly body's items resolve under.
///
/// Shared by every item of the body, so it is built once per instantiation and
/// handed out by reference.
struct Frame {
    /// The file the assembly was declared in: a class means what it meant where
    /// it was written.
    file: usize,
    /// The file the top-level instantiation was written in. Stamped handles
    /// belong to that file, because that is where a reference from outside
    /// reaches them through the instance's name.
    root: usize,
    /// The handle the body's entities hang beneath, relative to the authority
    /// root. Always set for a body; the top-level frame has none, which is what
    /// makes it the top level.
    prefix: Option<HandlePath>,
    /// The authority root's namespace, where this frame is a config-carrying
    /// mount's text. Copied unchanged into every child frame, where `prefix`
    /// deepens: it is the fragment's whole tree that is namespaced, not one
    /// body of it.
    mount: Option<HandlePath>,
    params: ParamBindings,
    /// The nearest recorded stamp this body was expanded inside, which is what
    /// the entities it emits belong to.
    stamp: Option<StampId>,
}

impl Frame {
    /// The scope this frame's items resolve in.
    fn scope<'a>(
        &'a self,
        index: &'a Index,
        channels: &'a ChannelTable,
        links: &'a LinkTable,
        stamps: &'a StampTable,
    ) -> Scope<'a> {
        Scope {
            outer: FileScope::in_file(index, self.file, channels, links, stamps),
            params: Some(&self.params),
            prefix: self.prefix.as_ref(),
            mount: self.mount.as_ref(),
            // A body declares no principal, so nothing here reads a ceiling.
            ceiling: None,
            root: self.root,
        }
    }

    /// The handle a name written in this body is looked up by, within its
    /// authority root.
    fn stamp(&self, name: Spanned<String>) -> HandlePath {
        HandlePath::stamp(self.prefix.as_ref(), name)
    }

    /// The handle a name written in this body is stamped under.
    fn handle(&self, name: Spanned<String>) -> HandlePath {
        namespaced(self.mount.as_ref(), self.stamp(name))
    }
}

/// One handle under an authority root's namespace.
///
/// The deployment tree has none and a handle written there is itself; a
/// config-carrying mount's is the mount's name, which every handle its config
/// declares hangs beneath.
fn namespaced(mount: Option<&HandlePath>, handle: HandlePath) -> HandlePath {
    match mount {
        Some(mount) => HandlePath(mount.0.iter().cloned().chain(handle.0).collect()),
        None => handle,
    }
}

/// One item an instantiation stamped, ready to emit.
struct Stamped {
    item: AssemblyItem,
    /// A channel item's address and minted id, resolved by the walk.
    declaration: Option<ChannelDecl>,
    /// A link item's minted id.
    link: Option<LinkId>,
    frame: Rc<Frame>,
    /// Where this item's top-level instantiation was written, and how far into
    /// that expansion it came. Expansion completes in dependency order; the
    /// config carries source order, and this is what sorts it back.
    order: ((usize, usize), usize),
}

/// What one pass of expansion produced.
struct Expansion {
    /// Every item an instantiation stamped, in the order the config carries.
    stamped: Vec<Stamped>,
    /// The stamps recorded, indexed by [`StampId`].
    stamps: Vec<RStamp>,
    /// Every principal handed in as a `Principal` argument.
    handed: Vec<HandlePath>,
    /// The instantiations that expanded nothing, so that whatever they would
    /// have stamped is registered as declared.
    failed: HashSet<(usize, usize)>,
}

/// Expand every assembly instantiation the document reaches.
///
/// A fixpoint worklist rather than one pass in source order: an argument may
/// name a channel or an agent a sibling instantiation stamps, and which
/// instantiation is written first is not the operator's problem. An attempt
/// waiting on a still-pending sibling goes back on the list; a sweep that makes
/// no progress leaves only instantiations waiting on each other, which is one
/// error naming them all.
///
/// `minted` is how many channel ids the declared channels took: a stamped
/// channel's id continues from there, and the emission order the returned list
/// carries is what keeps an id the position it indexes.
fn expand_assemblies(
    index: &Index,
    modules: &[Vec<Spanned<Item>>],
    handles: &mut Handles<'_>,
    stamps: &mut StampTable,
    minted: (usize, usize),
    fragments: Fragments<'_>,
    errors: &mut Vec<Diagnostic>,
) -> Expansion {
    let Fragments {
        stamps: seeded,
        sites,
    } = fragments;
    let (minted, minted_links) = minted;
    let mut walk = Walk {
        index,
        assemblies: assembly_defs(modules),
        next: minted,
        next_link: minted_links,
        out: Vec::new(),
        recorded: seeded,
        handed: Vec::new(),
        root: (0, 0),
        seq: 0,
    };
    // A fragment's top-level frame is not the top level: its instantiations
    // stamp under the mount's name and belong to the mount's stamp, which is
    // what puts everything the fragment runs under the ceiling the operator
    // wrote on the mount line.
    let frames: Vec<Rc<Frame>> = (0..modules.len())
        .map(|position| {
            let site = sites[position].as_ref();
            Rc::new(Frame {
                file: position,
                root: position,
                prefix: None,
                mount: site.map(|site| site.prefix.clone()),
                params: ParamBindings::new(),
                stamp: site.map(|site| site.stamp),
            })
        })
        .collect();
    let mut queue: Vec<Pending<'_>> = Vec::new();
    for (position, items) in modules.iter().enumerate() {
        for (offset, item) in items.iter().enumerate() {
            let Item::Inst(inst) = item.value() else {
                continue;
            };
            queue.push(Pending {
                site: (position, offset),
                inst,
                frame: Rc::clone(&frames[position]),
                waiting: None,
            });
        }
    }
    let mut pending: HashSet<(usize, usize)> = queue.iter().map(|item| item.site).collect();
    // An instantiation that was attempted and refused stamps nothing. Anything
    // reaching under its handle would report a second error blaming a
    // reference that is only broken because its producer is, so those
    // instantiations are dropped instead, and are themselves producers of
    // nothing.
    let mut failed: HashSet<(usize, usize)> = HashSet::new();
    // Each attempt writes its own diagnostics, so that a deferred one leaves
    // none behind and the report reads in source order however the sweeps ran.
    let mut reported: Vec<((usize, usize), Vec<Diagnostic>)> = Vec::new();
    while !queue.is_empty() {
        let mut progress = false;
        let mut deferred = Vec::new();
        for mut item in queue {
            item.waiting = Waits {
                index,
                channels: handles.channels,
                links: handles.links,
                stamps,
                assemblies: &walk.assemblies,
                pending: &pending,
                failed: &failed,
            }
            .of(item.inst, &item.frame);
            if let Some(wait) = &item.waiting {
                if failed.contains(&wait.site) {
                    pending.remove(&item.site);
                    failed.insert(item.site);
                    progress = true;
                    continue;
                }
                deferred.push(item);
                continue;
            }
            let mut raised = Vec::new();
            walk.root = item.site;
            // A top-level `new` of any other class kind is emitted by its own
            // pass; only the expansion mattered here.
            let _expanded = walk.instantiate(
                item.inst,
                &item.frame,
                handles,
                stamps,
                &mut Vec::new(),
                &mut raised,
            );
            pending.remove(&item.site);
            if !raised.is_empty() {
                failed.insert(item.site);
            }
            reported.push((item.site, raised));
            progress = true;
        }
        queue = deferred;
        if !progress {
            break;
        }
    }
    reported.sort_by_key(|(site, _)| *site);
    for (_, raised) in reported {
        errors.extend(raised);
    }
    // Nothing in a mutual-wait knot expanded, so each of them stamped nothing
    // either; they are producers of nothing for the same reason a refused one is.
    failed.extend(queue.iter().map(|item| item.site));
    if let Some(error) = mutual_wait(&queue) {
        errors.push(error);
    }
    let mut out = walk.out;
    out.sort_by_key(|item| item.order);
    // The ids were minted as the instantiations completed; the config carries
    // source order, so they are renumbered to it and the table follows.
    let mut remap: HashMap<ChanId, ChanId> = HashMap::new();
    let mut next = minted;
    for item in &mut out {
        if let Some((_, Some(id))) = &mut item.declaration {
            let fresh = ChanId(next);
            next += 1;
            remap.insert(*id, fresh);
            *id = fresh;
        }
    }
    handles.channels.renumber(&remap);
    let mut link_remap: HashMap<LinkId, LinkId> = HashMap::new();
    let mut next_link = minted_links;
    for item in &mut out {
        if let Some(id) = &mut item.link {
            let fresh = LinkId(next_link);
            next_link += 1;
            link_remap.insert(*id, fresh);
            *id = fresh;
        }
    }
    handles.links.renumber(&link_remap);
    Expansion {
        stamped: out,
        stamps: walk.recorded,
        handed: walk.handed,
        failed,
    }
}

/// The two handle spaces a declaration lands in, carried together.
///
/// The expansion walk writes to both, and every scope it builds reads both, so
/// they travel as one — separately they are two parameters that must never be
/// passed in the wrong order and never one without the other.
struct Handles<'a> {
    channels: &'a mut ChannelTable,
    links: &'a mut LinkTable,
}

/// A top-level instantiation the walk has not expanded yet.
struct Pending<'a> {
    /// The file and item the `new` was written at, which is both its identity
    /// in the pending set and the source order the config is sorted back into.
    site: (usize, usize),
    inst: &'a NewStmt,
    frame: Rc<Frame>,
    /// The reference the last attempt deferred on, kept so the report does not
    /// resolve every pending argument a second time.
    waiting: Option<Wait>,
}

/// What one instantiation is waiting for: the sibling that produces it, the
/// reference it was written as, and where.
struct Wait {
    site: (usize, usize),
    reference: String,
    span: Span,
}

/// What the deferral test reads: everything a reference could resolve through,
/// plus the two sets that say which siblings are worth waiting for.
struct Waits<'a> {
    index: &'a Index,
    channels: &'a ChannelTable,
    links: &'a LinkTable,
    stamps: &'a StampTable,
    assemblies: &'a AssemblyTable,
    /// The instantiations that have not expanded yet.
    pending: &'a HashSet<(usize, usize)>,
    /// The instantiations that were attempted and refused, whose dependents
    /// must not report a second, derived error.
    failed: &'a HashSet<(usize, usize)>,
}

impl Waits<'_> {
    /// The reference an instantiation is waiting on, where it is waiting on
    /// one.
    ///
    /// Only a reference reaching *under* another top-level instantiation's
    /// handle defers: a bare name is a declaration, which expansion never
    /// mints, and anything else that fails to resolve is an error the attempt
    /// should raise.
    ///
    /// The arguments of the instantiation itself are not the whole story — an
    /// assembly body's own `new` takes arguments too, and those resolve in the
    /// file that declared the assembly, so a body reaching a sibling's stamped
    /// entity waits exactly the way a top-level argument does. The body is
    /// walked transitively for them; a parameter reference is not a wait, and
    /// the walk makes the parameter names opaque so it stays that way whatever
    /// the declaring file holds under the same spelling.
    fn of(&self, inst: &NewStmt, frame: &Frame) -> Option<Wait> {
        self.walk(inst, frame, &[], &mut Vec::new())
    }

    /// One instantiation's waits, and those of every `new` its body reaches.
    ///
    /// `params` are the parameter names of the body this `new` was written in —
    /// empty at top level, where nothing is in scope but the file.
    fn walk(
        &self,
        inst: &NewStmt,
        frame: &Frame,
        params: &[&str],
        seen: &mut Vec<(usize, usize)>,
    ) -> Option<Wait> {
        let scope = frame.scope(self.index, self.channels, self.links, self.stamps);
        if let Some(args) = inst.args.as_ref() {
            for arg in &args.args {
                if let Some(wait) = self.wait_for(&scope, &arg.value, params) {
                    return Some(wait);
                }
            }
        }
        // The class the `new` names, so its body's own instantiations can be
        // asked the same question. A class that does not resolve is the
        // attempt's to refuse, not this walk's.
        let span = inst.cls.head.span().clone();
        let (_, symbol) = scope.class(&inst.cls, &span).ok()?;
        let site = (symbol.file, symbol.item);
        if symbol.kind != SymKind::Assembly || seen.contains(&site) {
            return None;
        }
        let def = self.assemblies.get(&site)?;
        // The body resolves in the file that declared the assembly, with no
        // parameters bound — this walk has no arguments to bind them to. Real
        // resolution binds them, and a parameter shadows the file scope, so the
        // names are carried and made opaque below; reading one through the file
        // scope would manufacture a dependency that does not exist.
        let inner_params: Vec<&str> = def
            .params
            .params
            .iter()
            .map(|param| param.name.value().as_str())
            .collect();
        let inner = Frame {
            file: symbol.file,
            root: frame.root,
            prefix: None,
            mount: frame.mount.clone(),
            params: ParamBindings::new(),
            stamp: None,
        };
        seen.push(site);
        let mut found = None;
        for item in &def.items {
            let AssemblyItem::Inst(nested) = item.value() else {
                continue;
            };
            found = self.walk(nested, &inner, &inner_params, seen);
            if found.is_some() {
                break;
            }
        }
        seen.pop();
        found
    }

    /// The wait one argument expresses, where it expresses one.
    ///
    /// A reference headed by one of the enclosing body's parameters is never a
    /// wait: at real resolution it binds to the parameter, whatever the
    /// declaring file holds under that name.
    fn wait_for(&self, scope: &Scope<'_>, value: &Spanned<Value>, params: &[&str]) -> Option<Wait> {
        let Value::Ref(path) = value.value() else {
            return None;
        };
        if params.contains(&path.head.value().as_str()) {
            return None;
        }
        let span = value.span();
        let (symbol, name, rest) = scope.symbol(path, span).ok()?;
        if rest.is_empty() || symbol.kind != SymKind::Instance {
            return None;
        }
        let site = (symbol.file, symbol.item);
        if !self.pending.contains(&site) && !self.failed.contains(&site) {
            return None;
        }
        Some(Wait {
            site,
            reference: dotted_handle(&name, path.head.span(), &rest).dotted(),
            span: span.clone(),
        })
    }
}

/// What is left on the worklist when no sweep can make progress.
///
/// One diagnostic for the whole knot, with a line per member saying which
/// reference it is stuck on — the instance-level counterpart of the class-level
/// instantiation cycle.
fn mutual_wait(queue: &[Pending<'_>]) -> Option<Diagnostic> {
    let first = queue.first()?;
    let names: Vec<String> = queue
        .iter()
        .map(|item| format!("`{}`", item.inst.handle.value()))
        .collect();
    let mut error = Diagnostic::at(
        format!(
            "these instantiations wait on each other, so none of them can expand: {}",
            names.join(", ")
        ),
        first.inst.handle.span().clone(),
    );
    // Each member's last sweep recorded what it was waiting on; the answer
    // cannot have changed since, because no sweep after it made progress.
    for item in queue {
        if let Some(wait) = &item.waiting {
            error.related.push((
                format!(
                    "`{}` waits on `{}`",
                    item.inst.handle.value(),
                    wait.reference
                ),
                wait.span.clone(),
            ));
        }
    }
    Some(error)
}

/// The state one expansion walk threads.
struct Walk<'a> {
    index: &'a Index,
    assemblies: AssemblyTable,
    /// The next channel id to mint.
    next: usize,
    /// The next link id to mint.
    next_link: usize,
    out: Vec<Stamped>,
    /// The stamps the walk recorded, in the order it reached them. A
    /// [`StampId`] is a position here.
    recorded: Vec<RStamp>,
    /// Every principal handed in as a `Principal` argument, whether or not the
    /// class it reached writes `under` with it.
    handed: Vec<HandlePath>,
    /// The top-level instantiation being expanded, which every item it stamps
    /// is ordered under.
    root: (usize, usize),
    /// How far into the whole walk an item was stamped, which orders the items
    /// of one instantiation among themselves.
    seq: usize,
}

impl Walk<'_> {
    /// One `new`, expanded where it names an assembly.
    ///
    /// Answers with the kind of class the `new` named, which is the one
    /// resolution of it anyone makes: an instantiation of any other class kind
    /// is the emission pass's, and so is a class name that resolves to nothing
    /// (`None`) — this pass reports neither, because reporting it here would
    /// say it twice.
    fn instantiate(
        &mut self,
        inst: &NewStmt,
        parent: &Rc<Frame>,
        handles: &mut Handles<'_>,
        stamps: &mut StampTable,
        chain: &mut Vec<((usize, usize), String)>,
        errors: &mut Vec<Diagnostic>,
    ) -> Option<SymKind> {
        let span = inst.cls.head.span().clone();
        let symbol = {
            let scope = parent.scope(self.index, handles.channels, handles.links, stamps);
            match scope.class(&inst.cls, &span) {
                Ok((_, symbol)) => symbol,
                Err(_) => return None,
            }
        };
        if symbol.kind != SymKind::Assembly {
            return Some(symbol.kind);
        }
        let site = (symbol.file, symbol.item);
        let def = self.assemblies.get(&site).map(Rc::clone)?;
        if chain.iter().any(|(seen, _)| *seen == site) {
            let mut through: Vec<&str> = chain.iter().map(|(_, name)| name.as_str()).collect();
            through.push(def.name.value());
            errors.push(Diagnostic::at(
                format!(
                    "instantiating `{}` reaches itself: {}",
                    def.name.value(),
                    through.join(" -> ")
                ),
                span,
            ));
            return Some(SymKind::Assembly);
        }
        let params = {
            let scope = parent.scope(self.index, handles.channels, handles.links, stamps);
            bind_args(
                Some(&def.params),
                inst.args.as_ref(),
                def.name.value(),
                inst.handle.span(),
                &scope,
                errors,
            )
        };
        let Some(params) = params else {
            return Some(SymKind::Assembly);
        };
        self.handed.extend(handed_principals(&params));
        // The ceiling before the arrangement: a stamp whose consent could not
        // be read expands nothing, so nothing is emitted that is checked
        // against no ceiling at all.
        let recorded = {
            let scope = parent.scope(self.index, handles.channels, handles.links, stamps);
            stamp_record(
                StampSite {
                    inst,
                    def: &def,
                    parent,
                    declaring: symbol.file,
                    params: &params,
                    index: self.index,
                },
                &scope,
                errors,
            )
        };
        let Some(recorded) = recorded else {
            return Some(SymKind::Assembly);
        };
        let stamp = match recorded {
            Some(record) => {
                let id = StampId(self.recorded.len());
                self.recorded.push(record);
                Some(id)
            }
            None => parent.stamp,
        };
        let frame = Rc::new(Frame {
            file: symbol.file,
            root: parent.root,
            prefix: Some(parent.stamp(inst.handle.clone())),
            mount: parent.mount.clone(),
            params,
            stamp,
        });
        // Channels first, and all of them, before anything nested: an id is
        // minted here and read everywhere, so the order it is minted in is the
        // order the config will carry.
        for item in &def.items {
            let AssemblyItem::Channel(channel) = item.value() else {
                continue;
            };
            self.stamp_channel(channel, &frame, handles, stamps, errors);
        }
        for item in &def.items {
            let AssemblyItem::Link(stmt) = item.value() else {
                continue;
            };
            let id = LinkId(self.next_link);
            self.next_link += 1;
            handles.links.declare(
                "link",
                frame.root,
                &frame.stamp(stmt.handle.clone()).dotted(),
                id,
            );
            self.out.push(Stamped {
                item: item.value().clone(),
                declaration: None,
                link: Some(id),
                frame: frame.clone(),
                order: (self.root, self.seq),
            });
            self.seq += 1;
        }
        chain.push((site, def.name.value().clone()));
        for item in &def.items {
            match item.value() {
                AssemblyItem::Channel(_) | AssemblyItem::Link(_) => {}
                AssemblyItem::Surface(surface) => {
                    stamps.record(
                        frame.root,
                        frame.stamp(surface.name.clone()).dotted(),
                        StampKind::Surface,
                    );
                    self.push(item.value().clone(), None, &frame);
                }
                AssemblyItem::Inst(nested) => {
                    let kind = self.instantiate(nested, &frame, handles, stamps, chain, errors);
                    if let Some(stamped) = kind.and_then(StampKind::of_class) {
                        stamps.record(
                            frame.root,
                            frame.stamp(nested.handle.clone()).dotted(),
                            stamped,
                        );
                    }
                    // Anything the walk did not expand is the emission pass's.
                    if kind != Some(SymKind::Assembly) {
                        self.push(item.value().clone(), None, &frame);
                    }
                }
                // A contribution stamps no entity of its own: what it places
                // lands on a surface some other block declared, and the merge
                // is what puts it there.
                AssemblyItem::SurfaceExt(_) | AssemblyItem::Grant(_) => {
                    self.push(item.value().clone(), None, &frame)
                }
            }
        }
        chain.pop();
        Some(SymKind::Assembly)
    }

    /// One stamped item, in the order the walk reached it.
    fn push(&mut self, item: AssemblyItem, declaration: Option<ChannelDecl>, frame: &Rc<Frame>) {
        self.out.push(Stamped {
            item,
            declaration,
            link: None,
            frame: frame.clone(),
            order: (self.root, self.seq),
        });
        self.seq += 1;
    }

    fn stamp_channel(
        &mut self,
        def: &ChannelDef,
        frame: &Rc<Frame>,
        handles: &mut Handles<'_>,
        stamps: &StampTable,
        errors: &mut Vec<Diagnostic>,
    ) {
        let (addr, handle) = match def {
            ChannelDef::Decl(decl) => (&decl.addr, Some(&decl.handle)),
            ChannelDef::Tuning(tuning) => (&tuning.addr, None),
        };
        // An address names no channel, so it resolves against the parameters
        // and nothing else — the same reason the declared addresses do.
        let empty = ChannelTable::default();
        let address = {
            let scope = frame.scope(self.index, &empty, handles.links, stamps);
            match resolve_address(addr, &scope) {
                Ok(address) => address,
                Err(error) => {
                    // A refused address mints no id, but the item is still
                    // stamped so the emission pass reaches the diagnostics that
                    // read the statement itself rather than its address.
                    errors.push(error);
                    self.push(AssemblyItem::Channel(Box::new(def.clone())), None, frame);
                    return;
                }
            }
        };
        let id = handle.map(|handle| {
            let id = ChanId(self.next);
            self.next += 1;
            handles.channels.declare(
                "channel",
                frame.root,
                &frame.stamp(handle.clone()).dotted(),
                id,
            );
            id
        });
        self.push(
            AssemblyItem::Channel(Box::new(def.clone())),
            Some((address, id)),
            frame,
        );
    }
}

/// What emitting an item reads: the tables the whole document shares.
struct Tables<'a> {
    index: &'a Index,
    channels: &'a ChannelTable,
    links: &'a LinkTable,
    stamps: &'a StampTable,
    classes: &'a ClassTable,
    agents: &'a AgentTable,
    mcps: &'a McpTable,
}

/// One stamped item, emitted under the frame its instantiation gave it.
fn emit_stamped(
    stamped: Stamped,
    tables: &Tables<'_>,
    config: &mut Emitted,
    errors: &mut Vec<Diagnostic>,
) {
    let scope = stamped
        .frame
        .scope(tables.index, tables.channels, tables.links, tables.stamps);
    let classes = tables.classes;
    let stamp = stamped.frame.stamp;
    let marks = Marks::of(config);
    match stamped.item {
        AssemblyItem::Channel(def) => {
            emit_channel(*def, stamped.declaration, &scope, config, errors)
        }
        AssemblyItem::Link(stmt) => emit_link(*stmt, &scope, config),
        AssemblyItem::Surface(def) => emit_surface(*def, &scope, classes, config, errors),
        AssemblyItem::SurfaceExt(def) => emit_surface_ext(*def, &scope, classes, config, errors),
        AssemblyItem::Inst(inst) => emit_inst(*inst, &scope, tables, config, errors),
        AssemblyItem::Grant(stmt) => match emit_grant(*stmt, &scope) {
            Ok(grant) => config.grants.push(grant),
            Err(error) => errors.push(error),
        },
    }
    if stamped.frame.mount.is_some() {
        let id = stamp.unwrap_or_else(|| unreachable!("a fragment's body is stamped"));
        check_mounted_kinds(marks, config, &config.stamps[id.0], errors);
    }
    marks.attribute(config, stamp);
}

/// Refuse an entity a ceiling cannot bound, emitted from inside a mount's
/// config.
///
/// The discipline pass stops at the item level, so a fragment that stamps a
/// packaged assembly whose *body* places a surface or an agent passes it. The
/// `new` is the consent to the whole arrangement, so the `new` is where this is
/// refused: the assembly is fine for a deployment to stamp and only a fragment
/// cannot use it. Read off what was emitted rather than off the item, because
/// an agent arrives as an `Inst` against an agent class and telling the two
/// apart again here would be a second copy of class resolution.
///
/// The chrome arm is the third, and it is a scan rather than a count: a
/// contribution block from a mount is legal and only a `chrome = true` inside
/// one is not.
///
/// The agent arm is a backstop rather than a live path: an agent class is
/// declarable only in a deployment document, handles do not cross an authority
/// root, and no assembly item is an agent — so nothing a fragment can write
/// reaches one today. It is here because the rule is about what a ceiling can
/// bound, not about which vocabulary happens to be admitted this release.
fn check_mounted_kinds(
    marks: Marks,
    config: &Emitted,
    stamp: &RStamp,
    errors: &mut Vec<Diagnostic>,
) {
    let places = match &stamp.origin {
        // Written in the fragment itself: there is no arrangement between the
        // text and the entity.
        StampOrigin::Mount => format!("the config of mount `{}`", stamp.handle.dotted()),
        StampOrigin::Assembly(name) => {
            format!("`{}`, stamping `{}`,", stamp.handle.dotted(), name.value())
        }
    };
    let mut refuse = |kind: &str| {
        errors.push(Diagnostic::at(
            format!("{places} places {kind}; a mount's config places components and channels"),
            stamp.span.clone(),
        ));
    };
    if config.surfaces.len() > marks.surfaces {
        refuse("a surface");
    }
    if config.agents.len() > marks.agents {
        refuse("an agent");
    }
    for ext in &config.surface_exts[marks.surface_exts..] {
        for component in &ext.components {
            let Some(span) = chrome_flag(component) else {
                continue;
            };
            errors.push(Diagnostic::at(
                format!(
                    "{places} places `{}` as chrome; the chrome is the surface's shell, and \
                     a mount's contribution places panels",
                    component.instance.value()
                ),
                span.clone(),
            ));
        }
    }
}

/// Where each authority-bearing vector ended before one stamped item was
/// emitted.
///
/// The attribution is taken here rather than written at each emit site: what
/// stamp an entity came out of is a fact about the frame that emitted it, and
/// every emitter is shared with the top-level pass, where there is no stamp.
/// A push the emitters gain later is attributed by joining this list, and the
/// resolved model is destructured below so that joining it is not optional.
#[derive(Clone, Copy)]
struct Marks {
    channels: usize,
    surfaces: usize,
    surface_exts: usize,
    consumers: usize,
    agents: usize,
    grants: usize,
    principals: usize,
    uuid_pins: usize,
}

impl Marks {
    fn of(config: &Emitted) -> Marks {
        // Destructured, not field-accessed: a stamp is what makes an entity's
        // authority the arrangement's rather than the deployment's, so a new
        // vector the emitters push into has to be answered for here. One that is
        // not carries no stamp, drops out of what a ceiling is compared against,
        // and the ceiling quietly stops capping part of the arrangement.
        let ResolvedConfig {
            channels,
            surfaces,
            // Written by the merge, out of the blocks emission left on
            // `Emitted`; nothing is emitted into it.
            contributions: _,
            consumers,
            agents,
            grants,
            // A tuning is a matcher over a family, not a holder of anything.
            tunings: _,
            // A link joins two channels and holds no authority of its own.
            links: _,
            // A pin is an address's identity, and which text may re-identify
            // a channel is the declaring authority root's question.
            uuid_pins,
            // A remote is the deployment's own peer; no arrangement stamps one.
            remotes: _,
            // A principal is declared by the deployment or by one mount's
            // config, and which of the two is what a mount's `under` clause is
            // held to; a stamp carries its own parent.
            principals,
            stamps: _,
            // A handed principal is an argument, not an entity.
            handed_principals: _,
            // Declarations an arrangement reaches by name. What reaches them is
            // the reach entries of whoever binds them, which are counted on the
            // binder.
            webhooks: _,
            repos: _,
            mqtt_clients: _,
            mcp_servers: _,
            // A mount is a host path, not a document declaration anything here
            // reaches.
            mounts: _,
            // Display metadata.
            sections: _,
        } = &**config;
        Marks {
            channels: channels.len(),
            surfaces: surfaces.len(),
            surface_exts: config.surface_exts.len(),
            consumers: consumers.len(),
            agents: agents.len(),
            grants: grants.len(),
            principals: principals.len(),
            uuid_pins: uuid_pins.len(),
        }
    }

    /// Record the stamp on everything emitted since the mark.
    fn attribute(self, config: &mut Emitted, stamp: Option<StampId>) {
        if stamp.is_none() {
            return;
        }
        for channel in &mut config.channels[self.channels..] {
            channel.stamp = stamp;
        }
        for surface in &mut config.surfaces[self.surfaces..] {
            surface.stamp = stamp;
            // A stamped surface's instances were written in the same body, so
            // they came out of the same stamp.
            for component in &mut surface.components {
                component.stamp = stamp;
            }
        }
        for ext in &mut config.surface_exts[self.surface_exts..] {
            ext.stamp = stamp;
            // The components keep the stamp after the merge lands them on a
            // surface some other authority root may have declared, which is
            // what fit-checks each contributed binding against the ceiling that
            // wrote it rather than against the surface's.
            for component in &mut ext.components {
                component.stamp = stamp;
            }
        }
        for consumer in &mut config.consumers[self.consumers..] {
            consumer.stamp = stamp;
        }
        for agent in &mut config.agents[self.agents..] {
            agent.stamp = stamp;
        }
        for principal in &mut config.principals[self.principals..] {
            principal.origin = stamp;
        }
        for grant in &mut config.grants[self.grants..] {
            grant.stamp = stamp;
        }
        for pin in &mut config.uuid_pins[self.uuid_pins..] {
            pin.origin = stamp;
        }
    }
}

// ── pass 5: identity ─────────────────────────────────────────────────────────
//
// A wire identity is what the runtime will call an entity, so the charset it
// has to satisfy is the runtime's. Two families, because the runtime has two:
// the unreserved set is the shared predicate, and the kebab one is this
// language's own — nothing in the runtime states it.

/// An entity family, and with it the two things every identity check needs to
/// know about one: how its identities are spelled, and what to call it in a
/// message.
///
/// One table. A family's charset and its label are asked for at the emit site
/// of a withheld entity and again at the collision pass, and a second copy of
/// the pairing would drift the first time a family's spelling changes — in the
/// refused-body branch, which an operator only reaches once something is
/// already wrong.
#[derive(Clone, Copy)]
enum Family {
    Surface,
    Consumer,
    Webhook,
    Remote,
    Agent,
    Repo,
    MqttClient,
    Mount,
}

impl Family {
    /// The spelling rule this family's identities follow.
    fn charset(self) -> Charset {
        match self {
            Family::Agent | Family::Repo | Family::Mount => Charset::Kebab,
            Family::Surface
            | Family::Consumer
            | Family::Webhook
            | Family::Remote
            | Family::MqttClient => Charset::Unreserved,
        }
    }

    /// Whether this family's identities can be spelled by a `slug` attr.
    ///
    /// Where they cannot, the handle *is* the identity and the only way to fix
    /// an illegal one is to rename the declaration — telling the operator to
    /// write a `slug` would send them to a key the vocabulary refuses.
    fn spells_slug(self) -> bool {
        match self {
            Family::Surface | Family::Consumer | Family::Webhook | Family::Agent => true,
            Family::Remote | Family::Repo | Family::MqttClient | Family::Mount => false,
        }
    }

    /// What a message calls one of these.
    fn label(self) -> &'static str {
        match self {
            Family::Surface => "surface",
            Family::Consumer => "consumer",
            Family::Webhook => "webhook",
            Family::Remote => "remote",
            Family::Agent => "agent",
            Family::Repo => "repo",
            Family::MqttClient => "mqtt client",
            Family::Mount => "mount",
        }
    }
}

/// Which spelling rule a family's identities follow.
#[derive(Clone, Copy)]
enum Charset {
    /// Agents and repos: lowercase, digits and `-`, leading alphanumeric.
    Kebab,
    /// Everything addressable: the RFC 3986 unreserved set.
    Unreserved,
}

impl Charset {
    /// What a message says the legal spelling is.
    fn describe(self) -> &'static str {
        match self {
            Charset::Kebab => "lowercase, digits, `-`",
            Charset::Unreserved => "letters, digits, `.`, `_`, `~`, `-`",
        }
    }

    fn admits(self, text: &str) -> bool {
        match self {
            Charset::Kebab => is_kebab(text),
            Charset::Unreserved => is_unreserved_name(text),
        }
    }

    /// The slug a reader could write instead of the one that was refused.
    fn suggest(self, text: &str) -> String {
        let mapped: String = text
            .chars()
            .map(|c| match self {
                Charset::Kebab if c.is_ascii_uppercase() => c.to_ascii_lowercase(),
                _ if self.admits(&c.to_string()) => c,
                _ => '-',
            })
            .collect();
        let trimmed = mapped.trim_matches('-').to_string();
        if trimmed.is_empty() {
            "a-name".to_string()
        } else {
            trimmed
        }
    }
}

fn is_kebab(text: &str) -> bool {
    let mut chars = text.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_lowercase() || first.is_ascii_digit())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// Every entity's wire identity: legal for its family, and unique within it.
fn check_identity(config: &ResolvedConfig, errors: &mut Vec<Diagnostic>) {
    check_family(
        config.surfaces.iter().map(|entity| &entity.slug),
        Family::Surface,
        errors,
    );
    check_family(
        config.consumers.iter().map(|entity| &entity.slug),
        Family::Consumer,
        errors,
    );
    check_family(
        config.webhooks.iter().map(|entity| &entity.slug),
        Family::Webhook,
        errors,
    );
    check_family(
        config.remotes.iter().map(|entity| &entity.slug),
        Family::Remote,
        errors,
    );
    check_family(
        config.agents.iter().map(|entity| &entity.slug),
        Family::Agent,
        errors,
    );
    fn handles<A>(entities: &[RNamed<A>]) -> Vec<Spanned<String>> {
        entities
            .iter()
            .map(|entity| named_slug(&entity.handle))
            .collect()
    }
    let repos = handles(&config.repos);
    check_family(repos.iter(), Family::Repo, errors);
    for repo in &repos {
        // The runtime spends `all` on "every repo", so no repo may be it.
        if repo.value() == "all" {
            errors.push(Diagnostic::at(
                "`all` is how the runtime says every repo, so it is not a repo name",
                repo.span().clone(),
            ));
        }
    }
    let clients = handles(&config.mqtt_clients);
    check_family(clients.iter(), Family::MqttClient, errors);
    let mounts: Vec<Spanned<String>> = config
        .mounts
        .iter()
        .map(|mount| named_slug(&mount.handle))
        .collect();
    check_family(mounts.iter(), Family::Mount, errors);
}

/// Land every contribution's components on the surface its slug names.
///
/// A surface is one thing however many blocks wrote it: after this, nothing
/// downstream can tell a contributed component from a body one, and every
/// per-surface rule — the derived ACL, the bindings document, the send budgets
/// — reads the merged set. Only the authority differs, and that rides on each
/// component's own stamp.
///
/// Run in the error-accumulating window rather than after a clean compile, so
/// this must not panic on anything an operator can type. Two surfaces on one
/// slug is a typo `check_identity` already refused; the contribution lands on
/// the first-declared one and adds no second diagnostic.
///
/// **A withheld surface silences the unknown-slug refusal.** A surface goes
/// missing from the model in two shapes — one whose own body was refused, and
/// an instantiation that never expanded — and neither is a surface the operator
/// failed to write. The first is recognised by the slug it computed; the second
/// is unknowable, as is a withheld surface whose own slug value was refused, so
/// either of those silences the refusal for every contribution. Telling a mount
/// author their slug is wrong because the operator mistyped an argument in a
/// surface stamp would be a second, false diagnostic about text that is right.
fn merge_surface_exts(
    config: &mut ResolvedConfig,
    exts: Vec<RSurfaceExt>,
    withheld: &Withheld,
    errors: &mut Vec<Diagnostic>,
) {
    let mut position_of: HashMap<String, usize> = HashMap::new();
    for (position, surface) in config.surfaces.iter().enumerate() {
        position_of
            .entry(surface.slug.value().clone())
            .or_insert(position);
    }
    // Whether a surface this document meant to hold could be missing under any
    // slug at all.
    let unknowable = withheld.slugless_surfaces > 0 || !withheld.prefixes.is_empty();
    for ext in exts {
        let RSurfaceExt {
            slug,
            stamp,
            components,
            doc: _,
        } = ext;
        let Some(&position) = position_of.get(slug.value()) else {
            if !unknowable && !withheld.surface_slugs.contains(slug.value()) {
                errors.push(Diagnostic::at(
                    format!(
                        "no surface has slug `{}`; a contribution lands on a surface the \
                         deployment declares",
                        slug.value()
                    ),
                    slug.span().clone(),
                ));
            }
            continue;
        };
        for component in components {
            // An instance name is the runtime identity `surface:<slug>#<name>`,
            // which the layout document and every page-side lookup spell, so it
            // is not namespaced by whoever contributed it: two authors on one
            // name is an address collision and refused as one.
            let prior = config.surfaces[position]
                .components
                .iter()
                .find(|sibling| sibling.instance.value() == component.instance.value())
                .map(|sibling| sibling.instance.span().clone());
            match prior {
                Some(prior) => errors.push(two_site(
                    format!(
                        "surface `{}` already has a component `{}`, placed here",
                        slug.value(),
                        component.instance.value()
                    ),
                    component.instance.span().clone(),
                    "first placed here",
                    prior,
                )),
                None => config.surfaces[position].components.push(component),
            }
        }
        config.contributions.push(RContribution { slug, stamp });
    }
}

/// Every surface holds exactly one chrome, counted over the merged set.
///
/// The compile-time half of the rule `resolve_surfaces` asserts at plan. It
/// runs after the merge because which block placed a component says nothing
/// about the surface's shape: a body chrome and a contributed one are two
/// chromes, and a surface whose only chrome is contributed holds one.
///
/// A withheld surface is not counted: it is not in the model, and a surface the
/// operator is already being told about does not need a second sentence saying
/// what its refused body failed to hold. Neither is a surface a withheld
/// *contribution* named, and for the same reason in the other direction: the
/// block that was dropped may be the one that wrote the chrome, so saying the
/// surface has none would be a second, false diagnostic about text that is
/// there. A contribution whose own head was refused names no surface this pass
/// can spell, so one of those silences the count everywhere.
fn check_chrome(config: &ResolvedConfig, withheld: &Withheld, errors: &mut Vec<Diagnostic>) {
    let unwritten = withheld.slugless_contributions > 0;
    for surface in &config.surfaces {
        let mut chromes = surface.components.iter().filter_map(chrome_flag);
        let Some(first) = chromes.next() else {
            if !unwritten && !withheld.contribution_slugs.contains(surface.slug.value()) {
                errors.push(Diagnostic::at(
                    format!(
                        "surface `{}` has no chrome; every surface holds exactly one, and \
                         it is the surface's shell",
                        surface.slug.value()
                    ),
                    surface.slug.span().clone(),
                ));
            }
            continue;
        };
        if let Some(second) = chromes.next() {
            errors.push(two_site(
                format!(
                    "surface `{}` holds a second chrome; every surface holds exactly one",
                    surface.slug.value()
                ),
                second.clone(),
                "first chrome here",
                first.clone(),
            ));
        }
    }
}

/// Every `grant`'s target names a running entity authority can be held by.
///
/// Post-expansion, because the entity space is not complete until every
/// assembly has been stamped: a grant may name an entity a later instantiation
/// writes.
///
/// A withheld entity of a grantable kind counts: it was declared, and the
/// compile already fails on whatever withheld it. Reporting its grants as
/// naming nothing would fan one bad attr value out into one false diagnostic
/// per grant that mentions the entity. A withheld repo or webhook does not
/// count: a grant may never name one, and that mistake is independent of
/// whatever broke the body.
///
/// Bare principals are tested first, so a `grant` aimed at one gets the
/// sentence about what a principal is instead of the one about what a grant
/// names. Two spellings of one thing is the mistake worth naming: a principal's
/// authority is written in its body, and a grant widens a running entity.
fn check_grants(config: &ResolvedConfig, withheld: &Withheld, errors: &mut Vec<Diagnostic>) {
    let principals: HashSet<String> = config
        .principals
        .iter()
        .map(|entity| entity.handle.dotted())
        .collect();
    let mut holders: HashSet<String> = HashSet::new();
    holders.extend(config.surfaces.iter().map(|e| e.handle.dotted()));
    holders.extend(config.agents.iter().map(|e| e.handle.dotted()));
    holders.extend(config.remotes.iter().map(|e| e.handle.dotted()));
    holders.extend(config.consumers.iter().map(|e| e.handle.dotted()));
    for grant in &config.grants {
        let handle = grant.target.dotted();
        if principals.contains(&handle) {
            errors.push(Diagnostic::at(
                format!(
                    "`{handle}` is a principal; its authority is written in its body, \
                     and a grant widens a running entity"
                ),
                grant.target_span.span().clone(),
            ));
            continue;
        }
        if !holders.contains(&handle) && !withheld.grantable(&handle) {
            errors.push(Diagnostic::at(
                format!(
                    "`{handle}` is not a running entity; a grant names a surface, an agent, \
                     a remote or a consumer"
                ),
                grant.target_span.span().clone(),
            ));
        }
    }
}

/// One instance as the call graph sees it: what a peer's `call` names it by,
/// what a host looks it up by, and the class whose ports answer.
struct Peer {
    /// What a sibling's `call` target spells: a surface instance's handle, a
    /// consumer's dotted handle.
    key: String,
    /// What the hosts look the callee up by, which is the same name inside a
    /// surface and the slug at the top level. A resolved [`RCall`] carries this
    /// so nothing downstream has to re-resolve a handle.
    runtime: String,
    /// The instance name's span, which a cycle is reported at.
    at: Span,
    class: ClassRef,
}

/// Every `call` binding in the document, against the peers it could name.
///
/// Three rules, none of which one instance's body can answer: the target is an
/// instance placed beside the caller, the port it names is declared `sync` on
/// that instance's class, and the graph the bindings form does not close on
/// itself. The first is what keeps a call off the wire — a surface instance and
/// a backend consumer are never peers, and a call across the two is a refusal
/// rather than an RPC. The third is what makes a chain terminate without any
/// host holding a timeout: a caller waits for its callee, so a cycle is a
/// deadlock the document can be read for.
///
/// Takes the config by mutable reference to rewrite each target from the handle
/// the document wrote to the name a host resolves.
fn check_calls(config: &mut ResolvedConfig, errors: &mut Vec<Diagnostic>) {
    for index in 0..config.surfaces.len() {
        let peers: Vec<Peer> = config.surfaces[index]
            .components
            .iter()
            .map(|inst| Peer {
                key: inst.instance.value().clone(),
                runtime: inst.instance.value().clone(),
                at: inst.instance.span().clone(),
                class: inst.class.clone(),
            })
            .collect();
        let calls = config.surfaces[index]
            .components
            .iter_mut()
            .map(|inst| &mut inst.calls)
            .collect();
        check_call_group(&peers, calls, "this surface", errors);
    }
    let peers: Vec<Peer> = config
        .consumers
        .iter()
        .map(|consumer| Peer {
            key: consumer.handle.dotted(),
            runtime: consumer.slug.value().clone(),
            at: consumer.slug.span().clone(),
            class: consumer.class.clone(),
        })
        .collect();
    let calls = config
        .consumers
        .iter_mut()
        .map(|consumer| &mut consumer.calls)
        .collect();
    check_call_group(&peers, calls, "this document's top level", errors);
}

/// One placement's call graph. `calls[i]` is `peers[i]`'s bindings.
fn check_call_group(
    peers: &[Peer],
    calls: Vec<&mut Vec<RCall>>,
    place: &str,
    errors: &mut Vec<Diagnostic>,
) {
    let slots: HashMap<&str, usize> = peers
        .iter()
        .enumerate()
        .map(|(index, peer)| (peer.key.as_str(), index))
        .collect();
    let mut edges: Vec<Vec<(usize, Span)>> = vec![Vec::new(); peers.len()];
    for (from, bindings) in calls.into_iter().enumerate() {
        bindings.retain_mut(|call| {
            // The caller's own body's spelling before the top level's, which is
            // the order the candidates are in.
            let Some(&to) = call
                .candidates
                .iter()
                .find_map(|candidate| slots.get(candidate.as_str()))
            else {
                errors.push(Diagnostic::at(
                    format!(
                        "`{}` names no instance of {place}; a call reaches a peer placed \
                         beside the caller, and a call that would cross the wire is refused \
                         — publish and subscribe instead",
                        call.target.value()
                    ),
                    call.target.span().clone(),
                ));
                return false;
            };
            let peer = &peers[to];
            let Some(port) = peer
                .class
                .ports
                .iter()
                .find(|port| port.name.value() == call.target_port.value())
            else {
                errors.push(two_site(
                    format!(
                        "`{}` declares no port `{}`; it declares {}",
                        peer.class.name.value(),
                        call.target_port.value(),
                        port_list(&peer.class)
                    ),
                    call.target_port.span().clone(),
                    "the class is declared here",
                    peer.class.name.span().clone(),
                ));
                return false;
            };
            if port.dir != PortDir::Sync {
                errors.push(two_site(
                    format!(
                        "port `{}` of `{}` is declared `{}`, and a call is answered by a \
                         `sync` port",
                        port.name.value(),
                        peer.class.name.value(),
                        port.dir.as_str()
                    ),
                    call.target_port.span().clone(),
                    "the port is declared here",
                    port.name.span().clone(),
                ));
                return false;
            }
            edges[from].push((to, call.target.span().clone()));
            // From here on the target is what a host resolves, not what the
            // document wrote: inside a surface the two are the same name, and
            // at the top level the handle becomes the consumer's slug. The
            // spellings it could have been are spent.
            call.target = Spanned::new(peer.runtime.clone(), call.target.span().clone());
            call.candidates = Vec::new();
            true
        });
    }
    check_call_cycles(peers, &edges, errors);
}

/// The call graph, against the one property a chain's termination rests on.
///
/// One refusal per cycle, at the binding that closes it, with the whole cycle
/// spelled: every binding in it is equally part of it, and one message per
/// member would report one mistake several times. The walk is the ordinary
/// three-colour depth-first search; a node already finished is a diamond
/// (`A→B`, `A→C`, `B→D`, `C→D`), which is legal and common.
fn check_call_cycles(peers: &[Peer], edges: &[Vec<(usize, Span)>], errors: &mut Vec<Diagnostic>) {
    let mut state = vec![0u8; peers.len()];
    let mut path: Vec<usize> = Vec::new();
    for start in 0..peers.len() {
        if state[start] != 0 {
            continue;
        }
        walk_calls(start, peers, edges, &mut state, &mut path, errors);
    }
}

/// One depth-first walk of the call graph, refusing every back edge it meets.
fn walk_calls(
    node: usize,
    peers: &[Peer],
    edges: &[Vec<(usize, Span)>],
    state: &mut [u8],
    path: &mut Vec<usize>,
    errors: &mut Vec<Diagnostic>,
) {
    state[node] = 1;
    path.push(node);
    for (next, at) in &edges[node] {
        match state[*next] {
            0 => walk_calls(*next, peers, edges, state, path, errors),
            1 => {
                let from = path
                    .iter()
                    .position(|member| member == next)
                    .expect("a grey node is on the current path");
                let mut cycle: Vec<&str> = path[from..]
                    .iter()
                    .map(|at| peers[*at].key.as_str())
                    .collect();
                cycle.push(peers[*next].key.as_str());
                errors.push(two_site(
                    format!(
                        "this call closes a cycle: {}. A caller waits for its callee, so a \
                         cycle of calls is a deadlock; break it with a publish",
                        cycle.join(" → ")
                    ),
                    at.clone(),
                    "the instance the cycle returns to is declared here",
                    peers[*next].at.clone(),
                ));
            }
            _ => {}
        }
    }
    path.pop();
    state[node] = 2;
}

/// Every principal chain bottoms out at the operator.
///
/// The one structural rule about `under` that no single declaration can answer:
/// which principal a name reaches is resolution's, and whether following those
/// names terminates is a property of the whole set. Refused here rather than in
/// derivation because derivation's principal walk visits parents first, which a
/// cycle makes impossible.
///
/// One refusal per cycle, at the declaration that closes it: every member is
/// equally part of it, and one message per member would be one mistake reported
/// as several.
fn check_principal_chains(config: &ResolvedConfig, errors: &mut Vec<Diagnostic>) {
    // Keyed on the whole dotted handle: two mounts each declaring `q` are
    // `a.q` and `b.q`, and a map on first segments would walk one chain into
    // the other's parents.
    let slots: HashMap<String, usize> = config
        .principals
        .iter()
        .enumerate()
        .map(|(index, principal)| (principal.handle.dotted(), index))
        .collect();
    let mut reported: HashSet<usize> = HashSet::new();
    for start in 0..config.principals.len() {
        let mut path: Vec<usize> = Vec::new();
        let mut seen: HashSet<usize> = HashSet::new();
        let mut at = start;
        loop {
            if !seen.insert(at) {
                let head = path
                    .iter()
                    .position(|index| *index == at)
                    .expect("on the path");
                let members = &path[head..];
                let closer = *members.last().expect("a cycle has a closing edge");
                if !members.iter().any(|index| reported.contains(index)) {
                    reported.extend(members.iter().copied());
                    errors.push(principal_cycle(config, closer, members));
                }
                break;
            }
            path.push(at);
            // A parent that names no principal was refused where it was written,
            // and a chain that stops there is no cycle.
            let Some(parent) = &config.principals[at].parent else {
                break;
            };
            let Some(&next) = slots.get(&parent.dotted()) else {
                break;
            };
            at = next;
        }
    }
}

/// One cycle, read from the declaration that closed it back around to itself.
fn principal_cycle(config: &ResolvedConfig, closer: usize, members: &[usize]) -> Diagnostic {
    let name = |index: usize| config.principals[index].handle.dotted();
    let mut chain = vec![name(closer)];
    chain.extend(members.iter().map(|index| name(*index)));
    let mut reading = format!("`{}` is under", chain[0]);
    for link in &chain[1..] {
        reading.push_str(&format!(" `{link}`, which is under"));
    }
    reading.truncate(reading.len() - ", which is under".len());
    // The last segment, not the first: a fragment principal's handle leads with
    // its mount's name, whose span is the mounts document's `mount` line, and
    // the refusal belongs on the `under` clause that closed the cycle.
    let span = config.principals[closer]
        .parent
        .as_ref()
        .expect("the closing declaration is under something")
        .0
        .last()
        .expect("a handle has a segment")
        .span()
        .clone();
    Diagnostic::at(
        format!("{reading}; a chain of principals bottoms out at the operator"),
        span,
    )
}

/// One of the document's text trees under one authority.
///
/// The deployment tree — the root document and everything it `use`s — is one;
/// each config-carrying mount's `config/` tree is another. It is read off a
/// position's stamp chain, never off the file the position is written in: a
/// rule keyed on files would refuse a fragment's second file for naming a
/// channel the fragment's first file declared, and accept one deployment file
/// naming another's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AuthorityRoot {
    Deployment,
    Mount(StampId),
}

impl AuthorityRoot {
    /// What a refusal calls this root.
    fn label(self, stamps: &[RStamp]) -> String {
        match self {
            AuthorityRoot::Deployment => "the deployment document".to_string(),
            AuthorityRoot::Mount(StampId(id)) => {
                format!("the config of mount `{}`", stamps[id].handle.dotted())
            }
        }
    }
}

/// The authority root of every recorded stamp, by [`StampId`].
///
/// One pass in recording order resolves every chain: a stamp is recorded after
/// the stamp it was expanded inside, and a mount's stamp is minted before
/// anything its fragment expands.
fn authority_roots(stamps: &[RStamp]) -> Vec<AuthorityRoot> {
    let mut roots: Vec<AuthorityRoot> = Vec::with_capacity(stamps.len());
    for (index, stamp) in stamps.iter().enumerate() {
        let root = match stamp.origin {
            StampOrigin::Mount => AuthorityRoot::Mount(StampId(index)),
            StampOrigin::Assembly(_) => match stamp.parent {
                Some(StampId(parent)) => {
                    assert!(
                        parent < index,
                        "a stamp is recorded after the stamp it is nested in"
                    );
                    roots[parent]
                }
                None => AuthorityRoot::Deployment,
            },
        };
        roots.push(root);
    }
    roots
}

/// The authority root an entity carrying this stamp belongs to.
fn authority_of(stamp: Option<StampId>, roots: &[AuthorityRoot]) -> AuthorityRoot {
    match stamp {
        Some(StampId(id)) => roots[id],
        None => AuthorityRoot::Deployment,
    }
}

/// A declared address: the channel that holds it, what names it, and which
/// authority root's text declared it.
struct Declared {
    id: ChanId,
    handle: String,
    root: AuthorityRoot,
}

/// The rules that read every address in the expanded document at once.
///
/// All of them are post-expansion because an assembly stamps channels: two
/// instantiations that write one address collide only once both have been
/// stamped, and the site to cite is the shared declaration inside the body.
fn check_addresses(config: &mut ResolvedConfig, errors: &mut Vec<Diagnostic>) {
    let roots = authority_roots(&config.stamps);
    // The first declaration of each address holds it; a later one is the
    // collision. Tunings are not here: a tuning is a matcher over a family, not
    // an identity, and derivation refuses one on a declarable address outright,
    // so no tuning key can be a channel's address.
    let declared: HashMap<String, Declared> = {
        let held = check_unique(
            config.channels.iter().enumerate().map(|(index, channel)| {
                (
                    channel.address.value().clone(),
                    Declared {
                        id: ChanId(index),
                        handle: channel.handle.dotted(),
                        root: authority_of(channel.stamp, &roots),
                    },
                    channel.address.span(),
                )
            }),
            |address, _, span, prior, prior_span| {
                two_site(
                    format!("two channels declare the address `{address}`"),
                    span.clone(),
                    format!("`{}` declares it here", prior.handle),
                    prior_span.clone(),
                )
            },
            errors,
        );
        // Owned, and the borrowed spans dropped with it: the walk below rewrites
        // the positions this map is compared against.
        held.into_iter()
            .map(|(address, (found, _))| (address, found))
            .collect()
    };
    check_pins(config, &declared, &roots, errors);
    resolve_literals(config, &declared, &roots, errors);
}

/// A pin re-identifies a channel, which is the text that declared it that may
/// do so.
///
/// Re-identifying a channel one did not declare is the migration `collect_pins`
/// guards against, done from the wrong side. A pin naming an address nothing
/// declares is derivation's refusal, not this one's.
fn check_pins(
    config: &ResolvedConfig,
    declared: &HashMap<String, Declared>,
    roots: &[AuthorityRoot],
    errors: &mut Vec<Diagnostic>,
) {
    for pin in &config.uuid_pins {
        let Some(found) = declared.get(pin.address.value()) else {
            continue;
        };
        if found.root == authority_of(pin.origin, roots) {
            continue;
        }
        errors.push(Diagnostic::at(
            format!(
                "`{}` is declared by {}; a pin travels with the declaration",
                pin.address.value(),
                found.root.label(&config.stamps),
            ),
            pin.address.span().clone(),
        ));
    }
}

/// Every address written as a string literal where a declared channel could
/// have been named instead: bindings, subscriptions and `exact` matchers.
///
/// Within one authority root the rule is one spelling: where a channel exists,
/// it is named, and a second spelling of its address is a second name for one
/// thing that every later pass keying on identity would see twice.
///
/// Across authority roots the address *is* the interface — it is what an
/// operator's `acl` lines already spell, and neither tree can see the other's
/// handles. So a literal whose declaration belongs to another authority root is
/// resolved to that declaration in place, and doctype propagation, ACL
/// derivation, the reach rules and the messaging plan all see one channel with
/// one identity.
///
/// A `prefix` matcher is not one of these positions — it is written about a
/// family, and the family a declared channel belongs to is not that channel.
///
/// The value positions inside an entity are not covered, with one known
/// exception. The value language admits a matcher anywhere a value goes, so
/// `description = exact "brenn:…";` is writable — but an ordinary attribute
/// value is not a channel reference, nothing downstream reads one as an
/// identity, and a matcher where a scalar belongs is a type error lowering
/// raises. The rule is about the positions that *do* name a channel; widening
/// it to every value would refuse a second spelling nobody spells and nothing
/// resolves.
///
/// The exception is two agent attrs, `claude_profile_goal` and
/// `conversation_epoch`, whose `exact` matcher *is* read downstream as a
/// channel identity. Both spellings are accepted there and lowering resolves
/// either against the declared channels, so a literal that names no declared
/// channel is refused at those sites instead of here — the failure this rule
/// exists to prevent (an address that resolves to nothing, or to two things)
/// cannot survive it. An agent is the deployment's to declare, so those sites
/// name no channel across an authority root. A further address-bearing
/// attribute value must either carry that same resolution or be added to this
/// walk; leaving it with neither is what silently unwires it.
fn resolve_literals(
    config: &mut ResolvedConfig,
    declared: &HashMap<String, Declared>,
    roots: &[AuthorityRoot],
    errors: &mut Vec<Diagnostic>,
) {
    // Destructured, not field-accessed: this walk is a hand-written mirror of
    // the resolved model, and a new entity vector has to be answered for here
    // or the rules quietly stop covering it. Adding a field to
    // `ResolvedConfig` breaks this pattern.
    let ResolvedConfig {
        channels: _,
        tunings: _,
        // A link has no address at all, so it spells none.
        links: _,
        // A pin is keyed by address all the way to the identity store, so it is
        // held to its declaration's authority root rather than rewritten.
        uuid_pins: _,
        surfaces,
        // A contribution's record is a slug and a stamp; neither is an address.
        contributions: _,
        consumers,
        agents,
        remotes,
        // A ceiling's `acl` lines name channels the same way an entity's do.
        principals,
        // A stamp's ceiling lines do too.
        stamps,
        // A handed principal is a handle, and it spells no address.
        handed_principals: _,
        // A webhook block carries attrs, no chan_ref.
        webhooks: _,
        repos: _,
        mqtt_clients: _,
        mcp_servers: _,
        // A mount body holds a path, and paths are not addresses.
        mounts: _,
        grants,
        sections: _,
    } = config;
    for surface in surfaces.iter_mut() {
        acl_literals(
            &mut surface.acls,
            authority_of(surface.stamp, roots),
            declared,
            errors,
        );
        for component in &mut surface.components {
            binding_literals(
                &mut component.bindings,
                authority_of(component.stamp, roots),
                declared,
                errors,
            );
        }
    }
    for consumer in consumers.iter_mut() {
        let root = authority_of(consumer.stamp, roots);
        acl_literals(&mut consumer.acls, root, declared, errors);
        binding_literals(&mut consumer.bindings, root, declared, errors);
    }
    for agent in agents.iter_mut() {
        let root = authority_of(agent.stamp, roots);
        acl_literals(&mut agent.acls, root, declared, errors);
        for sub in &mut agent.subs {
            chan_ref_literal(&mut sub.chan, root, declared, errors);
        }
    }
    for remote in remotes.iter_mut() {
        // A `remote` is a top-level item a fragment is refused, and no assembly
        // body holds one, so a remote is the deployment's wherever it is read.
        acl_literals(
            &mut remote.acls,
            AuthorityRoot::Deployment,
            declared,
            errors,
        );
    }
    for principal in principals.iter_mut() {
        acl_literals(
            &mut principal.acls,
            authority_of(principal.origin, roots),
            declared,
            errors,
        );
    }
    for (index, stamp) in stamps.iter_mut().enumerate() {
        acl_literals(&mut stamp.acls, roots[index], declared, errors);
    }
    for grant in grants.iter_mut() {
        matcher_literal(
            &mut grant.m,
            authority_of(grant.stamp, roots),
            declared,
            errors,
        );
    }
}

/// What a second spelling inside one authority root is refused with.
fn one_spelling(address: &str, handle: &str, span: &Span) -> Diagnostic {
    Diagnostic::at(
        format!(
            "`{address}` is the address channel `{handle}` declares; name the channel, \
             not its address"
        ),
        span.clone(),
    )
}

fn acl_literals(
    acls: &mut [RAcl],
    root: AuthorityRoot,
    declared: &HashMap<String, Declared>,
    errors: &mut Vec<Diagnostic>,
) {
    for acl in acls {
        for matcher in &mut acl.matchers {
            matcher_literal(matcher, root, declared, errors);
        }
    }
}

fn binding_literals(
    bindings: &mut [RBinding],
    root: AuthorityRoot,
    declared: &HashMap<String, Declared>,
    errors: &mut Vec<Diagnostic>,
) {
    for binding in bindings {
        if let Some(chan) = &mut binding.chan {
            chan_ref_literal(chan, root, declared, errors);
        }
        if let RTail::Out(tail) = &mut binding.tail
            && let Some(attr) = &mut tail.outcomes
        {
            let span = attr.value.span().clone();
            let RValue::Chan(mut chan) = attr.value.value().clone() else {
                unreachable!("a resolved `outcomes` is a channel");
            };
            chan_ref_literal(&mut chan, root, declared, errors);
            attr.value = Spanned::new(RValue::Chan(chan), span);
        }
    }
}

fn chan_ref_literal(
    chan: &mut RChanRef,
    root: AuthorityRoot,
    declared: &HashMap<String, Declared>,
    errors: &mut Vec<Diagnostic>,
) {
    let RChanRef::Addr(address) = chan else {
        return;
    };
    let Some(found) = declared.get(address.value()) else {
        return;
    };
    if found.root == root {
        errors.push(one_spelling(address.value(), &found.handle, address.span()));
        return;
    }
    let id = found.id;
    *chan = RChanRef::Decl(id);
}

fn matcher_literal(
    matcher: &mut RMatcher,
    root: AuthorityRoot,
    declared: &HashMap<String, Declared>,
    errors: &mut Vec<Diagnostic>,
) {
    match matcher.kind.value() {
        MatcherKind::Exact => {}
        // A prefix is written about a family, and the family a declared channel
        // belongs to is not that channel. The three transport kinds name
        // system-minted addresses, which no declaration can hold.
        MatcherKind::Prefix
        | MatcherKind::TopicFilter
        | MatcherKind::Endpoint
        | MatcherKind::Client => return,
    }
    let found = match matcher.val.value() {
        RMatcherVal::Lit(text) => declared.get(text.as_str()),
        RMatcherVal::Chan(_) => None,
    };
    let Some(found) = found else {
        return;
    };
    if found.root == root {
        errors.push(one_spelling(
            match matcher.val.value() {
                RMatcherVal::Lit(text) => text.as_str(),
                RMatcherVal::Chan(_) => unreachable!("a literal was matched above"),
            },
            &found.handle,
            matcher.val.span(),
        ));
        return;
    }
    *matcher.val.value_mut() = RMatcherVal::Chan(found.id);
}

/// A handle used as an identity, with the span of the segment that named it.
fn named_slug(handle: &HandlePath) -> Spanned<String> {
    let span = handle
        .0
        .last()
        .map(|segment| segment.span().clone())
        .unwrap_or_else(Span::unknown);
    Spanned::new(handle.dotted(), span)
}

/// One identity against the charset its family spells identities in.
///
/// A withheld entity never reaches [`check_family`], which protects the
/// collision check from half-resolved identities. The charset question is
/// about this identity alone and is still worth answering, so the emit path
/// asks it directly.
fn check_charset(slug: &Spanned<String>, family: Family, errors: &mut Vec<Diagnostic>) {
    let charset = family.charset();
    let spells_slug = family.spells_slug();
    let label = family.label();
    if !charset.admits(slug.value()) {
        let suggestion = charset.suggest(slug.value());
        let advice = match spells_slug {
            true => format!("state one: `slug = \"{suggestion}\";`"),
            false => format!("rename the {label} `{suggestion}`"),
        };
        errors.push(Diagnostic::at(
            format!(
                "`{}` is not a legal {label} identity ({}); {advice}",
                slug.value(),
                charset.describe(),
            ),
            slug.span().clone(),
        ));
    }
}

/// One family's identities: each legal, and no two the same.
fn check_family<'a>(
    slugs: impl Iterator<Item = &'a Spanned<String>>,
    family: Family,
    errors: &mut Vec<Diagnostic>,
) {
    let label = family.label();
    let mut spanned: Vec<(&str, (), &Span)> = Vec::new();
    for slug in slugs {
        check_charset(slug, family, errors);
        spanned.push((slug.value().as_str(), (), slug.span()));
    }
    check_unique(
        spanned.into_iter(),
        |slug, (), span, (), prior_span| {
            two_site(
                format!("two {label}s resolve to the identity `{slug}`"),
                span.clone(),
                "the other one is here",
                prior_span.clone(),
            )
        },
        errors,
    );
}

#[cfg(test)]
mod tests {
    //! The file scope, reachable only from crate-internal callers.

    use super::*;
    use crate::parse_str;

    /// One source through load-free indexing: the pipeline every unit test
    /// below starts from, `files` included for the emit-level ones.
    fn indexed_files(source: &str) -> (Index, Vec<(String, File)>, Vec<Diagnostic>) {
        let file = parse_str(source, "t.brenn").expect("a parse");
        let files = vec![(ROOT_KEY.to_string(), file)];
        let mut errors = Vec::new();
        let mut index = Index::build(&files, &mut errors);
        index.resolve_constants(&files, &mut errors);
        (index, files, errors)
    }

    fn indexed(source: &str) -> (Index, Vec<Diagnostic>) {
        let (index, _, errors) = indexed_files(source);
        (index, errors)
    }

    /// One source through emission, for a test whose subject is what the
    /// emitter left behind rather than what it reported.
    fn emitted(source: &str) -> (Emitted, Vec<Diagnostic>) {
        let (index, files, mut errors) = indexed_files(source);
        assert!(errors.is_empty(), "{errors:?}");
        let emitted = emit_entities(&index, files, &[], &mut errors);
        (emitted, errors)
    }

    /// A parameter name is opaque to the deferral walk.
    ///
    /// The walk reads an assembly body under the declaring file's scope with
    /// no arguments bound, so without this a body reference headed by a
    /// parameter would resolve to whatever that file holds under the same
    /// spelling — manufacturing a dependency real resolution does not have,
    /// and silently dropping the instantiation when that name has failed. The
    /// arrangement is unreachable through a document (`Index::check_params`
    /// refuses the collision one pass earlier), so the walk is pinned here.
    #[test]
    fn a_parameter_name_is_never_a_wait() {
        let source = concat!(
            "component Sink { abi = processor; requires = []; }\n",
            "new thing: Sink;\n",
            "new wired: Sink { config = thing.messages; }\n",
        );
        let file = parse_str(source, "t.brenn").expect("a parse");
        let value = file
            .instantiations()
            .find(|inst| inst.handle.value() == "wired")
            .and_then(|inst| inst.body.as_ref())
            .map(|body| body.value().attrs.get("config").expect("the attr").clone())
            .expect("the reference");
        let (index, _) = indexed(source);
        let channels = ChannelTable::default();
        let links = LinkTable::default();
        let stamps = StampTable::default();
        let assemblies = AssemblyTable::new();
        let frame = Frame {
            file: 0,
            root: 0,
            prefix: None,
            mount: None,
            params: ParamBindings::new(),
            stamp: None,
        };
        let scope = frame.scope(&index, &channels, &links, &stamps);
        let Value::Ref(path) = value.value() else {
            panic!("a reference");
        };
        let (symbol, ..) = scope.symbol(path, value.span()).expect("the instance");
        let pending = HashSet::from([(symbol.file, symbol.item)]);
        let failed = HashSet::new();
        let waits = Waits {
            index: &index,
            channels: &channels,
            links: &links,
            stamps: &stamps,
            assemblies: &assemblies,
            pending: &pending,
            failed: &failed,
        };
        assert!(
            waits.wait_for(&scope, &value, &[]).is_some(),
            "the reference reaches under a pending instantiation"
        );
        assert!(
            waits.wait_for(&scope, &value, &["thing"]).is_none(),
            "a parameter of that name shadows it"
        );
    }

    /// The shadowing rule reaches the walk through `Waits::of`, not only
    /// `wait_for`.
    ///
    /// `of` walks an assembly body carrying the declaring assembly's parameter
    /// names; passing nothing there would read a body reference headed by a
    /// parameter through the file scope and silently drop the instantiation
    /// when that name has failed. Driven from `of` so the wiring is pinned and
    /// not only the predicate it calls.
    #[test]
    fn an_assembly_body_walk_carries_its_parameter_names() {
        let source = concat!(
            "component Sink { abi = processor; requires = []; }\n",
            "assembly Leaf(chan: Channel) {\n",
            "}\n",
            "assembly Shadowing(thing: String) {\n",
            "    new leaf: Leaf(chan = thing.messages);\n",
            "}\n",
            "assembly Waiting(look: String) {\n",
            "    new leaf: Leaf(chan = thing.messages);\n",
            "}\n",
            "new thing: Sink;\n",
            "new shadowing: Shadowing(thing = \"x\");\n",
            "new waiting: Waiting(look = \"x\");\n",
        );
        let file = parse_str(source, "t.brenn").expect("a parse");
        let modules = vec![file.items.clone()];
        let assemblies = assembly_defs(&modules);
        let (index, _) = indexed(source);
        let channels = ChannelTable::default();
        let links = LinkTable::default();
        let stamps = StampTable::default();
        let frame = Frame {
            file: 0,
            root: 0,
            prefix: None,
            mount: None,
            params: ParamBindings::new(),
            stamp: None,
        };
        let scope = frame.scope(&index, &channels, &links, &stamps);
        // The site of `new thing`, read the way the reference in either body
        // would read it.
        let probe = parse_str("const probe = thing;\n", "p.brenn").expect("a parse");
        let probe = probe.consts().next().expect("one constant").value.clone();
        let Value::Ref(path) = probe.value() else {
            panic!("a reference");
        };
        let (symbol, ..) = scope.symbol(path, probe.span()).expect("the instance");
        let pending = HashSet::from([(symbol.file, symbol.item)]);
        let failed = HashSet::new();
        let waits = Waits {
            index: &index,
            channels: &channels,
            links: &links,
            stamps: &stamps,
            assemblies: &assemblies,
            pending: &pending,
            failed: &failed,
        };
        let instantiation = |handle: &str| {
            file.instantiations()
                .find(|inst| inst.handle.value() == handle)
                .expect("the instantiation")
                .clone()
        };
        assert!(
            waits.of(&instantiation("waiting"), &frame).is_some(),
            "the body reaches under a pending instantiation"
        );
        assert!(
            waits.of(&instantiation("shadowing"), &frame).is_none(),
            "a parameter of that name shadows it"
        );
    }

    /// The value one f-string resolves to under a file's own scope.
    fn interpolated(source: &str, probe: &str) -> Result<String, Diagnostic> {
        let (index, errors) = indexed(source);
        assert!(errors.is_empty(), "{:?}", errors[0].message);
        let file = parse_str(probe, "p.brenn").expect("a parse");
        let constant = file.consts().next().expect("one constant");
        let channels = ChannelTable::default();
        let links = LinkTable::default();
        let stamps = StampTable::default();
        let scope = FileScope::in_file(&index, 0, &channels, &links, &stamps);
        let resolved = resolve_value(&constant.value, &scope)?;
        match resolved.value() {
            RValue::Str(text) => Ok(text.clone()),
            other => panic!("expected a string, found {}", other.kind()),
        }
    }

    #[test]
    fn a_reference_resolves_to_its_constants_value() {
        let text = interpolated(
            "const host = \"example.com\";\n",
            "const probe = f\"https://{host}/hook\";\n",
        )
        .expect("the splice");
        assert_eq!(text, "https://example.com/hook");
    }

    #[test]
    fn a_dotted_reference_indexes_a_table_constant() {
        let text = interpolated(
            "const defaults = { soft_pct = 70, name = \"alice\" };\n",
            "const probe = f\"{defaults.name} at {defaults.soft_pct}%\";\n",
        )
        .expect("both splices");
        assert_eq!(text, "alice at 70%");
    }

    #[test]
    fn a_missing_table_key_names_the_keys_there_are() {
        let error = interpolated(
            "const defaults = { soft_pct = 70 };\n",
            "const probe = f\"{defaults.hard_pct}\";\n",
        )
        .expect_err("no such key");
        assert_eq!(
            error.message,
            "`defaults` has no key `hard_pct`; it has soft_pct"
        );
    }

    #[test]
    fn a_non_value_name_says_what_it_names() {
        let error = interpolated(
            "surface alice_desk {\n    grants = [subscribe];\n}\n",
            "const probe = f\"{alice_desk}\";\n",
        )
        .expect_err("a surface is not a value");
        assert_eq!(
            error.message,
            "`alice_desk` names a surface, which is not a value"
        );
    }

    #[test]
    fn a_kind_that_does_not_splice_is_named() {
        for (source, kind) in [
            ("const ratio = 1.5;\n", "a float"),
            ("const on = true;\n", "a boolean"),
            ("const items = [1, 2];\n", "a list"),
            ("const defaults = { soft_pct = 70 };\n", "a table"),
        ] {
            let name = source
                .split_whitespace()
                .nth(1)
                .expect("the constant's name");
            let error = interpolated(source, &format!("const probe = f\"{{{name}}}\";\n"))
                .expect_err("only a string or an integer splices");
            assert_eq!(
                error.message,
                format!("cannot interpolate {kind}; only a string or an integer splices")
            );
        }
    }

    #[test]
    fn a_dot_segment_on_something_that_is_not_a_table_says_what_it_is() {
        let error = interpolated(
            "const host = \"example.com\";\n",
            "const probe = f\"{host.port}\";\n",
        )
        .expect_err("a string has no fields");
        assert_eq!(
            error.message,
            "`host` is a string, not a table; `.port` names nothing in it"
        );
    }

    #[test]
    fn an_f_string_decodes_its_braces_and_its_escapes() {
        let text = interpolated(
            "const host = \"example.com\";\n",
            "const probe = f\"{{{host}}}\\tdone\\n\";\n",
        )
        .expect("braces, an escape and a splice");
        assert_eq!(text, "{example.com}\tdone\n");
    }

    /// Every withholding site registers the handle it withheld.
    ///
    /// The kinds `check_grants` reads are only some of the kinds an emit path
    /// can withhold; a set holding only those would be a coupling between two
    /// distant passes, true by accident. The webhook arm and the `resolve_named`
    /// kinds are the ones no grant can reach today, so they are pinned here at
    /// the emitter rather than through a document-level diagnostic.
    #[test]
    fn every_withholding_site_registers_its_handle() {
        let source = concat!(
            "webhook push_alice {\n",
            "    mount = nowhere;\n",
            "}\n",
            "repo notes {\n",
            "    remote = nowhere;\n",
            "}\n",
            "mqtt_client bob_hub {\n",
            "    url = nowhere;\n",
            "}\n",
            "mcp_server tools {\n",
            "    command = nowhere;\n",
            "}\n",
        );
        let (emitted, errors) = emitted(source);
        // One refused value per body, and each body's entity is absent from
        // the model rather than merely registered beside it.
        assert_eq!(errors.len(), 4, "{errors:?}");
        assert!(emitted.config.webhooks.is_empty());
        assert!(emitted.config.repos.is_empty());
        assert!(emitted.config.mqtt_clients.is_empty());
        assert!(emitted.config.mcp_servers.is_empty());
        for handle in ["push_alice", "notes", "bob_hub", "tools"] {
            assert_eq!(
                emitted.withheld.handles.get(handle),
                Some(&Grantable::No),
                "{handle}: {:?}",
                emitted.withheld.handles
            );
        }
    }

    /// A document that resolves whole leaves nothing withheld.
    ///
    /// The set says "declared, and not in the model". A handle that reached
    /// the model and stayed in it would make the set mean something weaker,
    /// which is the reading its one consumer relies on.
    #[test]
    fn an_entity_that_reached_the_model_is_not_withheld() {
        let (emitted, errors) = emitted(CLEAN_AGENTS);
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(emitted.config.agents.len(), 2);
        assert!(
            emitted.withheld.handles.is_empty(),
            "{:?}",
            emitted.withheld.handles
        );
    }

    /// And a document where one of the two is refused withholds exactly it.
    #[test]
    fn a_refused_sibling_is_the_only_handle_withheld() {
        let source = CLEAN_AGENTS.replacen("\"sonnet\"", "nowhere", 1);
        let (emitted, errors) = emitted(&source);
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert_eq!(
            emitted.withheld.handles.keys().collect::<Vec<_>>(),
            ["alice_pa"]
        );
    }

    /// A refused mcp server written ahead of a valid one, and an agent naming
    /// `named`.
    fn refused_then_valid(named: &str) -> String {
        format!(
            "mcp_server bad {{\n    command = nowhere;\n}}\n\
             mcp_server good {{\n    command = \"good\";\n}}\n\
             agent Mine() {{\n    name = \"Mine\";\n    mcp_server {named};\n}}\n\
             new alice-pa: Mine();\n"
        )
    }

    /// A refused definition takes no id, so the valid one after it is
    /// position 0 and the reference to it carries that id.
    #[test]
    fn a_reference_past_a_refused_server_carries_its_position() {
        let (emitted, errors) = emitted(&refused_then_valid("good"));
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(errors[0].message.contains("nowhere"), "{errors:?}");
        let servers = &emitted.config.mcp_servers;
        assert_eq!(servers.len(), 1);
        assert_eq!(servers[0].handle.dotted(), "good");
        let [agent] = emitted.config.agents.as_slice() else {
            panic!("one agent: {:?}", emitted.config.agents);
        };
        let [RMcp::Ref { id, .. }] = agent.mcps.as_slice() else {
            panic!("one reference: {:?}", agent.mcps);
        };
        assert_eq!(*id, McpId(0));
    }

    /// An agent naming a withheld server is itself withheld, and the
    /// server's refusal is the only diagnostic.
    #[test]
    fn a_reference_to_a_refused_server_withholds_the_agent() {
        let (emitted, errors) = emitted(&refused_then_valid("bad"));
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(errors[0].message.contains("nowhere"), "{errors:?}");
        assert!(
            emitted.config.agents.is_empty(),
            "{:?}",
            emitted.config.agents
        );
        assert!(
            emitted.withheld.handles.contains_key("alice-pa"),
            "{:?}",
            emitted.withheld.handles
        );
    }

    /// Two agent classes, both instantiated, nothing refused.
    const CLEAN_AGENTS: &str = concat!(
        "agent Assistant() {\n",
        "    slug = \"alice-pa\";\n",
        "    model = \"sonnet\";\n",
        "}\n",
        "\n",
        "agent Helper() {\n",
        "    slug = \"bob-pa\";\n",
        "    model = \"sonnet\";\n",
        "}\n",
        "\n",
        "new alice_pa: Assistant();\n",
        "new bob_pa: Helper();\n",
    );
}
