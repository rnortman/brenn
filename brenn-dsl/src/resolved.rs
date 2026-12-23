//! The resolved model: what a document says once the language is gone.
//!
//! Every type here is the far side of resolution. A [`ResolvedConfig`] carries
//! no references, no f-strings, no undecoded escapes, no classes and no
//! assemblies: references have resolved to the values or the identities they
//! named, strings are concrete, and every class and assembly instantiation has
//! been expanded into the entities it stamps. What survives is what lowering
//! and derivation read.
//!
//! Two things are deliberately unchanged from the parse form:
//!
//! - **The attr vocabularies.** A resolved body is the same `vocabulary!`
//!   struct over a different value type — `SurfaceAttrs<Spanned<RValue>>` where
//!   the parse form is `SurfaceAttrs`. One vocabulary, two phases, so a key
//!   added to an entity cannot be forgotten on this side.
//! - **The spans.** Every value position stays `Spanned`, because the checks
//!   that run after this one — the uuid precedence rules, the ACL family table,
//!   lowering's type checks — all have to cite where something was written, and
//!   by then the parse tree is gone.
//!
//! What this model does *not* assert is as deliberate: pins, ACL statements and
//! grants ride through with their values resolved and their semantics
//! unchecked. Resolution answers "what does this text mean"; whether what it
//! means is legal is the next pass's question.

use std::collections::{BTreeMap, BTreeSet};

use brenn_envelope::fuel::{FuelFigure, FuelFigures};
use brenn_envelope::grants::ComponentGrant;
use fltk_cst_core::Span;
use fltk_serde_core::Spanned;

use crate::model::{
    AgentAttrs, ChannelAttrs, ContextHandoffAttrs, DocComment, InTail, IntOrWord, IoTail,
    McpServerAttrs, MountAttrs, MountTail, MqttClientAttrs, OutTail, RemoteAttrs, RepoAttrs,
    SecsOrForever, SubscribeTail, SurfaceAttrs, WebhookAttrs, Word, WordList,
};

/// A whole configuration, resolved.
///
/// Flat vectors rather than maps: an entity's identity is its handle, two
/// entities may not share one, and the checks that enforce that cite both
/// sites — which wants source order, not a map's.
#[derive(Debug, Default, PartialEq)]
pub struct ResolvedConfig {
    /// Declared channels, post-expansion. A [`ChanId`] indexes this vector.
    pub channels: Vec<RChannel>,
    /// `channel at prefix "…"` blocks: tuning for a system-minted family, with
    /// no handle and nothing to reference.
    pub tunings: Vec<RTuning>,
    /// Declared links, post-expansion. A [`LinkId`] indexes this vector.
    pub links: Vec<RLink>,
    /// Every `uuid_pins` entry, concatenated across files. Duplicate and unused
    /// pins are derivation's to refuse: the precedence rules it needs are not
    /// here.
    pub uuid_pins: Vec<RPin>,
    pub surfaces: Vec<RSurface>,
    /// What each merged contribution was: the slug it landed on and the stamp
    /// the block was expanded inside. The record the merge leaves behind, which
    /// is what tells a ceiling that a stamp places on a surface.
    pub contributions: Vec<RContribution>,
    /// Top-level component instances.
    pub consumers: Vec<RConsumer>,
    pub agents: Vec<RAgent>,
    pub remotes: Vec<RRemote>,
    /// Bare principals: authority declared to be delegated from. Compile-time
    /// only — nothing lowers one, because a principal has no runtime body.
    pub principals: Vec<RPrincipal>,
    /// Every principal an instantiation handed in as a `Principal` argument,
    /// sorted by handle. A parameter is legal only as the target of `under`, so
    /// an argument a class *uses* arrives as some stamp's own `under` — this is
    /// the record of the handing itself, which is what tells a principal whose
    /// parameter was dropped from one that was delegated to nothing at all.
    /// Compile-time only, as [`RPrincipal`] is.
    pub handed_principals: Vec<HandlePath>,
    /// Every assembly stamp the document records: the packaged boundary, and
    /// every stamp that wrote a ceiling. A [`StampId`] indexes this vector.
    /// Compile-time only, as [`RPrincipal`] is.
    pub stamps: Vec<RStamp>,
    pub webhooks: Vec<RWebhook>,
    pub repos: Vec<RNamed<RepoAttrs<RVal>>>,
    pub mqtt_clients: Vec<RNamed<MqttClientAttrs<RVal>>>,
    /// Top-level `mcp_server` definitions only; an agent's inline ones ride on
    /// the agent. An [`McpId`] indexes this vector.
    pub mcp_servers: Vec<RNamed<McpServerAttrs<RVal>>>,
    /// Declared mounts. Only a mounts document carries any: the resolver
    /// refuses a `mount` written in a deployment document, and a mounts
    /// document is the only thing that admits one.
    pub mounts: Vec<RMount>,
    pub grants: Vec<RGrant>,
    /// The server's own configuration sections, typed by their kindword.
    pub sections: Vec<RSection>,
}

/// A resolved value in a position that carries one.
///
/// The whole reason the vocabularies are generic: this is what `V` is on this
/// side of resolution.
pub type RVal = Spanned<RValue>;

/// Converts a vocabulary field to an [`RVal`] for key/value listings.
///
/// A value field is already an [`RVal`] and crosses as itself; a
/// token-context field was projected at parse time and never resolved, so it
/// renders as the text that was written.
pub trait IntoRVal {
    fn into_rval(self) -> RVal;
}

impl IntoRVal for RVal {
    fn into_rval(self) -> RVal {
        self
    }
}

impl IntoRVal for Word {
    fn into_rval(self) -> RVal {
        let span = self.name.span().clone();
        Spanned::new(RValue::Str(self.name.into_value()), span)
    }
}

impl IntoRVal for WordList {
    fn into_rval(self) -> RVal {
        // A list carries no span of its own; the first word's is the nearest
        // true position, and an empty list has none to offer.
        let span = self
            .words
            .first()
            .map_or_else(Span::unknown, |word| word.name.span().clone());
        let words = self.words.into_iter().map(Word::into_rval).collect();
        Spanned::new(RValue::List(words), span)
    }
}

impl IntoRVal for IntOrWord {
    fn into_rval(self) -> RVal {
        match self {
            IntOrWord::Int(count) => {
                let span = count.span().clone();
                Spanned::new(RValue::Int(*count.value()), span)
            }
            IntOrWord::Name { path, span } => Spanned::new(RValue::Str(path.spelling()), span),
        }
    }
}

impl IntoRVal for SecsOrForever {
    fn into_rval(self) -> RVal {
        match self {
            SecsOrForever::Secs(count) => {
                let span = count.span().clone();
                Spanned::new(RValue::Int(*count.value()), span)
            }
            SecsOrForever::Forever(span) => {
                Spanned::new(RValue::Str(crate::model::FOREVER.to_string()), span)
            }
        }
    }
}

/// A value with the language removed.
///
/// Gone relative to `model::Value`: a reference (resolved to its referent's
/// value, or to the identity of the channel or entity it named), an f-string
/// (interpolated), a raw string and an escaped one (both decoded). What is left
/// is data.
#[derive(Debug, Clone, PartialEq)]
pub enum RValue {
    Str(String),
    Int(i64),
    Flt(f64),
    Bool(bool),
    List(Vec<RVal>),
    /// Source order preserved: a diagnostic citing two entries cites them in
    /// the order they were written.
    Table(Vec<(String, RVal)>),
    Matcher(RMatcher),
    /// A channel, where a tail key names one the way a binding names its
    /// target.
    Chan(RChanRef),
}

impl RValue {
    /// What this is, for a diagnostic that has to say what it found.
    pub fn kind(&self) -> &'static str {
        match self {
            RValue::Str(_) => "a string",
            RValue::Int(_) => "an integer",
            RValue::Flt(_) => "a float",
            RValue::Bool(_) => "a boolean",
            RValue::List(_) => "a list",
            RValue::Table(_) => "a table",
            RValue::Matcher(_) => "a matcher",
            RValue::Chan(_) => "a channel",
        }
    }
}

/// The string a scalar attr's value holds, or the refusal that it is not one.
///
/// The one home for the value-shape refusal on an attr whose whole content is
/// text — a slug, a document type — so every such attr says the same thing about
/// a list or a matcher written where a string belongs. `what` names the thing in
/// the author's words, article included: `a slug`, `a document type`.
pub fn str_value<'a>(value: &'a RVal, what: &str) -> Result<&'a str, crate::diag::Diagnostic> {
    match value.value() {
        RValue::Str(text) => Ok(text),
        other => Err(crate::diag::Diagnostic::at(
            format!("{what} is a string; this is {}", other.kind()),
            value.span().clone(),
        )),
    }
}

/// A `fuel` table, as a class, a consumer, a principal or a stamp writes it.
///
/// The figures are the written ones. What they amount to is
/// [`RFuel::effective`]'s answer, and every comparison of two tables is over
/// that.
#[derive(Debug, Clone, PartialEq)]
pub struct RFuel {
    pub figures: BTreeMap<FuelFigure, Spanned<u64>>,
    /// Where the table is written.
    pub span: Span,
}

impl RFuel {
    /// What a table amounts to, or what no table does: the standard on every
    /// figure not written.
    pub fn effective(table: Option<&RFuel>) -> FuelFigures {
        FuelFigures::effective(|figure| Some(*table?.figures.get(&figure)?.value()))
    }
}

/// `prefix "brenn:alice-desk."`, resolved.
#[derive(Debug, Clone, PartialEq)]
pub struct RMatcher {
    pub kind: Spanned<MatcherKind>,
    pub val: Spanned<RMatcherVal>,
    pub tail: Vec<(String, RVal)>,
}

/// What a matcher matches: one address, every address under a prefix, or one of
/// the shapes a transport-specific family keys on.
///
/// Closed vocabulary; the grammar admits any word here and the resolver refuses
/// the ones that spell no kind. The three transport kinds are spelled exactly as
/// the fields they land in are named, so a matcher and the entry it becomes read
/// the same. Which kinds a scheme admits is derivation's table, not this one's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatcherKind {
    /// Names exactly one address.
    Exact,
    /// Names the family under an address prefix.
    Prefix,
    /// An MQTT topic filter, scoped to one client: `mqtt:<client>:<filter>`.
    TopicFilter,
    /// A webhook endpoint: `webhook:<slug>`.
    Endpoint,
    /// An MQTT client alone: `mqtt:<client>`. No family admits it; on the
    /// publish plane it is refused with the `topic_filter` entry to write.
    Client,
}

impl MatcherKind {
    /// Every kind, in the order a diagnostic lists them.
    pub const ALL: [MatcherKind; 5] = [
        Self::Exact,
        Self::Prefix,
        Self::TopicFilter,
        Self::Endpoint,
        Self::Client,
    ];

    /// The kind a word spells, or `None` when it spells none.
    pub fn parse(word: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.as_str() == word)
    }

    /// The word this kind is written with.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Exact => "exact",
            Self::Prefix => "prefix",
            Self::TopicFilter => "topic_filter",
            Self::Endpoint => "endpoint",
            Self::Client => "client",
        }
    }
}

/// The scheme vocabulary of the language: which channel schemes a `.brenn`
/// document can spell, and the questions the passes ask of one.
///
/// The invariant the rest of the crate rests on: [`scheme::split_spellable`] is
/// the crate's only entry into scheme classification, so a
/// `ChannelScheme::PwaPush` never reaches a pass and the `PwaPush` arms of the
/// matches that classify a spelled address are unreachable. A pass that reaches
/// `ChannelScheme::split` directly breaks it.
pub mod scheme {
    use brenn_envelope::ChannelScheme;

    /// The channel schemes a `.brenn` document can spell, in the order a diagnostic
    /// lists them.
    ///
    /// `pwa_push:` is deliberately absent: it is a runtime-internal egress target
    /// with no spelling in this language.
    pub const SPELLABLE_SCHEMES: [ChannelScheme; 5] = [
        ChannelScheme::Brenn,
        ChannelScheme::Ephemeral,
        ChannelScheme::Local,
        ChannelScheme::Webhook,
        ChannelScheme::Mqtt,
    ];

    /// The scheme an address leads with and what follows it, restricted to the
    /// schemes this language spells.
    ///
    /// `None` where the address names none of them: `brenn:` is never implied, in
    /// this language or in a `.brenn` address, and `pwa_push:` is not spellable.
    /// The crate's only entry into scheme classification — a bare
    /// `ChannelScheme::split` here would admit `pwa_push:`, and every match on the
    /// result would then be reachable with a variant the language cannot write.
    pub fn split_spellable(address: &str) -> Option<(ChannelScheme, &str)> {
        SPELLABLE_SCHEMES.into_iter().find_map(|scheme| {
            address
                .strip_prefix(scheme.prefix())
                .map(|rest| (scheme, rest))
        })
    }

    /// Is a channel under this scheme disk-backed — and so carrying an identity the
    /// configuration states rather than one derived at runtime?
    ///
    /// Not `ChannelScheme::capabilities().durable`, which is also true for the
    /// ingress transports: those persist their rows, but their identity comes from
    /// the transport and never from a configuration.
    pub fn config_identified(scheme: ChannelScheme) -> bool {
        scheme == ChannelScheme::Brenn
    }

    /// Every spellable prefix, as a diagnostic lists them: `brenn:, ephemeral:, …`.
    pub fn spellable_list() -> String {
        SPELLABLE_SCHEMES.map(ChannelScheme::prefix).join(", ")
    }

    /// Every spellable prefix quoted, as a diagnostic that expects one of them
    /// lists them: ``​`brenn:`, `ephemeral:`, … or `mqtt:` ``.
    pub fn spellable_quoted_list() -> String {
        crate::diag::or_list(SPELLABLE_SCHEMES.map(ChannelScheme::prefix))
    }
}

/// A matcher's payload: a concrete address, or the channel it named.
#[derive(Debug, Clone, PartialEq)]
pub enum RMatcherVal {
    Lit(String),
    /// An `exact` matcher written against a declared channel.
    Chan(ChanId),
}

/// A declared channel, by position in [`ResolvedConfig::channels`].
///
/// An index rather than an address string, so that nothing downstream
/// re-matches a channel by re-parsing text someone else already resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ChanId(pub usize);

/// A top-level mcp server, by position in [`ResolvedConfig::mcp_servers`].
///
/// The same index discipline as [`ChanId`]: an agent's reference to one is
/// resolved once, in the scope that bound it, and nothing downstream
/// re-matches it by name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct McpId(pub usize);

/// A declared link, by position in [`ResolvedConfig::links`].
///
/// The same index discipline as [`ChanId`], and for the same reason: a link has
/// no address at all, so an index is the only thing that names one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct LinkId(pub usize);

/// A recorded assembly stamp, by position in [`ResolvedConfig::stamps`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StampId(pub usize);

/// An entity's identity after expansion: `alice_desk.messages_p1`.
///
/// The full path, not the leaf, because two instantiations of one assembly
/// stamp the same leaf names and are not the same entities.
#[derive(Debug, Clone, PartialEq)]
pub struct HandlePath(pub Vec<Spanned<String>>);

impl HandlePath {
    /// The path as it is written and as it defaults into a wire spelling.
    pub fn dotted(&self) -> String {
        self.0
            .iter()
            .map(|segment| segment.value().as_str())
            .collect::<Vec<_>>()
            .join(".")
    }

    /// This path with one more segment under it.
    pub fn child(&self, segment: Spanned<String>) -> HandlePath {
        let mut segments = self.0.clone();
        segments.push(segment);
        HandlePath(segments)
    }

    /// The handle a name written under `prefix` is stamped with: the leaf on
    /// its own where nothing encloses it. The single answer to "what handle
    /// does a name written here get".
    pub fn stamp(prefix: Option<&HandlePath>, name: Spanned<String>) -> HandlePath {
        match prefix {
            Some(prefix) => prefix.child(name),
            None => HandlePath(vec![name]),
        }
    }
}

/// `channel messages_p1 at "brenn:alice-desk.in.p1.messages" { … }`.
#[derive(Debug, PartialEq)]
pub struct RChannel {
    pub handle: HandlePath,
    /// The recorded stamp this channel was expanded inside, or `None` for one
    /// written in deployer text.
    pub stamp: Option<StampId>,
    /// Concrete and scheme-qualified. What follows the scheme is the runtime's
    /// to validate.
    pub address: Spanned<String>,
    pub attrs: ChannelAttrs<RVal>,
    pub doc: Option<DocComment>,
}

/// `link telemetry;` — an anonymous channel the ports bound to it bring into
/// existence.
///
/// It has no address, and it never gets one here: which scheme it lands on and
/// which name it takes are decided at boot from where its endpoints live. What
/// is resolved is the identity — the stamped handle — and the doc comment that
/// becomes the placed channel's directory description.
#[derive(Debug, PartialEq)]
pub struct RLink {
    pub handle: HandlePath,
    pub doc: Option<DocComment>,
    /// Where the declaration was written, for a refusal about the link itself.
    pub span: Span,
}

/// `channel at prefix "mqtt:broker:alice/" { … }` — depth tuning for a family
/// nothing declares. Not an identity, so not part of the address uniqueness set.
#[derive(Debug, PartialEq)]
pub struct RTuning {
    pub address: Spanned<String>,
    /// Whether `prefix` was written: a whole address tunes one channel, a
    /// prefix tunes the family under it.
    pub is_prefix: bool,
    pub attrs: ChannelAttrs<RVal>,
    pub doc: Option<DocComment>,
}

/// One hand-minted uuid, keyed by the address it belongs to.
#[derive(Debug, PartialEq)]
pub struct RPin {
    pub address: Spanned<String>,
    pub uuid: Spanned<String>,
    /// The mount stamp whose `config/` tree writes this pin, or `None` for one
    /// the deployment writes. A pin re-identifies a channel, which is the
    /// declaring text's to do, so this is compared with the declaration's own
    /// authority root.
    pub origin: Option<StampId>,
}

/// A surface and everything written inside it.
#[derive(Debug, PartialEq)]
pub struct RSurface {
    pub handle: HandlePath,
    /// The recorded stamp this surface was expanded inside.
    pub stamp: Option<StampId>,
    /// The wire spelling: the `slug` attr where one was written, else the
    /// handle's dotted path.
    pub slug: Spanned<String>,
    pub attrs: SurfaceAttrs<RVal>,
    pub acls: Vec<RAcl>,
    pub components: Vec<RComponentInst>,
    pub doc: Option<DocComment>,
}

/// An `extend surface` block: components bound for a surface named by slug.
///
/// Emission-time only. The merge lands its components on the surface its slug
/// names and keeps nothing but an [`RContribution`], because a surface is one
/// thing however many blocks wrote it and every pass after the merge reads
/// [`RSurface::components`].
#[derive(Debug, PartialEq)]
pub struct RSurfaceExt {
    /// The surface these components land on. Its span is the block's head, and
    /// the site every refusal about the block cites.
    pub slug: Spanned<String>,
    /// The recorded stamp this block was expanded inside.
    pub stamp: Option<StampId>,
    pub components: Vec<RComponentInst>,
    pub doc: Option<DocComment>,
}

/// One merged contribution: which surface it landed on, and whose it was.
#[derive(Debug, PartialEq)]
pub struct RContribution {
    pub slug: Spanned<String>,
    pub stamp: Option<StampId>,
}

/// One `call` port wired to one peer's `sync` port.
///
/// The target is resolved to the peer's own name at its placement — a surface
/// instance's handle, a consumer's slug — because that is what a host looks a
/// call target up by. Both ends are known to be a declared port of the right
/// class before this is built.
#[derive(Debug, Clone, PartialEq)]
pub struct RCall {
    /// The `call` port of the instance that holds this binding.
    pub port: Spanned<String>,
    /// The peer: what the document wrote until the document-wide call check
    /// resolves it, and the name a host looks the peer up by after — a surface
    /// instance's handle, or a top-level consumer's slug.
    pub target: Spanned<String>,
    /// The handles the reference may name, the caller's own body first, each
    /// already in the authority root's namespace.
    ///
    /// A peer is named the way a channel is: what the enclosing body stamped
    /// before what the authority root's top level holds. So a consumer an
    /// assembly stamped reaches one written beside the assembly, and a consumer
    /// at the top level reaches one an assembly stamped by the handle it
    /// stamped it under. A fragment's candidates all lead with its mount, which
    /// is what keeps a mounted document's calls inside its own namespace.
    ///
    /// Emptied once the check has picked one and rewritten `target`.
    pub candidates: Vec<String>,
    /// The `sync` port of the peer that answers.
    pub target_port: Spanned<String>,
}

/// A component instance inside a surface.
#[derive(Debug, PartialEq)]
pub struct RComponentInst {
    /// The `new` handle, which is the runtime's instance name.
    pub instance: Spanned<String>,
    /// The recorded stamp the block that placed this component was expanded
    /// inside — the surface's for a body instance, the contribution's
    /// otherwise.
    pub stamp: Option<StampId>,
    pub class: ClassRef,
    /// The parked window, in the count-or-word form a depth is written in.
    /// Projected out of the value walk and resolved by the depth resolver, so a
    /// name here already holds the count it named; it rides beside the other
    /// keys rather than among them because it is not an `RVal`.
    pub parked_batch_depth: Option<IntOrWord>,
    /// The capabilities the operator gave this instance. A token context, like
    /// the depth above, so it rides beside the other keys rather than among
    /// them. Same field and same spellings as [`RConsumer::grants`]: what a
    /// component is given does not depend on where it is placed.
    pub grants: Option<RWordList>,
    pub attrs: Vec<(String, RVal)>,
    /// The authority this instance states for itself, which contains it within
    /// its surface. The surface's own statements are what the backend admits
    /// over the wire; neither substitutes for the other.
    pub acls: Vec<RAcl>,
    pub bindings: Vec<RBinding>,
    /// The `call` bindings it holds: each one port of this instance wired to a
    /// peer in the same surface.
    pub calls: Vec<RCall>,
    /// The `tool` statements it holds. Always empty on a surface: the surface
    /// host links no tools interface, and the statement is refused there.
    pub tools: Vec<RToolGrant>,
}

/// A top-level component instance: a consumer, with an identity and authority
/// of its own.
#[derive(Debug, PartialEq)]
pub struct RConsumer {
    pub handle: HandlePath,
    /// The recorded stamp this consumer was expanded inside.
    pub stamp: Option<StampId>,
    pub slug: Spanned<String>,
    pub class: ClassRef,
    /// The transport rights the operator stated. A token context, so it is
    /// projected rather than resolved, and it rides beside the other keys
    /// rather than among them.
    pub grants: Option<RWordList>,
    /// The fuel the operator grants, or `None` for the standard.
    pub fuel: Option<RFuel>,
    pub attrs: Vec<(String, RVal)>,
    pub acls: Vec<RAcl>,
    pub bindings: Vec<RBinding>,
    /// The `call` bindings it holds: each one port of this consumer wired to
    /// another top-level consumer.
    pub calls: Vec<RCall>,
    /// The `tool` statements it holds, which its `tools` grant consents to.
    pub tools: Vec<RToolGrant>,
    pub doc: Option<DocComment>,
}

/// The artifact shapes a component class may declare.
///
/// One shape, and the enum stays because the word is authored vocabulary: a
/// component-model artifact, hosted on the backend or inside a surface. A second
/// shape would join here and at every match on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Abi {
    /// Loaded from an artifact and run wherever its capabilities are legal.
    Processor,
}

impl Abi {
    /// Every abi a class may declare.
    pub const ALL: [Abi; 1] = [Abi::Processor];

    /// The word this abi is written with.
    pub fn as_str(self) -> &'static str {
        match self {
            Abi::Processor => "processor",
        }
    }

    /// The abi a word names, or nothing where it names none.
    pub fn parse(word: &str) -> Option<Abi> {
        Abi::ALL.into_iter().find(|abi| abi.as_str() == word)
    }
}

/// What an instance's class says about it, carried so the class graph does not
/// have to outlive expansion.
#[derive(Debug, Clone, PartialEq)]
pub struct ClassRef {
    pub name: Spanned<String>,
    /// Which artifact shape, and with it where an instance may be placed.
    pub abi: Spanned<Abi>,
    /// The capabilities an instance of this class cannot run without, in the
    /// vocabulary its `grants` list is written in. Variants rather than words:
    /// the resolver decides what each word spells once, so a rule keyed on one
    /// of these cannot go on compiling once a word is renamed. Empty is a
    /// statement — the class needs nothing.
    pub requires: Vec<Spanned<ComponentGrant>>,
    /// The capabilities it can use and runs without. Disjoint from `requires`.
    pub optional: Vec<Spanned<ComponentGrant>>,
    /// The least fuel a consumer of this class may be granted, or `None` where
    /// the standard is enough. A surface meters no fuel, so nothing is asked of
    /// a placed instance.
    pub fuel: Option<RFuel>,
    pub ports: Vec<RPort>,
    /// Lowercase hex SHA-256 of the file this class was declared in — the
    /// identity a deployment's spec copy is bound to the shipped artifact by.
    /// Never empty: class resolution refuses a file with no hash.
    pub spec_sha256: String,
    /// The packaged module the class was declared in, or `None` for a class
    /// declared somewhere in the configuration tree.
    ///
    /// The declaring file's module, not the importing one: a class reached
    /// through an assembly in another module still names the module that
    /// declares it, which is the one whose component the host installs.
    pub package: Option<String>,
    /// The registry tools the class answers calls to, in declaration order.
    /// Empty exactly when the class does not require `provides`.
    pub provides: Vec<RProvidedTool>,
}

/// One `provide` statement, resolved: a registry tool a class answers calls to.
#[derive(Debug, Clone, PartialEq)]
pub struct RProvidedTool {
    /// The tool's canonical, kebab-case name: its registry key and grant name.
    pub name: Spanned<String>,
    /// The bare MCP suffix, `[A-Z][A-Za-z0-9]*`, as written. The server prefix
    /// is the registry's to add.
    pub mcp_name: Spanned<String>,
    pub description: String,
    /// The tool's argument schema: a JSON object.
    pub input_schema: serde_json::Value,
    /// How many calls to this tool may be outstanding at once; at least one.
    pub max_concurrency: u32,
    /// Whether an LLM call the grant permits skips user approval.
    pub auto_approve: bool,
    /// Whether a call may hand the tool attachments.
    pub accepts_attachments: bool,
}

impl ClassRef {
    /// Every port name this class declares outbound — its `out` ports and both
    /// halves of its `io` ports — sorted and duplicate-free: the vocabulary the
    /// hosts refuse a publish or a deferred op outside of.
    pub fn outbound_ports(&self) -> Vec<String> {
        self.ports_where(PortDir::outbound)
    }

    /// Every port name this class declares `sync`, sorted and duplicate-free.
    ///
    /// The caller-facing half of the contract [`ClassRef::outbound_ports`]
    /// holds for publishes: a host refuses a sync call on a name outside this
    /// set, because a name the specification never declared is a name the
    /// artifact it is hash-bound to cannot read.
    pub fn sync_ports(&self) -> Vec<String> {
        self.ports_where(PortDir::sync)
    }

    /// Every port name this class declares `call`, sorted and duplicate-free.
    ///
    /// The vocabulary a guest's `calls.call` is held to: a name in it that the
    /// document wired reaches its peer, a name in it the document left unbound
    /// is answered `unwired`, and a name outside it traps the activation.
    pub fn call_ports(&self) -> Vec<String> {
        self.ports_where(PortDir::call)
    }

    /// Every outbound port that declares parameters, by name, with the names
    /// it declares. A port that declares none is absent.
    ///
    /// The host holds every publish on a port to exactly this set: a publish
    /// naming another set, or giving none on a port that declares some,
    /// contradicts the specification and traps the activation.
    pub fn port_parameters(&self) -> BTreeMap<String, BTreeSet<String>> {
        self.ports
            .iter()
            .filter(|port| PortDir::outbound(port.dir) && !port.params.is_empty())
            .map(|port| {
                (
                    port.name.value().clone(),
                    port.params
                        .iter()
                        .map(|param| param.value().clone())
                        .collect(),
                )
            })
            .collect()
    }

    /// Every port the class declares `on mqtt`, by name.
    ///
    /// The host holds the publish that states MQTT options, and the query of
    /// the port's outcome destination, to exactly this set: either on any other
    /// name contradicts the specification and traps the activation.
    pub fn mqtt_typed_ports(&self) -> BTreeSet<String> {
        self.ports
            .iter()
            .filter(|port| port.on_mqtt.is_some())
            .map(|port| port.name.value().clone())
            .collect()
    }

    /// The names of every port whose direction `admits`, sorted and
    /// duplicate-free.
    fn ports_where(&self, admits: fn(PortDir) -> bool) -> Vec<String> {
        let mut names: Vec<String> = self
            .ports
            .iter()
            .filter(|port| admits(port.dir))
            .map(|port| port.name.value().clone())
            .collect();
        names.sort();
        // The resolver refuses a class declaring one name twice, so this
        // removes nothing; it holds the duplicate-free half of the contract at
        // the seam that states it.
        names.dedup();
        names
    }
}

/// One port a class declares.
#[derive(Debug, Clone, PartialEq)]
pub struct RPort {
    pub name: Spanned<String>,
    pub dir: PortDir,
    /// Whether the class permits an instance to leave this port unwired.
    pub optional: bool,
    /// Document type constraint for this port's binding. When set, the bound
    /// channel and all other doctyped ports on the same address must agree.
    /// `None` binds to any channel regardless of doctype.
    pub doctype: Option<Spanned<String>>,
    /// The parameters a publish on this port supplies, in declaration order;
    /// empty when the port declares none. Only an `out` or `io` port has any.
    pub params: Vec<Spanned<String>>,
    /// Where the class declares the port `on mqtt`, at the clause; `None` for a
    /// generic port. Only an `out` port is typed, and MQTT is the one transport
    /// a port is typed to.
    pub on_mqtt: Option<Span>,
}

/// Which way a port faces. The resolved counterpart of the model's, with the
/// three directions spelled the way a binding spells them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PortDir {
    In,
    Out,
    // TODO(retained-state-port-attribute): a retained-state port is an `io`
    // port whose depths are dictated by the guest helper that reads it, not by
    // the operator, and every document transcribes them by hand today. The
    // marker that would fix it is declared here, on the direction.
    Io,
    /// Answers a sync call. Bound to no channel and tuned by nothing: a sync
    /// port's window is the one request the call mints, so it has no depth, no
    /// noise rung, no doctype and no `optional`. Who may call it is decided by
    /// the host on one side and, for a peer's `call`, by the document.
    Sync,
    /// Asks a peer and reads the reply inline. The other end of a [`PortDir::Sync`]
    /// port, and tuned by nothing for the same reason. Wired by a `call`
    /// binding to exactly one peer's sync port, or left unbound, which the
    /// import answers `unwired`.
    Call,
}

impl PortDir {
    /// The word a document writes for this direction.
    pub fn as_str(self) -> &'static str {
        match self {
            PortDir::In => "in",
            PortDir::Out => "out",
            PortDir::Io => "io",
            PortDir::Sync => "sync",
            PortDir::Call => "call",
        }
    }

    /// The one statement of what each direction admits at runtime. A reader
    /// asking what a direction admits answers the four predicates below rather
    /// than matching on it, so a new direction fails to compile here rather
    /// than landing in no vocabulary. Questions about the word itself — its
    /// spelling, or equality with the direction a binding wrote — match for
    /// themselves.
    const fn admits(self) -> Admits {
        match self {
            PortDir::In => Admits {
                inbound: true,
                outbound: false,
                sync: false,
                call: false,
            },
            PortDir::Out => Admits {
                inbound: false,
                outbound: true,
                sync: false,
                call: false,
            },
            PortDir::Io => Admits {
                inbound: true,
                outbound: true,
                sync: false,
                call: false,
            },
            PortDir::Sync => Admits {
                inbound: false,
                outbound: false,
                sync: true,
                call: false,
            },
            PortDir::Call => Admits {
                inbound: false,
                outbound: false,
                sync: false,
                call: true,
            },
        }
    }

    /// An activation may window this port: `in` and both halves of `io`.
    pub fn inbound(self) -> bool {
        self.admits().inbound
    }

    /// A publish or a deferred op may name this port: `out` and both halves of
    /// `io`.
    pub fn outbound(self) -> bool {
        self.admits().outbound
    }

    /// A sync call may name this port, and a `dom.listen` may cause one on it.
    pub fn sync(self) -> bool {
        self.admits().sync
    }

    /// The guest may call out on this port.
    pub fn call(self) -> bool {
        self.admits().call
    }
}

/// What one direction admits at runtime, as the hosts refuse against it.
#[derive(Clone, Copy)]
struct Admits {
    inbound: bool,
    outbound: bool,
    sync: bool,
    call: bool,
}

/// A port connected to a channel, or a free io port tuned in place.
#[derive(Debug, PartialEq)]
pub struct RBinding {
    pub port: Spanned<String>,
    /// `None` on a free io port: the port is tuned and connects nothing.
    pub chan: Option<RChanRef>,
    /// The tail, in the vocabulary the direction admits. The direction is
    /// which variant this is: carrying a `PortDir` beside it would say the
    /// same thing twice, and the two could disagree.
    pub tail: RTail,
}

impl RBinding {
    /// Which way the port faces.
    pub fn dir(&self) -> PortDir {
        match &self.tail {
            RTail::In(_) => PortDir::In,
            RTail::Out(_) => PortDir::Out,
            RTail::Io(_) => PortDir::Io,
        }
    }
}

/// A binding's tail, in the vocabulary its direction admits.
#[derive(Debug, PartialEq)]
pub enum RTail {
    /// Boxed, as every tail is: the three differ by hundreds of bytes.
    In(Box<InTail<RVal>>),
    Out(Box<OutTail<RVal>>),
    /// Boxed: the union of the two directions, and so the largest of the three.
    Io(Box<IoTail<RVal>>),
}

/// What a binding, subscription or matcher names.
#[derive(Debug, Clone, PartialEq)]
pub enum RChanRef {
    /// A declared channel.
    Decl(ChanId),
    /// A literal address where no declaration exists — a `local:` plane, a
    /// system-minted `webhook:` or `mqtt:` channel.
    Addr(Spanned<String>),
    /// A declared link. Anonymous: there is no address to compare, and the
    /// authority its endpoints need is injected at boot rather than derived.
    Link(LinkId),
}

/// An expanded agent instantiation.
#[derive(Debug, PartialEq)]
pub struct RAgent {
    pub handle: HandlePath,
    /// The recorded stamp this agent was expanded inside.
    pub stamp: Option<StampId>,
    pub slug: Spanned<String>,
    /// The class it came from. Classes are gone after expansion; this is what a
    /// later diagnostic cites when it has to say where an agent came from.
    pub class: Spanned<String>,
    pub attrs: AgentAttrs<RVal>,
    pub mounts: Vec<RRepoMount>,
    pub mcps: Vec<RMcp>,
    pub subs: Vec<RSubscribe>,
    pub acls: Vec<RAcl>,
    /// `start_hooks` and its siblings, typed by their kindword.
    pub hooks: Vec<RHooks>,
    pub context_handoff: Option<RContextHandoff>,
    /// The `attachment_target` blocks, in declaration order — the config field
    /// is a list.
    pub attachment_targets: Vec<RAttachmentTarget>,
    /// The `integration_config` blocks, in declaration order. Each block's name
    /// is an integration name and its open body is that integration's override
    /// tree; the config field is a map, and resolution has already refused two
    /// blocks under one name.
    pub integration_configs: Vec<RSection>,
    /// The `tool` statements it holds. An app's tool authority is the grant
    /// itself, so there is no second word coupled to this list.
    pub tools: Vec<RToolGrant>,
    pub doc: Option<DocComment>,
}

/// `mount ws { working_dir = true; }` — the repo resolved to its handle.
///
/// An agent's repo mount, distinct from [`RMount`], which is a declared mount
/// of installed trees.
#[derive(Debug, PartialEq)]
pub struct RRepoMount {
    pub repo: HandlePath,
    pub repo_span: Spanned<String>,
    pub tail: MountTail<RVal>,
}

/// What an agent says about an mcp server: a top-level definition it names, or
/// one defined in its own body.
#[derive(Debug, PartialEq)]
pub enum RMcp {
    /// `mcp_server graf;` — the top-level definition it named.
    Ref {
        id: McpId,
        /// Where the reference was written. The id holds no position, and a
        /// later refusal about this entry — two entries under one key — can
        /// point at nothing else.
        span: Span,
    },
    /// `mcp_server pfin { … }` — scoped to this agent, which is what lets its
    /// body name the class's parameters.
    Inline(Box<RNamed<McpServerAttrs<RVal>>>),
}

/// `subscribe alice_cmd { push_depth = 1000; }`.
#[derive(Debug, PartialEq)]
pub struct RSubscribe {
    pub chan: RChanRef,
    /// Where the channel was named. A [`RChanRef::Decl`] holds an index and no
    /// position, and a statement is the only thing a later refusal about this
    /// subscription can point at.
    pub span: Span,
    /// Every key is a projection, so the tail is the same type here as it was
    /// at parse.
    pub tail: SubscribeTail,
}

/// A `remote`, with its authority carried and unchecked.
#[derive(Debug, PartialEq)]
pub struct RRemote {
    pub handle: HandlePath,
    pub slug: Spanned<String>,
    pub attrs: RemoteAttrs<RVal>,
    pub acls: Vec<RAcl>,
    pub doc: Option<DocComment>,
}

/// A bare principal: a declared bundle of authority with no running body.
///
/// Four axes, each written or inherited: the `grants` words, the surfaces its
/// `surfaces` line names, the `fuel` any one instance may be granted, and the
/// reach its `acl` lines state. What it comes to, and that it holds no more than
/// the principal it is under, is derivation's — this side carries the text.
#[derive(Debug, PartialEq)]
pub struct RPrincipal {
    pub handle: HandlePath,
    /// The principal this one is `under`, or `None` for one under the operator,
    /// whose authority cannot be inherited. A principal declared in a mount's
    /// config with no `under` carries the mount's ceiling here: a fragment's
    /// chains bottom out at the ceiling the operator wrote, never at the
    /// operator.
    pub parent: Option<HandlePath>,
    /// The mount stamp whose `config/` tree declares this principal, or `None`
    /// for one the deployment declares. What tells a ceiling the mounts
    /// document names apart from a name a fragment minted.
    pub origin: Option<StampId>,
    /// The words it writes, or `None` where it writes no `grants` line and
    /// inherits the axis.
    pub grants: Option<RWordList>,
    /// The surfaces it may place components on, or `None` where it writes no
    /// `surfaces` line and inherits the axis. Each entry is a slug.
    pub surfaces: Option<Vec<Spanned<String>>>,
    /// The most fuel one instance under it may be granted, or `None` where it
    /// writes no `fuel` line and inherits the axis. An empty table is the
    /// standard on every figure.
    pub fuel: Option<RFuel>,
    pub acls: Vec<RAcl>,
    /// Where the name is written: what a refusal about the whole principal
    /// cites.
    pub span: Span,
    pub doc: Option<DocComment>,
}

/// What a recorded stamp is a stamp *of*.
///
/// Two shapes hold authority under a ceiling. A `new` against an assembly is
/// the one written in text; a config-carrying mount is the one the mounts
/// document declares, minted with no text of its own so that everything its
/// `config/` tree emits hangs under a stamp the operator wrote the ceiling of.
#[derive(Debug, PartialEq)]
pub enum StampOrigin {
    /// `new x: A …` — the assembly the `new` names, as it is written.
    Assembly(Spanned<String>),
    /// A config-carrying mount's synthetic stamp. Its name is the handle.
    Mount,
}

/// One `new` against an assembly, or one config-carrying mount, recorded
/// because what it stamps is capped.
///
/// An assembly stamp is recorded when it is the packaged boundary — a `new` in
/// non-packaged text against an assembly a packaged module declares — or when
/// it wrote a ceiling of its own. Every other assembly stamp records nothing,
/// and the entities it emits belong to the nearest recorded ancestor. A mount
/// stamp is recorded always: it is the only thing holding its fragment's
/// entities under the principal the mount is `under`.
#[derive(Debug, PartialEq)]
pub struct RStamp {
    /// The `new` handle in the file that wrote it, or the mount's name.
    pub handle: HandlePath,
    pub origin: StampOrigin,
    /// The packaged module that declares the assembly, or `None` for one
    /// declared in the configuration tree. `Some` from non-packaged text is
    /// what makes the stamp the packaged boundary.
    pub package: Option<String>,
    /// Whether the `new` itself is written in packaged text — which decides
    /// whether a refusal at this stamp is the deployer's to fix or the
    /// author's.
    pub packaged_site: bool,
    /// The nearest recorded stamp this one was expanded inside.
    pub parent: Option<StampId>,
    /// The principal `under` names, resolved through any parameter — so its
    /// segments carry the position of whatever named the principal, which for a
    /// parameter is the argument at the enclosing `new`.
    pub under: Option<HandlePath>,
    /// Where the `under` clause itself is written: the site a refusal about
    /// which principal this stamp chose is anchored at, which for a stamp in
    /// packaged text is the author's clause rather than the deployer's
    /// argument.
    pub under_span: Option<Span>,
    /// Whether a body was written at all.
    ///
    /// Not the same question as whether the body wrote anything: `under p;`
    /// with no body is how a stamp says "exactly `p`", and an empty body is
    /// text that narrows nothing, which is dead config.
    pub wrote_body: bool,
    /// The words the ceiling writes, or `None` where it writes no `grants`
    /// line and inherits the axis.
    pub grants: Option<RWordList>,
    /// The surfaces the ceiling writes, or `None` where it writes no
    /// `surfaces` line and inherits the axis.
    pub surfaces: Option<Vec<Spanned<String>>>,
    /// The fuel the ceiling writes, read as [`RPrincipal::fuel`] is.
    pub fuel: Option<RFuel>,
    pub acls: Vec<RAcl>,
    /// Channels handed in as `Channel` arguments — reach the deployer consented
    /// to by naming them.
    pub handed: Vec<ChanId>,
    /// Where the `new` handle is written, or the `mount` line: what a refusal
    /// about the whole stamp cites.
    pub span: Span,
}

impl RStamp {
    /// Whether this stamp is a config-carrying mount's.
    pub fn is_mount(&self) -> bool {
        matches!(self.origin, StampOrigin::Mount)
    }
}

/// A `webhook` and its typed sub-blocks.
#[derive(Debug, PartialEq)]
pub struct RWebhook {
    pub handle: HandlePath,
    pub slug: Spanned<String>,
    pub attrs: WebhookAttrs<RVal>,
    pub blocks: Vec<RWebhookBlock>,
    pub doc: Option<DocComment>,
}

/// A `keyword name { … }` declaration: a repo, an mqtt client, an mcp server.
#[derive(Debug, PartialEq)]
pub struct RNamed<A> {
    pub handle: HandlePath,
    pub attrs: A,
    pub doc: Option<DocComment>,
}

/// `mount brenn under p { path = "…"; }`, resolved.
///
/// Shaped like [`RNamed`] and not served by it, because of `under`: the
/// principal whose authority bounds everything the mount's `config/` tree
/// declares. The handle is not resolved to a principal here — a mounts
/// document declares no principal, and the deployment document is where the
/// name has to resolve.
#[derive(Debug, PartialEq)]
pub struct RMount {
    pub handle: HandlePath,
    pub attrs: MountAttrs<RVal>,
    /// The principal named by `under`, as written.
    pub under: Option<HandlePath>,
    /// Where the `under` clause was written, for a refusal about the ceiling.
    pub under_span: Option<Span>,
    pub doc: Option<DocComment>,
}

/// `acl subscribe [prefix "brenn:alice-desk."];`, resolved.
///
/// Which plane words are legal where, and which matcher kinds each scheme
/// admits, is derivation's table — not applied here.
#[derive(Debug, PartialEq)]
pub struct RAcl {
    pub plane: Spanned<String>,
    pub matchers: Vec<RMatcher>,
}

/// `grant alice_pa subscribe prefix "brenn:alice-desk.";` — authority written
/// about another running entity, with that entity resolved.
#[derive(Debug, PartialEq)]
pub struct RGrant {
    /// The running entity whose authority this widens.
    pub target: HandlePath,
    /// The recorded stamp this statement was expanded inside. A grant written
    /// in deployer text has none, which is what keeps the deployer's own
    /// consent out of what a stamp confers.
    pub stamp: Option<StampId>,
    pub target_span: Spanned<String>,
    pub plane: Spanned<String>,
    pub m: RMatcher,
}

/// `tool git-repo-pull { allow { repo = "ws"; } }`, resolved.
///
/// The grant names one registry tool and says which of its invocations this
/// participant reaches. The tool's own resource attributes are a registration
/// fact no document can see, so the clause keys are carried unexamined and the
/// registry checks them at boot.
#[derive(Debug, PartialEq)]
pub struct RToolGrant {
    pub tool: Spanned<String>,
    /// One entry per `allow` block: the pairs inside one are ANDed, the blocks
    /// are ORed. Empty is a statement, not an omission — the grant then admits
    /// every invocation of the tool.
    pub clauses: Vec<Vec<(String, String)>>,
    pub rate_limit: Option<RRateLimit>,
}

/// `rate_limit { burst = 2; sustained_per_minute = 10; }`, resolved to the
/// counts a token bucket is built from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RRateLimit {
    pub burst: u32,
    pub sustained_per_minute: u32,
}

/// A resolved hook block, with the point in an agent's life it runs at.
#[derive(Debug, PartialEq)]
pub struct RHooks {
    pub kindword: Spanned<String>,
    pub host: Option<RVal>,
    pub container: Option<RVal>,
}

/// A resolved `context_handoff` block.
#[derive(Debug, PartialEq)]
pub struct RContextHandoff {
    pub kindword: Spanned<String>,
    pub attrs: ContextHandoffAttrs<RVal>,
}

/// A resolved sub-block of a webhook body.
///
/// The kindword rides along: which credential a `key primary { … }` is, and
/// which scheme a signature block describes, is read from it downstream. The
/// shape is a section's — a kindworded, optionally named body — so it is that
/// type rather than a second declaration of the same fields; no webhook
/// sub-block nests, so `subs` is empty.
pub type RWebhookBlock = RSection;

/// A resolved `attachment_target` block of an agent body.
///
/// Same shape as a section — a named body with the `handler` block held in
/// `subs` — so it is that type rather than a second declaration of the same
/// fields. The name is the block's own; whether the body overrode it with a
/// `name` attr is lowering's to read.
pub type RAttachmentTarget = RSection;

/// A top-level configuration section, resolved.
///
/// The kindword and the optional name are what say which section this is; the
/// attrs are that section's vocabulary with its values resolved.
#[derive(Debug, PartialEq)]
pub struct RSection {
    pub kindword: Spanned<String>,
    pub name: Option<Spanned<String>>,
    pub attrs: Vec<(String, RVal)>,
    pub subs: Vec<RSection>,
    pub doc: Option<DocComment>,
}

/// A resolved list of bare words: `grants = [subscribe, publish];`.
///
/// Token contexts do not resolve — they were projected at parse time and carry
/// no reference — so the parse form crosses unchanged and this is an alias, not
/// a second type.
pub type RWordList = WordList;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{PathRef, PathSeg, Seg};

    fn word(name: &str) -> Word {
        Word {
            name: Spanned::new(name.to_string(), Span::unknown()),
        }
    }

    #[test]
    fn a_word_list_carries_every_word_as_a_string() {
        let list = WordList {
            words: vec![word("subscribe"), word("publish")],
        };
        assert_eq!(
            list.into_rval().into_value(),
            RValue::List(vec![
                Spanned::new(RValue::Str("subscribe".into()), Span::unknown()),
                Spanned::new(RValue::Str("publish".into()), Span::unknown()),
            ])
        );
    }

    #[test]
    fn an_empty_word_list_is_an_empty_list() {
        let list = WordList { words: Vec::new() };
        assert_eq!(list.into_rval().into_value(), RValue::List(Vec::new()));
    }

    #[test]
    fn either_arm_of_an_int_or_word_carries_as_what_it_is() {
        let count = IntOrWord::Int(Spanned::new(7, Span::unknown()));
        assert_eq!(count.into_rval().into_value(), RValue::Int(7));
        let named = IntOrWord::Name {
            path: PathRef {
                head: Spanned::new("depths".into(), Span::unknown()),
                segs: vec![PathSeg::Inst(Seg {
                    name: Spanned::new("geometry".into(), Span::unknown()),
                })],
            },
            span: Span::unknown(),
        };
        assert_eq!(
            named.into_rval().into_value(),
            RValue::Str("depths.geometry".into())
        );
    }

    #[test]
    fn every_direction_admits_what_the_hosts_refuse_against() {
        // (direction, inbound, outbound, sync, call)
        let table = [
            (PortDir::In, true, false, false, false),
            (PortDir::Out, false, true, false, false),
            (PortDir::Io, true, true, false, false),
            (PortDir::Sync, false, false, true, false),
            (PortDir::Call, false, false, false, true),
        ];
        for (dir, inbound, outbound, sync, call) in table {
            assert_eq!(dir.inbound(), inbound, "{} inbound", dir.as_str());
            assert_eq!(dir.outbound(), outbound, "{} outbound", dir.as_str());
            assert_eq!(dir.sync(), sync, "{} sync", dir.as_str());
            assert_eq!(dir.call(), call, "{} call", dir.as_str());
        }
    }

    fn port(name: &str, dir: PortDir) -> RPort {
        RPort {
            name: Spanned::new(name.to_string(), Span::unknown()),
            dir,
            optional: false,
            doctype: None,
            params: Vec::new(),
            on_mqtt: None,
        }
    }

    fn class_with_ports(ports: Vec<RPort>) -> ClassRef {
        ClassRef {
            name: Spanned::new("widget".into(), Span::unknown()),
            abi: Spanned::new(Abi::Processor, Span::unknown()),
            requires: Vec::new(),
            optional: Vec::new(),
            fuel: None,
            ports,
            spec_sha256: "00".into(),
            package: None,
            provides: Vec::new(),
        }
    }

    #[test]
    fn port_parameters_name_the_outbound_ports_that_declare_any() {
        let with = |name: &str, dir: PortDir, params: &[&str]| RPort {
            params: params
                .iter()
                .map(|param| Spanned::new(param.to_string(), Span::unknown()))
                .collect(),
            ..port(name, dir)
        };
        let class = class_with_ports(vec![
            with("reading", PortDir::Out, &["site", "sensor"]),
            with("state", PortDir::Io, &["device"]),
            port("plain", PortDir::Out),
            port("messages", PortDir::In),
        ]);
        let expected: BTreeMap<String, BTreeSet<String>> = [
            ("reading", &["sensor", "site"][..]),
            ("state", &["device"][..]),
        ]
        .into_iter()
        .map(|(port, params)| {
            (
                port.to_string(),
                params.iter().map(|param| param.to_string()).collect(),
            )
        })
        .collect();
        assert_eq!(class.port_parameters(), expected);
    }

    #[test]
    fn mqtt_typed_ports_name_the_ports_declared_on_mqtt() {
        let typed = |name: &str| RPort {
            on_mqtt: Some(Span::unknown()),
            ..port(name, PortDir::Out)
        };
        let class = class_with_ports(vec![
            typed("state"),
            port("plain", PortDir::Out),
            typed("alarm"),
            port("messages", PortDir::In),
        ]);
        let expected: BTreeSet<String> = ["alarm", "state"].map(String::from).into();
        assert_eq!(class.mqtt_typed_ports(), expected);
    }

    #[test]
    fn a_class_splits_its_ports_by_what_each_direction_admits() {
        let class = class_with_ports(vec![
            port("state", PortDir::Io),
            port("press", PortDir::Sync),
            port("events", PortDir::In),
            port("receipts", PortDir::Out),
            port("ask", PortDir::Call),
        ]);
        assert_eq!(class.outbound_ports(), ["receipts", "state"]);
        assert_eq!(class.sync_ports(), ["press"]);
        assert_eq!(class.call_ports(), ["ask"]);
        let every = [
            class.outbound_ports(),
            class.sync_ports(),
            class.call_ports(),
        ];
        assert!(
            every.iter().flatten().all(|name| name != "events"),
            "an `in` port is in no lowered vocabulary"
        );
    }
}
