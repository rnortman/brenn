//! The semantic model: the typed value a `.brenn` document deserializes into.
//!
//! Every type here is hand-written and served by the generated `de.rs`. The
//! grammar's labels and alternative names are the whole contract between the
//! two halves, and nothing checks that contract at generation time — a
//! disagreement surfaces as a positioned deserialize error at runtime, which is
//! why the corpus exercises every rule.
//!
//! Conventions, binding on everything added here:
//!
//! - `#[serde(deny_unknown_fields)]` on every closed-vocabulary struct, so an
//!   unknown key is a positioned error naming the legal set. An attr vocabulary
//!   is declared through `vocabulary!`, which emits it rather than trusting the
//!   author to.
//! - `Spanned<T>` on every field a later diagnostic must cite. Spans never take
//!   part in equality, so expected-value comparisons in tests stay literal.
//! - No tuples, no `#[serde(flatten)]`, no untagged enums. Those route through
//!   serde's buffering representation, which strips the newtype protocol
//!   `Spanned` and `Raw` ride on.
//! - Never a plain `String` field over a sum-shaped rule: it would silently
//!   receive the node's whole source lexeme, and over an enum-shaped rule the
//!   variant name. Value positions are `Value` or a specific literal shape.
//! - A `semi: bool` field is the trace of an optional `;`. Statement forms that
//!   may end either in a braced block or in `;` label the terminator instead of
//!   suppressing it, because the formatter reproduces the document and a
//!   terminator with no trace in the tree is a terminator it would drop.
//!
//! An entity body's `key = value;` entries deserialize into that entity's
//! vocabulary struct, which is where its closed key set — and with it the
//! unknown-key diagnostic naming the legal set — is written down. Bodies whose
//! vocabulary depends on something only resolution knows keep an `AttrMap`
//! instead: instance bodies, and the tails of bindings, mounts and
//! subscriptions.
//!
//! Generic sections cannot be typed that way, because their kindword is data
//! rather than a keyword, so they are typed in two phases: a section is held as
//! its CST subtree, then re-entered with the target its kindword selects
//! (`webhook_block`, `agent_block`, `config_block`). The server's own settings —
//! `server`, `database`, `logging`, … — are sections for that reason too: they
//! are configuration, not entities, and no keyword leads them.

use std::fmt;

use fltk_cst_core::Span;
use fltk_serde_core::{DeserializeError, Raw, Spanned, positioned_error};
use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer};

use crate::cst;
use crate::diag::Diagnostic;

/// One parsed file. Imports first, then declarations, both in source order.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct File {
    pub uses: Vec<UseStmt>,
    pub items: Vec<Spanned<Item>>,
    /// Lowercase hex SHA-256 of the source text this file parsed from, the
    /// identity a class declared here is bound to downstream.
    ///
    /// Not a document key: this struct is the parser's direct deserialization
    /// target under `deny_unknown_fields`, so the field is skipped there and
    /// filled by [`crate::parse_str`] over the same bytes it consumed. A `File`
    /// built any other way carries the empty string, which class resolution
    /// refuses rather than propagates.
    #[serde(skip)]
    pub source_sha256: String,
}

/// A top-level declaration.
///
/// Every payload but the node handle is boxed: an `Item` otherwise costs what
/// the largest declaration costs, everywhere one is held.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub enum Item {
    ConstDef(Box<ConstDef>),
    UuidPins(Box<UuidPins>),
    Component(Box<ComponentClass>),
    Agent(Box<AgentClass>),
    Assembly(Box<AssemblyDef>),
    Channel(Box<ChannelDef>),
    Link(Box<LinkStmt>),
    Surface(Box<SurfaceDef>),
    SurfaceExt(Box<SurfaceExt>),
    Inst(Box<NewStmt>),
    Remote(Box<RemoteDef>),
    Principal(Box<PrincipalDef>),
    Webhook(Box<WebhookDef>),
    Repo(Box<NamedAttrDef<RepoAttrs>>),
    MqttClient(Box<NamedAttrDef<MqttClientAttrs>>),
    McpServer(Box<NamedAttrDef<McpServerAttrs>>),
    Mount(Box<MountDef>),
    Acl(Box<AclStmt>),
    Grant(Box<GrantStmt>),
    Section(SectionNode),
}

/// Typed views over a run of declarations, one per variant of the item sum.
///
/// Two sums take it: a file's `Item` and an assembly body's narrower
/// `AssemblyItem`. The sum is named at the call site so the two cannot share an
/// accessor that names a variant the other does not have.
macro_rules! item_accessors {
    ($sum:ident { $($method:ident => $variant:ident($target:ty),)+ }) => {
        $(
            #[doc = concat!("Every `", stringify!($variant), "` declaration, in source order.")]
            pub fn $method(&self) -> impl Iterator<Item = &$target> {
                self.items.iter().filter_map(|item| match item.value() {
                    $sum::$variant(declaration) => Some(&**declaration),
                    _ => None,
                })
            }
        )+
    };
}

impl File {
    item_accessors! {
        Item {
        consts => ConstDef(ConstDef),
        uuid_pins => UuidPins(UuidPins),
        components => Component(ComponentClass),
        agents => Agent(AgentClass),
        assemblies => Assembly(AssemblyDef),
        channels => Channel(ChannelDef),
        links => Link(LinkStmt),
        surfaces => Surface(SurfaceDef),
        surface_exts => SurfaceExt(SurfaceExt),
        instantiations => Inst(NewStmt),
        remotes => Remote(RemoteDef),
        principals => Principal(PrincipalDef),
        webhooks => Webhook(WebhookDef),
        repos => Repo(NamedAttrDef<RepoAttrs>),
        mqtt_clients => MqttClient(NamedAttrDef<MqttClientAttrs>),
        mcp_servers => McpServer(NamedAttrDef<McpServerAttrs>),
        mounts => Mount(MountDef),
        acls => Acl(AclStmt),
        grants => Grant(GrantStmt),
        }
    }

    /// Every generic section, in source order. Held un-walked: what one is comes
    /// from its kindword, which `webhook_block` / `agent_block` read.
    pub fn sections(&self) -> impl Iterator<Item = &SectionNode> {
        self.items.iter().filter_map(|item| match item.value() {
            Item::Section(node) => Some(node),
            _ => None,
        })
    }
}

impl AssemblyDef {
    item_accessors! {
        AssemblyItem {
        channels => Channel(ChannelDef),
        links => Link(LinkStmt),
        surfaces => Surface(SurfaceDef),
        surface_exts => SurfaceExt(SurfaceExt),
        instantiations => Inst(NewStmt),
        grants => Grant(GrantStmt),
        }
    }
}

/// A declaration an assembly body admits.
///
/// A narrower vocabulary than a file's: an assembly stamps channels, a surface,
/// instances, and the grants that wire its parameters. What is missing is
/// missing from the grammar too, so a form written here is a positioned syntax
/// error rather than an item nothing reads — an `acl` in an assembly body has no
/// enclosing entity, and a definition here would scope definitions somewhere
/// nothing else does.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub enum AssemblyItem {
    Channel(Box<ChannelDef>),
    Link(Box<LinkStmt>),
    Surface(Box<SurfaceDef>),
    SurfaceExt(Box<SurfaceExt>),
    Inst(Box<NewStmt>),
    Grant(Box<GrantStmt>),
}

/// `use wiring::deskbar::Deskbar;` or `use wiring::deskbar::*;`, and their
/// packaged-module forms `use @deskbar::Deskbar;` / `use @deskbar::*;`.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct UseStmt {
    pub path: PathRef,
    /// Whether the import ended in `::*`.
    pub glob: bool,
    /// Whether the path was led by `@`: the module resolves against the module
    /// root the caller supplied rather than against the root file's directory.
    pub pkg: bool,
}

/// `const components_dir = "/home/alice/lib";`.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ConstDef {
    pub doc: Option<DocComment>,
    pub name: Spanned<String>,
    pub value: Spanned<Value>,
}

/// A channel declaration, in one of its two roles.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub enum ChannelDef {
    /// `channel utterance at "brenn:alice.out.utterance" { ... }` — a handle to
    /// bind against.
    Decl(ChanDecl),
    /// `channel at prefix "mqtt:broker:alice/" { ... }` — depth tuning for a
    /// system-minted family, with nothing to bind.
    Tuning(ChanTuning),
}

/// `link telemetry;` — an anonymous channel's handle.
///
/// No address and no body, which is the whole of what distinguishes it from a
/// channel: what the link carries, where it is placed and how deep its ring is
/// are answers the ports bound to it give.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct LinkStmt {
    pub doc: Option<DocComment>,
    pub handle: Spanned<String>,
}

/// The handled channel role.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ChanDecl {
    pub doc: Option<DocComment>,
    pub handle: Spanned<String>,
    pub addr: ChanAddr,
    pub body: Option<AttrBlock<ChannelAttrs>>,
    /// Whether a `;` terminated the statement.
    pub semi: bool,
}

/// The handle-less tuning role.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ChanTuning {
    pub doc: Option<DocComment>,
    pub addr: ChanAddr,
    pub body: Option<AttrBlock<ChannelAttrs>>,
    /// Whether a `;` terminated the statement.
    pub semi: bool,
}

/// A whole address, or the prefix a family shares.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ChanAddr {
    /// Whether `prefix` was written. Meaningful only on the handle-less tuning
    /// form, which names a family; the declaration form names exactly one
    /// channel and must refuse the word.
    pub is_prefix: bool,
    pub addr: Spanned<StrLike>,
}

/// `uuid_pins { "brenn:alice-desk.in.p1.messages" = "…"; }`.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct UuidPins {
    pub doc: Option<DocComment>,
    pub pins: Vec<UuidPin>,
}

/// One pin. A duplicated address is the resolver's to refuse: cross-file merge
/// happens there, so refusing here would only catch half the cases.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct UuidPin {
    pub addr: Spanned<StrLit>,
    pub uuid: Spanned<StrLit>,
}

/// `component Protobar { abi = processor; in messages; }`.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ComponentClass {
    pub doc: Option<DocComment>,
    pub name: Spanned<String>,
    pub attrs: ComponentClassAttrs,
    pub ports: Vec<PortDecl>,
    /// The named statements — `provide` — held until their kindword is read.
    pub blocks: Vec<SectionNode>,
}

/// One port of a component class, with its optional doctype annotation.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PortDecl {
    /// Whether `optional` was written: the author's statement that an instance
    /// may leave this port unwired. Without it, an instance that names no
    /// binding for the port is refused.
    pub optional: bool,
    pub dir: Spanned<PortDir>,
    pub name: Spanned<String>,
    /// The parameters a publish on this port supplies, as written.
    pub params: Option<PortParams>,
    /// The word of the `on <word>` clause, as written: the transport the port
    /// is typed to. Which words and directions are legal is the resolver's.
    pub transport: Option<Spanned<String>>,
    pub doctype: Option<Spanned<StrLike>>,
}

/// `(device, sensor)`: a port's parameter names, in the order written. Which
/// directions may carry them, and how many, is the resolver's.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PortParams {
    pub names: Vec<Spanned<String>>,
}

/// Which way a port faces. The direction is the alternative, never a string:
/// a `String` here would receive the generated variant spelling.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub enum PortDir {
    Into,
    Outof,
    Both,
    Sync,
    Call,
}

/// `agent PersonalAssistant(slug: String) { ... }`.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AgentClass {
    pub doc: Option<DocComment>,
    pub name: Spanned<String>,
    pub params: Option<ParamList>,
    pub attrs: AgentAttrs,
    pub mounts: Vec<MountStmt>,
    pub mcps: Vec<McpServerStmt>,
    pub subs: Vec<SubscribeStmt>,
    pub acls: Vec<AclStmt>,
    /// The named sub-blocks — `start_hooks` — held until their kindword is read.
    pub blocks: Vec<SectionNode>,
}

/// `assembly Deskbar(slug: String, driver: Agent) { ... }`. The body is the
/// narrower [`AssemblyItem`] vocabulary.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AssemblyDef {
    pub doc: Option<DocComment>,
    pub name: Spanned<String>,
    pub params: ParamList,
    pub items: Vec<Spanned<AssemblyItem>>,
}

/// A class's parameter list.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ParamList {
    pub params: Vec<Param>,
}

/// `skin: String = "bench"`.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Param {
    pub name: Spanned<String>,
    /// The CamelCase type name. Which names are legal is the resolver's.
    pub ty: Spanned<String>,
    pub default: Option<Spanned<Value>>,
}

/// `surface alice_desk { ... }`.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct SurfaceDef {
    pub doc: Option<DocComment>,
    pub name: Spanned<String>,
    pub attrs: SurfaceAttrs,
    pub acls: Vec<AclStmt>,
    pub insts: Vec<NewStmt>,
}

/// `extend surface "alice-desk" { new weather: Weather { ... } }`.
///
/// Components placed on a surface some other block declares. The surface is
/// named by its slug, which is the one spelling of it that crosses an authority
/// boundary; the body takes instances and nothing else.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct SurfaceExt {
    pub doc: Option<DocComment>,
    /// The slug of the surface these components land on, in any string-typed
    /// value form: a literal, an f-string, a `const`, a `String` parameter.
    pub slug: Spanned<Value>,
    pub insts: Vec<NewStmt>,
}

/// `new p1: Protobar { in messages <- messages_p1; }`, or with an argument
/// list instead of a body. One form for components, agents and assemblies.
///
/// On an assembly stamp the body is the ceiling, capping what the arrangement
/// may hold: the keys `CEILING_KEYS` in `resolve.rs` lists, and `acl`
/// statements. `under` names the principal the stamp holds no more than.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct NewStmt {
    pub doc: Option<DocComment>,
    pub handle: Spanned<String>,
    pub cls: PathRef,
    pub args: Option<ArgList>,
    /// The principal an assembly stamp is under, or `None`. Only meaningful
    /// on an assembly instantiation; a component or agent holds what its own
    /// body and bindings say.
    pub under: Option<PathRef>,
    pub body: Option<Spanned<InstBody>>,
    /// Whether a `;` terminated the statement.
    pub semi: bool,
}

/// An instantiation's arguments.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ArgList {
    pub args: Vec<Arg>,
}

/// `slug = "alice-desk"` at an instantiation site.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Arg {
    pub name: Spanned<String>,
    pub value: Spanned<Value>,
}

/// An instance body: identity, authority and wiring.
///
/// `attrs` stays a map rather than a typed struct because which vocabulary
/// applies — surface component or top-level consumer — depends on the class,
/// which only resolution knows.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct InstBody {
    pub attrs: AttrMap,
    pub bindings: Vec<Binding>,
    pub acls: Vec<AclStmt>,
    /// The named sub-blocks — `tool` — held until their kindword is read.
    pub blocks: Vec<SectionNode>,
}

/// A port connected to a channel, or a free io port tuned in place.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub enum Binding {
    /// `in messages <- messages_p1;`
    ///
    /// Boxed, as every variant holding a tail is: tails are hundreds of bytes
    /// and differ by direction, and a call binding holds three names.
    Into(Box<DirBinding<InTail>>),
    /// `out takeover -> "local:brenn/takeover";`
    Outof(Box<DirBinding<OutTail>>),
    /// `io acks <-> acks;` or the free form `io tick { push_depth = 1; }`
    ///
    /// Boxed: an `io` tail is the union of the two directions, so this variant
    /// is half again the size of either of the others.
    Both(Box<IoBinding>),
    /// `call lookup -> geo.resolve;`
    Calls(CallBinding),
}

/// A directional binding: a port connected to a channel. One struct for `in`
/// and `out` — the direction is the `Binding` variant, which is the only thing
/// that ever distinguished the two.
///
/// `T` is the tail vocabulary the direction admits. The two directions read
/// disjoint key sets — a window on the way in, a rate on the way out — so
/// fusing them into one vocabulary would admit `urgency` on an `in` binding at
/// deserialize and leave it refused nowhere afterwards.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct DirBinding<T> {
    pub port: Spanned<String>,
    pub chan: ChanRef,
    pub tail: Option<AttrBlock<T>>,
    /// Whether a `;` terminated the statement.
    pub semi: bool,
}

/// A call binding: this instance's `call` port wired to one peer's `sync` port.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CallBinding {
    pub port: Spanned<String>,
    /// `<instance>.<port>`: the peer and the `sync` port of it that answers.
    pub target: PathRef,
    pub tail: Option<AttrBlock>,
    /// Whether a `;` terminated the statement.
    pub semi: bool,
}

/// A bidirectional binding, or a free io port when `target` is absent.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct IoBinding {
    pub port: Spanned<String>,
    pub target: Option<ChanRef>,
    pub tail: Option<AttrBlock<IoTail>>,
    /// Whether a `;` terminated the statement.
    pub semi: bool,
}

/// What a binding or subscription names: a declared channel, or a literal
/// address where no declaration exists.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub enum ChanRef {
    Handle(PathRef),
    Addr(Spanned<StrLike>),
}

/// `acl subscribe [prefix "brenn:alice-desk."];`.
///
/// `plane` is the word as written. It reaches the model as text because it is
/// an identifier of the statement, not a value — the token-context projection
/// types apply in value positions.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AclStmt {
    pub plane: Spanned<String>,
    pub matchers: MatcherList,
}

/// The bracketed matcher list of an `acl` statement.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct MatcherList {
    pub items: Vec<Matcher>,
}

/// `grant alice_pa subscribe prefix "brenn:alice-desk.";` — authority written
/// about another running entity.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct GrantStmt {
    /// The running entity the grant is about. Named `principal` because that is
    /// the grammar's label; what it holds is a surface, an agent, a remote or a
    /// consumer, never a `principal` declaration.
    pub principal: PathRef,
    pub plane: Spanned<String>,
    pub m: Matcher,
}

/// `remote reachy00 { ... }`.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RemoteDef {
    pub doc: Option<DocComment>,
    pub name: Spanned<String>,
    pub attrs: RemoteAttrs,
    pub acls: Vec<AclStmt>,
}

/// `principal ui under site { grants = [dom]; acl publish [prefix "brenn:x."]; }`.
///
/// Authority with no running body. `attrs` is a map rather than a typed
/// vocabulary because the one key it admits is `grants` and everything else is
/// refused with a sentence about what a principal is — a vocabulary struct's
/// unknown-key diagnostic would name a legal set of one and say nothing about
/// why.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PrincipalDef {
    pub doc: Option<DocComment>,
    pub name: Spanned<String>,
    /// The principal this one is declared under, or `None` for one directly
    /// under the operator.
    pub under: Option<PathRef>,
    pub attrs: AttrMap,
    pub acls: Vec<AclStmt>,
}

/// `webhook push_alice { ... }`. The `signature`, `key` and
/// `replay_protection` sub-blocks are generic sections; their kindword decides
/// what each one is.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct WebhookDef {
    pub doc: Option<DocComment>,
    pub name: Spanned<String>,
    pub attrs: WebhookAttrs,
    pub blocks: Vec<SectionNode>,
}

/// A `keyword name { key = value; … }` declaration: `repo life { remote = "…"; }`,
/// `mqtt_client broker { url = "…"; }`, `mcp_server graf { command = "graf"; }`.
///
/// One struct for all three, parameterized by the vocabulary its body admits.
/// The keyword is the only thing that distinguishes their *shape*, and the
/// `Item` variant already carries it; giving each a struct of its own would only
/// give them somewhere to drift apart.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct NamedAttrDef<A> {
    pub doc: Option<DocComment>,
    pub name: Spanned<String>,
    pub body: AttrBlock<A>,
}

/// `mount brenn under p { path = "…"; }` — a declared mount.
///
/// Shaped like [`NamedAttrDef`] and not served by it, because of `under`: the
/// principal whose authority bounds what the mount's `config/` tree declares.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct MountDef {
    pub doc: Option<DocComment>,
    pub name: Spanned<String>,
    /// The principal this mount's config runs under, or `None` for a mount
    /// that carries no config.
    pub under: Option<PathRef>,
    pub body: AttrBlock<MountAttrs>,
}

/// What an agent body says about an mcp server: which form was written is what
/// decides reference from definition.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub enum McpServerStmt {
    /// `mcp_server graf;` — a reference to a top-level definition.
    Ref(Spanned<String>),
    /// `mcp_server pfin { … }` — a definition scoped to this agent, which is
    /// what lets its body name the class's parameters. Boxed: a definition is an
    /// order of magnitude larger than the reference it sits beside.
    Inline(Box<NamedAttrDef<McpServerAttrs>>),
}

/// `mount ws { working_dir = true; }` — always a reference, with a per-use
/// tail. Repos are defined only by `repo` declarations and `Repo` parameters.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct MountStmt {
    pub repo: PathRef,
    pub tail: Option<AttrBlock<MountTail>>,
    /// Whether a `;` terminated the statement.
    pub semi: bool,
}

/// `subscribe alice_cmd { push_depth = 1000; }`. One form; the address scheme
/// decides which subscription family it lowers to.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct SubscribeStmt {
    pub chan: ChanRef,
    pub tail: Option<AttrBlock<SubscribeTail>>,
    /// Whether a `;` terminated the statement.
    pub semi: bool,
}

/// A braced run of `key = value;` entries: an entity body, or the tail of a
/// binding, mount or subscription.
///
/// `A` is the vocabulary the entries deserialize into. It defaults to `AttrMap`
/// — an untyped body, which is what a component instance's body carries.
/// Every statement tail is typed, by the union of the raw tail fields across
/// the families that statement can lower into; which family a tail turns out
/// to be depends on the address it names, so a key that is legal in one of
/// them and not in another is refused at lowering rather than here.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AttrBlock<A = AttrMap> {
    pub attrs: A,
}

// ── entity attr vocabularies ─────────────────────────────────────────────────
//
// One struct per entity, each a transcription of the config struct the entity
// lowers to: the DSL key is that struct's field name, never renamed, so the
// vocabulary is legible by reading the two side by side. What a statement of the
// entity's body carries is not an attr — a surface's components are `new`
// statements, its ACLs are `acl` statements — and the per-struct docs name what
// was left out for that reason.
//
// Every field is an `Attr<T>`: the key selected the field, so what the bridge
// hands over is the entry minus its key. `Option` means the key may be omitted;
// a bare `Attr` means it is required, and omitting it is a positioned error.
// Values are `Spanned<Value>` except in token contexts, which take `Word`,
// `WordList` or `IntOrWord` so that a bare identifier there is recorded as a
// word rather than resolved as a name.
//
// `IntOrWord` is the one token context resolution revisits, and it is the only
// one that can be: a depth is a count, so a name standing in a depth's place
// has a value in the language to stand for. The other token positions are
// closed vocabularies of words that no value type holds, so there is no literal
// for a name to stand in place of. The revisit is `map_depths`, emitted from the
// same field walk as `map_values` so a depth key added to any vocabulary is
// carried across without a second list.
//
// A config field with no entry here is inexpressible from the DSL until the
// vocabulary catches up, and says so as an unknown-key error at the offending
// key. That is the priced cost of transcription; the fields left out are the
// ones whose config shape is a nested table, which needs a sub-block form the
// grammar gives generic sections and these bodies do not have yet.
//
// What holds a vocabulary equal to the struct it transcribes is a gate on the
// config side, where both are visible: every vocabulary emits its key set as
// `KEYS`, and `brenn-lib`'s parity tests hold that set against the struct's
// reflected field names, with the statement's own head fields and the keys a
// family masks listed out. A key added here reaches those gates as data.

/// Declare attr vocabularies: the closed key sets a typed body admits.
///
/// One entry per key: `opt` where the key may be omitted, `req` where omitting
/// it is a positioned error, then the type the value projects to. A field typed
/// `V` is a value field — `Spanned<Value>` while the document is unresolved,
/// and whatever the resolver puts there afterwards; every other field type is a
/// projection that was final at parse time.
///
/// The macro is what makes the conventions hold rather than merely stating
/// them. It emits `deny_unknown_fields` on every struct — forget it on one
/// vocabulary and unknown keys are silently accepted, which is the failure the
/// whole typed layer exists to prevent — and wraps every field in `Attr<…>`,
/// which is the shape the bridge hands a keyed-region element over in.
/// A body carried from one value type to another.
///
/// Every attr vocabulary and every kindworded block sum has a `map_values` of
/// its own; this is that operation named, so a caller that resolves "some
/// body, whatever vocabulary it is" is written once rather than once per
/// emit site.
pub trait MapValues<V, V2> {
    /// The same body over the new value type.
    type Output;

    /// Carry every value field through `f`.
    fn map_all(
        self,
        f: &mut impl FnMut(V) -> Result<V2, Diagnostic>,
    ) -> Result<Self::Output, Diagnostic>;
}

/// The depth crossing, kept off `MapValues` because it is a different one.
///
/// A depth field is not a value field: it stays the same type across the step,
/// so nothing here names a value type, and a body that has no value position at
/// all can still hold a name in a count's place. One method, implemented beside
/// each `map_values`, so a resolver that resolves a body asks for both.
pub trait MapDepths {
    /// Carry every depth field through `f`, keyed for the diagnostic.
    fn map_depths(
        self,
        f: &mut impl FnMut(&'static str, IntOrWord) -> Result<IntOrWord, Diagnostic>,
    ) -> Result<Self, Diagnostic>
    where
        Self: Sized;
}

/// The wire spelling of a vocabulary field's key.
///
/// A key whose spelling is a Rust keyword is written as a raw identifier —
/// `r#type` for the `type` a tagged enum reads its variant from — and
/// `stringify!` gives that ident back with its prefix. The listing is what a
/// lowering reader matches keys against and what a refusal names, so the
/// prefix comes off here rather than at every reader.
fn attr_key(name: &str) -> String {
    name.strip_prefix("r#").unwrap_or(name).to_string()
}

/// Strips the `r#` prefix from a raw identifier, const-compatible.
///
/// The non-const [`attr_key`] does the same thing; this version exists
/// because `KEYS` is built in a const context where `str::strip_prefix`
/// is unavailable.
pub const fn attr_key_const(name: &'static str) -> &'static str {
    let bytes = name.as_bytes();
    if bytes.len() >= 2 && bytes[0] == b'r' && bytes[1] == b'#' {
        let (_, rest) = bytes.split_at(2);
        return match core::str::from_utf8(rest) {
            Ok(text) => text,
            Err(_) => panic!("a raw identifier is utf8"),
        };
    }
    name
}

/// A body with no key vocabulary at all: every key legal, every value carried.
///
/// The one shape the closed vocabularies cannot state, for the one target that
/// wants it — a config field that stores an opaque `toml::Value` tree per name.
#[derive(Clone, Debug, PartialEq)]
pub struct OpenAttrs<V = Spanned<Value>> {
    entries: Vec<(String, V)>,
}

impl<V> OpenAttrs<V> {
    /// Carry every value through `f`, giving the same body over a different
    /// value type.
    pub fn map_values<V2>(
        self,
        f: &mut impl FnMut(V) -> Result<V2, Diagnostic>,
    ) -> Result<OpenAttrs<V2>, Diagnostic> {
        let mut entries = Vec::with_capacity(self.entries.len());
        for (key, value) in self.entries {
            entries.push((key, f(value)?));
        }
        Ok(OpenAttrs { entries })
    }

    /// Every key the body carried, in source order.
    pub fn entries(self) -> Vec<(String, V)> {
        self.entries
    }
}

impl<V> MapDepths for OpenAttrs<V> {
    /// An open body has no typed field at all, so it holds no depth: the
    /// crossing is the identity.
    fn map_depths(
        self,
        _f: &mut impl FnMut(&'static str, IntOrWord) -> Result<IntOrWord, Diagnostic>,
    ) -> Result<Self, Diagnostic> {
        Ok(self)
    }
}

impl<V, V2> MapValues<V, V2> for OpenAttrs<V> {
    type Output = OpenAttrs<V2>;

    fn map_all(
        self,
        f: &mut impl FnMut(V) -> Result<V2, Diagnostic>,
    ) -> Result<Self::Output, Diagnostic> {
        self.map_values(f)
    }
}

impl<'de> Deserialize<'de> for OpenAttrs<Spanned<Value>> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        AttrMap::deserialize(deserializer).map(|map| OpenAttrs {
            entries: map.entries,
        })
    }
}

/// A vocabulary whose every key is a projection takes no `<V>`: the parse form
/// and the resolved form are the same type, because there is nothing in it a
/// resolver would carry. Declare that one with `struct Name;` instead of
/// `struct Name<V>` — writing `<V>` for a body with no value field is a type
/// parameter nothing uses, which does not compile.
macro_rules! vocabulary {
    ($(
        $(#[$struct_meta:meta])*
        struct $name:ident<V> { $($body:tt)* }
    )+) => {
        $( vocabulary_emit! { f g listed yes generic [$(#[$struct_meta])*] $name [] [] [] [] [] [] [] $($body)* } )+
    };
    ($(
        $(#[$struct_meta:meta])*
        struct $name:ident; { $($body:tt)* }
    )+) => {
        $( vocabulary_emit! { f g listed yes plain [$(#[$struct_meta])*] $name [] [] [] [] [] [] [] $($body)* } )+
    };
}

/// The field walk `vocabulary!` runs on each struct.
///
/// A muncher rather than one expansion because the field type has to be written
/// out literally: `derive(Deserialize)` refuses an item whose field type is a
/// macro call, and with a generic value type it is the derive that has to see
/// `V` to bound it. So the accumulators — the fields, the names to destructure,
/// the per-field crossing, and the key set — are built one field at a time and
/// emitted whole.
macro_rules! vocabulary_emit {
    // Every field walked: hand the accumulators to the emit the shape marker
    // selects.
    ($f:ident $g:ident $listed:ident $empty:ident $shape:ident [$(#[$struct_meta:meta])*] $name:ident [$($fields:tt)*] [$($names:tt)*] [$($maps:tt)*] [$($empties:tt)*] [$($entries:tt)*] [$($keys:tt)*] [$($depths:tt)*]) => {
        vocabulary_item! { $shape $f $g $listed $empty [$(#[$struct_meta])*] $name
            [$($fields)*] [$($names)*] [$($maps)*] [$($empties)*] [$($entries)*] [$($keys)*] [$($depths)*] }
    };

    // An optional value field. A value field is what `V` is for, so these four
    // arms name the shape: a `struct Name;` vocabulary stating one has no
    // matching arm and fails the expansion.
    ($f:ident $g:ident $listed:ident $empty:ident generic [$($meta:tt)*] $name:ident [$($fields:tt)*] [$($names:tt)*] [$($maps:tt)*] [$($empties:tt)*] [$($entries:tt)*] [$($keys:tt)*] [$($depths:tt)*]
        $(#[$field_meta:meta])* opt $key:ident: V, $($rest:tt)*) => {
        vocabulary_emit! { $f $g $listed $empty generic [$($meta)*] $name
            [$($fields)* $(#[$field_meta])* pub $key: Option<Attr<V>>,]
            [$($names)* $key,]
            [$($maps)* $key: match $key {
                Some(attr) => Some(Attr { value: $f(attr.value)? }),
                None => None,
            },]
            [$($empties)* $key: None,]
            [$($entries)* if let Some(attr) = $key {
                $listed.push((attr_key(stringify!($key)), attr.value.into_rval()));
            }]
            [$($keys)* attr_key_const(stringify!($key)),]
            [$($depths)* $key,]
            $($rest)* }
    };

    // A required value field.
    ($f:ident $g:ident $listed:ident $empty:ident generic [$($meta:tt)*] $name:ident [$($fields:tt)*] [$($names:tt)*] [$($maps:tt)*] [$($empties:tt)*] [$($entries:tt)*] [$($keys:tt)*] [$($depths:tt)*]
        $(#[$field_meta:meta])* req $key:ident: V, $($rest:tt)*) => {
        vocabulary_emit! { $f $g $listed no generic [$($meta)*] $name
            [$($fields)* $(#[$field_meta])* pub $key: Attr<V>,]
            [$($names)* $key,]
            [$($maps)* $key: Attr { value: $f($key.value)? },]
            [$($empties)*]
            [$($entries)* $listed.push((attr_key(stringify!($key)), $key.value.into_rval()));]
            [$($keys)* attr_key_const(stringify!($key)),]
            [$($depths)* $key,]
            $($rest)* }
    };

    // A depth field, optional or required. Matched ahead of the generic
    // projection arms below, which would otherwise take it: a depth is
    // accumulated into `map_depths` instead of crossing as it is.
    ($f:ident $g:ident $listed:ident $empty:ident $shape:ident [$($meta:tt)*] $name:ident [$($fields:tt)*] [$($names:tt)*] [$($maps:tt)*] [$($empties:tt)*] [$($entries:tt)*] [$($keys:tt)*] [$($depths:tt)*]
        $(#[$field_meta:meta])* opt $key:ident: IntOrWord, $($rest:tt)*) => {
        vocabulary_emit! { $f $g $listed $empty $shape [$($meta)*] $name
            [$($fields)* $(#[$field_meta])* pub $key: Option<Attr<IntOrWord>>,]
            [$($names)* $key,]
            [$($maps)* $key,]
            [$($empties)* $key: None,]
            [$($entries)* if let Some(attr) = $key {
                $listed.push((attr_key(stringify!($key)), attr.value.into_rval()));
            }]
            [$($keys)* attr_key_const(stringify!($key)),]
            [$($depths)* $key: match $key {
                Some(attr) => Some(Attr {
                    value: $g(attr_key_const(stringify!($key)), attr.value)?,
                }),
                None => None,
            },]
            $($rest)* }
    };

    ($f:ident $g:ident $listed:ident $empty:ident $shape:ident [$($meta:tt)*] $name:ident [$($fields:tt)*] [$($names:tt)*] [$($maps:tt)*] [$($empties:tt)*] [$($entries:tt)*] [$($keys:tt)*] [$($depths:tt)*]
        $(#[$field_meta:meta])* req $key:ident: IntOrWord, $($rest:tt)*) => {
        vocabulary_emit! { $f $g $listed no $shape [$($meta)*] $name
            [$($fields)* $(#[$field_meta])* pub $key: Attr<IntOrWord>,]
            [$($names)* $key,]
            [$($maps)* $key,]
            [$($empties)*]
            [$($entries)* $listed.push((attr_key(stringify!($key)), $key.value.into_rval()));]
            [$($keys)* attr_key_const(stringify!($key)),]
            [$($depths)* $key: Attr {
                value: $g(attr_key_const(stringify!($key)), $key.value)?,
            },]
            $($rest)* }
    };

    // A projection-typed field, optional or required: already final, so it
    // crosses as it is.
    ($f:ident $g:ident $listed:ident $empty:ident $shape:ident [$($meta:tt)*] $name:ident [$($fields:tt)*] [$($names:tt)*] [$($maps:tt)*] [$($empties:tt)*] [$($entries:tt)*] [$($keys:tt)*] [$($depths:tt)*]
        $(#[$field_meta:meta])* opt $key:ident: $ty:ty, $($rest:tt)*) => {
        vocabulary_emit! { $f $g $listed $empty $shape [$($meta)*] $name
            [$($fields)* $(#[$field_meta])* pub $key: Option<Attr<$ty>>,]
            [$($names)* $key,]
            [$($maps)* $key,]
            [$($empties)* $key: None,]
            [$($entries)* if let Some(attr) = $key {
                $listed.push((attr_key(stringify!($key)), attr.value.into_rval()));
            }]
            [$($keys)* attr_key_const(stringify!($key)),]
            [$($depths)* $key,]
            $($rest)* }
    };

    ($f:ident $g:ident $listed:ident $empty:ident $shape:ident [$($meta:tt)*] $name:ident [$($fields:tt)*] [$($names:tt)*] [$($maps:tt)*] [$($empties:tt)*] [$($entries:tt)*] [$($keys:tt)*] [$($depths:tt)*]
        $(#[$field_meta:meta])* req $key:ident: $ty:ty, $($rest:tt)*) => {
        vocabulary_emit! { $f $g $listed no $shape [$($meta)*] $name
            [$($fields)* $(#[$field_meta])* pub $key: Attr<$ty>,]
            [$($names)* $key,]
            [$($maps)* $key,]
            [$($empties)*]
            [$($entries)* $listed.push((attr_key(stringify!($key)), $key.value.into_rval()));]
            [$($keys)* attr_key_const(stringify!($key)),]
            [$($depths)* $key,]
            $($rest)* }
    };
}

/// The struct and its impls, in the shape the vocabulary's fields decided.
///
/// The two arms differ in exactly what the type parameter touches, and in
/// nothing else: a body with value fields is generic over the value type and
/// carries itself across phases through `map_values`, and a body of projections
/// alone is one type in both phases and crosses as itself. Everything that does
/// not vary with the shape — the struct, `entries`, `empty` — is emitted by the
/// shared emit below, so a change to it is one edit rather than two that can
/// drift.
macro_rules! vocabulary_item {
    (generic $f:ident $g:ident $listed:ident $empty:ident [$(#[$struct_meta:meta])*] $name:ident [$($fields:tt)*] [$($names:tt)*] [$($maps:tt)*] [$($empties:tt)*] [$($entries:tt)*] [$($keys:tt)*] [$($depths:tt)*]) => {
        vocabulary_shared! { $g $listed $empty [$(#[$struct_meta])*] $name
            [V = Spanned<Value>]
            [impl $name<crate::resolved::RVal>]
            [impl<V> $name<V>]
            [impl<V> MapDepths for $name<V>]
            [$($fields)*] [$($names)*] [$($empties)*] [$($entries)*] [$($keys)*] [$($depths)*] }

        impl<V> $name<V> {
            /// Carry every value field through `f`, giving the same vocabulary
            /// over a different value type.
            ///
            /// This is what keeps the parse form and the resolved form one
            /// vocabulary rather than two transcriptions: a key added above is
            /// carried across by the same expansion, so there is no second list
            /// to forget it in.
            pub fn map_values<V2>(
                self,
                $f: &mut impl FnMut(V) -> Result<V2, Diagnostic>,
            ) -> Result<$name<V2>, Diagnostic> {
                let $name { $($names)* } = self;
                Ok($name { $($maps)* })
            }
        }

        impl<V, V2> MapValues<V, V2> for $name<V> {
            type Output = $name<V2>;

            fn map_all(
                self,
                f: &mut impl FnMut(V) -> Result<V2, Diagnostic>,
            ) -> Result<Self::Output, Diagnostic> {
                self.map_values(f)
            }
        }
    };

    (plain $f:ident $g:ident $listed:ident $empty:ident [$(#[$struct_meta:meta])*] $name:ident [$($fields:tt)*] [$($names:tt)*] [$($maps:tt)*] [$($empties:tt)*] [$($entries:tt)*] [$($keys:tt)*] [$($depths:tt)*]) => {
        vocabulary_shared! { $g $listed $empty [$(#[$struct_meta])*] $name
            []
            [impl $name]
            [impl $name]
            [impl MapDepths for $name]
            [$($fields)*] [$($names)*] [$($empties)*] [$($entries)*] [$($keys)*] [$($depths)*] }

        impl<V, V2> MapValues<V, V2> for $name {
            type Output = $name;

            /// Nothing in this body is a value position, so the crossing is the
            /// identity — which is what lets a resolver hold one of these
            /// alongside the generic vocabularies without knowing which it has.
            fn map_all(
                self,
                _f: &mut impl FnMut(V) -> Result<V2, Diagnostic>,
            ) -> Result<Self::Output, Diagnostic> {
                Ok(self)
            }
        }
    };
}

/// What a vocabulary emits whatever its shape: the struct, the key set, the key
/// listing and the empty-body constructor.
///
/// The shape decides only the headers, so both shapes hand them in — the
/// struct's type parameters, and the two impl heads the bodies below hang from.
macro_rules! vocabulary_shared {
    ($g:ident $listed:ident $empty:ident [$(#[$struct_meta:meta])*] $name:ident
     [$($params:tt)*] [$($entries_head:tt)*] [$($empty_head:tt)*] [$($depths_head:tt)*]
     [$($fields:tt)*] [$($names:tt)*] [$($empties:tt)*] [$($entries:tt)*] [$($keys:tt)*]
     [$($depths:tt)*]) => {
        $(#[$struct_meta])*
        #[derive(Clone, Debug, Deserialize, PartialEq)]
        #[serde(deny_unknown_fields)]
        pub struct $name<$($params)*> {
            $($fields)*
        }

        $($empty_head)* {
            /// Every key this vocabulary admits, in declaration order.
            ///
            /// The key set as data, for the gates in `brenn-lib` that hold a
            /// vocabulary equal to the config struct it transcribes: a key
            /// added above reaches the gate without anyone retyping it.
            /// A vocabulary generic over its value type takes the value type in
            /// the path — `InTail::<()>::KEYS` — because nothing in the const
            /// tells the compiler which one it is.
            pub const KEYS: &'static [&'static str] = &[$($keys)*];
        }

        $($entries_head)* {
            /// Every key the body carried, in declaration order, as a
            /// key/value listing.
            // Every key pushed unconditionally is a vocabulary whose keys are
            // all required; the walk is one arm per field either way.
            #[allow(clippy::vec_init_then_push)]
            pub fn entries(self) -> Vec<(String, crate::resolved::RVal)> {
                #[allow(unused_imports)]
                use crate::resolved::IntoRVal;
                let $name { $($names)* } = self;
                #[allow(unused_mut)]
                let mut $listed = Vec::new();
                $($entries)*
                $listed
            }
        }

        $($depths_head)* {
            /// Carry every depth field through the resolver, keyed for the
            /// diagnostic.
            ///
            /// Emitted from the accumulated depth fields, so a depth key added
            /// to the vocabulary is carried across by the same expansion.
            // A vocabulary with no depth field consumes neither the resolver
            // nor its own destructured fields; the walk is one arm per field
            // either way.
            #[allow(unused_variables)]
            fn map_depths(
                self,
                $g: &mut impl FnMut(&'static str, IntOrWord) -> Result<IntOrWord, Diagnostic>,
            ) -> Result<Self, Diagnostic> {
                let $name { $($names)* } = self;
                Ok($name { $($depths)* })
            }
        }

        vocabulary_empty! { $empty [$($empty_head)*] $name [$($empties)*] }
    };
}

/// The all-keys-optional constructor, for the vocabularies that can have one.
///
/// A body may be omitted only where every key is; where one is required, an
/// omitted body is a positioned error and there is nothing to construct. The
/// marker the muncher carries is what says which case a vocabulary is in, so a
/// key changed from `opt` to `req` withdraws the constructor and fails the
/// build at whoever was calling it.
macro_rules! vocabulary_empty {
    (yes [$($head:tt)*] $name:ident [$($empties:tt)*]) => {
        $($head)* {
            /// The vocabulary a body nobody wrote carries: no key at all.
            pub fn empty() -> Self {
                $name { $($empties)* }
            }
        }
    };
    (no [$($head:tt)*] $name:ident [$($empties:tt)*]) => {};
}

vocabulary! {
    /// A `channel` body: the tuning that rides either channel role.
    ///
    /// `uuid`, `address` and `address_prefix` are carried by the statement — the
    /// address by the declaration itself, the uuid by a `uuid_pins` block.
    struct ChannelAttrs<V> {
        opt description: V,
        /// Depth fields take a count, the word `unbounded`, or a name that
        /// resolves to a count.
        opt push_depth: IntOrWord,
        opt retain_depth: IntOrWord,
        opt standing_retain_depth: IntOrWord,
        opt noise: Word,
        opt sink: Word,
        opt wake_min: Word,
        opt send_rate: V,
        /// The document type the operator expects on this channel, checked
        /// against the doctypes of the component ports bound to it. Compile-time
        /// only: no runtime field carries it. Legal on a declaration, refused on
        /// a tuning — a tuning matches a family the system mints, so it names no
        /// single document contract.
        opt doctype: V,
        /// Whether the channel may carry non-text bodies; absent is text-only.
        /// Legal on a declaration only; refused on every tuning — an ingress
        /// channel always may, and the other system-minted families are fixed.
        opt non_text: V,
        /// The content type of a payload the broker delivers with none: a
        /// media type. Legal only on an `mqtt:` tuning.
        opt untyped_content_type: V,
    }

    /// A `surface` body's attrs.
    ///
    /// Components are `new` statements, subscriptions and outputs and io ports
    /// are bindings, and the four ACL lists are `acl` statements.
    struct SurfaceAttrs<V> {
        /// Required, like its config counterpart: transport rights are
        /// deny-by-default and the operator states the intent, so an absent
        /// `grants` is a positioned refusal here rather than a posture nothing
        /// wrote down.
        req grants: WordList,
        /// The wire spelling, where it differs from the handle. Absent, the
        /// handle's full dotted path serves.
        opt slug: V,
        opt skin: V,
        opt allowed_users: V,
        opt publish_burst: V,
        opt publish_per_sec: V,
    }

    /// An `agent` body's attrs.
    ///
    /// Mounts, mcp servers, subscriptions and ACLs are statements; the hook
    /// lists, the attachment targets and the per-integration config are
    /// sub-blocks. The config's remaining nested tables — approval rules, tool
    /// grants, frontmatter rendering, pwa push — have no attr spelling and are
    /// unknown keys here.
    struct AgentAttrs<V> {
        /// The wire spelling, where it differs from the handle.
        opt slug: V,
        opt name: V,
        opt description: V,
        opt icon: V,
        opt working_dir: V,
        opt model: V,
        /// Allow-list of CC model aliases. Absent means unrestricted.
        opt models: V,
        opt single_instance: V,
        opt singleton: V,
        opt persistent: V,
        opt multiuser: V,
        opt idle_timeout_secs: V,
        opt idle_hook_secs: V,
        opt compact_reminder_pct: V,
        opt compact_soft_pct: V,
        opt compact_red_pct: V,
        opt compact_hard_pct: V,
        opt compact_reminder_tokens: V,
        opt compact_soft_tokens: V,
        opt compact_red_tokens: V,
        opt compact_hard_tokens: V,
        opt compact_idle_secs: V,
        opt history_replay_limit: V,
        opt allowed_users: V,
        opt disabled_tools: V,
        opt cc_extra_args: V,
        /// Extra environment for this agent's Claude Code process: a table of
        /// strings, the same value form `mcp_server`'s `env` takes. Plaintext;
        /// not for secrets.
        opt env: V,
        opt integrations: V,
        opt extra_mounts: V,
        opt prefix_username: V,
        opt prefix_timestamp: V,
        opt prefix_device: V,
        opt container: V,
        opt container_working_dir: V,
        /// Names of the `claude_profile` blocks this agent may run under, in
        /// preference order: the first is what it runs under until a goal says
        /// otherwise. Absent means no Claude account is supplied at spawn.
        opt claude_profiles: V,
        /// The channel whose latest message names the profile this agent
        /// should run under, written as an `exact` matcher.
        ///
        /// A matcher rather than a plain value because that is the only
        /// attr-value position in which a handle resolves to a channel: a
        /// reference in a plain value position resolves against the `const`
        /// scope and nothing else.
        opt claude_profile_goal: V,
        /// The channel whose latest message is this singleton agent's
        /// conversation epoch, written as an `exact` matcher (for the reason
        /// `claude_profile_goal` is). A conversation minted under a different
        /// epoch than the channel's latest is superseded by a fresh one.
        opt conversation_epoch: V,
        /// The per-conversation send budget. Lowering nests this inside the
        /// app's `messaging` table, so the key name transcribes but the
        /// nesting does not.
        opt send_budget: V,
        /// Optional, unlike a surface's or a remote's: an agent's config
        /// counterpart defaults, and absent there means no grants.
        opt grants: WordList,
    }

    /// A `remote` body's attrs. The four ACL lists are `acl` statements.
    struct RemoteAttrs<V> {
        /// Required: a remote authenticates with a bearer token and is unusable
        /// without one.
        req token_file: V,
        /// Required, for the reason `SurfaceAttrs::grants` is.
        req grants: WordList,
        opt publish_burst: V,
        opt publish_per_sec: V,
        opt max_sessions: V,
        opt max_subscriptions: V,
    }

    /// A `webhook` body's attrs. The `signature`, `key`, `token` and
    /// `replay_protection` blocks are sub-blocks, typed by their kindword.
    struct WebhookAttrs<V> {
        /// The wire spelling, where it differs from the handle.
        opt slug: V,
        opt mount: V,
        opt description: V,
        opt transport_ceiling_bytes: V,
        opt content_type: V,
        opt urgency: Word,
    }

    /// A `mount` body's attrs: where the mount's installed trees live.
    struct MountAttrs<V> {
        req path: V,
    }

    /// A `repo` body's attrs.
    struct RepoAttrs<V> {
        req remote: V,
        opt auto_pull: V,
    }

    /// An `mqtt_client` body's attrs. The last-will table has no attr spelling.
    struct MqttClientAttrs<V> {
        req url: V,
        opt username: V,
        opt password_file: V,
        opt ca_file: V,
        opt tls_version_min: V,
        opt keepalive_secs: V,
        opt inbound_payload_cap_bytes: V,
        opt outbound_payload_cap_bytes: V,
        opt reconnect_backoff_initial_secs: V,
        opt reconnect_backoff_max_secs: V,
        opt session_expiry_secs: V,
        opt stop_wait_secs: V,
        opt qos: V,
        opt urgency: Word,
    }

    /// An `mcp_server` body's attrs, top-level or inline in an agent.
    struct McpServerAttrs<V> {
        req command: V,
        opt args: V,
        opt env: V,
    }
}

vocabulary! {
    /// A `component` class body's attrs.
    ///
    /// Ports are `in`/`out`/`io` declarations. `abi` is required because the
    /// runtime requires it and because where an instance of the class may be
    /// placed is decided by it, so a class without one is refused at the class
    /// rather than at each instantiation.
    ///
    /// `requires` and `optional` are the grant words the component's author
    /// says it needs and the ones it can use without: the spec side of what an
    /// instance's `grants` list states. Where the artifact lives is a
    /// deployment fact of one instance, written in the instance body, so the
    /// class does not state it.
    ///
    /// `requires` is `opt` in the vocabulary and required by the resolver,
    /// which is what lets the refusal say why an empty list is written out.
    struct ComponentClassAttrs<V> {
        req abi: Word,
        opt requires: WordList,
        opt optional: WordList,
        /// The fuel an instance must be granted at least: a table of the
        /// figures `brenn_envelope::fuel::FuelFigure` names.
        opt fuel: V,
    }
}

// ── statement tail vocabularies ──────────────────────────────────────────────
//
// A statement's trailing block is a vocabulary like any body, so a token is a
// bare word here exactly as it is in an entity body — one spelling of a token
// per language, and no serde rename table in human-authored source.
//
// Where a statement can lower into more than one config struct, its vocabulary
// is the *union* of those structs' tail fields: which family a statement is
// depends on the address it names, and that is not known until resolution.
// Stating a key the family it turns out to be has no field for is refused at
// lowering, at the value's own token.

vocabulary! {
    /// A `mount` statement's tail: `mount ws { access = read_only; }`.
    ///
    /// `MountConfigRaw`'s fields other than `repo`, which the statement
    /// carries; the two are held equal by a parity gate in `brenn-lib`.
    struct MountTail<V> {
        opt access: Word,
        opt working_dir: V,
        opt auto_pull: V,
        opt primary: V,
    }
}

vocabulary! {
    /// A `subscribe` statement's tail: the union across the three subscription
    /// families an agent's statement can lower into — messaging, webhook and
    /// mqtt. The webhook family carries no `noise`; stating it on a `webhook:`
    /// subscription is refused at lowering.
    ///
    /// Every key is a projection, so this body is one type in both phases.
    ///
    /// The three raw subscription structs' fields other than the address each
    /// carries, held equal to them by a parity gate in `brenn-lib`.
    struct SubscribeTail; {
        /// Depth fields take a count, the word `unbounded`, or a name that
        /// resolves to a count.
        opt push_depth: IntOrWord,
        opt retain_depth: IntOrWord,
        opt noise: Word,
        opt wake_min: Word,
    }
}

vocabulary! {
    /// An `in` binding's tail: the union across the consumer and surface
    /// subscription families, which differ by one key each way.
    /// `amplification` is a consumer's alone and `fetch_bytes` a surface's;
    /// each is refused at lowering in the other family.
    ///
    /// `WasmConsumerSubscriptionRaw`'s and `SurfaceSubscriptionRaw`'s fields
    /// other than the port and the channel the statement carries, held equal to
    /// them by a parity gate in `brenn-lib`.
    struct InTail<V> {
        /// Depth fields take a count, the word `unbounded`, or a name that
        /// resolves to a count.
        opt push_depth: IntOrWord,
        opt retain_depth: IntOrWord,
        opt noise: Word,
        opt wake_min: Word,
        opt amplification: V,
        /// The port needs a channel that may carry non-text bodies: the
        /// declaration of a channel the bindings synthesize, a check against a
        /// declared one. On a surface port, legal only where the port's channel
        /// is page-local.
        opt non_text: V,
        /// The largest attachment, in bytes, the page fetches on this port's
        /// channel before a delivered message enters the page's window. A
        /// surface port's alone.
        opt fetch_bytes: V,
    }

    /// An `out` binding's tail: the consumer output family's fields.
    ///
    /// `WasmConsumerOutputRaw`'s fields other than the port and the channel,
    /// held equal to them by a parity gate in `brenn-lib`. The surface output
    /// family's fields are the same less the five MQTT keys — `qos`, `retain`,
    /// `lifetime_secs`, `outcomes` and `reply_topic` — which a surface output
    /// refuses, as a
    /// consumer output does on any target but an `mqtt:` address.
    struct OutTail<V> {
        opt urgency: Word,
        opt publish_per_activation: V,
        opt publish_capacity: V,
        /// As on an `in` tail.
        opt non_text: V,
        /// The QoS a broker is handed each message with: 0, 1 or 2.
        opt qos: V,
        /// Whether the broker retains each message.
        opt retain: V,
        /// How long a message may wait to be handed to the broker, counted
        /// from when it may first be sent.
        opt lifetime_secs: SecsOrForever,
        /// The channel the host reports what became of each message on: a
        /// handle or a literal address, resolved as a binding target is.
        opt outcomes: V,
        /// The topic template each message is sent with as its Response
        /// Topic, on the binding's own client, its placeholders filled from
        /// the message's parameters.
        opt reply_topic: V,
    }

    /// An `io` binding's tail: a port that reads and writes, so the union of
    /// the two directions — minus `wake_min`, which neither io family carries,
    /// and with `amplification`, which the consumer family does.
    ///
    /// `WasmConsumerIoPortRaw`'s and `SurfaceIoPortRaw`'s fields other than the
    /// port and the channel, held equal to them by a parity gate in
    /// `brenn-lib`.
    struct IoTail<V> {
        /// Depth fields take a count, the word `unbounded`, or a name that
        /// resolves to a count.
        opt push_depth: IntOrWord,
        opt retain_depth: IntOrWord,
        opt noise: Word,
        opt urgency: Word,
        opt amplification: V,
        opt publish_per_activation: V,
        opt publish_capacity: V,
        /// As on an `in` tail.
        opt non_text: V,
    }
}

/// A generic section, held as its CST subtree until its kindword says what it
/// is.
///
/// The kindword is data, not a keyword, so the sum dispatch cannot type a
/// section. `Raw` captures the node as a cheap handle without walking it; the
/// dispatch functions below re-enter the bridge with a per-context target type.
pub type SectionNode = Raw<cst::Section>;

// ── typed sections ───────────────────────────────────────────────────────────
//
// Phase two of the two-phase pattern. A held section is re-entered with the
// target its kindword selects, so everything a keyword-led form gets —
// `deny_unknown_fields`, positioned unknown-key and duplicate-key errors — a
// generic section gets too, inside its own body.
//
// The dispatch tables are fixed in code, one match per context. A new legal
// kindword is a table entry and a target type; the grammar never changes.

/// A section whose kindword selected `A` as its body vocabulary.
///
/// The kindword and the optional name are carried rather than dropped: a `key
/// primary { … }` block's identity is its name, and a diagnostic about the
/// block cites its kindword.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct TypedBlock<A> {
    pub doc: Option<DocComment>,
    pub kindword: Spanned<String>,
    pub name: Option<Spanned<String>>,
    pub attrs: A,
    /// Sub-blocks, still held: whether a block's kindword nests a second level
    /// at all is that kindword's to say.
    pub subs: Vec<SectionNode>,
    /// Whether the `{` delimiter was present in the source.
    pub open: bool,
    /// Whether the `}` delimiter was present in the source.
    pub close: bool,
    /// Whether a `;` terminated the block.
    pub semi: bool,
}

/// A typed block taken apart, with its attrs as a key/value listing.
///
/// What a generic walk over blocks reads: the kindword and the name are the
/// block's identity, the listing is its body, and the subs are still held
/// because whether they are dispatched at all depends on the kindword.
pub struct BlockParts {
    pub kindword: Spanned<String>,
    pub name: Option<Spanned<String>>,
    pub doc: Option<DocComment>,
    pub attrs: Vec<(String, crate::resolved::RVal)>,
    pub subs: Vec<SectionNode>,
}

impl<A> TypedBlock<A> {
    /// Carry the block's attrs to another vocabulary instantiation, keeping
    /// everything the block itself is: its kindword, its name, its doc comment
    /// and the sub-blocks it holds.
    pub fn map_attrs<B>(
        self,
        f: impl FnOnce(A) -> Result<B, Diagnostic>,
    ) -> Result<TypedBlock<B>, Diagnostic> {
        Ok(TypedBlock {
            doc: self.doc,
            kindword: self.kindword,
            name: self.name,
            attrs: f(self.attrs)?,
            subs: self.subs,
            open: self.open,
            close: self.close,
            semi: self.semi,
        })
    }
}

vocabulary! {
    /// The webhook `signature` block: the union of every scheme's fields.
    ///
    /// The raw config's shape is an internally tagged enum, which the bridge
    /// cannot mirror, so the model takes the union with every variant-specific
    /// field optional and `scheme` the one required key. Which fields the named
    /// scheme actually requires — and which are errors for it — is checked at
    /// lowering, against the raw enum as the source of truth.
    struct SignatureAttrs<V> {
        req scheme: Word,
        opt algorithm: V,
        opt header: V,
        opt format: V,
        opt key_id_header: V,
        opt sig_header: V,
        opt sig_format: V,
        opt timestamp_header: V,
        opt template: V,
        opt max_skew_secs: V,
        opt token_id_header: V,
    }

    /// `key primary { secret_file = "…"; }`, and its bearer-scheme `token`
    /// counterpart.
    ///
    /// One struct for both, because both are one secret named by the block: the
    /// id is the name, and which credential kind it is is the kindword.
    struct SecretFileAttrs<V> {
        req secret_file: V,
    }

    /// `replay_protection { component = "replay-generic"; store_path = …; }`.
    ///
    /// `component` is a plain attr naming an installed component package, not a
    /// class reference: the replay guard is webhook plumbing the system
    /// instantiates itself — no ports, no bindings, and so no module to import
    /// the name from.
    struct ReplayProtectionAttrs<V> {
        req component: V,
        req store_path: V,
        opt store_size_limit: V,
        opt config: V,
    }

    /// A hook block: `start_hooks { host = [...]; container = [...]; }`, and its
    /// `post_pull_hooks` and `startup_hooks` siblings.
    ///
    /// One struct for all three, because the config's three hook tables are the
    /// same two lists; which point in an agent's life the hooks run at is the
    /// kindword.
    struct HooksAttrs<V> {
        opt host: V,
        opt container: V,
    }

    /// `context_handoff { file = "context.facts"; mount = "ws"; }` — how the
    /// agent's context facts are kept. Every key is optional: an empty block
    /// says that Brenn keeps them.
    struct ContextHandoffAttrs<V> {
        opt file: V,
        opt mount: V,
        opt target_chars: V,
        opt chat_history_chars: V,
        opt bus_message_chars: V,
    }

    /// An `attachment_target import { … }` block: one upload affordance an app
    /// offers.
    ///
    /// `name` is the wire spelling and defaults to the block's own name, the
    /// same rule `slug` follows for an entity: a target whose identifier is not
    /// identifier-shaped states it, and every other one is named once.
    struct AttachmentTargetAttrs<V> {
        opt name: V,
        req label: V,
        req accept: V,
        opt multi: V,
    }

    /// `rate_limit { burst = 2; sustained_per_minute = 10; }` — the token
    /// bucket a tool grant throttles one participant's invocations with.
    ///
    /// Both keys required: a bucket with a capacity and no refill, or a refill
    /// and no capacity, is half a throttle, and which half was meant is not the
    /// language's to guess. That each is at least one is the runtime's rule,
    /// asserted where the bucket is built.
    struct RateLimitAttrs<V> {
        req burst: V,
        req sustained_per_minute: V,
    }

    /// `provide gmail-search { mcp_name = "GmailSearch"; … }` — one registry
    /// tool a component class answers calls to.
    ///
    /// The statement's name is the tool's canonical name. `mcp_name` is the
    /// bare suffix an MCP client sees after the server prefix; `input_schema`
    /// is JSON text, the one place a `.brenn` file carries JSON, because an
    /// inline table cannot spell a `$schema`-style key. What each value must
    /// be is the resolver's to check: the vocabulary closes the key set.
    struct ProvideAttrs<V> {
        req mcp_name: V,
        req description: V,
        req input_schema: V,
        opt max_concurrency: V,
        opt auto_approve: V,
        opt accepts_attachments: V,
    }

    /// The `handler` block of an attachment target: the union of every handler
    /// type's fields.
    ///
    /// The raw config's shape is an internally tagged enum, which the bridge
    /// cannot mirror, so the model takes the union with every type-specific
    /// field optional and `type` the one required key. Which fields the named
    /// type requires, and which are errors for it, is checked at lowering
    /// against the raw enum as the source of truth.
    struct HandlerAttrs<V> {
        req r#type: Word,
        opt program: V,
        opt args: V,
        opt file_roles: V,
        opt timeout_secs: V,
        opt cc_instructions: V,
    }
}

/// One context's kindword vocabulary: the sum it deserializes into, the legal
/// set the diagnostic names, the name arity of each kindword, and the dispatch
/// that selects between them, all from one list.
///
/// The parts have to agree and nothing else makes them: a kindword missing from
/// the legal set would give a correct parse and a wrong error message, and a
/// block whose identity is its name — `container cc`, `key primary` — written
/// without one would otherwise deserialize into something nothing can reference.
macro_rules! kindword_dispatch {
    (
        $(#[$enum_doc:meta])* enum $sum:ident;
        $(#[$const_doc:meta])* const $kindwords:ident;
        $(#[$fn_doc:meta])* fn $dispatch:ident;
        context $context:literal;
        $($word:literal $arity:ident => $variant:ident($attrs:ident)),+ $(,)?
    ) => {
        $(#[$enum_doc])*
        #[derive(Clone, Debug, PartialEq)]
        pub enum $sum<V = Spanned<Value>> {
            $($variant(Box<TypedBlock<$attrs<V>>>),)+
        }

        impl<V> $sum<V> {
            /// The kindword the block led with, and the sub-blocks it holds.
            pub fn parts(&self) -> (&Spanned<String>, &[SectionNode]) {
                match self {
                    $(Self::$variant(block) => (&block.kindword, &block.subs),)+
                }
            }

            /// Carry the block's value fields through `f`, giving the same
            /// block over a different value type.
            ///
            /// The same move `vocabulary!` makes, one level up: which
            /// vocabulary a block holds is its kindword's to say, so the sum
            /// crosses phases as a sum rather than being read back as an
            /// untyped map — which would resolve a token context as a
            /// reference, the failure the projection types exist to prevent.
            pub fn map_values<V2>(
                self,
                f: &mut impl FnMut(V) -> Result<V2, Diagnostic>,
            ) -> Result<$sum<V2>, Diagnostic> {
                Ok(match self {
                    $(Self::$variant(block) => $sum::$variant(Box::new(block.map_attrs(
                        |attrs| attrs.map_values(f),
                    )?)),)+
                })
            }
        }

        impl<V, V2> MapValues<V, V2> for $sum<V> {
            type Output = $sum<V2>;

            fn map_all(
                self,
                f: &mut impl FnMut(V) -> Result<V2, Diagnostic>,
            ) -> Result<Self::Output, Diagnostic> {
                self.map_values(f)
            }
        }

        impl<V> MapDepths for $sum<V> {
            /// Forwarded to the block's own vocabulary rather than written as
            /// the identity, so a kindworded vocabulary that grows a depth
            /// field is covered here without a second list.
            fn map_depths(
                self,
                f: &mut impl FnMut(&'static str, IntOrWord) -> Result<IntOrWord, Diagnostic>,
            ) -> Result<Self, Diagnostic> {
                Ok(match self {
                    $(Self::$variant(block) => $sum::$variant(Box::new(block.map_attrs(
                        |attrs| attrs.map_depths(f),
                    )?)),)+
                })
            }
        }

        impl $sum<crate::resolved::RVal> {
            /// The block taken apart: what it is, what it says, and what it
            /// holds.
            ///
            /// The kindword is what says which vocabulary the attrs came from,
            /// so a reader that walks blocks generically needs the listing and
            /// the word together or neither means anything.
            pub fn into_parts(self) -> BlockParts {
                match self {
                    $(Self::$variant(block) => BlockParts {
                        kindword: block.kindword,
                        name: block.name,
                        doc: block.doc,
                        attrs: block.attrs.entries(),
                        subs: block.subs,
                    },)+
                }
            }
        }

        $(#[$const_doc])*
        pub const $kindwords: &[&str] = &[$($word),+];

        $(#[$fn_doc])*
        pub fn $dispatch(node: &SectionNode) -> Result<$sum, Diagnostic> {
            let (kindword, span) = section_kindword(node);
            match kindword.as_str() {
                $($word => typed_block(node)
                    .and_then(|block| check_name(block, $word, &span, kindword_named!($arity)))
                    .map($sum::$variant),)+
                _ => Err(unknown_kindword(&kindword, span, $context, $kindwords)),
            }
        }
    };
}

/// Whether a kindword's block is identified by a name.
macro_rules! kindword_named {
    (named) => {
        true
    };
    (unnamed) => {
        false
    };
}

kindword_dispatch! {
    /// A sub-block of a `webhook` body, typed by its kindword.
    enum WebhookBlock;
    /// The kindwords a `webhook` body admits.
    const WEBHOOK_BLOCK_KINDWORDS;
    /// Type a `webhook` body's held sub-block.
    fn webhook_block;
    context "a webhook body";
    "signature" unnamed => Signature(SignatureAttrs),
    "key" named => Key(SecretFileAttrs),
    "token" named => Token(SecretFileAttrs),
    "replay_protection" unnamed => ReplayProtection(ReplayProtectionAttrs),
}

kindword_dispatch! {
    /// A sub-block of an `agent` body, typed by its kindword.
    enum AgentBlock;
    /// The kindwords an `agent` body admits.
    const AGENT_BLOCK_KINDWORDS;
    /// Type an `agent` body's held sub-block.
    fn agent_block;
    context "an agent body";
    "start_hooks" unnamed => StartHooks(HooksAttrs),
    "post_pull_hooks" unnamed => PostPullHooks(HooksAttrs),
    "startup_hooks" unnamed => StartupHooks(HooksAttrs),
    "context_handoff" unnamed => ContextHandoff(ContextHandoffAttrs),
    "attachment_target" named => AttachmentTarget(AttachmentTargetAttrs),
    // `integration_config ledger { env = { … }; }` — this app's overrides for
    // one integration, keyed by the integration's name. An open body, because
    // the config field is a `toml::Value` tree with no key vocabulary to
    // transcribe, the same shape the top-level `integration` section takes.
    // The DSL does not validate the name; an unrecognized name is a boot-time
    // panic.
    "integration_config" named => IntegrationConfig(OpenAttrs),
    // `tool git-repo-pull { allow { repo = "ws"; } }` — one named registry tool
    // this participant may invoke, and the ACL narrowing it. An open body, and
    // an empty one: everything a tool grant says is said in its sub-blocks.
    "tool" named => Tool(OpenAttrs),
}

kindword_dispatch! {
    /// A sub-block of an `attachment_target` body, typed by its kindword.
    enum AttachmentBlock;
    /// The kindwords an `attachment_target` body admits.
    const ATTACHMENT_BLOCK_KINDWORDS;
    /// Type an `attachment_target` body's held sub-block.
    fn attachment_block;
    context "an attachment_target body";
    "handler" unnamed => Handler(HandlerAttrs),
}

kindword_dispatch! {
    /// A sub-block of an instance body, typed by its kindword.
    ///
    /// One word today. The grammar admits sections here so that authority a
    /// component states about something other than a channel has somewhere to
    /// be written; which words mean anything stays closed and lives here.
    enum InstanceBlock;
    /// The kindwords an instance body admits.
    const INSTANCE_BLOCK_KINDWORDS;
    /// Type an instance body's held sub-block.
    fn instance_block;
    context "an instance body";
    "tool" named => Tool(OpenAttrs),
}

kindword_dispatch! {
    /// A named statement of a `component` class body, typed by its kindword.
    enum ClassBlock;
    /// The kindwords a `component` class body admits.
    const CLASS_BLOCK_KINDWORDS;
    /// Type a `component` class body's held statement.
    fn class_block;
    context "a component class body";
    "provide" named => Provide(ProvideAttrs),
}

kindword_dispatch! {
    /// A sub-block of a `tool` body, typed by its kindword.
    enum ToolBlock;
    /// The kindwords a `tool` body admits.
    const TOOL_BLOCK_KINDWORDS;
    /// Type a `tool` body's held sub-block.
    fn tool_block;
    context "a tool body";
    // One ACL clause: a flat map of `key = value` requirements, ANDed within
    // the block and ORed across the blocks a grant holds. The keys are the
    // tool's own resource attributes, which are a registration fact no document
    // can see, so the body is open and the registry checks the words at boot.
    "allow" unnamed => Allow(OpenAttrs),
    "rate_limit" unnamed => RateLimit(RateLimitAttrs),
}

// ── top-level configuration sections ─────────────────────────────────────────
//
// The declaration forms cover what a `.brenn` document says about entities:
// agents, channels, surfaces, remotes, webhooks, repos, mqtt clients, mcp
// servers. What is left of the configuration is the server's own settings, and
// those are written as generic sections — one per top-level config table, typed
// here by the same two-phase dispatch the sub-blocks use.
//
// A key is optional when its config counterpart has a default; required when it
// does not. `server`'s `public_url` is the one exception, and it is not a
// contradiction: its config counterpart is an `Option` whose absence is a
// load-time panic, and a positioned refusal at the block is what this layer can
// do better.
//
// What has no spelling at all, and is not an oversight: a container's
// per-integration overrides are a map of arbitrary nested tables with no key
// vocabulary to transcribe. The global `integrations` map has one — an
// `integration <name>` section with an open body, which is what `OpenAttrs` is
// for.
//
// The grammar has no top-level attr form, so a bare top-level scalar in
// `BrennConfig` is unwritable here; `repo_dir` is spelled in the `repo_sync`
// section, which is where the config holds it.
//
// Everything else in `BrennConfig` that is not a section here has a declaration
// form instead: channels, surfaces, agents, remotes, mqtt clients, webhooks,
// repos, mcp servers, connections and wasm consumers are written as
// declarations, not as configuration tables.

vocabulary! {
    /// The `server` section: the socket, the asset directories, and what the
    /// server believes about what is in front of it.
    struct ServerAttrs<V> {
        opt bind_address: V,
        opt static_dir: V,
        opt secure_cookies: V,
        opt trusted_proxy_hops: V,
        opt pid_file: V,
        /// Required: a server without it does not start, and refusing the block
        /// here says so at the block instead of at startup with no position.
        req public_url: V,
        /// Where Brenn keeps the users' third-party credentials. Required
        /// exactly when an `oauth_provider` is declared; checked at boot.
        opt vault_dir: V,
    }

    /// The `database` section.
    struct DatabaseAttrs<V> {
        opt path: V,
    }

    /// The `context_facts` section: when Brenn commits context facts, and where
    /// it pushes those it keeps.
    struct ContextFactsAttrs<V> {
        opt remote: V,
        opt commit_idle_secs: V,
        opt commit_max_secs: V,
    }

    /// The `logging` section. The two levels are token contexts: a level is a
    /// bare word here, and which words name a level is lowering's table.
    struct LoggingAttrs<V> {
        opt log_dir: V,
        opt console_level: Word,
        opt file_level: Word,
    }

    /// The `security` section: the rate-limit buckets and the body-size caps.
    struct SecurityAttrs<V> {
        opt auth_rate_interval_secs: V,
        opt auth_rate_burst: V,
        opt global_rate_interval_secs: V,
        opt global_rate_burst: V,
        opt asset_rate_interval_secs: V,
        opt asset_rate_burst: V,
        opt auth_body_limit: V,
        opt global_body_limit: V,
        opt upload_body_limit: V,
        opt max_image_long_edge: V,
    }

    /// The `alerting` section: the shared rate limit. Which backend delivers the
    /// alerts is the `ntfy` or `mail` sub-block.
    ///
    /// Both keys are required: an alerting section that names no limit says
    /// nothing about the only thing it is for.
    struct AlertingAttrs<V> {
        req max_alerts: V,
        req window_secs: V,
    }

    /// `ntfy { url = "…"; }`.
    struct NtfyAttrs<V> {
        req url: V,
    }

    /// `mail { to = "…"; }`.
    struct MailAttrs<V> {
        req to: V,
        opt subject_label: V,
    }

    /// The `claude_defaults` section: what every agent starts from.
    struct ClaudeDefaultsAttrs<V> {
        opt mcp_script_path: V,
        opt tool_cli_path: V,
        opt model: V,
        opt profile_token_dir: V,
    }

    /// A `claude_profile` block: one Claude account, as a token file or an
    /// API key file.
    ///
    /// Every key optional, so the block-less form `claude_profile main;` states
    /// a whole profile — a token profile whose path follows the
    /// `claude_defaults.profile_token_dir` convention. `api_key_file` makes
    /// it a key profile, the only kind the last three keys apply to.
    struct ClaudeProfileAttrs<V> {
        opt token_file: V,
        opt api_key_file: V,
        opt expires: V,
        opt budget_usd: V,
        opt reset_tz: V,
        opt exhausted_markers: V,
    }

    /// An `oauth_provider` block: one authorization server Brenn connects
    /// users' accounts through. The block's name is the provider's slug.
    struct OAuthProviderAttrs<V> {
        req app_name: V,
        req client_secret_file: V,
        req authorize_url: V,
        req token_url: V,
        opt revoke_url: V,
        req userinfo_url: V,
        req account_field: V,
        opt base_scopes: V,
        req scope_sets: V,
        opt extra_authorize_params: V,
        req api_hosts: V,
        opt max_response_bytes: V,
    }

    /// An `api_key_provider` block: one service Brenn sends a key to. The
    /// block's name is the provider's slug, shared with `oauth_provider`
    /// names. The key is sent as the value of `header`: either the
    /// deployment's, named by `key_file`, or a user's, named by one of the
    /// block's `account` sub-blocks.
    struct ApiKeyProviderAttrs<V> {
        opt key_file: V,
        req header: V,
        req api_hosts: V,
        opt max_response_bytes: V,
    }

    /// `account alice-work { user = "alice"; key_file = "…"; default = true; }`
    /// inside an `api_key_provider`: one user's key, under the name a call
    /// passes as `account`.
    struct ApiKeyAccountAttrs<V> {
        req user: V,
        req key_file: V,
        opt default: V,
    }

    /// The `repo_sync` section: where repo clones live, how often repos are
    /// polled, and when a pending event is too old to inject.
    struct RepoSyncAttrs<V> {
        opt repo_dir: V,
        opt poll_interval_secs: V,
        opt stale_conversation_days: V,
    }

    /// The `messaging` section: the bus-wide defaults a `channel` body
    /// overrides.
    ///
    /// The three defaults that name a policy are token contexts, exactly as
    /// their per-channel counterparts in [`ChannelAttrs`] are.
    struct MessagingAttrs<V> {
        opt default_send_budget: V,
        opt max_body_bytes: V,
        opt default_noise: Word,
        opt default_sink: Word,
        opt default_wake_min: Word,
        opt archive_path: V,
        opt default_send_rate: V,
        opt max_blob_bytes: V,
        opt blob_budget_bytes: V,
        opt blob_dir: V,
    }

    /// The `observability` section. The usage sub-section is a `usage`
    /// sub-block.
    struct ObservabilityAttrs<V> {
        opt surface_error_channel: V,
        opt surface_error_publish_floor: Word,
    }

    /// `usage { session_gap_minutes = 30; }`.
    struct UsageAttrs<V> {
        opt session_gap_minutes: V,
    }

    /// The `surface_description` section: the namespace the derived help and
    /// geometry channels hang under, and the heartbeat cadence.
    struct SurfaceDescriptionAttrs<V> {
        opt prefix: V,
        opt status_interval_secs: V,
    }

    /// The `llm_chat` section: chat-over-pubsub.
    struct LlmChatAttrs<V> {
        opt prefix: V,
        opt retained_window: V,
        opt wake_min: Word,
        opt idle_timeout_secs: V,
    }

    /// The `pwa_push` section: the VAPID identity and the endpoint allowlist.
    struct PwaPushAttrs<V> {
        opt keypair_file: V,
        opt subject: V,
        opt endpoint_host_allowlist: V,
        opt endpoint_host_allowlist_enforce: V,
    }

    /// The `automation` section: the per-job and per-app caps.
    struct AutomationAttrs<V> {
        opt max_fires_per_hour_per_job: V,
        opt max_error_reports_per_hour_per_job: V,
        opt consecutive_failures_to_disable: V,
        opt max_jobs_per_app: V,
        opt max_fires_per_day_per_app: V,
    }

    /// The `events` section: how long a delivered event is kept.
    struct EventsAttrs<V> {
        opt delivered_retention_days: V,
    }

    /// The `wasm` section: the host-wide default store cap.
    struct WasmAttrs<V> {
        opt store_size_limit: V,
    }

    /// The `watchdog` section: the bridge-wedge sweep.
    struct WatchdogAttrs<V> {
        opt sweep_interval_secs: V,
        opt wedge_grace_secs: V,
    }

    /// `container cc { image = "…"; home_dir = "…"; }` — the block's name is the
    /// name an agent references.
    ///
    /// `image` and `home_dir` are required; the home directory is the
    /// container's persistent state root.
    struct ContainerAttrs<V> {
        req image: V,
        req home_dir: V,
        opt container_home: V,
        opt extra_mounts: V,
        opt extra_args: V,
        opt tool_socket_selinux_context: V,
    }
}

kindword_dispatch! {
    /// A top-level configuration section, typed by its kindword.
    enum ConfigBlock;
    /// The kindwords a document admits as a top-level section.
    const CONFIG_BLOCK_KINDWORDS;
    /// Type a top-level held section.
    fn config_block;
    context "a document";
    "server" unnamed => Server(ServerAttrs),
    "database" unnamed => Database(DatabaseAttrs),
    "context_facts" unnamed => ContextFacts(ContextFactsAttrs),
    "logging" unnamed => Logging(LoggingAttrs),
    "security" unnamed => Security(SecurityAttrs),
    "alerting" unnamed => Alerting(AlertingAttrs),
    "claude_defaults" unnamed => ClaudeDefaults(ClaudeDefaultsAttrs),
    "repo_sync" unnamed => RepoSync(RepoSyncAttrs),
    "messaging" unnamed => Messaging(MessagingAttrs),
    "observability" unnamed => Observability(ObservabilityAttrs),
    "surface_description" unnamed => SurfaceDescription(SurfaceDescriptionAttrs),
    "llm_chat" unnamed => LlmChat(LlmChatAttrs),
    "pwa_push" unnamed => PwaPush(PwaPushAttrs),
    "automation" unnamed => Automation(AutomationAttrs),
    "events" unnamed => Events(EventsAttrs),
    "wasm" unnamed => Wasm(WasmAttrs),
    "watchdog" unnamed => Watchdog(WatchdogAttrs),
    "container" named => Container(ContainerAttrs),
    "claude_profile" named => ClaudeProfile(ClaudeProfileAttrs),
    "oauth_provider" named => OAuthProvider(OAuthProviderAttrs),
    "api_key_provider" named => ApiKeyProvider(ApiKeyProviderAttrs),
    "integration" named => Integration(OpenAttrs),
}

kindword_dispatch! {
    /// The backend an `alerting` section delivers through.
    enum AlertingBlock;
    /// The kindwords an `alerting` body admits.
    const ALERTING_BLOCK_KINDWORDS;
    /// Type an `alerting` body's held sub-block.
    fn alerting_block;
    context "an alerting body";
    "ntfy" unnamed => Ntfy(NtfyAttrs),
    "mail" unnamed => Mail(MailAttrs),
}

kindword_dispatch! {
    /// A sub-block of an `api_key_provider` section.
    enum ApiKeyProviderBlock;
    /// The kindwords an `api_key_provider` body admits.
    const API_KEY_PROVIDER_BLOCK_KINDWORDS;
    /// Type an `api_key_provider` body's held sub-block.
    fn api_key_provider_block;
    context "an api_key_provider body";
    "account" named => Account(ApiKeyAccountAttrs),
}

kindword_dispatch! {
    /// A sub-block of an `observability` section.
    enum ObservabilityBlock;
    /// The kindwords an `observability` body admits.
    const OBSERVABILITY_BLOCK_KINDWORDS;
    /// Type an `observability` body's held sub-block.
    fn observability_block;
    context "an observability body";
    "usage" unnamed => Usage(UsageAttrs),
}

/// The kindword a held section leads with, and where it was written.
///
/// A section node always carries exactly one kindword — the grammar admits no
/// other shape — so a node that does not is a broken tree, not bad input.
pub fn section_kindword(node: &SectionNode) -> (String, Span) {
    let section = node.node().read();
    let kindword = section
        .child_kindword()
        .expect("a section node carries exactly one kindword");
    let span = kindword.read().span().clone();
    let text = span
        .text_str()
        .expect("a parsed node's span carries its source")
        .to_owned();
    (text, span)
}

/// The name a section was written with, if it carries one.
///
/// Read from the CST beside [`section_kindword`] rather than from a
/// deserialized block, so a section whose body is refused still answers what it
/// was.
pub(crate) fn section_name(node: &SectionNode) -> Option<String> {
    let section = node.node().read();
    let name = section
        .maybe_name()
        .expect("a section node carries at most one name")?;
    let text = name
        .read()
        .span()
        .text_str()
        .expect("a parsed node's span carries its source")
        .to_owned();
    Some(text)
}

/// How a section is identified where at most one of it is admitted: the
/// kindword alone when it is unnamed, `"<kindword> <name>"` when it is named.
///
/// The one spelling of that key, shared by every layer that counts section
/// multiplicity, so neither can count a different thing.
pub fn section_key(kindword: &str, name: Option<&str>) -> String {
    match name {
        Some(name) => format!("{kindword} {name}"),
        None => kindword.to_owned(),
    }
}

/// Re-enter the bridge with the target the kindword selected.
pub(crate) fn typed_block<A>(node: &SectionNode) -> Result<Box<TypedBlock<A>>, Diagnostic>
where
    TypedBlock<A>: serde::de::DeserializeOwned,
{
    crate::de::from_section_cst::<TypedBlock<A>>(node.node())
        .map(Box::new)
        .map_err(Diagnostic::from_deserialize_error)
}

/// Refuse a block written with the wrong name arity for its kindword.
///
/// A `container` or a `key` is identified by its name, so one written without
/// one defines something nothing can reference; a `server` has no name to carry,
/// so one written with a name says something the document then drops.
fn check_name<A>(
    block: Box<TypedBlock<A>>,
    kindword: &str,
    span: &Span,
    named: bool,
) -> Result<Box<TypedBlock<A>>, Diagnostic> {
    match (named, block.name.as_ref()) {
        (true, None) => Err(Diagnostic::at(
            format!("a `{kindword}` block is named: `{kindword} <name> {{ … }}`"),
            span.clone(),
        )),
        (false, Some(name)) => Err(Diagnostic::at(
            format!("a `{kindword}` block takes no name"),
            name.span().clone(),
        )),
        _ => Ok(block),
    }
}

fn unknown_kindword(kindword: &str, span: Span, context: &str, legal: &[&str]) -> Diagnostic {
    Diagnostic::at(
        format!(
            "`{kindword}` is not a block {context} admits; expected one of {}",
            legal.join(", ")
        ),
        span,
    )
}

/// The doc comment attached to a declaration, one entry per `///` line.
///
/// Attachment is positional and always to the following declaration; blank
/// lines and `//` comments in between do not detach it.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct DocComment {
    pub lines: Vec<DocLine>,
}

/// One `///` line of a doc comment.
///
/// The line's trailing newline, the next line's indentation and any blank lines
/// between two lines are one lexeme the grammar keeps so the formatter can put
/// its own break where they were. It is layout and not content, so `nl` is
/// named here only to be thrown away — named rather than merely omitted, so
/// that the unknown-field guard every other struct in this file relies on stays
/// on and a third label the grammar grows cannot slip past unnoticed.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct DocLine {
    pub content: Spanned<String>,
    #[serde(rename = "nl")]
    pub _nl: serde::de::IgnoredAny,
}

/// A value in any value position.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub enum Value {
    Str(StrLit),
    Fstr(FStr),
    Raw(Spanned<String>),
    Int(Spanned<i64>),
    Flt(Spanned<f64>),
    Bool(Spanned<bool>),
    Ref(PathRef),
    List(ValueList),
    Table(InlineTable),
    M(Matcher),
}

/// `[subscribe, publish, takeover]`.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ValueList {
    pub items: Vec<Spanned<Value>>,
}

/// `{ retain_depth = 64, push_depth = 8 }`.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct InlineTable {
    pub entries: AttrMap,
}

/// `prefix "brenn:alice-desk."`, with an optional attribute tail.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Matcher {
    pub kind: Spanned<String>,
    pub val: MatcherVal,
    pub tail: Option<InlineTable>,
}

/// A matcher's payload: a literal address, or a path naming a channel.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub enum MatcherVal {
    Lit(Spanned<StrLike>),
    Chan(PathRef),
}

/// What a value is, for a diagnostic that has to say what it found.
fn value_kind(value: &Value) -> &'static str {
    match value {
        Value::Str(_) => "a string",
        Value::Fstr(_) => "an f-string",
        Value::Raw(_) => "a raw string",
        Value::Int(_) => "an integer",
        Value::Flt(_) => "a float",
        Value::Bool(_) => "a boolean",
        Value::Ref(_) => "a reference",
        Value::List(_) => "a list",
        Value::Table(_) => "an inline table",
        Value::M(_) => "a matcher",
    }
}

/// A bare identifier written where a value goes: `abi = processor;`, `access =
/// container;`, a plane word, a matcher kind.
///
/// A token context is what makes sigil-free references safe — in these
/// positions an identifier is a word, not a name to resolve. Which words are
/// legal is not checked here: the spelling tables live in the config enums and
/// are consulted at lowering. What is recorded is that this position is a
/// token.
#[derive(Debug, Clone, PartialEq)]
pub struct Word {
    pub name: Spanned<String>,
}

impl Word {
    /// Project a value written in a token context.
    ///
    /// A dotted or `::`-qualified reference is refused: a word has exactly one
    /// segment, and anything longer is a name someone expected to resolve.
    pub fn from_value(value: &Spanned<Value>) -> Result<Word, Diagnostic> {
        match value.value() {
            Value::Ref(path) if path.segs.is_empty() => Ok(Word {
                name: path.head.clone(),
            }),
            Value::Ref(_) => Err(Diagnostic::at(
                "expected a bare word, found a qualified reference",
                value.span().clone(),
            )),
            other => Err(Diagnostic::at(
                format!("expected a bare word, found {}", value_kind(other)),
                value.span().clone(),
            )),
        }
    }

    /// The word as written.
    pub fn as_str(&self) -> &str {
        self.name.value()
    }
}

/// A list of bare identifiers: `grants = [subscribe, publish, takeover];`.
#[derive(Debug, Clone, PartialEq)]
pub struct WordList {
    pub words: Vec<Word>,
}

impl WordList {
    /// Project a value written where a list of tokens goes.
    pub fn from_value(value: &Spanned<Value>) -> Result<WordList, Diagnostic> {
        let Value::List(list) = value.value() else {
            return Err(Diagnostic::at(
                format!(
                    "expected a list of bare words, found {}",
                    value_kind(value.value())
                ),
                value.span().clone(),
            ));
        };
        let words = list
            .items
            .iter()
            .map(Word::from_value)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(WordList { words })
    }
}

/// The one spelling of an unbounded window.
///
/// A depth position reads a reference as a name to resolve, so this word has to
/// be recognised before the lookup and cannot be declared as anything else: a
/// constant or a parameter spelled this way is refused at its declaration.
pub const UNBOUNDED: &str = "unbounded";

/// A field that takes an integer, one token standing in for it, or a name that
/// resolves to one — the depth fields.
///
/// The only word in these positions is `unbounded`; every other reference is a
/// name resolved to the integer it names. The parse form records what was
/// written; the resolved form holds a count wherever a name was.
#[derive(Debug, Clone, PartialEq)]
pub enum IntOrWord {
    Int(Spanned<i64>),
    /// A reference written where a count goes: the word `unbounded`, or a name
    /// resolution replaces with the integer it names. After resolution the only
    /// `Name` that remains is `unbounded`.
    Name {
        path: PathRef,
        span: Span,
    },
}

impl IntOrWord {
    /// Project a value written where either arm is legal.
    pub fn from_value(value: &Spanned<Value>) -> Result<IntOrWord, Diagnostic> {
        match value.value() {
            Value::Int(count) => Ok(IntOrWord::Int(count.clone())),
            Value::Ref(path) => Ok(IntOrWord::Name {
                path: path.clone(),
                span: value.span().clone(),
            }),
            other => Err(Diagnostic::at(
                format!(
                    "expected a count, the word `unbounded`, or a name that resolves to a \
                     count, found {}",
                    value_kind(other)
                ),
                value.span().clone(),
            )),
        }
    }

    /// Whether this is the word an unbounded window is spelled with.
    ///
    /// After resolution the only `Name` that remains is `unbounded`; every
    /// other name has been replaced by the count it named.
    pub fn is_unbounded(&self) -> bool {
        matches!(self, IntOrWord::Name { path, .. } if path.is_unbounded())
    }
}

/// The word a lifetime spells "no lifetime" with.
pub const FOREVER: &str = "forever";

/// A count of seconds, or the word `forever`.
///
/// A projection, final at parse time: the word is read as a word and never
/// looked up, and a count is written as a literal.
#[derive(Debug, Clone, PartialEq)]
pub enum SecsOrForever {
    Secs(Spanned<i64>),
    Forever(Span),
}

impl SecsOrForever {
    /// Project a value written where a lifetime goes.
    pub fn from_value(value: &Spanned<Value>) -> Result<SecsOrForever, Diagnostic> {
        match value.value() {
            Value::Int(count) => Ok(SecsOrForever::Secs(count.clone())),
            Value::Ref(path) if path.segs.is_empty() && path.head.value() == FOREVER => {
                Ok(SecsOrForever::Forever(value.span().clone()))
            }
            other => Err(Diagnostic::at(
                format!(
                    "expected a count of seconds or the word `{FOREVER}`, found {}",
                    value_kind(other)
                ),
                value.span().clone(),
            )),
        }
    }

    /// Where it was written.
    pub fn span(&self) -> &Span {
        match self {
            SecsOrForever::Secs(count) => count.span(),
            SecsOrForever::Forever(span) => span,
        }
    }
}

/// The four projections deserialize by reading the value and projecting it.
///
/// Reading `Spanned<Value>` first is what gives `from_value` the span, and the
/// refusal returns through [`positioned_error`], so the bridge path reports the
/// same message and position as a direct `from_value` call.
///
/// The diagnostic is handed to `positioned_error` with its own message, and
/// nothing in this crate calls `serde::de::Error::custom` between that hand-off
/// and the return — the condition `positioned_error`'s contract states for the
/// position to survive.
macro_rules! projection_deserialize {
    ($target:ty) => {
        impl<'de> Deserialize<'de> for $target {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let value = Spanned::<Value>::deserialize(deserializer)?;
                <$target>::from_value(&value)
                    .map_err(|error| positioned_error(DeserializeError::from(error)))
            }
        }
    };
}

projection_deserialize!(Word);
projection_deserialize!(WordList);
projection_deserialize!(IntOrWord);
projection_deserialize!(SecsOrForever);

/// Anywhere a string literal or an f-string is equally legal.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub enum StrLike {
    Str(StrLit),
    Fstr(FStr),
}

/// A plain string: escapes, never interpolation.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct StrLit {
    pub parts: Vec<StrPart>,
}

/// A piece of a plain string. Escape decoding is resolver work; the model
/// carries the pieces so a diagnostic can cite the offending one.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub enum StrPart {
    Esc(Spanned<String>),
    Frag(Spanned<String>),
}

/// An f-string: escapes, `{{`/`}}` for literal braces, and `{path}`
/// interpolation.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct FStr {
    pub parts: Vec<FStrPart>,
}

/// A piece of an f-string.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub enum FStrPart {
    Esc(Spanned<String>),
    Brace(Spanned<BraceEscape>),
    Interp(PathRef),
    Frag(Spanned<String>),
}

/// Which literal brace `{{` or `}}` stood for.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub enum BraceEscape {
    Open,
    Close,
}

/// A dotted and/or `::`-qualified reference. Whether the segments name modules,
/// instances, or a mix of both is resolution's problem.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PathRef {
    pub head: Spanned<String>,
    pub segs: Vec<PathSeg>,
}

impl PathRef {
    /// Whether this is the bare word an unbounded window is spelled with.
    ///
    /// One home for the rule "a bare head, no segments, spelled `unbounded`",
    /// because the two ends of one pipeline turn on it: what a depth reads as a
    /// word rather than looking up, and what lowering accepts as an unbounded
    /// window.
    pub fn is_unbounded(&self) -> bool {
        self.segs.is_empty() && self.head.value() == UNBOUNDED
    }

    /// The path as written, separators included.
    ///
    /// For a diagnostic that has to name the reference the author typed rather
    /// than the head alone, which is what a table-field constant or a
    /// module-qualified name reduces to otherwise.
    pub fn spelling(&self) -> String {
        let mut text = self.head.value().clone();
        for seg in &self.segs {
            let (separator, name) = match seg {
                PathSeg::Module(seg) => ("::", &seg.name),
                PathSeg::Inst(seg) => (".", &seg.name),
            };
            text.push_str(separator);
            text.push_str(name.value());
        }
        text
    }
}

/// One segment of a path.
///
/// The separator is what the variant says; the payload is the name it
/// introduced, which is why both variants carry the same shape.
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub enum PathSeg {
    /// `::name` — a module qualification.
    Module(Seg),
    /// `.name` — an entity inside an instantiated assembly.
    Inst(Seg),
}

/// The name a path segment introduced.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Seg {
    pub name: Spanned<String>,
}

/// A body's `key = value;` entries, in source order.
///
/// A keyed region, so a key repeated in one body is refused before this sees
/// either entry. Order is preserved because a later diagnostic that cites two
/// entries should cite them in the order they were written.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct AttrMap {
    entries: Vec<(String, Spanned<Value>)>,
}

impl AttrMap {
    /// The entries, in source order.
    pub fn entries(&self) -> &[(String, Spanned<Value>)] {
        &self.entries
    }

    /// The value written for `key`, if any.
    pub fn get(&self, key: &str) -> Option<&Spanned<Value>> {
        self.entries
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value)
    }

    /// How many entries were written.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether the body wrote no entries at all.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// One `key = value;` entry as its target sees it.
///
/// The key is what selected the field, so the element the bridge hands over is
/// the entry minus its key. Every field of a typed attr vocabulary is therefore
/// an `Attr<T>`, never a bare `T`.
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Attr<T> {
    pub value: T,
}

impl<'de> Deserialize<'de> for AttrMap {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(AttrMapVisitor)
    }
}

struct AttrMapVisitor;

impl<'de> Visitor<'de> for AttrMapVisitor {
    type Value = AttrMap;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a body of `key = value;` entries")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<AttrMap, A::Error> {
        let mut entries = Vec::new();
        while let Some((key, entry)) = access.next_entry::<String, Attr<Spanned<Value>>>()? {
            entries.push((key, entry.value));
        }
        Ok(AttrMap { entries })
    }
}

#[cfg(test)]
mod tests {
    //! What only a crate-internal caller can reach: re-entering a held section
    //! with a target this crate does not export a dispatch for.

    use super::*;
    use crate::parse_str;

    /// Type a held section with a caller-chosen vocabulary.
    fn typed<A>(node: &SectionNode) -> Result<TypedBlock<A>, Diagnostic>
    where
        TypedBlock<A>: serde::de::DeserializeOwned,
    {
        crate::de::from_section_cst::<TypedBlock<A>>(node.node())
            .map_err(Diagnostic::from_deserialize_error)
    }

    /// The key set a vocabulary emits is the keys it admits, in declaration
    /// order and in their wire spelling — a raw identifier loses its prefix,
    /// because that is how the key is written in a document.
    #[test]
    fn a_vocabulary_states_its_keys_as_data() {
        assert_eq!(
            OutTail::<()>::KEYS,
            [
                "urgency",
                "publish_per_activation",
                "publish_capacity",
                "non_text",
                "qos",
                "retain",
                "lifetime_secs",
                "outcomes",
                "reply_topic"
            ]
        );
        assert_eq!(
            SubscribeTail::KEYS,
            ["push_depth", "retain_depth", "noise", "wake_min"]
        );
        assert!(HandlerAttrs::<()>::KEYS.contains(&"type"));
        assert!(!HandlerAttrs::<()>::KEYS.iter().any(|key| key.contains('#')));
    }

    /// A section's `subs` are the sections written inside it, and they stay out
    /// of the enclosing body's attrs: the recursion is structural, not flattened.
    #[test]
    fn a_nested_section_lands_in_its_parents_subs() {
        let file = parse_str(
            "server {\n    bind = \"127.0.0.1:3000\";\n    tls alpha {\n        cert = \"/etc/brenn/alice.pem\";\n    }\n}\n",
            "t.brenn",
        )
        .expect("a parse");
        let held = file.sections().next().expect("one top-level section");

        let block: TypedBlock<AttrMap> = typed(held).expect("a generic body");
        assert_eq!(block.kindword.value(), "server");
        assert!(block.attrs.get("bind").is_some());
        assert!(
            block.attrs.get("tls").is_none(),
            "the sub-block is not an attr of its parent"
        );

        assert_eq!(block.subs.len(), 1);
        let inner: TypedBlock<AttrMap> = typed(&block.subs[0]).expect("the nested body");
        assert_eq!(inner.kindword.value(), "tls");
        assert_eq!(inner.name.expect("the block is named").value(), "alpha");
        assert!(inner.attrs.get("cert").is_some());
        assert!(inner.subs.is_empty());
    }

    /// The vocabulary the list and integer projections are exercised through.
    ///
    /// Its own, rather than a shipped one: what is under test is the bridge path
    /// — which is not the path a direct `from_value` call takes — and it should
    /// stay under test however the shipped vocabularies come to spell their
    /// fields.
    #[derive(Clone, Debug, Deserialize, PartialEq)]
    #[serde(deny_unknown_fields)]
    struct ProjectionAttrs {
        planes: Attr<WordList>,
        depth: Attr<IntOrWord>,
    }

    #[test]
    fn the_list_and_integer_projections_carry_their_values_through_the_bridge() {
        let file = parse_str(
            "probe {\n    planes = [subscribe, publish];\n    depth = unbounded;\n}\n",
            "t.brenn",
        )
        .expect("a parse");
        let held = file.sections().next().expect("one section");
        let block: TypedBlock<ProjectionAttrs> = typed(held).expect("both projections");

        let spellings: Vec<&str> = block
            .attrs
            .planes
            .value
            .words
            .iter()
            .map(Word::as_str)
            .collect();
        assert_eq!(spellings, ["subscribe", "publish"]);

        assert!(
            block.attrs.depth.value.is_unbounded(),
            "the reference arm, holding the one word a depth spells"
        );
    }

    #[test]
    fn a_projection_refusal_is_positioned_at_the_element_or_at_the_value() {
        let error = projection_refusal(
            "probe {\n    planes = [subscribe, \"publish\"];\n    depth = 8;\n}\n",
        );
        assert_eq!(error.message, "expected a bare word, found a string");
        assert_eq!(error.line_col(), Some((2, 26)));

        let error =
            projection_refusal("probe {\n    planes = [subscribe];\n    depth = \"8\";\n}\n");
        assert!(
            error.message.contains("a count, the word `unbounded`"),
            "{}",
            error.message
        );
        assert_eq!(error.line_col(), Some((3, 13)));
    }

    /// A list written over several lines, refused at its second element — on
    /// a later line than the `[` at `(2, 14)`, so only the element's own
    /// position satisfies the assertion.
    const LATER_LINE_ELEMENT: &str = "probe {\n    planes = [\n        subscribe,\n        \"publish\"\n    ];\n    depth = 8;\n}\n";

    /// The first section of `source`, typed through the bridge.
    fn typed_source<A>(source: &str) -> Result<TypedBlock<A>, Diagnostic>
    where
        TypedBlock<A>: serde::de::DeserializeOwned,
    {
        let file = parse_str(source, "t.brenn").expect("a parse");
        let held = file.sections().next().expect("one section");
        typed(held)
    }

    /// The bridge refusal for a `ProjectionAttrs` body written as `source`.
    fn projection_refusal(source: &str) -> Diagnostic {
        typed_source::<ProjectionAttrs>(source).expect_err("the body is refused")
    }

    #[test]
    fn a_bad_element_on_a_later_line_is_refused_at_that_element() {
        let error = projection_refusal(LATER_LINE_ELEMENT);
        assert_eq!(error.message, "expected a bare word, found a string");
        assert_eq!(error.line_col(), Some((4, 9)));
    }

    #[test]
    fn a_qualified_reference_element_is_refused_at_that_element() {
        let error = projection_refusal(
            "probe {\n    planes = [subscribe, alice.desk];\n    depth = 8;\n}\n",
        );
        assert_eq!(
            error.message,
            "expected a bare word, found a qualified reference"
        );
        assert_eq!(error.line_col(), Some((2, 26)));
    }

    #[test]
    fn an_empty_list_projects_to_no_words() {
        let block: TypedBlock<ProjectionAttrs> =
            typed_source("probe {\n    planes = [];\n    depth = 8;\n}\n")
                .expect("an empty list is a list");
        assert!(block.attrs.planes.value.words.is_empty());
    }

    #[test]
    fn a_scalar_where_a_list_goes_is_refused_at_the_value() {
        let error = projection_refusal("probe {\n    planes = subscribe;\n    depth = 8;\n}\n");
        assert_eq!(
            error.message,
            "expected a list of bare words, found a reference"
        );
        assert_eq!(error.line_col(), Some((2, 14)));
    }

    #[test]
    fn a_bad_element_reads_the_same_on_the_direct_and_bridge_paths() {
        let bridge = projection_refusal(LATER_LINE_ELEMENT);

        let block: TypedBlock<AttrMap> = typed_source(LATER_LINE_ELEMENT).expect("a generic body");
        let planes = block.attrs.get("planes").expect("the list is written");
        let direct = WordList::from_value(planes).expect_err("the second element is a string");

        assert_eq!(direct.message, bridge.message);
        assert_eq!(direct.line_col(), bridge.line_col());
        assert_eq!(direct.line_col(), Some((4, 9)));
    }
}
