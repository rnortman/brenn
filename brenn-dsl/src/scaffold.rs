//! Guest scaffolding generated from a component specification.
//!
//! One `.brenn` specification names one component class, and that class states
//! the whole shape of the component's port surface: which ports it has, which
//! way each faces, and which capabilities it needs. Every one of those facts is
//! spelled as a free string on both sides of the ABI today, so a typo is caught
//! at first publish rather than at compile. This module turns the class into a
//! Rust module the guest crate compiles: an enum over the inbound ports, a
//! second one over the ports it answers sync calls on, a payload marker trait
//! and a typed publish handle per outbound port — of its own type for a port
//! that declares parameters or is typed to MQTT — a call handle per `call` port,
//! the raw names for the parts of the SDK that still take one, an enum over the
//! tools the class provides, and a re-export per capability the spec declares. No SDK entry point for a sync or a call
//! port takes a string; the string constants remain for `publish` and its kin.
//!
//! The specification is the source of truth, and the bytes generated from are
//! the bytes the package embeds and the host hash-binds at boot, so a guest
//! that compiles is a guest whose ports agree with what a deployment can wire.
//!
//! Layout is not this module's problem: what it writes is run through rustfmt
//! by the build rule that generates the file, so the emitter states the code
//! and the toolchain states how it looks. Predicting the layout here would be a
//! second copy of rustfmt's heuristics, correct only for the shapes a fixture
//! happens to cover.
//!
//! Validation here is deliberately minimal. The compiler — class resolution in
//! [`crate::resolve`] — remains the sole authority on what a specification may
//! say; this module refuses only what it cannot emit, so it never becomes a
//! second opinion on legality.

use std::collections::BTreeSet;
use std::fmt::Write as _;

use brenn_envelope::grants::ComponentGrant;

use crate::diag::Diagnostic;
use crate::model::{ClassBlock, ComponentClass, DocComment, File, PortDecl, StrLike};
use crate::resolve::{decode_str, port_dir};
use crate::resolved::{Abi, PortDir};

/// The one component class a scaffold is generated from.
///
/// A module holds exactly one class, or `class` names which of them to take.
/// Non-class items are ignored: a specification shipping an assembly beside its
/// class is ordinary, and an assembly is deployment vocabulary with no guest
/// surface.
pub fn select_class<'a>(
    file: &'a File,
    class: Option<&str>,
    filename: &str,
) -> Result<&'a ComponentClass, Diagnostic> {
    let classes: Vec<&ComponentClass> = file.components().collect();
    match class {
        Some(wanted) => classes
            .iter()
            .copied()
            .find(|candidate| candidate.name.value() == wanted)
            .ok_or_else(|| {
                Diagnostic::unpositioned(
                    format!(
                        "no component class named `{wanted}` in this module; it declares {}",
                        name_list(&classes)
                    ),
                    filename,
                )
            }),
        None => match classes.as_slice() {
            [only] => Ok(only),
            [] => Err(Diagnostic::unpositioned(
                "this module declares no component class, so there is no port surface to \
                 generate from"
                    .to_string(),
                filename,
            )),
            [first, second, ..] => {
                let mut error = Diagnostic::at(
                    format!(
                        "this module declares {} component classes; name the one to generate \
                         from with `--class <Name>`",
                        classes.len()
                    ),
                    first.name.span().clone(),
                );
                error.related.push((
                    "another class is declared here".to_string(),
                    second.name.span().clone(),
                ));
                Err(error)
            }
        },
    }
}

/// The classes a module declares, for a refusal that has to list them.
fn name_list(classes: &[&ComponentClass]) -> String {
    if classes.is_empty() {
        return "none".to_string();
    }
    classes
        .iter()
        .map(|class| format!("`{}`", class.name.value()))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The Rust source of the guest module for one specification.
///
/// `spec_basename` is what the generated header names as its input; it is
/// carried rather than derived so a caller generating from text in memory says
/// what the text is. `filename` is what an unpositioned diagnostic names.
pub fn generate(
    file: &File,
    class: Option<&str>,
    spec_basename: &str,
    filename: &str,
) -> Result<String, Diagnostic> {
    let class = select_class(file, class, filename)?;
    let abi = abi_of(class)?;
    let ports = PortNames::of(class, abi)?;
    let provided = provided_variants(class)?;
    let grants = grant_modules(class)?;

    let mut out = String::new();
    write_header(&mut out, spec_basename, class.doc.as_ref());
    let publishes = abi == Abi::Processor && ports.outbound().next().is_some();
    if publishes {
        // Each port's payload marker trait has `Serialize` as its supertrait,
        // and the SDK re-exports that trait so a guest crate needs no serde
        // dependency of its own to compile the module.
        let _ = write!(out, "\n{GUEST_ONLY}use brenn_guest::serde;\n");
    }
    write_in_port(&mut out, &ports, abi);
    write_sync_port(&mut out, &ports, abi);
    if abi == Abi::Processor {
        write_publish_handles(&mut out, &ports);
        write_call_handles(&mut out, &ports);
        write_provided(&mut out, &provided);
    }
    write_port_names(&mut out, &ports);
    if abi == Abi::Processor {
        write_grant_reexports(&mut out, &grants);
    }
    Ok(out)
}

/// The abi word the class states, refused where it names no abi.
///
/// The generator branches on the abi rather than taking it as a flag: which
/// SDK a guest is written against is a property of the component, not of the
/// invocation that generates its module.
fn abi_of(class: &ComponentClass) -> Result<Abi, Diagnostic> {
    let word = &class.attrs.abi.value.name;
    Abi::parse(word.value()).ok_or_else(|| {
        Diagnostic::at(
            format!(
                "`{}` is not an abi; expected one of {}",
                word.value(),
                Abi::ALL.map(|abi| abi.as_str()).join(", ")
            ),
            word.span().clone(),
        )
    })
}

// ── identifier mapping ───────────────────────────────────────────────────────
//
// A port name is kebab-case in the specification and reaches Rust in three
// spellings: a `CamelCase` enum variant, a `snake_case` function, and a
// `SCREAMING_SNAKE_CASE` constant. Every mapping is total or refused — there is
// no raw-identifier escape hatch, because a port whose name needs one is a port
// whose name should be boring.

/// One port, with the three identifiers it maps to.
struct PortName {
    /// As the specification spells it, which is what goes on the wire.
    raw: String,
    variant: String,
    handle: String,
    constant: String,
    /// The marker trait an outbound port's payload types implement. It is what
    /// binds a Rust type to this port: the publish handle takes only
    /// implementors, so the type cannot be chosen afresh at a call site.
    payload_trait: String,
    dir: PortDir,
    /// The doctype the specification annotates it with, decoded, where it
    /// annotates one with a plain string. An interpolated doctype names
    /// constants this pass has no scope to resolve, so it carries no note.
    doctype: Option<String>,
    /// The parameters a publish on this port supplies, in declaration order.
    /// Mapped only where the module writes a publish handle — an outbound port
    /// of a processor class — and empty everywhere else.
    params: Vec<ParamName>,
    /// The struct carrying one value per parameter, `<Variant>Parameters`;
    /// written only for a port with parameters.
    parameters_struct: String,
    /// The publish handle type of a port with parameters or typed to MQTT,
    /// `<Variant>OutPort`, which stands where a plain port's
    /// `brenn_guest::OutPort<T>` does.
    handle_type: String,
    /// Whether the port is an `out` port of a processor class declared
    /// `on mqtt`, whose handle publishes through `brenn_guest::mqtt_port`.
    typed: bool,
}

/// One declared parameter of a port, and the struct field it maps to.
struct ParamName {
    /// As the specification spells it, which is the name the host matches.
    raw: String,
    field: String,
}

impl PortName {
    fn inbound(&self) -> bool {
        self.dir.inbound()
    }

    fn outbound(&self) -> bool {
        self.dir.outbound()
    }

    fn sync(&self) -> bool {
        self.dir.sync()
    }

    fn call(&self) -> bool {
        self.dir.call()
    }

    /// Whether the module writes this port the parameterized handle: an
    /// outbound port of a processor class that declares parameters.
    fn parameterized(&self) -> bool {
        !self.params.is_empty()
    }

    /// Whether the module writes this port a handle type of its own: one that
    /// declares parameters, or one typed to MQTT.
    fn own_handle(&self) -> bool {
        self.parameterized() || self.typed
    }
}

/// One class's port names, split by what each direction admits.
///
/// The split answers [`PortDir`]'s predicates through the resolver's rename,
/// so it is the same statement lowering writes into the hosts' configuration.
///
/// An `io` port is in both `inbound` and `outbound`, which is the whole reason
/// this is four sets rather than a map from name to direction: a reader asks
/// "may this port be published on", not "which word was it written with".
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PortVocabulary {
    pub inbound: BTreeSet<String>,
    pub outbound: BTreeSet<String>,
    pub sync: BTreeSet<String>,
    pub call: BTreeSet<String>,
}

/// Read one class's port vocabulary off its declarations.
pub fn port_vocabulary(class: &ComponentClass) -> PortVocabulary {
    let mut vocabulary = PortVocabulary::default();
    for port in &class.ports {
        let name = port.name.value();
        let dir = port_dir(port.dir.value());
        if dir.inbound() {
            vocabulary.inbound.insert(name.clone());
        }
        if dir.outbound() {
            vocabulary.outbound.insert(name.clone());
        }
        if dir.sync() {
            vocabulary.sync.insert(name.clone());
        }
        if dir.call() {
            vocabulary.call.insert(name.clone());
        }
    }
    vocabulary
}

/// Every port of one class, mapped and checked for collisions.
struct PortNames {
    ports: Vec<PortName>,
}

impl PortNames {
    fn of(class: &ComponentClass, abi: Abi) -> Result<PortNames, Diagnostic> {
        let mut ports: Vec<PortName> = Vec::new();
        for decl in &class.ports {
            ports.push(map_port(decl, abi)?);
        }
        let names = PortNames { ports };
        names.check_collisions(class, abi)?;
        Ok(names)
    }

    fn inbound(&self) -> impl Iterator<Item = &PortName> {
        self.ports.iter().filter(|port| port.inbound())
    }

    fn outbound(&self) -> impl Iterator<Item = &PortName> {
        self.ports.iter().filter(|port| port.outbound())
    }

    fn sync(&self) -> impl Iterator<Item = &PortName> {
        self.ports.iter().filter(|port| port.sync())
    }

    fn call(&self) -> impl Iterator<Item = &PortName> {
        self.ports.iter().filter(|port| port.call())
    }

    /// Two ports whose names differ only in punctuation map to one identifier.
    /// Each namespace is checked on its own: the type, handle and constant
    /// spellings cannot collide with each other, only within themselves.
    ///
    /// Only the spellings the abi actually emits are checked, the same rule the
    /// keyword refusal follows: a dom module writes no publish handle and no
    /// payload trait, so a dom class is never refused for an identifier its
    /// module does not contain.
    fn check_collisions(&self, class: &ComponentClass, abi: Abi) -> Result<(), Diagnostic> {
        for namespace in Namespace::ALL {
            let mut seen: Vec<(&str, &str, Spelling)> = Vec::new();
            for port in &self.ports {
                for (identifier, kind) in namespace.spellings(port, abi) {
                    if let Some((prior, _, prior_kind)) = seen
                        .iter()
                        .find(|(_, other, _)| *other == identifier)
                        .copied()
                    {
                        // Where the two ports reach the same name by different
                        // spellings — one port's variant, another's payload
                        // trait — neither word names the clash, so the
                        // namespace does.
                        let what = match namespace.mixed_label() {
                            Some(label) if prior_kind != kind => label,
                            _ => kind.label(),
                        };
                        return Err(collision(class, &port.raw, prior, identifier, what));
                    }
                    seen.push((port.raw.as_str(), identifier, kind));
                }
            }
        }
        Ok(())
    }
}

/// One kind of identifier a port mints, and the word a refusal calls it by.
///
/// The kind is a value rather than its own label so that "did these two ports
/// reach one identifier by the same kind of spelling" is a comparison of kinds,
/// not of prose, and so each word is written once.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Spelling {
    Variant,
    PayloadTrait,
    ParametersStruct,
    HandleType,
    Handle,
    CallHandle,
    Constant,
}

impl Spelling {
    fn label(self) -> &'static str {
        match self {
            Spelling::Variant => "enum variant",
            Spelling::PayloadTrait => "payload marker trait",
            Spelling::ParametersStruct => "parameters struct",
            Spelling::HandleType => "publish handle type",
            Spelling::Handle => "publish handle",
            Spelling::CallHandle => "call handle",
            Spelling::Constant => "port-name constant",
        }
    }
}

/// One of the Rust namespaces a port name reaches.
///
/// A collision is a collision within one of them; they cannot collide with each
/// other, because a type, a function and a constant are three different kinds of
/// name. The type namespace holds an inbound port's enum variant, an outbound
/// port's payload marker trait, a parameterized port's parameters struct, and
/// the handle type of a port that is parameterized or typed — kept together so
/// a reader is never asked to tell one `FooPayload` from another, and the handle
/// namespace holds two for the same reason: an outbound port's publish handle
/// and a `call` port's call handle are both functions in one module.
///
/// A `sync` port's variant is checked on its own rather than beside an inbound
/// port's, because `SyncPort` is a separate enum from `InPort` — `InPort::Send`
/// and `SyncPort::Send` are two names in two types and cannot clash.
#[derive(Clone, Copy)]
enum Namespace {
    TypeName,
    Handle,
    SyncVariant,
    Constant,
}

impl Namespace {
    // The handle is checked first: two outbound ports that differ only in
    // punctuation collide as handles and as payload traits both, and the handle
    // is the plainer of the two names to be told about.
    const ALL: [Namespace; 4] = [
        Namespace::Handle,
        Namespace::TypeName,
        Namespace::SyncVariant,
        Namespace::Constant,
    ];

    /// What a refusal calls this namespace where the two ports reach it by
    /// different kinds of spelling, for a namespace that holds more than one
    /// kind. The others can only ever collide with themselves, so their refusal
    /// names the kind directly.
    fn mixed_label(self) -> Option<&'static str> {
        match self {
            Namespace::TypeName => Some("type name"),
            Namespace::Handle => Some("handle"),
            Namespace::SyncVariant | Namespace::Constant => None,
        }
    }

    /// The identifiers a port takes here under this abi, each with its kind.
    /// Only an inbound port is a variant; only an outbound port of a processor
    /// class is a publish handle and a payload trait, only such a port that
    /// declares parameters a parameters struct, and only one that declares
    /// parameters or is typed a handle type, because those are the only ones
    /// the emitter writes.
    fn spellings(self, port: &PortName, abi: Abi) -> Vec<(&str, Spelling)> {
        let publishes = port.outbound() && abi == Abi::Processor;
        match self {
            Namespace::TypeName => {
                let mut out = Vec::new();
                if port.inbound() {
                    out.push((port.variant.as_str(), Spelling::Variant));
                }
                if publishes {
                    out.push((port.payload_trait.as_str(), Spelling::PayloadTrait));
                }
                if publishes && port.parameterized() {
                    out.push((port.parameters_struct.as_str(), Spelling::ParametersStruct));
                }
                if publishes && port.own_handle() {
                    out.push((port.handle_type.as_str(), Spelling::HandleType));
                }
                out
            }
            Namespace::Handle => {
                let mut out = Vec::new();
                if publishes {
                    out.push((port.handle.as_str(), Spelling::Handle));
                }
                if port.call() && abi == Abi::Processor {
                    out.push((port.handle.as_str(), Spelling::CallHandle));
                }
                out
            }
            Namespace::SyncVariant => port
                .sync()
                .then_some((port.variant.as_str(), Spelling::Variant))
                .into_iter()
                .collect(),
            Namespace::Constant => vec![(port.constant.as_str(), Spelling::Constant)],
        }
    }
}

/// Two ports of one class mapping to one Rust identifier.
fn collision(
    class: &ComponentClass,
    port: &str,
    prior: &str,
    identifier: &str,
    what: &str,
) -> Diagnostic {
    let span = class
        .ports
        .iter()
        .find(|decl| decl.name.value() == port)
        .map(|decl| decl.name.span().clone())
        .unwrap_or_else(|| class.name.span().clone());
    let mut error = Diagnostic::at(
        format!(
            "ports `{port}` and `{prior}` both map to the {what} `{identifier}`; port names \
             that differ only in punctuation are one name in Rust"
        ),
        span,
    );
    if let Some(decl) = class.ports.iter().find(|decl| decl.name.value() == prior) {
        error
            .related
            .push(("it also maps here".to_string(), decl.name.span().clone()));
    }
    error
}

/// One port declaration, mapped to its three spellings.
fn map_port(decl: &PortDecl, abi: Abi) -> Result<PortName, Diagnostic> {
    let raw = decl.name.value().clone();
    let Some(words) = split_words(&raw) else {
        return Err(Diagnostic::at(
            format!(
                "port `{raw}` does not map to a Rust identifier: a port name is \
                 punctuation-separated groups of letters and digits, starting with a letter"
            ),
            decl.name.span().clone(),
        ));
    };
    let variant = words
        .iter()
        .map(|word| capitalize(word))
        .collect::<String>();
    let handle = words.join("_");
    let constant = handle.to_uppercase();
    let payload_trait = format!("{variant}Payload");
    // Only the spellings this port actually emits are checked: an inbound port
    // named `in` emits the variant `In` and the constant `IN`, and no function,
    // so the keyword its publish handle would have been is never written. A dom
    // class writes no handle at all.
    let dir = port_dir(decl.dir.value());
    let emitted: [(&str, bool); 4] = [
        (variant.as_str(), dir.inbound()),
        (handle.as_str(), dir.outbound() && abi == Abi::Processor),
        (variant.as_str(), dir.sync()),
        (handle.as_str(), dir.call() && abi == Abi::Processor),
    ];
    for (identifier, emitted) in emitted {
        if emitted && is_keyword(identifier) {
            return Err(Diagnostic::at(
                format!(
                    "port `{raw}` maps to `{identifier}`, which is a Rust keyword; rename the \
                     port — there is no raw-identifier escape here"
                ),
                decl.name.span().clone(),
            ));
        }
    }
    let params = if dir.outbound() && abi == Abi::Processor {
        map_params(decl)?
    } else {
        Vec::new()
    };
    // The compiler refuses the clause anywhere but on an `out` port and any
    // word but `mqtt`; this module emits for the one legal form and reads no
    // other.
    let typed = dir == PortDir::Out
        && abi == Abi::Processor
        && decl
            .transport
            .as_ref()
            .is_some_and(|word| word.value() == "mqtt");
    Ok(PortName {
        parameters_struct: format!("{variant}Parameters"),
        handle_type: format!("{variant}OutPort"),
        raw,
        variant,
        handle,
        constant,
        payload_trait,
        dir,
        doctype: doctype_note(decl)?,
        params,
        typed,
    })
}

/// A port's declared parameters, each mapped to its struct field as a port
/// name maps to its handle, refused where one does not map, maps to a keyword,
/// or maps to the field another parameter of the port already took.
fn map_params(decl: &PortDecl) -> Result<Vec<ParamName>, Diagnostic> {
    let port = decl.name.value();
    let mut params: Vec<ParamName> = Vec::new();
    let Some(declared) = decl.params.as_ref() else {
        return Ok(params);
    };
    for name in &declared.names {
        let raw = name.value().clone();
        let Some(words) = split_words(&raw) else {
            return Err(Diagnostic::at(
                format!(
                    "parameter `{raw}` of port `{port}` does not map to a Rust identifier: a \
                     parameter name is punctuation-separated groups of letters and digits, \
                     starting with a letter"
                ),
                name.span().clone(),
            ));
        };
        let field = words.join("_");
        if is_keyword(&field) {
            return Err(Diagnostic::at(
                format!(
                    "parameter `{raw}` of port `{port}` maps to `{field}`, which is a Rust \
                     keyword; rename the parameter — there is no raw-identifier escape here"
                ),
                name.span().clone(),
            ));
        }
        if let Some(prior) = params.iter().find(|prior| prior.field == field) {
            let mut error = Diagnostic::at(
                format!(
                    "parameters `{raw}` and `{}` of port `{port}` both map to the field \
                     `{field}`; parameter names that differ only in punctuation are one name \
                     in Rust",
                    prior.raw
                ),
                name.span().clone(),
            );
            if let Some(prior_decl) = declared
                .names
                .iter()
                .find(|other| *other.value() == prior.raw)
            {
                error
                    .related
                    .push(("it also maps here".to_string(), prior_decl.span().clone()));
            }
            return Err(error);
        }
        params.push(ParamName { raw, field });
    }
    Ok(params)
}

/// A port's doctype as a single line of prose, where it has one that is
/// stateable as such.
fn doctype_note(decl: &PortDecl) -> Result<Option<String>, Diagnostic> {
    let Some(doctype) = decl.doctype.as_ref() else {
        return Ok(None);
    };
    let text = match doctype.value() {
        StrLike::Str(literal) => decode_str(literal)?,
        // Interpolation names constants, and resolving those is the compiler's
        // pass, not this one. A doctype is a nominal tag with no runtime
        // consumer, so the note is dropped rather than the module refused.
        StrLike::Fstr(_) => return Ok(None),
    };
    // Any control character, not just a newline: the note is written into a
    // `///` line comment, and a bare CR ends that comment as surely as a LF
    // does — as a lexer error inside a generated file, with no span to point
    // at the specification. The DSL's escapes decode `\r` and `\0` as well as
    // `\n`, so all three reach here.
    if text.contains(char::is_control) {
        return Ok(None);
    }
    Ok(Some(text))
}

/// The punctuation-separated groups of a port name, or nothing where the name
/// does not decompose into identifier material.
fn split_words(name: &str) -> Option<Vec<String>> {
    if !name.starts_with(|character: char| character.is_ascii_alphabetic()) {
        return None;
    }
    let mut words: Vec<String> = Vec::new();
    for word in name.split(['-', '_']) {
        if word.is_empty()
            || !word
                .chars()
                .all(|character| character.is_ascii_alphanumeric())
        {
            return None;
        }
        words.push(word.to_ascii_lowercase());
    }
    Some(words)
}

fn capitalize(word: &str) -> String {
    let mut characters = word.chars();
    match characters.next() {
        Some(first) => first.to_ascii_uppercase().to_string() + characters.as_str(),
        None => String::new(),
    }
}

/// Every word Rust reserves, strict and reserved alike, across editions.
const KEYWORDS: [&str; 51] = [
    "abstract", "as", "async", "await", "become", "box", "break", "const", "continue", "crate",
    "do", "dyn", "else", "enum", "extern", "false", "final", "fn", "for", "gen", "if", "impl",
    "in", "let", "loop", "macro", "match", "mod", "move", "mut", "override", "priv", "pub", "ref",
    "return", "self", "static", "struct", "super", "trait", "true", "try", "type", "typeof",
    "unsafe", "unsized", "use", "virtual", "where", "while", "yield",
];

fn is_keyword(identifier: &str) -> bool {
    identifier == "Self" || KEYWORDS.contains(&identifier)
}

// ── provided tools ───────────────────────────────────────────────────────────

/// One tool the class provides: its name as the registry knows it, and the
/// enum variant it maps to.
struct ProvidedName {
    raw: String,
    variant: String,
}

/// The tools the class's `provide` statements name, mapped to variants and
/// checked for collisions.
///
/// The variant is spelled from the tool name rather than from `mcp_name`: the
/// name is a bare word in the statement, where `mcp_name` is a value this pass
/// has no scope to resolve. A statement that does not type is skipped, as the
/// compiler reports it; whatever does type is emitted.
fn provided_variants(class: &ComponentClass) -> Result<Vec<ProvidedName>, Diagnostic> {
    let mut provided: Vec<(ProvidedName, fltk_cst_core::Span)> = Vec::new();
    for node in &class.blocks {
        let Ok(ClassBlock::Provide(block)) = crate::model::class_block(node) else {
            continue;
        };
        let Some(name) = block.name.as_ref() else {
            continue;
        };
        let raw = name.value().clone();
        let Some(words) = split_words(&raw) else {
            return Err(Diagnostic::at(
                format!(
                    "provided tool `{raw}` does not map to a Rust identifier: a tool name is \
                     hyphen-separated groups of letters and digits, starting with a letter"
                ),
                name.span().clone(),
            ));
        };
        let variant = words
            .iter()
            .map(|word| capitalize(word))
            .collect::<String>();
        if is_keyword(&variant) {
            return Err(Diagnostic::at(
                format!(
                    "provided tool `{raw}` maps to `{variant}`, which is a Rust keyword; rename \
                     the tool — there is no raw-identifier escape here"
                ),
                name.span().clone(),
            ));
        }
        if let Some((prior, prior_span)) =
            provided.iter().find(|(other, _)| other.variant == variant)
        {
            let mut error = Diagnostic::at(
                format!(
                    "provided tools `{raw}` and `{}` both map to the enum variant `{variant}`; \
                     tool names that differ only in punctuation are one name in Rust",
                    prior.raw
                ),
                name.span().clone(),
            );
            error
                .related
                .push(("it also maps here".to_string(), prior_span.clone()));
            return Err(error);
        }
        provided.push((ProvidedName { raw, variant }, name.span().clone()));
    }
    Ok(provided.into_iter().map(|(name, _)| name).collect())
}

/// The enum over the tools the class provides, and the classifier from a
/// delivered request to it. A class that provides nothing gets neither: unlike
/// the port enums, which every guest dispatches on, this one exists only for a
/// guest that serves requests.
fn write_provided(out: &mut String, provided: &[ProvidedName]) {
    if provided.is_empty() {
        return;
    }
    write_name_enum(
        out,
        &NameEnum {
            ty: "Provided",
            doc: &["The tools the specification's `provide` statements declare."],
            all_doc: "Every provided tool, in the order the specification declares them.",
            name_doc: "The name the registry knows this tool by.",
            from_name_doc: "The provided tool a name spells, or nothing where it spells none.",
            variants: provided
                .iter()
                .map(|tool| NameVariant {
                    variant: &tool.variant,
                    raw: &tool.raw,
                    doc: String::new(),
                })
                .collect(),
        },
    );
    out.push_str(
        "\n\
         \x20   /// Classify a delivered request.\n\
         \x20   ///\n\
         \x20   /// The host delivers a request only for a tool this class declares, and\n\
         \x20   /// the artifact is hash-bound to the specification that generated this\n\
         \x20   /// module, so a tool name the specification does not declare is a host\n\
         \x20   /// fault. The activation fails.\n\
         \x20   #[cfg(target_arch = \"wasm32\")]\n\
         \x20   pub fn of(\n\
         \x20       request: &brenn_guest::provides::ToolRequest,\n\
         \x20   ) -> Result<Provided, brenn_guest::Error> {\n\
         \x20       Provided::from_name(&request.tool).ok_or_else(|| {\n\
         \x20           brenn_guest::Error::failed(format!(\n\
         \x20               \"request for tool `{}`, which this component does not provide\",\n\
         \x20               request.tool\n\
         \x20           ))\n\
         \x20       })\n\
         \x20   }\n\
         }\n",
    );
}

// ── grants ───────────────────────────────────────────────────────────────────

/// The SDK module a grant word names, where it names one.
///
/// Exhaustive over the vocabulary rather than a lookup table with a default, so
/// a capability added to [`ComponentGrant`] is answered here or the crate does
/// not compile. `Ports` is embodied by the publish handles themselves and
/// `Takeover` is consent to a binding with no interface behind it, so neither
/// names a module.
///
/// One module per capability, never shared: the re-export is what holds a
/// class's declared words and the code it can write equal at compile time, so a
/// module two words could reach would hand the narrower word the wider
/// authority.
fn sdk_module(grant: ComponentGrant) -> Option<&'static str> {
    match grant {
        ComponentGrant::Store => Some("store"),
        ComponentGrant::Log => Some("log"),
        ComponentGrant::Alert => Some("alert"),
        ComponentGrant::Config => Some("config"),
        ComponentGrant::Mqtt => Some("mqtt"),
        ComponentGrant::Tools => Some("tools"),
        ComponentGrant::Calls => Some("calls"),
        ComponentGrant::Provides => Some("provides"),
        ComponentGrant::Blobs => Some("blobs"),
        ComponentGrant::MqttPort => Some("mqtt_port"),
        ComponentGrant::Dom => Some("dom"),
        ComponentGrant::PageDom => Some("page_dom"),
        ComponentGrant::Ports | ComponentGrant::Takeover => None,
    }
}

/// The capabilities a class declares (`requires` ∪ `optional`).
///
/// A set rather than a list: nothing downstream may depend on the order a
/// specification happens to spell its words in.
pub fn declared_grants(class: &ComponentClass) -> Result<BTreeSet<ComponentGrant>, Diagnostic> {
    let mut declared: BTreeSet<ComponentGrant> = BTreeSet::new();
    for attr in [class.attrs.requires.as_ref(), class.attrs.optional.as_ref()]
        .into_iter()
        .flatten()
    {
        for word in &attr.value.words {
            let Some(grant) = ComponentGrant::parse(word.name.value()) else {
                return Err(Diagnostic::at(
                    format!(
                        "`{}` is not a capability a component holds; the words are {}",
                        word.name.value(),
                        ComponentGrant::ALL
                            .map(|grant| format!("`{}`", grant.word()))
                            .join(", ")
                    ),
                    word.name.span().clone(),
                ));
            };
            declared.insert(grant);
        }
    }
    Ok(declared)
}

/// The SDK modules a class's declared grants name.
fn grant_modules(class: &ComponentClass) -> Result<Vec<&'static str>, Diagnostic> {
    let declared = declared_grants(class)?;
    // Alphabetical rather than vocabulary order, which is the order a reader of
    // the emitted file finds them in.
    let mut modules: Vec<&'static str> = declared.into_iter().filter_map(sdk_module).collect();
    modules.sort_unstable();
    Ok(modules)
}

// ── emission ─────────────────────────────────────────────────────────────────

/// The attribute every item naming `brenn_guest` carries.
///
/// The SDK is a wasm32 crate, and a component whose DOM-free half is host-tested
/// compiles this same module for the host to reach its port names. Gating the
/// items that name the SDK — the payload traits, the publish handles, the window
/// classifier, the capability re-exports — is what lets one generated module
/// serve both builds; the port names and the inbound enum are plain Rust and
/// carry no gate.
const GUEST_ONLY: &str = "#[cfg(target_arch = \"wasm32\")]\n";

fn write_header(out: &mut String, spec_basename: &str, doc: Option<&DocComment>) {
    let _ = writeln!(out, "// Generated from {spec_basename} — do not edit.");
    out.push('\n');
    if let Some(doc) = doc {
        for line in &doc.lines {
            let text = line.content.value().trim_end();
            if text.is_empty() {
                out.push_str("//!\n");
            } else {
                let _ = writeln!(out, "//!{text}");
            }
        }
        out.push_str("//!\n");
    }
    // The enums' variant names are the specification's names, so a family of
    // tools sharing a prefix is not the generated code's to rename.
    out.push_str(
        "//! The whole port surface the specification states; a guest uses the part of it\n\
         //! that it needs.\n\
         \n\
         #![allow(dead_code, unused_imports, clippy::enum_variant_names)]\n",
    );
}

/// One variant of a generated name enum.
struct NameVariant<'a> {
    variant: &'a str,
    /// As the specification spells it, which `name()` returns.
    raw: &'a str,
    /// Doc lines written above the variant, each ending in a newline.
    doc: String,
}

/// An enum over the names a specification declares, in the one shape the
/// scaffold emits for each of them.
struct NameEnum<'a> {
    ty: &'static str,
    /// The enum's doc comment, one entry per line.
    doc: &'static [&'static str],
    all_doc: &'static str,
    name_doc: &'static str,
    from_name_doc: &'static str,
    variants: Vec<NameVariant<'a>>,
}

/// The enum, its `ALL`, `name()` and `from_name()`, leaving the `impl` open for
/// the caller's classifier and closing brace.
///
/// With no variants the enum is uninhabited, and `name()` and `from_name()` say
/// so directly: a one-armed match over a name no variant can answer is what
/// clippy refuses.
fn write_name_enum(out: &mut String, spec: &NameEnum) {
    let ty = spec.ty;
    out.push('\n');
    for line in spec.doc {
        let _ = writeln!(out, "/// {line}");
    }
    out.push_str("#[derive(Clone, Copy, Debug, PartialEq, Eq)]\n");
    if spec.variants.is_empty() {
        let _ = writeln!(out, "pub enum {ty} {{}}");
    } else {
        let _ = writeln!(out, "pub enum {ty} {{");
        for entry in &spec.variants {
            out.push_str(&entry.doc);
            let _ = writeln!(out, "    {},", entry.variant);
        }
        out.push_str("}\n");
    }
    let _ = writeln!(out, "\nimpl {ty} {{");

    let _ = writeln!(out, "    /// {}", spec.all_doc);
    let variants: Vec<String> = spec
        .variants
        .iter()
        .map(|entry| format!("{ty}::{}", entry.variant))
        .collect();
    let _ = writeln!(
        out,
        "    pub const ALL: [{ty}; {}] = [{}];",
        spec.variants.len(),
        variants.join(", ")
    );
    out.push('\n');

    let _ = writeln!(out, "    /// {}", spec.name_doc);
    out.push_str("    pub const fn name(self) -> &'static str {\n");
    if spec.variants.is_empty() {
        out.push_str("        match self {}\n");
    } else {
        out.push_str("        match self {\n");
        for entry in &spec.variants {
            let _ = writeln!(
                out,
                "            {ty}::{} => \"{}\",",
                entry.variant, entry.raw
            );
        }
        out.push_str("        }\n");
    }
    out.push_str("    }\n\n");

    let _ = writeln!(out, "    /// {}", spec.from_name_doc);
    if spec.variants.is_empty() {
        let _ = writeln!(
            out,
            "    pub fn from_name(_name: &str) -> Option<{ty}> {{\n        None\n    }}"
        );
    } else {
        let _ = writeln!(
            out,
            "    pub fn from_name(name: &str) -> Option<{ty}> {{\n        match name {{"
        );
        for entry in &spec.variants {
            let _ = writeln!(
                out,
                "            \"{}\" => Some({ty}::{}),",
                entry.raw, entry.variant
            );
        }
        out.push_str("            _ => None,\n        }\n    }\n");
    }
}

fn write_in_port(out: &mut String, ports: &PortNames, abi: Abi) {
    // An empty enum is legal: such a component is activated only for its own
    // deferred views, which arrive on the activation rather than as a port
    // window.
    write_name_enum(
        out,
        &NameEnum {
            ty: "InPort",
            doc: &["The ports the specification declares as inbound — `in` and `io`."],
            all_doc: "Every inbound port, in the order the specification declares them.",
            name_doc: "The name this port is published and bound under.",
            from_name_doc: "The port a name spells, or nothing where it spells none.",
            variants: ports
                .inbound()
                .map(|port| {
                    let mut doc = String::new();
                    write_doctype_doc(&mut doc, port, "    ");
                    NameVariant {
                        variant: &port.variant,
                        raw: &port.raw,
                        doc,
                    }
                })
                .collect(),
        },
    );

    if abi == Abi::Processor {
        out.push_str(
            "\n    /// Classify an activation window.\n    ///\n\
             \x20   /// A port the specification does not declare is not bad input: the\n\
             \x20   /// artifact is hash-bound to the specification that generated this\n\
             \x20   /// module, so an undeclared port means the host handed over a window it\n\
             \x20   /// could not have been configured to produce. The activation fails.\n\
             \x20   #[cfg(target_arch = \"wasm32\")]\n\
             \x20   pub fn of(window: &brenn_guest::PortWindow) -> Result<InPort, brenn_guest::Error> {\n\
             \x20       InPort::from_name(window.port()).ok_or_else(|| {\n\
             \x20           brenn_guest::Error::failed(format!(\n\
             \x20               \"activation on port `{}`, which this component does not declare\",\n\
             \x20               window.port()\n\
             \x20           ))\n\
             \x20       })\n\
             \x20   }\n",
        );
    }
    out.push_str("}\n");
}

/// The ports the class answers a sync call on, as an enum over the declarations.
///
/// Shaped exactly as [`write_in_port`]'s, and a separate type rather than more
/// variants on that one: the two are dispatched on at different moments — a
/// window is classified, a cause is — and a port is never both. The enum is
/// what makes a gesture's two halves one spelling, because the only inhabited
/// `SyncPortName` a guest can name is a variant of it.
fn write_sync_port(out: &mut String, ports: &PortNames, abi: Abi) {
    // An empty enum is legal: such a class answers no call at all. It may
    // still be mounted, which is a cause no specification declares.
    write_name_enum(
        out,
        &NameEnum {
            ty: "SyncPort",
            doc: &[
                "The ports the specification declares `sync` — the causes this component",
                "answers a call on.",
            ],
            all_doc: "Every sync port, in the order the specification declares them.",
            name_doc: "The name this port is called on.",
            from_name_doc: "The port a name spells, or nothing where it spells none.",
            variants: ports
                .sync()
                .map(|port| NameVariant {
                    variant: &port.variant,
                    raw: &port.raw,
                    doc: String::new(),
                })
                .collect(),
        },
    );

    if abi == Abi::Processor {
        out.push_str(
            "\n    /// The declared sync port this activation was called on: `Ok(None)` on an\n\
             \x20   /// asynchronous activation, `Ok(Some(_))` on a sync call to a declared\n\
             \x20   /// port.\n\
             \x20   ///\n\
             \x20   /// Any other sync cause — a name the specification does not declare, and\n\
             \x20   /// the reserved mount port, which no specification declares — fails the\n\
             \x20   /// activation: the artifact is hash-bound to the specification that\n\
             \x20   /// generated this module, so the host handed over a cause it could not\n\
             \x20   /// have been configured to produce. A kind that mounts asks\n\
             \x20   /// `sync_is(MOUNT)` before classifying, as it must build its view before\n\
             \x20   /// it handles anything.\n\
             \x20   #[cfg(target_arch = \"wasm32\")]\n\
             \x20   pub fn of(\n\
             \x20       activation: &brenn_guest::Activation,\n\
             \x20   ) -> Result<Option<SyncPort>, brenn_guest::Error> {\n\
             \x20       let Some(port) = activation.sync() else {\n\
             \x20           return Ok(None);\n\
             \x20       };\n\
             \x20       match SyncPort::from_name(port) {\n\
             \x20           Some(port) => Ok(Some(port)),\n\
             \x20           None => Err(brenn_guest::Error::failed(format!(\n\
             \x20               \"sync call on port `{port}`, which this component does not declare\",\n\
             \x20           ))),\n\
             \x20       }\n\
             \x20   }\n",
        );
    }
    out.push_str("}\n");

    if abi == Abi::Processor {
        out.push_str(
            "\n// The SDK takes a declared port and nothing else: `Activation::sync_is` is\n\
             // generic over this trait, and the only other implementor is the reserved\n\
             // mount cause.\n\
             #[cfg(target_arch = \"wasm32\")]\n\
             impl brenn_guest::SyncPortName for SyncPort {\n\
             \x20   fn name(self) -> &'static str {\n\
             \x20       self.name()\n\
             \x20   }\n\
             }\n\
             \n\
             // A gesture may be wired to a declared port and to nothing else:\n\
             // `dom::listen` is generic over this trait, which the mount cause does not\n\
             // implement, and this enum is its only implementor.\n\
             #[cfg(target_arch = \"wasm32\")]\n\
             impl brenn_guest::ListenPort for SyncPort {}\n",
        );
    }
}

/// A typed handle per `call` port, the shape the publish handles have.
///
/// A call port is invoked rather than dispatched on, so the handle is the right
/// shape for it — and reaching the port through the handle is what holds the
/// name the guest calls on equal to the one the specification declares.
fn write_call_handles(out: &mut String, ports: &PortNames) {
    for port in ports.call() {
        let _ = write!(
            out,
            "\n/// A handle on the `{}` call port, wired by the document to one peer's\n\
             /// `sync` port: `spec::{}().call(&body)?`.\n\
             {}pub const fn {}() -> brenn_guest::calls::CallPort {{\n\
             \x20   brenn_guest::calls::CallPort::new(\"{}\")\n\
             }}\n",
            port.raw, port.handle, GUEST_ONLY, port.handle, port.raw
        );
    }
}

/// The payload marker trait and the publish handle for each outbound port.
///
/// The pair is what makes the port's payload type checkable rather than merely
/// named: the trait is the port's own, the guest binds a type to it once as an
/// impl, and the handle takes only implementors — so a publish of some other
/// type does not compile, wherever it is published through the handle. The
/// string-taking SDK surface stays unchecked; there the generated module gives
/// the name alone.
///
/// A port that declares parameters gets a handle of its own type, whose publish
/// takes a struct with one field per parameter: a struct literal names every
/// field once and no other, so the set the host checks is checked at compile
/// time. The handle is not a `brenn_guest::OutPort`, so nothing that takes one —
/// the retained-state helper among them — can publish on the port without its
/// parameters.
///
/// A port typed to MQTT gets a handle of its own type too, whose publish takes
/// the SDK's `mqtt_port::PublishOptions` and which answers its outcome port.
fn write_publish_handles(out: &mut String, ports: &PortNames) {
    for port in ports.outbound() {
        let _ = write!(
            out,
            "\n/// The payload types this guest publishes on the `{}` port. Bind a type to\n\
             /// the port once, as an impl:\n\
             /// `impl spec::{} for Body<'_> {{}}`\n\
             {}pub trait {}: serde::Serialize {{}}\n",
            port.raw, port.payload_trait, GUEST_ONLY, port.payload_trait
        );
        if port.typed {
            write_typed_handle(out, port);
            continue;
        }
        if port.parameterized() {
            write_parameterized_handle(out, port);
            continue;
        }
        let _ = write!(
            out,
            "\n/// A typed publish handle for the `{}` port, over any payload bound to it\n\
             /// by `{}`. An owned payload binds through a `const`:\n\
             /// `const OUT: OutPort<Body> = spec::{}();`\n\
             /// A borrowed payload cannot be named in one, so publish it inline:\n\
             /// `spec::{}().publish(&body)?`.\n",
            port.raw, port.payload_trait, port.handle, port.handle
        );
        if let Some(doctype) = &port.doctype {
            let _ = write!(out, "///\n/// Doctype: `{doctype}`.\n");
        }
        let _ = write!(
            out,
            "{}pub const fn {}<T: {}>() -> brenn_guest::OutPort<T> {{\n\
             \x20   brenn_guest::OutPort::new(\"{}\")\n\
             }}\n",
            GUEST_ONLY, port.handle, port.payload_trait, port.raw
        );
    }
}

/// The values struct, the handle type, its accessor and its `publish`, for an
/// outbound port that declares parameters.
fn write_parameterized_handle(out: &mut String, port: &PortName) {
    let values = &port.parameters_struct;
    let handle_type = &port.handle_type;
    write_parameters_struct(out, port);

    let _ = write!(
        out,
        "\n/// A typed publish handle for the `{}` port, over any payload bound to it\n\
         /// by `{}`. Its publish takes a value for each parameter the port declares.\n\
         ///\n\
         /// **Requires grants:** `ports` and `blobs`.\n\
         {GUEST_ONLY}pub struct {handle_type}<T> {{\n\
         \x20   _marker: ::core::marker::PhantomData<fn() -> T>,\n\
         }}\n",
        port.raw, port.payload_trait
    );

    let fields = port
        .params
        .iter()
        .map(|param| param.field.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    let _ = write!(
        out,
        "\n/// The publish handle for the `{}` port, over any payload bound to it by\n\
         /// `{}`. An owned payload binds through a `const`:\n\
         /// `const {}: spec::{handle_type}<Body> = spec::{}();`\n\
         /// A borrowed payload cannot be named in one, so publish it inline:\n\
         /// `spec::{}().publish(&body, spec::{values} {{ {fields} }}, PublishOptions::default())?`.\n\
         ///\n\
         /// The port declares parameters, so the parameterless SDK publishes —\n\
         /// `publish` and its kin, by the port's name — trap on it.\n\
         ///\n\
         /// **Requires grants:** `ports` and `blobs`.\n",
        port.raw, port.payload_trait, port.constant, port.handle, port.handle
    );
    if let Some(doctype) = &port.doctype {
        let _ = write!(out, "///\n/// Doctype: `{doctype}`.\n");
    }
    let _ = write!(
        out,
        "{GUEST_ONLY}pub const fn {}<T: {}>() -> {handle_type}<T> {{\n\
         \x20   {handle_type} {{\n\
         \x20       _marker: ::core::marker::PhantomData,\n\
         \x20   }}\n\
         }}\n",
        port.handle, port.payload_trait
    );

    let pairs = port
        .params
        .iter()
        .map(|param| format!("(\"{}\", parameters.{})", param.raw, param.field))
        .collect::<Vec<_>>()
        .join(", ");
    let _ = write!(
        out,
        "\n{GUEST_ONLY}impl<T: {}> {handle_type}<T> {{\n\
         \x20   /// Serialize `value` and publish it, untyped text, with `parameters` and\n\
         \x20   /// `options`; returns the id the message is committed under.\n\
         \x20   pub fn publish(\n\
         \x20       &self,\n\
         \x20       value: &T,\n\
         \x20       parameters: {values}<'_>,\n\
         \x20       options: brenn_guest::PublishOptions,\n\
         \x20   ) -> Result<brenn_guest::uuid::Uuid, brenn_guest::PublishParameterizedJsonError> {{\n\
         \x20       brenn_guest::publish_parameterized_json(\"{}\", value, &[{pairs}], options)\n\
         \x20   }}\n\
         }}\n",
        port.payload_trait, port.raw
    );
}

/// The struct carrying one value per declared parameter of `port`.
fn write_parameters_struct(out: &mut String, port: &PortName) {
    let values = &port.parameters_struct;
    let _ = write!(
        out,
        "\n/// The values of the `{}` port's parameters: one field per parameter the\n\
         /// specification declares, so a literal of this struct names each exactly\n\
         /// once.\n\
         {GUEST_ONLY}pub struct {values}<'a> {{\n",
        port.raw
    );
    for param in &port.params {
        let _ = write!(
            out,
            "    /// The `{}` parameter.\n    pub {}: &'a str,\n",
            param.raw, param.field
        );
    }
    out.push_str("}\n");
}

/// The handle type, its accessor, its `publish` and its `outcome_port`, for an
/// `out` port typed to MQTT, with the parameters struct where it declares
/// parameters.
///
/// Where the port declares parameters the handle's `publish` takes the struct
/// as well and hands its values to the host as the publish's parameters, so a
/// literal names each once.
fn write_typed_handle(out: &mut String, port: &PortName) {
    let handle_type = &port.handle_type;
    if port.parameterized() {
        write_parameters_struct(out, port);
    }
    let _ = write!(
        out,
        "\n/// A typed publish handle for the `{}` port, which the specification\n\
         /// declares `on mqtt`, over any payload bound to it by `{}`.\n\
         /// Its publish may state the message's QoS, retain flag and lifetime.\n\
         ///\n\
         /// **Requires grants:** `ports`, `blobs` and `mqtt-port`.\n\
         {GUEST_ONLY}pub struct {handle_type}<T> {{\n\
         \x20   _marker: ::core::marker::PhantomData<fn() -> T>,\n\
         }}\n",
        port.raw, port.payload_trait
    );

    let call = if port.parameterized() {
        let fields = port
            .params
            .iter()
            .map(|param| param.field.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "spec::{}().publish(&body, spec::{} {{ {fields} }}, PublishOptions::default())?",
            port.handle, port.parameters_struct
        )
    } else {
        format!(
            "spec::{}().publish(&body, PublishOptions::default())?",
            port.handle
        )
    };
    let _ = write!(
        out,
        "\n/// The publish handle for the `{}` port, over any payload bound to it by\n\
         /// `{}`. An owned payload binds through a `const`:\n\
         /// `const {}: spec::{handle_type}<Body> = spec::{}();`\n\
         /// A borrowed payload cannot be named in one, so publish it inline:\n\
         /// `{call}`,\n\
         /// where `PublishOptions` is `brenn_guest::mqtt_port`'s.\n\
         ///\n\
         /// **Requires grants:** `ports`, `blobs` and `mqtt-port`.\n",
        port.raw, port.payload_trait, port.constant, port.handle
    );
    if let Some(doctype) = &port.doctype {
        let _ = write!(out, "///\n/// Doctype: `{doctype}`.\n");
    }
    let _ = write!(
        out,
        "{GUEST_ONLY}pub const fn {}<T: {}>() -> {handle_type}<T> {{\n\
         \x20   {handle_type} {{\n\
         \x20       _marker: ::core::marker::PhantomData,\n\
         \x20   }}\n\
         }}\n",
        port.handle, port.payload_trait
    );

    let (parameters_arg, pairs) = if port.parameterized() {
        let pairs = port
            .params
            .iter()
            .map(|param| format!("(\"{}\", parameters.{})", param.raw, param.field))
            .collect::<Vec<_>>()
            .join(", ");
        (
            format!("\x20       parameters: {}<'_>,\n", port.parameters_struct),
            pairs,
        )
    } else {
        (String::new(), String::new())
    };
    let publish_body = format!(
        "\x20       brenn_guest::mqtt_port::publish_json(\"{}\", value, &[{pairs}], options)\n",
        port.raw
    );
    let options_doc = if port.parameterized() {
        "\x20   /// Serialize `value` and publish it, untyped text, with `parameters` and\n\
         \x20   /// `options`; returns the id the message is committed under.\n"
    } else {
        "\x20   /// Serialize `value` and publish it, untyped text, with `options`;\n\
         \x20   /// returns the id the message is committed under.\n"
    };
    let _ = write!(
        out,
        "\n{GUEST_ONLY}impl<T: {}> {handle_type}<T> {{\n\
         {options_doc}\
         \x20   pub fn publish(\n\
         \x20       &self,\n\
         \x20       value: &T,\n\
         {parameters_arg}\
         \x20       options: brenn_guest::mqtt_port::PublishOptions,\n\
         \x20   ) -> Result<brenn_guest::uuid::Uuid, brenn_guest::mqtt_port::PublishJsonError> {{\n\
         {publish_body}\
         \x20   }}\n\
         \n\
         \x20   /// This component's input port on which the reports about this port's\n\
         \x20   /// messages arrive, or `None` when none will reach it.\n\
         \x20   pub fn outcome_port(&self) -> Option<String> {{\n\
         \x20       brenn_guest::mqtt_port::outcome_port(\"{}\")\n\
         \x20   }}\n\
         }}\n",
        port.payload_trait, port.raw
    );
}

fn write_port_names(out: &mut String, ports: &PortNames) {
    out.push_str(
        "\n/// The port names as text, for the parts of the SDK that take one.\n\
         pub mod port {\n",
    );
    for port in &ports.ports {
        write_doctype_doc(out, port, "    ");
        let _ = writeln!(
            out,
            "    pub const {}: &str = \"{}\";",
            port.constant, port.raw
        );
    }
    out.push_str("}\n");
}

fn write_grant_reexports(out: &mut String, modules: &[&'static str]) {
    if modules.is_empty() {
        return;
    }
    out.push_str(
        "\n// One re-export per capability the specification declares. Reaching a\n\
         // capability through this module is what makes deleting its word from the\n\
         // specification break the guest compile.\n",
    );
    for module in modules {
        let _ = writeln!(out, "{GUEST_ONLY}pub use brenn_guest::{module};");
    }
}

fn write_doctype_doc(out: &mut String, port: &PortName, indent: &str) {
    if let Some(doctype) = &port.doctype {
        let _ = writeln!(out, "{indent}/// Doctype: `{doctype}`.");
    }
}
