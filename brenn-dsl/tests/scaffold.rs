//! What the guest-module generator refuses, and what reaches the module it
//! emits.
//!
//! The shape of a generated module is pinned by the goldens beside the
//! fixtures, so this suite is the other half: the refusals, which have no
//! output to compare, and the handful of properties a golden states only by
//! example.

mod support;

use brenn_dsl::diag::Diagnostic;
use brenn_dsl::parse_str;
use brenn_dsl::scaffold::generate;

/// The filename every fixture here is parsed under, so a diagnostic's own
/// rendering is stable.
const FILE: &str = "scaffold-fixture.brenn";

/// Generate from fixture text, taking whichever class is named.
fn scaffold(source: &str, class: Option<&str>) -> Result<String, Diagnostic> {
    let file = parse_str(source, FILE).unwrap_or_else(|error| panic!("{}", error.render()));
    generate(&file, class, "fixture.brenn", FILE)
}

/// The module a well-formed fixture produces. A fixture that refuses is a
/// broken test input here, so it panics rather than returning.
fn module(source: &str, class: Option<&str>) -> String {
    scaffold(source, class).unwrap_or_else(|error| panic!("{}", error.render()))
}

/// Why a fixture was refused.
fn refusal(source: &str, class: Option<&str>) -> Diagnostic {
    match scaffold(source, class) {
        Ok(module) => panic!("expected a refusal; generated:\n{module}"),
        Err(error) => error,
    }
}

/// A minimal processor class, with whatever body the caller states.
fn processor(body: &str) -> String {
    format!("component Fixture {{\n  abi = processor;\n  requires = [ports];\n{body}}}\n")
}

// ── class selection ──────────────────────────────────────────────────────────

#[test]
fn a_lone_class_needs_no_flag() {
    let module = module(&processor("  in orders;\n"), None);
    assert!(module.contains("InPort::Orders => \"orders\""), "{module}");
}

#[test]
fn an_assembly_beside_a_class_is_not_a_second_class() {
    // A specification shipping the assembly its component is stamped from is
    // ordinary; an assembly has no guest surface, so it does not make the
    // module ambiguous.
    let source = format!(
        "{}\nassembly Loop(slug: String) {{\n  channel out at f\"ephemeral:{{slug}}.out\" {{\n    \
         description = \"Republished bodies\";\n    push_depth = 8;\n    retain_depth = 8;\n  \
         }}\n}}\n",
        processor("  out results;\n")
    );
    let module = module(&source, None);
    assert!(module.contains("pub const fn results<"), "{module}");
}

#[test]
fn two_classes_without_a_flag_are_refused() {
    let source = format!("{}{}", processor("  in orders;\n"), {
        let mut second = processor("  in reports;\n");
        second = second.replace("component Fixture", "component Other");
        second
    });
    let error = refusal(&source, None);
    assert!(
        error.message.contains("declares 2 component classes"),
        "{}",
        error.message
    );
    assert!(
        error.message.contains("--class <Name>"),
        "{}",
        error.message
    );
    // The refusal cites both, so an author sees which two are in play.
    assert_eq!(error.related.len(), 1, "{}", error.render());
    assert_eq!(error.line_col(), Some((1, 11)), "{}", error.render());
}

#[test]
fn the_flag_picks_one_of_them() {
    let source = format!("{}{}", processor("  in orders;\n"), {
        processor("  in reports;\n").replace("component Fixture", "component Other")
    });
    let module = module(&source, Some("Other"));
    assert!(module.contains("InPort::Reports"), "{module}");
    assert!(!module.contains("Orders"), "{module}");
}

#[test]
fn the_flag_naming_no_class_is_refused() {
    let error = refusal(&processor("  in orders;\n"), Some("Missing"));
    assert!(
        error.message.contains("no component class named `Missing`"),
        "{}",
        error.message
    );
    // It lists what the module does declare rather than only what it does not.
    assert!(error.message.contains("`Fixture`"), "{}", error.message);
}

#[test]
fn a_module_with_no_class_is_refused() {
    let error = refusal("const skin = \"bench\";\n", None);
    assert!(
        error.message.contains("declares no component class"),
        "{}",
        error.message
    );
}

// ── identifier mapping ───────────────────────────────────────────────────────

#[test]
fn names_map_to_four_spellings() {
    let module = module(&processor("  io push-events;\n"), None);
    assert!(module.contains("InPort::PushEvents"), "{module}");
    assert!(
        module.contains("pub trait PushEventsPayload: serde::Serialize {}"),
        "{module}"
    );
    // The handle's type parameter is the port's own trait, not a caller-chosen
    // `Serialize`: that bound is what makes the payload checkable.
    assert!(
        module.contains("pub const fn push_events<T: PushEventsPayload>"),
        "{module}"
    );
    assert!(
        module.contains("pub const PUSH_EVENTS: &str = \"push-events\";"),
        "{module}"
    );
    // The name on the wire is what the specification spells, never the mapped
    // identifier.
    assert!(
        module.contains("brenn_guest::OutPort::new(\"push-events\")"),
        "{module}"
    );
}

#[test]
fn ports_differing_only_in_punctuation_collide() {
    let error = refusal(&processor("  in push-events;\n  in push_events;\n"), None);
    assert!(
        error
            .message
            .contains("both map to the enum variant `PushEvents`"),
        "{}",
        error.message
    );
    assert_eq!(error.related.len(), 1, "{}", error.render());
}

#[test]
fn a_collision_in_one_namespace_alone_is_still_a_collision() {
    // Neither maps to one variant — only one of them is inbound — but both map
    // to one port-name constant.
    let error = refusal(&processor("  in re-try;\n  out re_try;\n"), None);
    assert!(
        error
            .message
            .contains("both map to the port-name constant `RE_TRY`"),
        "{}",
        error.message
    );
}

/// Two outbound ports collide in the publish-handle namespace alone: neither is
/// inbound, so no variant is minted, and the constant spellings differ. Without
/// this the handle arm of the collision check could be dead and both other
/// cases would stay green — leaving the emitter free to write two `pub const
/// fn` of one name, a compile error inside generated source.
#[test]
fn outbound_ports_differing_only_in_punctuation_collide_as_handles() {
    let error = refusal(&processor("  out push-events;\n  out push_events;\n"), None);
    assert!(
        error
            .message
            .contains("both map to the publish handle `push_events`"),
        "{}",
        error.message
    );
    assert_eq!(error.related.len(), 1, "{}", error.render());
}

/// An inbound port's variant and an outbound port's payload trait share one
/// type namespace, so a specification cannot mint `PushEventsPayload` twice.
#[test]
fn a_variant_and_a_payload_trait_of_one_spelling_collide() {
    let error = refusal(
        &processor("  in push-events-payload;\n  out push-events;\n"),
        None,
    );
    assert!(
        error
            .message
            .contains("both map to the type name `PushEventsPayload`"),
        "{}",
        error.message
    );
    assert_eq!(error.related.len(), 1, "{}", error.render());
}

/// Two outbound ports whose words differ but whose camel-case spellings do not
/// collide as payload traits and nowhere else: the handles (`a_1b`, `a1b`) and
/// the constants differ, so only the type namespace catches this.
#[test]
fn outbound_ports_colliding_only_as_payload_traits_are_refused() {
    let error = refusal(&processor("  out a-1b;\n  out a1b;\n"), None);
    assert!(
        error
            .message
            .contains("both map to the payload marker trait `A1bPayload`"),
        "{}",
        error.message
    );
    assert_eq!(error.related.len(), 1, "{}", error.render());
}

/// A `call` port's handle and an `out` port's publish handle are both functions
/// in one module, so they share one namespace. Neither word names the clash, so
/// the refusal names the namespace instead.
#[test]
fn a_call_handle_colliding_with_a_publish_handle_is_a_handle_collision() {
    let error = refusal(
        &processor("  out push-events;\n  call push_events;\n"),
        None,
    );
    assert!(
        error
            .message
            .contains("both map to the handle `push_events`"),
        "{}",
        error.message
    );
    assert_eq!(error.related.len(), 1, "{}", error.render());
}

/// Two `call` ports reach the namespace by one kind of spelling, so their
/// refusal names the kind — as two `out` ports' does.
#[test]
fn call_ports_differing_only_in_punctuation_collide_as_call_handles() {
    let error = refusal(
        &processor("  call push-events;\n  call push_events;\n"),
        None,
    );
    assert!(
        error
            .message
            .contains("both map to the call handle `push_events`"),
        "{}",
        error.message
    );
}

/// A `sync` port's variant lives on `SyncPort`, which is not `InPort`, so an
/// inbound port of the same spelling is no collision — and two sync ports of
/// one spelling still are.
#[test]
fn a_sync_variant_collides_only_with_another_sync_variant() {
    let module = module(&processor("  in send;\n  sync send-now;\n"), None);
    assert!(module.contains("InPort::Send => \"send\""), "{module}");
    assert!(
        module.contains("SyncPort::SendNow => \"send-now\""),
        "{module}"
    );

    let error = refusal(
        &processor("  sync push-events;\n  sync push_events;\n"),
        None,
    );
    assert!(
        error
            .message
            .contains("both map to the enum variant `PushEvents`"),
        "{}",
        error.message
    );
}

/// Every sync cause goes through `from_name`, the mount included, so the one
/// cause no specification declares comes back a refusal. A special case that
/// answered `Ok(None)` for it would let a guest that forgot its mount arm treat
/// a mount as an asynchronous activation, which is the failure this shape is
/// chosen to prevent — and the goldens state it only by example.
#[test]
fn the_sync_classifier_routes_every_cause_through_from_name() {
    let module = module(&processor("  sync press;\n"), None);
    assert!(
        module.contains("match SyncPort::from_name(port)"),
        "{module}"
    );
    assert!(!module.contains("brenn:mount"), "{module}");
}

/// A gesture may be wired to a declared port and to nothing else: the generated
/// enum is the SDK's only `ListenPort`, which is what leaves the mount cause —
/// a `SyncPortName` — unable to reach `dom::listen`.
#[test]
fn the_sync_enum_is_what_a_gesture_may_be_wired_to() {
    let module = module(&processor("  sync press;\n"), None);
    assert!(
        module.contains("impl brenn_guest::ListenPort for SyncPort {}"),
        "{module}"
    );
}

/// The keyword refusal covers all four directions: a `sync` port mints a
/// variant and a `call` port a function, refused on the same terms as `in` and
/// `out`.
#[test]
fn a_call_port_spelling_a_keyword_is_refused() {
    let error = refusal(&processor("  call match;\n"), None);
    assert!(
        error
            .message
            .contains("maps to `match`, which is a Rust keyword"),
        "{}",
        error.message
    );
}

#[test]
fn a_sync_port_spelling_a_keyword_is_refused() {
    let error = refusal(&processor("  sync self;\n"), None);
    assert!(
        error
            .message
            .contains("maps to `Self`, which is a Rust keyword"),
        "{}",
        error.message
    );
}

#[test]
fn an_outbound_port_spelling_a_keyword_is_refused() {
    let error = refusal(&processor("  out match;\n"), None);
    assert!(
        error
            .message
            .contains("maps to `match`, which is a Rust keyword"),
        "{}",
        error.message
    );
    assert_eq!(error.line_col(), Some((4, 7)), "{}", error.render());
}

#[test]
fn an_inbound_port_spelling_a_keyword_is_not() {
    // Only the spellings a port actually emits are checked, and an inbound port
    // emits no function: `in` is `InPort::In` and `port::IN`, neither of which
    // is a keyword.
    let module = module(&processor("  in in;\n"), None);
    assert!(module.contains("InPort::In => \"in\""), "{module}");
    assert!(module.contains("pub const IN: &str = \"in\";"), "{module}");
}

#[test]
fn a_name_that_is_no_identifier_is_refused() {
    let error = refusal(&processor("  in _leading;\n"), None);
    assert!(
        error.message.contains("does not map to a Rust identifier"),
        "{}",
        error.message
    );
}

// ── grants ───────────────────────────────────────────────────────────────────

#[test]
fn declared_capabilities_are_re_exported() {
    let source = "component Fixture {\n  abi = processor;\n  requires = [ports, store, log];\n  \
                  in orders;\n}\n";
    let module = module(source, None);
    assert!(module.contains("pub use brenn_guest::log;"), "{module}");
    assert!(module.contains("pub use brenn_guest::store;"), "{module}");
    // `ports` is embodied by the publish handles, so it names no module.
    assert!(!module.contains("brenn_guest::ports"), "{module}");
}

/// A UI kind is a processor class that requires the page capabilities, and it
/// reaches them through the same generated re-export as every other capability.
/// The two words name two modules: page-DOM authority is reachable only where it
/// was granted, which is the whole point of it being its own word.
#[test]
fn the_page_capabilities_name_a_module_each() {
    let source = "component Chrome {\n  abi = processor;\n  requires = [ports, dom, page-dom];\n  \
                  in layout;\n}\n";
    let chrome = module(source, None);
    assert!(chrome.contains("pub use brenn_guest::dom;"), "{chrome}");
    assert!(
        chrome.contains("pub use brenn_guest::page_dom;"),
        "{chrome}"
    );

    // A class granted only the scoped word cannot name the page-wide module.
    let scoped = "component Panel {\n  abi = processor;\n  requires = [ports, dom];\n  \
                  in layout;\n}\n";
    let scoped = module(scoped, None);
    assert!(scoped.contains("pub use brenn_guest::dom;"), "{scoped}");
    assert!(!scoped.contains("page_dom"), "{scoped}");
}

#[test]
fn an_unknown_grant_word_is_refused() {
    let source = "component Fixture {\n  abi = processor;\n  requires = [ports, telepathy];\n  \
                  in orders;\n}\n";
    let error = refusal(source, None);
    assert!(
        error
            .message
            .contains("`telepathy` is not a capability a component holds"),
        "{}",
        error.message
    );
    assert_eq!(error.line_col(), Some((3, 22)), "{}", error.render());
}

#[test]
fn an_unknown_abi_word_is_refused() {
    let source = "component Fixture {\n  abi = wasi;\n  requires = [ports];\n  in orders;\n}\n";
    let error = refusal(source, None);
    assert!(
        error.message.contains("`wasi` is not an abi"),
        "{}",
        error.message
    );
}

#[test]
fn doctypes_reach_the_module_as_prose() {
    let module = module(
        &processor("  in orders: \"brenn.scaffold.orders@1\";\n"),
        None,
    );
    assert!(
        module.contains("/// Doctype: `brenn.scaffold.orders@1`."),
        "{module}"
    );
}

#[test]
fn an_interpolated_doctype_carries_no_note() {
    // The constants an f-string names are the compiler's to resolve, and a
    // doctype is a nominal tag with no runtime consumer, so the note is dropped
    // rather than the module refused.
    let source = format!(
        "const family = \"brenn.scaffold\";\n{}",
        processor("  in orders: f\"{family}.orders@1\";\n")
    );
    let module = module(&source, None);
    assert!(!module.contains("Doctype:"), "{module}");
    assert!(module.contains("InPort::Orders"), "{module}");
}

/// A doctype carrying any control character carries no note. It would be
/// written into a `///` line comment, where a bare CR ends the comment as
/// surely as a LF does — and the failure would be a lexer error inside a
/// generated file rather than anything a reader can trace to a specification.
#[test]
fn a_doctype_carrying_a_control_character_carries_no_note() {
    for escape in ["\\r", "\\n", "\\0"] {
        let module = module(
            &processor(&format!("  in orders: \"brenn{escape}.orders\";\n")),
            None,
        );
        assert!(!module.contains("Doctype:"), "{escape}: {module}");
        assert!(module.contains("InPort::Orders"), "{escape}: {module}");
    }
}

#[test]
fn the_header_names_the_specification_it_came_from() {
    let module = module(&processor("  in orders;\n"), None);
    assert!(
        module.starts_with("// Generated from fixture.brenn — do not edit.\n"),
        "{module}"
    );
}

#[test]
fn the_class_prose_is_carried_into_the_module() {
    let source = format!(
        "/// What this component is for.\n{}",
        processor("  in orders;\n")
    );
    let module = module(&source, None);
    assert!(
        module.contains("//! What this component is for."),
        "{module}"
    );
}

#[test]
fn a_class_with_no_inbound_port_yields_an_uninhabited_enum() {
    let module = module(&processor("  out beats;\n"), None);
    assert!(module.contains("pub enum InPort {}"), "{module}");
    assert!(
        module.contains("pub const ALL: [InPort; 0] = [];"),
        "{module}"
    );
    assert!(
        module.contains("pub fn from_name(_name: &str) -> Option<InPort> {"),
        "{module}"
    );
}

// ── port parameters ──────────────────────────────────────────────────────────

/// A processor class with the `blobs` grant a parameterized handle needs.
fn parameterized(body: &str) -> String {
    processor(body).replace("requires = [ports]", "requires = [ports, blobs]")
}

/// A port with parameters gets its own handle type and no `OutPort` accessor,
/// and the handle passes each parameter under the name the specification
/// writes, whatever field it maps to.
#[test]
fn a_parameterized_port_gets_its_own_handle() {
    let module = module(&parameterized("  out reading(site, sensor-id);\n"), None);
    assert!(
        !module.contains("brenn_guest::OutPort<T>"),
        "a parameterized port kept the parameterless handle:\n{module}"
    );
    assert!(
        module.contains("pub const fn reading<T: ReadingPayload>() -> ReadingOutPort<T> {"),
        "{module}"
    );
    assert!(
        module.contains("pub struct ReadingParameters<'a> {"),
        "{module}"
    );
    assert!(module.contains("pub site: &'a str,"), "{module}");
    assert!(module.contains("pub sensor_id: &'a str,"), "{module}");
    assert!(module.contains("(\"site\", parameters.site)"), "{module}");
    assert!(
        module.contains("(\"sensor-id\", parameters.sensor_id)"),
        "{module}"
    );
    assert!(
        module.contains("brenn_guest::publish_parameterized_json(\"reading\""),
        "{module}"
    );
}

/// A parameterless port beside a parameterized one is emitted as it always was.
#[test]
fn a_parameterless_port_keeps_the_sdk_handle() {
    let module = module(&parameterized("  out reading(site);\n  out beats;\n"), None);
    assert!(
        module.contains("pub const fn beats<T: BeatsPayload>() -> brenn_guest::OutPort<T> {"),
        "{module}"
    );
    assert!(!module.contains("BeatsOutPort"), "{module}");
    assert!(!module.contains("BeatsParameters"), "{module}");
}

/// Both the handle type and its accessor name the two grants the handle's
/// publish needs: `publish-parameterized` is a `blobs` function.
#[test]
fn a_parameterized_handle_names_both_grants() {
    let module = module(&parameterized("  out reading(site);\n"), None);
    let grant_line = "/// **Requires grants:** `ports` and `blobs`.";
    let (before_type, after_type) = module
        .split_once("pub struct ReadingOutPort<T> {")
        .expect("the handle type is emitted");
    let type_doc = before_type
        .rsplit_once("\n\n")
        .expect("the handle type has a doc block")
        .1;
    assert!(type_doc.contains(grant_line), "{module}");
    let accessor_doc = after_type
        .split_once("pub const fn reading<")
        .expect("the accessor is emitted")
        .0
        .rsplit_once("\n\n")
        .expect("the accessor has a doc block")
        .1;
    assert!(accessor_doc.contains(grant_line), "{module}");
    assert!(accessor_doc.contains("trap on it"), "{module}");
}

#[test]
fn a_parameter_spelling_a_keyword_is_refused() {
    let error = refusal(&parameterized("  out reading(site, type);\n"), None);
    assert!(
        error
            .message
            .contains("parameter `type` of port `reading` maps to `type`, which is a Rust keyword"),
        "{}",
        error.message
    );
}

#[test]
fn a_parameter_that_is_no_identifier_is_refused() {
    let error = refusal(&parameterized("  out reading(site, _leading);\n"), None);
    assert!(
        error
            .message
            .contains("parameter `_leading` of port `reading` does not map to a Rust identifier"),
        "{}",
        error.message
    );
}

#[test]
fn two_parameters_mapping_to_one_field_are_refused() {
    let error = refusal(
        &parameterized("  out reading(sensor-id, sensor_id);\n"),
        None,
    );
    assert!(
        error.message.contains(
            "parameters `sensor_id` and `sensor-id` of port `reading` both map to the field \
             `sensor_id`"
        ),
        "{}",
        error.message
    );
    assert_eq!(error.related.len(), 1, "{}", error.render());
}

/// The values struct and the handle type are type names, checked against every
/// variant and payload trait of the class.
#[test]
fn a_parameters_struct_colliding_with_a_variant_is_refused() {
    let error = refusal(
        &parameterized("  in reading-parameters;\n  out reading(site);\n"),
        None,
    );
    assert!(
        error
            .message
            .contains("both map to the type name `ReadingParameters`"),
        "{}",
        error.message
    );
}

#[test]
fn a_handle_type_colliding_with_a_variant_is_refused() {
    let error = refusal(
        &parameterized("  in reading-out-port;\n  out reading(site);\n"),
        None,
    );
    assert!(
        error
            .message
            .contains("both map to the type name `ReadingOutPort`"),
        "{}",
        error.message
    );
}

// ── ports typed to MQTT ──────────────────────────────────────────────────────

/// A processor class with the grants a typed port's handle needs.
fn typed(body: &str) -> String {
    processor(body).replace("requires = [ports]", "requires = [ports, blobs, mqtt-port]")
}

/// A typed port gets its own handle type, which publishes through the SDK's
/// `mqtt_port` module and answers its outcome port; it is not an `OutPort`.
#[test]
fn a_typed_port_gets_its_own_handle() {
    let module = module(&typed("  out state on mqtt;\n"), None);
    assert!(
        !module.contains("brenn_guest::OutPort<T>"),
        "a typed port kept the plain handle:\n{module}"
    );
    assert!(
        module.contains("pub const fn state<T: StatePayload>() -> StateOutPort<T> {"),
        "{module}"
    );
    assert!(
        module.contains("brenn_guest::mqtt_port::publish_json(\"state\", value, &[], options)"),
        "{module}"
    );
    assert!(
        module.contains("brenn_guest::mqtt_port::outcome_port(\"state\")"),
        "{module}"
    );
    assert!(!module.contains("StateParameters"), "{module}");
}

/// A typed port with parameters gets the parameters struct, and its handle
/// hands the struct's values to the publish as its parameters, under the
/// names the specification writes.
#[test]
fn a_typed_port_with_parameters_gets_the_parameters_struct() {
    let module = module(&typed("  out state(site, device-id) on mqtt;\n"), None);
    assert!(
        module.contains("pub struct StateParameters<'a> {"),
        "{module}"
    );
    assert!(
        module.contains(
            "publish_json(\"state\", value, &[(\"site\", parameters.site), \
             (\"device-id\", parameters.device_id)], options)"
        ),
        "{module}"
    );
    assert!(!module.contains("publish_parameterized_json"), "{module}");
}

/// The handle type and its accessor name the three grants the handle's
/// publish needs.
#[test]
fn a_typed_handle_names_its_grants() {
    let module = module(&typed("  out state on mqtt;\n"), None);
    let grant_line = "/// **Requires grants:** `ports`, `blobs` and `mqtt-port`.";
    assert_eq!(module.matches(grant_line).count(), 2, "{module}");
}

/// A word the compiler refuses, or the clause on a port that is not `out`,
/// is not this module's to judge: the port is emitted as though untyped.
#[test]
fn only_the_legal_clause_makes_a_typed_handle() {
    let module = module(
        &typed("  out state on webhook;\n  io relay on mqtt;\n"),
        None,
    );
    assert!(!module.contains("mqtt_port::publish_json"), "{module}");
    assert!(
        module.contains("pub const fn state<T: StatePayload>() -> brenn_guest::OutPort<T> {"),
        "{module}"
    );
}

/// The handle type of a typed port is a type name, checked as a parameterized
/// port's is.
#[test]
fn a_typed_handle_type_colliding_with_a_variant_is_refused() {
    let error = refusal(&typed("  in state-out-port;\n  out state on mqtt;\n"), None);
    assert!(
        error
            .message
            .contains("both map to the type name `StateOutPort`"),
        "{}",
        error.message
    );
}

// ── the host/guest split ─────────────────────────────────────────────────────

/// Every item naming the guest SDK carries the wasm32 gate, and nothing else
/// does.
///
/// A component whose DOM-free half is host-tested compiles this same module for
/// the host to reach its port names, and the SDK is a wasm32 crate. The goldens
/// pin the gate by example on the shapes they happen to have; this states the
/// rule over the whole emission, line by line, so an item added to the emitter
/// cannot reach the host build ungated.
#[test]
fn every_item_naming_the_sdk_is_gated_to_wasm32() {
    let module = module(
        &processor(&format!(
            "  in orders;\n  out results;\n{}",
            provide("look-up")
        ))
        .replace("requires = [ports]", "requires = [ports, log, dom]"),
        None,
    );
    let gate = "#[cfg(target_arch = \"wasm32\")]";
    let mut host_half = String::new();
    let mut lines = module.lines();
    while let Some(line) = lines.next() {
        if line.trim_start() != gate {
            host_half.push_str(line);
            host_half.push('\n');
            continue;
        }
        // Drop the item the gate applies to: everything up to the line that
        // closes it, which is the first balanced `}` for a braced item and the
        // `;` for a `use`.
        let mut depth: i32 = 0;
        let mut braced = false;
        for item_line in lines.by_ref() {
            depth += item_line.matches('{').count() as i32;
            depth -= item_line.matches('}').count() as i32;
            braced = braced || item_line.contains('{');
            if braced {
                if depth <= 0 {
                    break;
                }
            } else if item_line.trim_end().ends_with(';') {
                break;
            }
        }
    }
    assert!(
        !host_half.contains("brenn_guest"),
        "the host half of the emission names the SDK:\n{host_half}"
    );
    assert!(
        !host_half.contains("serde"),
        "the host half of the emission names the SDK's serde:\n{host_half}"
    );
    assert!(
        host_half.contains("pub enum InPort"),
        "the gate stripping ate the port enum:\n{host_half}"
    );
}

// ── provided tools ───────────────────────────────────────────────────────────

/// A `provide` statement for the named tool, with every required attribute.
fn provide(tool: &str) -> String {
    format!(
        "  provide {tool} {{\n    mcp_name = \"Tool\";\n    description = \"A tool.\";\n    \
         input_schema = \"\"\"{{ \"type\": \"object\" }}\"\"\";\n  }}\n"
    )
}

#[test]
fn provided_tools_map_to_an_enum_with_a_request_classifier() {
    let module = module(&processor(&provide("look-up")), None);
    assert!(module.contains("pub enum Provided {"), "{module}");
    assert!(
        module.contains("Provided::LookUp => \"look-up\""),
        "{module}"
    );
    assert!(
        module.contains("\"look-up\" => Some(Provided::LookUp)"),
        "{module}"
    );
    assert!(
        module.contains("request: &brenn_guest::provides::ToolRequest"),
        "{module}"
    );
}

#[test]
fn a_class_providing_nothing_has_no_provided_enum() {
    let module = module(&processor("  in orders;\n"), None);
    assert!(!module.contains("Provided"), "{module}");
}

#[test]
fn provided_tools_differing_only_in_punctuation_collide() {
    let error = refusal(
        &processor(&format!("{}{}", provide("a-1b"), provide("a1b"))),
        None,
    );
    assert!(
        error
            .message
            .contains("`a1b` and `a-1b` both map to the enum variant `A1b`"),
        "{}",
        error.message
    );
    assert_eq!(error.related.len(), 1, "{}", error.render());
}

#[test]
fn a_provided_tool_spelling_a_keyword_is_refused() {
    let error = refusal(&processor(&provide("self")), None);
    assert!(
        error
            .message
            .contains("provided tool `self` maps to `Self`, which is a Rust keyword"),
        "{}",
        error.message
    );
}

/// The port names are plain Rust and reach both builds, which is what lets a
/// host-tested state machine and its help generator name their ports through
/// the specification rather than by literal.
#[test]
fn the_port_names_reach_the_host_build() {
    let module = module(&processor("  in orders;\n  out results;\n"), None);
    let (_, names) = module
        .split_once("pub mod port {")
        .expect("the emission carries a port-name module");
    let names = names
        .split_once("\n}")
        .expect("the port-name module closes")
        .0;
    assert!(!names.contains("cfg(target_arch"), "{module}");
    assert!(
        names.contains("pub const ORDERS: &str = \"orders\";"),
        "{module}"
    );
    assert!(
        names.contains("pub const RESULTS: &str = \"results\";"),
        "{module}"
    );
}

/// The corpus fixtures the goldens are built from parse, resolve and generate
/// here too, so a fixture that stops being generatable fails as a test rather
/// than as a build action nobody reads — and one that stops being a document
/// the language accepts fails at all, which generation alone never notices
/// because it never resolves.
#[test]
fn every_golden_fixture_generates() {
    for name in [
        "processor-full",
        "no-inbound",
        "no-outbound",
        "no-ports",
        "provider",
        "parameterized",
    ] {
        let source = support::corpus_text(&format!("scaffold/{name}.brenn"));
        let file = parse_str(&source, name).unwrap_or_else(|error| panic!("{}", error.render()));
        generate(&file, None, name, name)
            .unwrap_or_else(|error| panic!("{name}: {}", error.render()));
        if let Err(errors) = support::compile(&source) {
            panic!(
                "{name}: the fixture is not a document the language accepts: {:?}",
                errors.iter().map(|e| &e.message).collect::<Vec<_>>(),
            );
        }
    }
}
